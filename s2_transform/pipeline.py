"""Transaction pipeline. Same code for a bounded file run, a local stream, and Dataflow. Only the flags change."""

import json
import logging
import os
import sys

import apache_beam as beam
from apache_beam.io import fileio
from apache_beam.io.gcp.bigquery import BigQueryDisposition, RetryStrategy, WriteToBigQuery
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.transforms import window
from apache_beam.typehints import KV, Any

from s2_transform.transforms import DLQ, BlacklistSideInput, Dedupe, ProcessTransaction, StampProcessingTime


class TxnOptions(PipelineOptions):
    @classmethod
    def _add_argparse_args(cls, parser):
        parser.add_argument("--input_file", help="NDJSON file, bounded run")
        parser.add_argument("--input_subscription", help="projects/<p>/subscriptions/<s>, streaming run")
        parser.add_argument("--blacklist_base", help="folder with the CURRENT pointer (local or gs://)")
        parser.add_argument("--blacklist_refresh_sec", type=int, default=60, help="0 = load once")
        parser.add_argument("--token_key_ref", help="secret:<version name> or a key file path")
        parser.add_argument("--dedupe_window_sec", type=int, default=600)
        parser.add_argument("--sink", choices=["local", "bigquery"], default="local")
        parser.add_argument("--output", default="output", help="local sink folder")
        parser.add_argument("--bq_dataset", help="project:dataset for the bigquery sink")
        parser.add_argument("--dead_letter_path", help="gs:// folder for rows BigQuery rejected")
        parser.add_argument("--alert_topic", help="projects/<p>/topics/<t>")


def check_options(opts):
    """Return a list of problems, empty if the options can run."""
    problems = []
    if bool(opts.input_file) == bool(opts.input_subscription):
        problems.append("set exactly one of --input_file or --input_subscription")
    for name in ("blacklist_base", "token_key_ref"):
        if not getattr(opts, name):
            problems.append(f"--{name} is required")
    if opts.sink == "bigquery" and not (opts.bq_dataset and opts.dead_letter_path):
        problems.append("--sink bigquery needs --bq_dataset and --dead_letter_path")
    return problems


def to_bq_fact(row):
    """Fact row in the BigQuery JSON shape: NUMERIC as text, timestamps as ISO, internal fields removed."""
    out = {k: v for k, v in row.items() if not k.startswith("_")}
    out["amount"] = str(out["amount"])
    out["event_ts"] = out["event_ts"].isoformat()
    out["ingest_ts"] = out["ingest_ts"].isoformat()
    return out


def to_bq_dlq(row):
    return {**row, "ingest_ts": row["ingest_ts"].isoformat()}


def to_alert(row, source):
    """One alert per flagged record, from the fact or from the DLQ."""
    return {
        "source": source,
        "account_id": row["account_id"],
        "transaction_id": row.get("transaction_id"),
        "amount": row.get("amount"),
        "event_ts": row.get("event_ts"),
        "blacklist_reason": row.get("blacklist_reason"),
        "error_codes": row.get("error_codes"),
        "blacklist_snapshot_ts": row["blacklist_snapshot_ts"],
    }


def build(p, opts, blacklist):
    """Return (fact, dlq, alerts) as BigQuery-shaped dicts."""
    if opts.input_subscription:
        records = (
            p
            | "read_pubsub" >> beam.io.ReadFromPubSub(subscription=opts.input_subscription, with_attributes=True)
            | "unwrap" >> beam.Map(lambda m: (m.data, m.message_id))
        )
    else:
        records = (
            p
            | "read_file" >> beam.io.ReadFromText(opts.input_file)
            | "to_bytes" >> beam.Map(lambda line: (line.encode("utf-8"), None))
        )
    if opts.blacklist_refresh_sec > 0:
        # same windows as the refreshed side input, so each record sees the snapshot of its window
        records = (
            records
            | "processing_time" >> beam.ParDo(StampProcessingTime())
            | "blacklist_windows" >> beam.WindowInto(window.FixedWindows(opts.blacklist_refresh_sec))
        )
    processed = records | "process" >> beam.ParDo(
        ProcessTransaction(token_key_ref=opts.token_key_ref), blacklist=beam.pvalue.AsSingleton(blacklist)
    ).with_outputs(DLQ, main="valid")
    valid = processed.valid | "valid_global" >> beam.WindowInto(window.GlobalWindows())
    process_dlq = processed[DLQ] | "dlq_global" >> beam.WindowInto(window.GlobalWindows())
    deduped = (
        valid
        # a str key gets a deterministic coder, which keyed state needs
        | "key_by_id" >> beam.Map(lambda r: (r["transaction_id"], r)).with_output_types(KV[str, Any])
        | "dedupe" >> beam.ParDo(Dedupe(opts.dedupe_window_sec)).with_outputs(DLQ, main="fact")
    )
    fact = deduped.fact | "fact_shape" >> beam.Map(to_bq_fact)
    dlq = (process_dlq, deduped[DLQ]) | "all_dlq" >> beam.Flatten() | "dlq_shape" >> beam.Map(to_bq_dlq)
    alerts = (
        fact
        | "fact_flagged" >> beam.Filter(lambda r: r["is_blacklisted"])
        | "fact_alert" >> beam.Map(to_alert, "fact"),
        dlq | "dlq_flagged" >> beam.Filter(lambda r: r["is_blacklisted"]) | "dlq_alert" >> beam.Map(to_alert, "dlq"),
    ) | "all_alerts" >> beam.Flatten()
    return fact, dlq, alerts


def write_local(outputs, opts, streaming):
    for name, pcoll in zip(("fact", "dlq", "alerts"), outputs, strict=True):
        lines = pcoll | f"{name}_json" >> beam.Map(json.dumps)
        if streaming:
            # local smoke run only: files need windows in streaming, printing is enough to see the flow
            lines | f"{name}_print" >> beam.Map(lambda line, n=name: print(n.upper(), line))
        else:
            lines | f"{name}_write" >> beam.io.WriteToText(
                f"{opts.output}/{name}", file_name_suffix=".ndjson", num_shards=1, shard_name_template=""
            )


def write_bigquery(outputs, opts):
    fact, dlq, _ = outputs
    for name, pcoll, table in (("fact", fact, "fact_transactions"), ("dlq", dlq, "txn_dlq")):
        result = pcoll | f"{name}_bq" >> WriteToBigQuery(
            f"{opts.bq_dataset}.{table}",
            method=WriteToBigQuery.Method.STREAMING_INSERTS,
            insert_retry_strategy=RetryStrategy.RETRY_ON_TRANSIENT_ERROR,
            create_disposition=BigQueryDisposition.CREATE_NEVER,
            write_disposition=BigQueryDisposition.WRITE_APPEND,
        )
        (
            result.failed_rows_with_errors
            | f"{name}_failed_json" >> beam.Map(lambda f: json.dumps({"table": f[0], "row": f[1], "errors": f[2]}))
            | f"{name}_failed_window" >> beam.WindowInto(window.FixedWindows(60))
            | f"{name}_failed_write" >> fileio.WriteToFiles(f"{opts.dead_letter_path}/{name}", shards=1)
        )


def run(argv=None):
    options = PipelineOptions(argv)
    opts = options.view_as(TxnOptions)
    problems = check_options(opts)
    if problems:
        raise SystemExit("; ".join(problems))
    streaming = bool(opts.input_subscription)
    options.view_as(StandardOptions).streaming = streaming
    p = beam.Pipeline(options=options)
    blacklist = p | "blacklist" >> BlacklistSideInput(opts.blacklist_base, opts.blacklist_refresh_sec)
    outputs = build(p, opts, blacklist)
    if opts.sink == "bigquery":
        write_bigquery(outputs, opts)
    else:
        write_local(outputs, opts, streaming)
    if opts.alert_topic:
        (
            outputs[2]
            | "alert_bytes" >> beam.Map(lambda a: json.dumps(a).encode("utf-8"))
            | "alert_publish" >> beam.io.WriteToPubSub(opts.alert_topic)
        )
    result = p.run()
    # a Dataflow streaming job runs until drained, so submit and return
    if not (streaming and options.view_as(StandardOptions).runner == "DataflowRunner"):
        result.wait_until_finish()
    return result


if __name__ == "__main__":
    os.environ.setdefault("GRPC_VERBOSITY", "ERROR")
    logging.getLogger().setLevel(logging.WARNING)
    run(sys.argv[1:])
