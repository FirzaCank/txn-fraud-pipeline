"""Blacklist refresh (D5). Prism does not run in real time, so these tests check the window mapping and the fallback.
The refresh timing itself is proven on Dataflow."""

import json
from datetime import UTC, date, datetime, timedelta

import apache_beam as beam
import pytest
from apache_beam.testing.test_pipeline import TestPipeline as BeamTestPipeline
from apache_beam.testing.util import assert_that, equal_to
from apache_beam.transforms import window

from s1_ingestion.promote_blacklist import promote
from s2_transform import transforms
from s2_transform.transforms import DLQ, BlacklistSideInput, ProcessTransaction, StampProcessingTime, load_or_last_good
from tools.generate_reference_data import blacklist_cases, to_csv

V1 = {"snapshot_ts": "2026-10-01T09:00:00Z", "entries": {"ACCT_2002": "AML_Violation"}}
V2 = {"snapshot_ts": "2026-10-01T10:00:00Z", "entries": {"ACCT_2002": "AML_Violation", "ACCT_3003": "Fraud_Ring"}}


def message(tx_id):
    ts = (datetime.now(UTC) - timedelta(hours=1)).isoformat()
    tx = {
        "transaction_id": tx_id,
        "account_id": "ACCT_3003",
        "transaction_type": "deposit",
        "amount": 10,
        "timestamp": ts,
    }
    return json.dumps(tx).encode(), None


def test_each_window_uses_its_own_snapshot():
    with BeamTestPipeline() as p:
        side = (
            p
            | "side" >> beam.Create([(V1, 0), (V2, 10)])
            | "side_ts" >> beam.Map(lambda x: window.TimestampedValue(*x))
            | "side_win" >> beam.WindowInto(window.FixedWindows(10))
        )
        rows = (
            p
            | "main" >> beam.Create([("tx_before", 1), ("tx_after", 11)])
            | "main_ts" >> beam.Map(lambda x: window.TimestampedValue(message(x[0]), x[1]))
            | "main_win" >> beam.WindowInto(window.FixedWindows(10))
            | beam.ParDo(ProcessTransaction(token_key=b"k"), blacklist=beam.pvalue.AsSingleton(side)).with_outputs(
                DLQ, main="valid"
            )
        ).valid | beam.Map(lambda r: (r["transaction_id"], r["blacklist_snapshot_ts"], r["is_blacklisted"]))
        expected = [("tx_before", V1["snapshot_ts"], False), ("tx_after", V2["snapshot_ts"], True)]
        assert_that(rows, equal_to(expected))


def drop(base, case, ts):
    header, rows = blacklist_cases(date(2026, 10, 1))[case]
    incoming = base / "incoming" / f"{case}.csv"
    incoming.parent.mkdir(parents=True, exist_ok=True)
    incoming.write_text(to_csv(header, rows))
    promote(str(base), str(incoming), ts)


def test_failed_read_reuses_last_good_snapshot(tmp_path):
    transforms._LAST_GOOD.clear()
    drop(tmp_path, "normal", V1["snapshot_ts"])
    first = load_or_last_good(None, str(tmp_path))
    good_pointer = (tmp_path / "CURRENT").read_text()
    (tmp_path / "CURRENT").write_text("not json")
    assert load_or_last_good(None, str(tmp_path)) == first
    (tmp_path / "CURRENT").write_text(good_pointer)
    drop(tmp_path, "normal_v2", V2["snapshot_ts"])
    assert load_or_last_good(None, str(tmp_path))["snapshot_ts"] == V2["snapshot_ts"]


def test_no_snapshot_ever_fails_closed(tmp_path):
    transforms._LAST_GOOD.clear()
    with pytest.raises(RuntimeError, match="no valid blacklist"):
        load_or_last_good(None, str(tmp_path))


def test_backlog_record_with_old_timestamp_still_gets_a_snapshot(tmp_path):
    """Regression: on Dataflow, records published before the first refresh waited forever (EmptySideInput)."""
    from apache_beam.options.pipeline_options import PipelineOptions
    from apache_beam.utils.timestamp import Duration, Timestamp

    transforms._LAST_GOOD.clear()
    drop(tmp_path, "normal_v2", V2["snapshot_ts"])
    stop = Timestamp.now() + Duration(seconds=8)
    with BeamTestPipeline(options=PipelineOptions(streaming=True)) as p:
        side = p | BlacklistSideInput(str(tmp_path), refresh_sec=2, stop_timestamp=stop)
        rows = (
            p
            | "old" >> beam.Create([message("tx_backlog")])
            | "old_ts" >> beam.Map(lambda x: window.TimestampedValue(x, 0))
            | "processing_time" >> beam.ParDo(StampProcessingTime())
            | "win" >> beam.WindowInto(window.FixedWindows(2))
            | beam.ParDo(ProcessTransaction(token_key=b"k"), blacklist=beam.pvalue.AsSingleton(side)).with_outputs(
                DLQ, main="valid"
            )
        ).valid | beam.Map(lambda r: (r["transaction_id"], r["is_blacklisted"]))
        assert_that(rows, equal_to([("tx_backlog", True)]))
