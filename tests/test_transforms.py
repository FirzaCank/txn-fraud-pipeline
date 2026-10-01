import json
from datetime import UTC, date, datetime

import apache_beam as beam
import pytest
from apache_beam.testing.test_pipeline import TestPipeline as BeamTestPipeline
from apache_beam.testing.util import assert_that, equal_to

from s1_ingestion.promote_blacklist import promote
from s2_transform.transforms import (
    DLQ,
    BlacklistSideInput,
    Dedupe,
    ProcessTransaction,
    load_blacklist,
)
from tools.generate_data import expected_counts, generate
from tools.generate_reference_data import blacklist_cases, to_csv

NOW = datetime(2026, 10, 1, 12, 0, tzinfo=UTC)
KEY = b"test-key"
SNAPSHOT = {"snapshot_ts": "2026-10-01T09:00:00Z", "entries": {"ACCT_2002": "AML_Violation"}}


def fixed_clock():
    return NOW


def tx(**change):
    base = {
        "transaction_id": "tx1",
        "account_id": "ACCT_1001",
        "transaction_type": "transfer",
        "channel": "Mobile App",
        "amount": 550.75,
        "timestamp": "2026-10-01T10:00:00Z",
        "details": {"recipient_bank": "BCA", "risk_score": 0.15},
    }
    return json.dumps({**base, **change}).encode()


def run_process(p, lines, snapshot=SNAPSHOT):
    side = p | "side" >> beam.Create([snapshot])
    return (
        p
        | "input" >> beam.Create([(line, f"m{i}") for i, line in enumerate(lines)])
        | "process"
        >> beam.ParDo(
            ProcessTransaction(token_key=KEY, clock=fixed_clock), blacklist=beam.pvalue.AsSingleton(side)
        ).with_outputs(DLQ, main="valid")
    )


def test_valid_row_is_built_from_the_rules():
    with BeamTestPipeline() as p:
        out = run_process(p, [tx()])
        row = out.valid | beam.Map(
            lambda r: (r["channel"], r["transaction_type"], str(r["amount"]), r["is_blacklisted"], r["dq_flags"])
        )
        assert_that(row, equal_to([("mobile_app", "transfer", "550.75", False, [])]), label="valid")
        assert_that(out[DLQ], equal_to([]), label="dlq")


def test_bad_rows_go_to_dlq_with_codes():
    with BeamTestPipeline() as p:
        out = run_process(p, [b'{"broken', tx(amount=-5), tx(account_id="  ")])
        codes = out[DLQ] | beam.Map(lambda r: (r["stage"], tuple(r["error_codes"])))
        expected = [
            ("parse", ("INVALID_JSON",)),
            ("validate", ("AMOUNT_NOT_POSITIVE",)),
            ("validate", ("MISSING_ACCOUNT_ID",)),
        ]
        assert_that(codes, equal_to(expected), label="dlq")
        assert_that(out.valid, equal_to([]), label="valid")


def test_blacklist_flag_on_valid_and_dlq_rows():
    with BeamTestPipeline() as p:
        out = run_process(
            p, [tx(account_id=" acct_2002 "), tx(transaction_id="tx2", account_id="ACCT_2002", amount=-1)]
        )
        valid = out.valid | "v" >> beam.Map(lambda r: (r["account_id"], r["is_blacklisted"], r["blacklist_reason"]))
        dlq = out[DLQ] | "d" >> beam.Map(lambda r: (r["account_id"], r["is_blacklisted"]))
        assert_that(valid, equal_to([("ACCT_2002", True, "AML_Violation")]), label="valid")
        assert_that(dlq, equal_to([("ACCT_2002", True)]), label="dlq")


def test_soft_flags_keep_the_row():
    with BeamTestPipeline() as p:
        out = run_process(p, [tx(channel="carrier_pigeon", details={"risk_score": "abc"})])
        flags = out.valid | beam.Map(lambda r: (r["channel"], sorted(r["dq_flags"])))
        assert_that(flags, equal_to([("unknown", ["CHANNEL_UNKNOWN", "RISK_SCORE_INVALID"])]))


def run_dedupe(p, rows):
    keyed = p | beam.Create(rows) | beam.Map(lambda r: (r["transaction_id"], r))
    return keyed | beam.ParDo(Dedupe()).with_outputs(DLQ, main="kept")


def row(tx_id, payload_hash):
    return {
        "transaction_id": tx_id,
        "payload_hash": payload_hash,
        "_raw": b"{}",
        "message_id": "m",
        "account_id": "ACCT_1001",
        "is_blacklisted": False,
        "blacklist_snapshot_ts": "t",
        "ingest_ts": NOW,
    }


def test_dedupe_drops_exact_and_quarantines_conflict():
    with BeamTestPipeline() as p:
        out = run_dedupe(p, [row("tx1", "a"), row("tx1", "a"), row("tx2", "b"), row("tx2", "c"), row("tx3", "d")])
        assert_that(
            out.kept | "k" >> beam.Map(lambda r: r["transaction_id"]), equal_to(["tx1", "tx2", "tx3"]), label="kept"
        )
        conflicts = out[DLQ] | "c" >> beam.Map(lambda r: (r["error_codes"], r["stage"], r["ingest_ts"]))
        assert_that(conflicts, equal_to([(["DUPLICATE_CONFLICT"], "dedupe", NOW)]), label="dlq")


def test_generated_data_reconciles_with_manifest():
    """All 246 generated lines: fact + DLQ + dropped duplicates = input, per the generator manifest."""
    lines = [line.encode() for _, line in generate(seed=42, now=NOW)]
    expected = expected_counts()["outcomes"]
    with BeamTestPipeline() as p:
        out = run_process(p, lines)
        deduped = (
            out.valid
            | beam.Map(lambda r: (r["transaction_id"], r))
            | beam.ParDo(Dedupe()).with_outputs(DLQ, main="kept")
        )
        dlq = (out[DLQ], deduped[DLQ]) | beam.Flatten()
        count = beam.combiners.Count.Globally()
        assert_that(deduped.kept | "cf" >> count, equal_to([expected["fact"] + expected["fact_soft"]]), label="fact")
        assert_that(dlq | "cd" >> count, equal_to([expected["dlq"]]), label="dlq")


@pytest.fixture
def blacklist_base(tmp_path):
    header, rows = blacklist_cases(date(2026, 10, 1))["normal_v2"]
    incoming = tmp_path / "incoming" / "v2.csv"
    incoming.parent.mkdir(parents=True)
    incoming.write_text(to_csv(header, rows))
    promote(str(tmp_path), str(incoming), "2026-10-01T09:00:00Z")
    return str(tmp_path)


def test_load_blacklist_reads_current(blacklist_base):
    snapshot = load_blacklist(blacklist_base)
    assert snapshot["snapshot_ts"] == "2026-10-01T09:00:00Z"
    assert snapshot["entries"]["ACCT_3003"] == "Fraud_Ring"


def test_load_blacklist_returns_none_on_error(tmp_path):
    assert load_blacklist(str(tmp_path)) is None


def test_static_side_input_feeds_the_flag(blacklist_base):
    with BeamTestPipeline() as p:
        side = p | BlacklistSideInput(blacklist_base, refresh_sec=0)
        out = (
            p
            | beam.Create([(tx(account_id="acct_3003"), "m1")])
            | beam.ParDo(
                ProcessTransaction(token_key=KEY, clock=fixed_clock), blacklist=beam.pvalue.AsSingleton(side)
            ).with_outputs(DLQ, main="valid")
        )
        assert_that(out.valid | beam.Map(lambda r: r["blacklist_reason"]), equal_to(["Fraud_Ring"]))


def test_static_side_input_fails_closed(tmp_path):
    with pytest.raises(Exception, match="no valid blacklist"):
        with BeamTestPipeline() as p:
            _ = p | BlacklistSideInput(str(tmp_path), refresh_sec=0)
