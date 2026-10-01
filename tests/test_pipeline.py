import json
from collections import Counter
from datetime import UTC, date, datetime
from decimal import Decimal

import pytest
from apache_beam.options.pipeline_options import PipelineOptions

from s1_ingestion.promote_blacklist import promote
from s2_transform.pipeline import TxnOptions, check_options, run, to_alert, to_bq_fact
from tools.generate_data import expected_counts, generate
from tools.generate_reference_data import blacklist_cases, to_csv


def options(*argv):
    return PipelineOptions(list(argv)).view_as(TxnOptions)


@pytest.mark.parametrize(
    "argv, problem",
    [
        ([], "exactly one of --input_file or --input_subscription"),
        (["--input_file=a", "--input_subscription=b"], "exactly one of"),
        (["--input_file=a"], "--blacklist_base is required"),
        (["--input_file=a", "--blacklist_base=b", "--token_key_ref=k", "--sink=bigquery"], "needs --bq_dataset"),
    ],
)
def test_check_options(argv, problem):
    assert any(problem in p for p in check_options(options(*argv)))


def test_good_options_have_no_problems():
    assert check_options(options("--input_file=a", "--blacklist_base=b", "--token_key_ref=k")) == []


def test_to_bq_fact_shape():
    ts = datetime(2026, 10, 1, 10, 0, tzinfo=UTC)
    row = {"amount": Decimal("550.75"), "event_ts": ts, "ingest_ts": ts, "_raw": b"x", "is_blacklisted": False}
    out = to_bq_fact(row)
    assert out == {
        "amount": "550.75",
        "event_ts": "2026-10-01T10:00:00+00:00",
        "ingest_ts": "2026-10-01T10:00:00+00:00",
        "is_blacklisted": False,
    }
    json.dumps(out)


def test_alert_from_dlq_has_error_codes():
    alert = to_alert(
        {"account_id": "ACCT_2002", "error_codes": ["AMOUNT_NOT_POSITIVE"], "blacklist_snapshot_ts": "t"}, "dlq"
    )
    assert (
        alert["source"] == "dlq" and alert["error_codes"] == ["AMOUNT_NOT_POSITIVE"] and alert["transaction_id"] is None
    )


def read_ndjson(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def test_bounded_run_reconciles_and_alerts(tmp_path):
    """Full pipeline on a file: output counts match the generator manifest, and every flagged row alerts."""
    lines = generate(seed=42, now=datetime.now(UTC))
    (tmp_path / "tx.ndjson").write_text("".join(line + "\n" for _, line in lines))
    (tmp_path / "key").write_bytes(b"local-test-key")
    header, rows = blacklist_cases(date.today())["normal"]
    incoming = tmp_path / "bl" / "incoming" / "normal.csv"
    incoming.parent.mkdir(parents=True)
    incoming.write_text(to_csv(header, rows))
    promote(str(tmp_path / "bl"), str(incoming), "2026-10-01T09:00:00Z")

    run(
        [
            f"--input_file={tmp_path / 'tx.ndjson'}",
            f"--blacklist_base={tmp_path / 'bl'}",
            "--blacklist_refresh_sec=0",
            f"--token_key_ref={tmp_path / 'key'}",
            f"--output={tmp_path / 'out'}",
        ]
    )

    fact, dlq, alerts = (read_ndjson(tmp_path / "out" / f"{n}.ndjson") for n in ("fact", "dlq", "alerts"))
    expected = expected_counts()["outcomes"]
    assert len(fact) == expected["fact"] + expected["fact_soft"]
    assert len(dlq) == expected["dlq"]
    assert len(fact) + len(dlq) + expected["dropped"] == len(lines)
    flagged = sum(r["is_blacklisted"] for r in fact) + sum(r["is_blacklisted"] for r in dlq)
    assert flagged > 0 and len(alerts) == flagged
    assert Counter(a["source"] for a in alerts) == {
        "fact": sum(r["is_blacklisted"] for r in fact),
        "dlq": sum(r["is_blacklisted"] for r in dlq),
    }
    assert all(r["account_id"] != "ACCT_1001" or not r["is_blacklisted"] for r in fact)
    assert all(len(r["account_token"]) == 64 and "ACCT" not in r["account_token"] for r in fact)
