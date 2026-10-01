"""Integration tests on real BigQuery, in a throwaway dataset. Run with RUN_BQ_TESTS=1 BQ_PROJECT=<project>."""

import json
import os
import random
import uuid
from collections import defaultdict
from datetime import UTC, date, datetime, time, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from s1_ingestion.promote_blacklist import promote
from s2_transform.logic import account_token
from s2_transform.pipeline import run as run_pipeline
from s3_model import bq
from tools.generate_data import generate
from tools.generate_reference_data import blacklist_cases, customer_cases, customer_timeline, to_csv, write

PROJECT = os.environ.get("BQ_PROJECT")
WIB = timezone(timedelta(hours=7))
pytestmark = [
    pytest.mark.bigquery,
    pytest.mark.skipif(os.environ.get("RUN_BQ_TESTS") != "1" or not PROJECT, reason="set RUN_BQ_TESTS=1 BQ_PROJECT"),
]


@pytest.fixture(scope="module")
def env(tmp_path_factory):
    from google.cloud import bigquery

    client = bigquery.Client(project=PROJECT)
    prefix = f"txn_demo_test_{uuid.uuid4().hex[:6]}"
    bq.run_sql(client, bq.render("s3_model/ddl.sql", PROJECT, prefix))
    bq.run_sql(client, bq.render("s3_model/views.sql", PROJECT, prefix))
    now = datetime.now(UTC)
    folder = tmp_path_factory.mktemp("ref")
    write(folder, seed=42, now=now)
    yield {"client": client, "prefix": prefix, "now": now, "folder": folder}
    for name in bq.datasets(prefix).values():
        client.delete_dataset(f"{PROJECT}.{name}", delete_contents=True, not_found_ok=True)


def query(env, sql):
    return [dict(r) for r in bq.run_sql(env["client"], sql)]


def curated(env, name):
    return bq.table(PROJECT, env["prefix"], name)


def log_rows(env):
    return query(env, f"SELECT dt, status, note FROM `{curated(env, 'customer_load_log')}` ORDER BY loaded_at")


def test_1_timeline_builds_scd2(env):
    bq.load_customer_folder(env["client"], PROJECT, env["prefix"], env["folder"] / "customer", b"bq-test-key")
    assert bq.run_customer_load(env["client"], PROJECT, env["prefix"]) == []
    assert [r["status"] for r in log_rows(env)] == ["LOADED", "LOADED"]

    dim = query(env, f"SELECT * FROM `{curated(env, 'dim_account')}` ORDER BY account_id, valid_from")
    by_id = defaultdict(list)
    for row in dim:
        by_id[row["account_id"]].append(row)
    d2 = sorted(customer_timeline(random.Random(42), env["now"].astimezone(WIB).date()))[1]
    change_at = datetime.combine(d2, time(), WIB)
    assert len(dim) == 22
    assert len(by_id["ACCT_1001"]) == 1 and by_id["ACCT_1001"][0]["customer_tier"] == "Gold"
    silver, gold = by_id["ACCT_2002"]
    assert (silver["customer_tier"], gold["customer_tier"]) == ("Silver", "Gold")
    assert silver["valid_to"] == gold["valid_from"] == change_at
    new = by_id["ACCT_4004"][0]
    assert new["valid_from"] == datetime.combine(new["creation_date"], time(), WIB)
    bq.run_sql(env["client"], bq.render("s3_model/checks.sql", PROJECT, env["prefix"]))


def test_2_bad_files_fail_and_late_file_is_stale(env):
    last = max(r["dt"] for r in log_rows(env) if r["status"] == "LOADED")
    cases = customer_cases(customer_timeline(random.Random(42), env["now"].astimezone(WIB).date()))
    source = curated(env, "customer_snapshot_source")
    header = ["account_id", "creation_date", "branch_location", "customer_tier", "credit_score"]
    plan = {"late_file": last - timedelta(days=1), "cut_half": last + timedelta(days=1)}
    plan |= {"duplicate_account_id": last + timedelta(days=2), "bad_tier": last + timedelta(days=3)}
    for case, dt in plan.items():
        rows = [dict(zip(header, r, strict=True)) | {"dt": dt.isoformat()} for r in cases[case][1]]
        bq.load_json_rows(env["client"], source, rows)

    errors = bq.run_customer_load(env["client"], PROJECT, env["prefix"])
    new_rows = log_rows(env)[2:]
    assert [(r["status"], r["note"]) for r in new_rows] == [
        ("STALE", "older than the last loaded snapshot"),
        ("FAILED", "ROW_COUNT_CHANGE"),
        ("FAILED", "DUPLICATE_ACCOUNT_ID"),
        ("FAILED", "BAD_TIER"),
    ]
    assert len(errors) == 3 and all("failed" in e for e in errors)


def test_3_empty_date_fails_only_on_override_and_override_skips_row_count(env):
    empty_dt = date(2099, 1, 1)
    errors = bq.run_customer_load(env["client"], PROJECT, env["prefix"], override_dt=empty_dt.isoformat())
    assert log_rows(env)[-1]["note"] == "EMPTY" and errors
    cut_dt = max(r["dt"] for r in log_rows(env) if r["note"] == "ROW_COUNT_CHANGE")
    assert bq.run_customer_load(env["client"], PROJECT, env["prefix"], override_dt=cut_dt.isoformat()) == []
    assert (log_rows(env)[-1]["status"], log_rows(env)[-1]["note"]) == ("LOADED", "override")
    bq.run_sql(env["client"], bq.render("s3_model/checks.sql", PROJECT, env["prefix"]))


def expected_risk(fact_rows, dim_rows, now):
    """Python version of the risk query, used as the oracle."""
    totals = defaultdict(lambda: [Decimal(0), 0, 0])
    for f in fact_rows:
        ts = datetime.fromisoformat(f["event_ts"])
        if f["transaction_type"] != "transfer" or ts < now - timedelta(days=7):
            continue
        match = [d for d in dim_rows if d["account_id"] == f["account_id"] and d["valid_from"] <= ts < d["valid_to"]]
        if match and match[0]["customer_tier"] == "Gold":
            t = totals[match[0]["branch_location"]]
            t[0] += Decimal(f["amount"])
            t[1] += 1
            t[2] += f["is_blacklisted"]
    return {k: tuple(v) for k, v in totals.items()}


def test_4_risk_query_matches_python(env, tmp_path):
    lines = generate(seed=42, now=env["now"])
    (tmp_path / "tx.ndjson").write_text("".join(line + "\n" for _, line in lines))
    (tmp_path / "key").write_bytes(b"bq-test-key")
    header, rows = blacklist_cases(date.today())["normal"]
    incoming = tmp_path / "bl" / "incoming" / "normal.csv"
    incoming.parent.mkdir(parents=True)
    incoming.write_text(to_csv(header, rows))
    snapshot_ts = (env["now"] - timedelta(days=8)).strftime("%Y-%m-%dT%H:%M:%SZ")
    result = promote(str(tmp_path / "bl"), str(incoming), snapshot_ts)
    run_pipeline(
        [
            f"--input_file={tmp_path / 'tx.ndjson'}",
            f"--blacklist_base={tmp_path / 'bl'}",
            "--blacklist_refresh_sec=0",
            f"--token_key_ref={tmp_path / 'key'}",
            f"--output={tmp_path / 'out'}",
        ]
    )
    bq.load_fact_file(env["client"], PROJECT, env["prefix"], tmp_path / "out" / "fact.ndjson")
    bq.load_ndjson_file(env["client"], PROJECT, env["prefix"], "txn_dlq", tmp_path / "out" / "dlq.ndjson")
    bq.load_blacklist_snapshot(env["client"], PROJECT, env["prefix"], result["snapshot"])

    sql = bq.render("s4_consume/risk_gold_transfers.sql", PROJECT, env["prefix"])
    got = {
        r["branch_location"]: (r["total_transferred"], r["transfer_count"], r["blacklisted_transfer_count"])
        for r in query(env, sql)
    }
    fact_rows = [json.loads(line) for line in Path(tmp_path / "out" / "fact.ndjson").read_text().splitlines()]
    dim_rows = query(env, f"SELECT * FROM `{curated(env, 'dim_account')}`")
    assert got == expected_risk(fact_rows, dim_rows, datetime.now(UTC))
    assert got["Surabaya"][2] > 0, "ACCT_2002 turned Gold, so blacklisted Gold transfers must exist"
    bq.run_sql(env["client"], bq.render("s3_model/checks.sql", PROJECT, env["prefix"]))
    assert bq.run_sql(env["client"], sql, dry_run=True).total_bytes_processed > 0


def test_5_refresh_miss_is_detected(env):
    now = datetime.now(UTC)
    snap_ts = (now - timedelta(minutes=30)).isoformat()
    bq.load_json_rows(
        env["client"],
        curated(env, "blacklist_snapshots"),
        [
            {
                "account_id": "ACCT_3003",
                "blacklist_reason": "Fraud_Ring",
                "last_updated_date": "x",
                "snapshot_ts": snap_ts,
            },
        ],
    )
    row = {
        "transaction_id": "tx_miss",
        "account_id": "ACCT_3003",
        "account_token": account_token("ACCT_3003", b"bq-test-key"),
        "event_ts": (now - timedelta(minutes=10)).isoformat(),
        "ingest_ts": now.isoformat(),
        "payload_hash": "h",
        "transaction_type": "transfer",
        "channel": "mobile_app",
        "amount": "10",
        "currency": "IDR",
        "is_blacklisted": False,
        "dq_flags": [],
    }
    bq.load_json_rows(env["client"], curated(env, "fact_transactions"), [row])
    misses = query(
        env,
        f"SELECT transaction_id FROM `{PROJECT}.{bq.datasets(env['prefix'])['reporting']}.dq_blacklist_refresh_misses`",
    )
    assert misses == [{"transaction_id": "tx_miss"}]


def test_6_bi_view_hides_restricted_columns_and_matches_risk(env):
    reporting = f"{PROJECT}.{bq.datasets(env['prefix'])['reporting']}"
    columns = {f.name for f in env["client"].get_table(f"{reporting}.bi_transactions").schema}
    assert columns.isdisjoint({"account_id", "blacklist_reason", "credit_score", "details"})
    sql = (
        "SELECT branch_location, customer_tier, COUNT(*) n, COUNT(DISTINCT {key}) accounts FROM `{view}` "
        "WHERE event_ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY) GROUP BY 1, 2 ORDER BY 1, 2"
    )
    risk = query(env, sql.format(key="account_id", view=f"{reporting}.v_transactions_enriched"))
    bi = query(env, sql.format(key="account_token", view=f"{reporting}.bi_transactions"))
    # the loader and the pipeline must make the same token, or BI rows lose their branch and tier
    assert bi == risk and any(r["branch_location"] for r in bi)
