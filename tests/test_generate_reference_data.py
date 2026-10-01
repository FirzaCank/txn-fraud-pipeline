import csv
import random
from datetime import UTC, date, datetime

import pytest

from tools.generate_reference_data import (
    BLACKLIST_CASES,
    CUSTOMER_CASES,
    TIERS,
    blacklist_cases,
    customer_cases,
    customer_timeline,
    write,
)

TODAY = date(2026, 10, 1)


def norm_id(value):
    return value.strip().upper()


def norm_row(row):
    return [norm_id(row[0]), row[1], row[2].strip(), row[3].strip().title(), row[4]]


@pytest.fixture(scope="module")
def timeline():
    return customer_timeline(random.Random(42), TODAY)


def snapshots(timeline):
    (d1, v1), (d2, v2) = sorted(timeline.items())
    return d1, v1, d2, v2


def test_timeline_has_two_snapshots_in_order(timeline):
    d1, v1, d2, v2 = snapshots(timeline)
    assert d1 < d2 <= TODAY
    assert len(v1) == 20 and len(v2) == 21


def test_only_real_change_is_acct_2002_tier(timeline):
    _, v1, _, v2 = snapshots(timeline)
    before = {norm_id(r[0]): norm_row(r) for r in v1}
    after = {norm_id(r[0]): norm_row(r) for r in v2}
    changed = {acct for acct in before if before[acct] != after[acct]}
    assert changed == {"ACCT_2002"}
    assert after["ACCT_2002"][3] == "Gold"


def test_format_only_change_differs_before_normalization(timeline):
    _, v1, _, v2 = snapshots(timeline)
    raw_before = next(r for r in v1 if r[0] == "ACCT_1001")
    raw_after = next(r for r in v2 if r[0] == "ACCT_1001")
    assert raw_before != raw_after
    assert norm_row(raw_before) == norm_row(raw_after)


def test_new_account_created_before_its_first_file(timeline):
    _, v1, d2, v2 = snapshots(timeline)
    new = next(r for r in v2 if r[0] == "ACCT_4004")
    assert "ACCT_4004" not in {r[0] for r in v1}
    assert date.fromisoformat(new[1]) < d2


def test_normal_change_passes_10_percent_rule(timeline):
    _, v1, _, v2 = snapshots(timeline)
    assert abs(len(v2) - len(v1)) / len(v1) <= 0.10


def test_customer_bad_cases_break_their_rule(timeline):
    _, _, d2, v2 = snapshots(timeline)
    cases = customer_cases(timeline)
    assert set(cases) == set(CUSTOMER_CASES)
    assert cases["empty"][1] == []
    assert abs(len(cases["cut_half"][1]) - len(v2)) / len(v2) > 0.10
    ids = [norm_id(r[0]) for r in cases["duplicate_account_id"][1]]
    assert len(ids) != len(set(ids))
    assert any(r[3] not in TIERS for r in cases["bad_tier"][1])
    assert cases["late_file"][0] < d2


def test_blacklist_cases_break_their_rule():
    cases = blacklist_cases(TODAY)
    assert set(cases) == set(BLACKLIST_CASES)
    header, rows = cases["normal"]
    assert header == ["account_id", "blacklist_reason", "last_updated_date"] and len(rows) == 2
    assert any(r[0] != norm_id(r[0]) for r in cases["normal_v2"][1])
    ids = [norm_id(r[0]) for r in cases["duplicate_id"][1]]
    assert len(ids) != len(set(ids))
    v2_rows, drop_rows = len(cases["normal_v2"][1]), len(cases["big_drop"][1])
    assert (v2_rows - drop_rows) / v2_rows > 0.20
    assert cases["bad_schema"][0] != header
    assert cases["empty"][1] == []


def test_write_creates_readable_files(tmp_path):
    write(tmp_path, seed=42, now=datetime(2026, 10, 1, 12, 0, tzinfo=UTC))
    customer_files = sorted((tmp_path / "customer").glob("dt=*/accounts.csv"))
    assert len(customer_files) == 2
    for path in customer_files + sorted((tmp_path / "blacklist").glob("*.csv")):
        with path.open() as f:
            assert next(csv.reader(f))
    assert len(list((tmp_path / "customer_cases").glob("*/dt=*/accounts.csv"))) == len(CUSTOMER_CASES)
    assert (tmp_path / "reference_expected.json").exists()
