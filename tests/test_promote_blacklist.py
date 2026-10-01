import csv
import json
from datetime import date

import pytest

from common.normalize import normalize_account_id
from s1_ingestion.promote_blacklist import promote, read_current
from tools.generate_reference_data import blacklist_cases, to_csv

CASES = blacklist_cases(date(2026, 10, 1))
T1, T2, T3 = "2026-10-01T09:00:00Z", "2026-10-01T10:00:00Z", "2026-10-01T11:00:00Z"


def drop_file(base, case):
    header, rows = CASES[case]
    path = base / "incoming" / f"{case}.csv"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(to_csv(header, rows))
    return str(path)


def run(base, case, ts, override=False):
    return promote(str(base), drop_file(base, case), ts, override)


def test_normalize_account_id():
    assert normalize_account_id(" acct_2002 ") == "ACCT_2002"
    assert normalize_account_id(None) is None


def test_first_file_is_promoted(tmp_path):
    result = run(tmp_path, "normal", T1)
    assert result["status"] == "PROMOTED"
    current = read_current(str(tmp_path))
    assert current == {"snapshot_ts": T1, "path": result["snapshot"], "row_count": 2}
    assert (tmp_path / "processed" / "normal.csv").exists()
    assert not (tmp_path / "incoming" / "normal.csv").exists()


def test_snapshot_is_normalized_and_stamped(tmp_path):
    run(tmp_path, "normal", T1)
    result = run(tmp_path, "normal_v2", T2)
    with open(result["snapshot"]) as f:
        rows = list(csv.DictReader(f))
    assert {r["account_id"] for r in rows} == {"ACCT_2002", "ACCT_5005", "ACCT_3003"}
    assert {r["snapshot_ts"] for r in rows} == {T2}


@pytest.mark.parametrize(
    "case, error",
    [
        ("empty", "EMPTY"),
        ("duplicate_id", "DUPLICATE_ID"),
        ("bad_schema", "BAD_SCHEMA"),
    ],
)
def test_bad_file_is_rejected_and_pointer_stays(tmp_path, case, error):
    run(tmp_path, "normal", T1)
    before = read_current(str(tmp_path))
    result = run(tmp_path, case, T2)
    assert result["status"] == "REJECTED" and error in result["errors"]
    assert read_current(str(tmp_path)) == before
    assert (tmp_path / "rejected" / f"{case}.csv").exists()


def test_big_drop_needs_override(tmp_path):
    run(tmp_path, "normal_v2", T1)
    assert run(tmp_path, "big_drop", T2)["errors"] == ["BIG_DROP"]
    result = run(tmp_path, "big_drop", T3, override=True)
    assert result["status"] == "PROMOTED" and result["override"] is True
    assert read_current(str(tmp_path))["row_count"] == 1


def test_older_file_rejected_even_with_override(tmp_path):
    run(tmp_path, "normal", T2)
    result = run(tmp_path, "normal_v2", T1, override=True)
    assert result["errors"] == ["NOT_NEWER"]
    assert read_current(str(tmp_path))["snapshot_ts"] == T2


def test_every_run_is_logged(tmp_path):
    run(tmp_path, "normal", T1)
    run(tmp_path, "empty", T2)
    logs = sorted(p.name for p in (tmp_path / "log").iterdir())
    assert logs == [f"{T1}_PROMOTED.json", f"{T2}_REJECTED.json"]
    assert json.loads((tmp_path / "log" / f"{T2}_REJECTED.json").read_text())["errors"] == ["EMPTY"]
