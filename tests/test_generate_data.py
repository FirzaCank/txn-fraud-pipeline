import json
from collections import Counter
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from tools.generate_data import CASES, expected_counts, generate

NOW = datetime(2026, 10, 1, 12, 0, tzinfo=UTC)


@pytest.fixture(scope="module")
def lines():
    return generate(seed=42, now=NOW)


def parse(line):
    return json.loads(line, parse_float=Decimal)


def by_case(lines, case):
    return [line for c, line in lines if c == case]


def test_count_per_case_matches_config(lines):
    assert Counter(case for case, _ in lines) == {case: count for case, (count, _) in CASES.items()}


def test_outcomes_add_up_to_input(lines):
    expected = expected_counts()
    assert sum(expected["outcomes"].values()) == expected["input_lines"] == len(lines)


def test_only_bad_json_fails_to_parse(lines):
    for case, line in lines:
        if case == "bad_json":
            with pytest.raises(json.JSONDecodeError):
                parse(line)
        else:
            parse(line)


def test_valid_timestamps_inside_last_7_days(lines):
    for line in by_case(lines, "valid"):
        ts = datetime.strptime(parse(line)["timestamp"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)
        assert NOW - timedelta(days=7) < ts < NOW


def test_future_timestamps_are_after_now(lines):
    for line in by_case(lines, "future_timestamp"):
        ts = datetime.strptime(parse(line)["timestamp"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)
        assert ts > NOW + timedelta(minutes=5)


def test_exact_duplicate_same_content_different_text(lines):
    originals = {parse(line)["transaction_id"]: line for line in by_case(lines, "valid")}
    for dup_line in by_case(lines, "exact_duplicate"):
        dup = parse(dup_line)
        orig_line = originals[dup["transaction_id"]]
        assert dup == parse(orig_line)
        assert dup_line != orig_line


def test_conflicting_duplicate_same_id_different_amount(lines):
    originals = {parse(line)["transaction_id"]: parse(line) for line in by_case(lines, "valid")}
    for line in by_case(lines, "conflicting_duplicate"):
        dup = parse(line)
        assert dup["amount"] != originals[dup["transaction_id"]]["amount"]


def test_duplicates_come_after_their_original(lines):
    position = {}
    for i, (case, line) in enumerate(lines):
        if case == "bad_json":
            continue
        tx_id = parse(line).get("transaction_id")
        if case in ("exact_duplicate", "conflicting_duplicate"):
            assert position[tx_id] < i
        else:
            position.setdefault(tx_id, i)


def test_same_seed_same_output():
    assert generate(seed=7, now=NOW) == generate(seed=7, now=NOW)


def test_id_prefix_keeps_batches_apart():
    ids = {
        json.loads(line)["transaction_id"]
        for case, line in generate(seed=42, now=NOW, id_prefix="sa")
        if case != "bad_json" and "transaction_id" in json.loads(line)
    }
    assert ids and all(i.startswith("sa") for i in ids)
