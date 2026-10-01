from collections import Counter
from datetime import UTC, datetime
from decimal import Decimal

import pytest

from s2_transform.logic import (
    account_token,
    check_hard_rules,
    flatten_details,
    lookup_blacklist,
    map_channel,
    map_transaction_type,
    parse_message,
    parse_timestamp,
    payload_hash,
)
from tools.generate_data import CASES, generate

NOW = datetime(2026, 10, 1, 12, 0, tzinfo=UTC)
VALID = {
    "transaction_id": "tx1",
    "account_id": "ACCT_1001",
    "transaction_type": "transfer",
    "channel": "mobile_app",
    "amount": Decimal("550.75"),
    "timestamp": "2026-10-01T10:00:00Z",
    "details": {"recipient_bank": "BCA", "risk_score": Decimal("0.15")},
}


def test_parse_keeps_amount_as_decimal():
    record, errors = parse_message(b'{"amount": 550.75}')
    assert errors == [] and record["amount"] == Decimal("550.75")


@pytest.mark.parametrize("data", [b'{"amount": 1', b"[1, 2]", b"\xff\xfe"])
def test_parse_rejects_broken_or_non_object(data):
    assert parse_message(data) == (None, ["INVALID_JSON"])


@pytest.mark.parametrize(
    "value, expected",
    [
        ("2026-10-01T10:00:00Z", datetime(2026, 10, 1, 10, 0, tzinfo=UTC)),
        ("2026-10-01T17:00:00+07:00", datetime(2026, 10, 1, 10, 0, tzinfo=UTC)),
        ("2026-10-01T10:00:00", datetime(2026, 10, 1, 10, 0, tzinfo=UTC)),
        ("15/03/2024 14:30", None),
        (12345, None),
    ],
)
def test_parse_timestamp(value, expected):
    assert parse_timestamp(value) == expected


def test_valid_record_has_no_hard_errors():
    clean, errors = check_hard_rules(VALID, NOW)
    assert errors == []
    assert clean["amount"] == Decimal("550.75") and clean["account_id"] == "ACCT_1001"


@pytest.mark.parametrize(
    "change, error",
    [
        ({"transaction_id": None}, "MISSING_TRANSACTION_ID"),
        ({"account_id": "   "}, "MISSING_ACCOUNT_ID"),
        ({"account_id": None}, "MISSING_ACCOUNT_ID"),
        ({"amount": None}, "AMOUNT_MISSING"),
        ({"amount": "abc"}, "AMOUNT_NOT_NUMERIC"),
        ({"amount": True}, "AMOUNT_NOT_NUMERIC"),
        ({"amount": Decimal("-10")}, "AMOUNT_NOT_POSITIVE"),
        ({"amount": 0}, "AMOUNT_NOT_POSITIVE"),
        ({"timestamp": None}, "TIMESTAMP_MISSING"),
        ({"timestamp": "yesterday"}, "TIMESTAMP_INVALID"),
        ({"timestamp": "2026-10-01T12:06:00Z"}, "TIMESTAMP_IN_FUTURE"),
        ({"transaction_type": " "}, "MISSING_TRANSACTION_TYPE"),
    ],
)
def test_each_hard_rule(change, error):
    assert check_hard_rules({**VALID, **change}, NOW)[1] == [error]


def test_future_tolerance_is_5_minutes():
    assert check_hard_rules({**VALID, "timestamp": "2026-10-01T12:04:59Z"}, NOW)[1] == []


def test_all_hard_errors_are_collected():
    errors = check_hard_rules({"amount": -1}, NOW)[1]
    assert errors == [
        "MISSING_TRANSACTION_ID",
        "MISSING_ACCOUNT_ID",
        "AMOUNT_NOT_POSITIVE",
        "TIMESTAMP_MISSING",
        "MISSING_TRANSACTION_TYPE",
    ]


@pytest.mark.parametrize(
    "raw, expected",
    [
        ("mobile_app", ("mobile_app", [])),
        ("Mobile App", ("mobile_app", [])),
        ("mobile", ("mobile_app", [])),
        (" MOBILE_APP ", ("mobile_app", [])),
        ("in-person", ("in_person", [])),
        ("carrier_pigeon", ("unknown", ["CHANNEL_UNKNOWN"])),
        (None, ("unknown", ["CHANNEL_MISSING"])),
    ],
)
def test_map_channel(raw, expected):
    assert map_channel(raw) == expected


def test_map_transaction_type():
    assert map_transaction_type("Card Payment") == ("card_payment", [])
    assert map_transaction_type("crypto_swap") == ("unknown", ["TYPE_UNKNOWN"])


def test_flatten_known_and_unknown_details():
    typed, flags, unknown = flatten_details({"machine_id": "atm_10", "device_os": "android"})
    assert typed["machine_id"] == "atm_10" and typed["risk_score"] is None
    assert flags == [] and unknown == ["device_os"]


@pytest.mark.parametrize("score", ["abc", Decimal("1.7"), Decimal("-0.1"), True])
def test_bad_risk_score_is_soft(score):
    typed, flags, _ = flatten_details({"recipient_bank": "BCA", "risk_score": score})
    assert typed["risk_score"] is None and typed["recipient_bank"] == "BCA"
    assert flags == ["RISK_SCORE_INVALID"]


def test_details_not_a_dict_is_soft():
    assert flatten_details("oops")[1] == ["DETAILS_INVALID"]


def test_hash_ignores_key_order_and_number_format():
    a = {"transaction_id": "tx1", "amount": Decimal("1200.00"), "details": {"x": 1, "y": 2}}
    b = {"details": {"y": 2, "x": 1}, "amount": 1200, "transaction_id": "tx1"}
    assert payload_hash(a) == payload_hash(b)


def test_hash_changes_when_content_changes():
    assert payload_hash({"amount": 1200}) != payload_hash({"amount": 1201})


def test_account_token_is_keyed_and_stable():
    assert account_token("ACCT_1001", b"k1") == account_token("ACCT_1001", b"k1")
    assert account_token("ACCT_1001", b"k1") != account_token("ACCT_1001", b"k2")
    assert "ACCT_1001" not in account_token("ACCT_1001", b"k1")


def test_lookup_blacklist():
    blacklist = {"ACCT_2002": "AML_Violation"}
    assert lookup_blacklist("ACCT_2002", blacklist) == (True, "AML_Violation")
    assert lookup_blacklist("ACCT_1001", blacklist) == (False, None)
    assert lookup_blacklist(None, blacklist) == (False, None)


def outcome(line):
    """Apply the hard rules to one raw line, like the pipeline will (dedupe excluded)."""
    record, errors = parse_message(line.encode())
    if errors:
        return "dlq"
    if check_hard_rules(record, NOW)[1]:
        return "dlq"
    soft = map_channel(record.get("channel"))[1]
    soft += map_transaction_type(record.get("transaction_type"))[1]
    soft += flatten_details(record.get("details"))[1]
    return "fact_soft" if soft else "fact"


def test_rules_match_generator_expectations():
    """Every generated case lands where the generator says, except duplicates (handled by dedupe)."""
    got = Counter()
    for case, line in generate(seed=42, now=NOW):
        if case not in ("exact_duplicate", "conflicting_duplicate"):
            got[(case, outcome(line))] += 1
    expected = {(case, out): n for case, (n, out) in CASES.items() if "duplicate" not in case}
    assert got == expected
