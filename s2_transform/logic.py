"""Pure transaction logic (no Beam), so every rule is unit tested without a runner. Rules: DECISIONS D6 to D9, D17."""

import hashlib
import hmac
import json
import re
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from common.normalize import normalize_account_id

FUTURE_TOLERANCE = timedelta(minutes=5)
TRANSACTION_TYPES = {"transfer", "card_payment", "deposit", "withdrawal"}
CHANNELS = {"mobile_app", "in_person", "atm"}
CHANNEL_SYNONYMS = {"mobile": "mobile_app"}
TEXT_DETAILS = ("recipient_bank", "merchant_id", "machine_id")
KNOWN_DETAILS = {*TEXT_DETAILS, "risk_score"}


def parse_message(data):
    """Return (record, errors). Amounts are parsed as Decimal, never float."""
    try:
        record = json.loads(data, parse_float=Decimal)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None, ["INVALID_JSON"]
    if not isinstance(record, dict):
        return None, ["INVALID_JSON"]
    return record, []


def parse_timestamp(value):
    """ISO 8601 to an aware UTC datetime. No timezone in the value means UTC. Returns None if invalid."""
    if not isinstance(value, str):
        return None
    try:
        ts = datetime.fromisoformat(value)
    except ValueError:
        return None
    return ts.replace(tzinfo=UTC) if ts.tzinfo is None else ts.astimezone(UTC)


def is_number(value):
    return isinstance(value, int | Decimal) and not isinstance(value, bool)


def check_hard_rules(record, now):
    """Return (clean fields, error codes). Any error sends the record to the DLQ (D7)."""
    errors = []
    tx_id = record.get("transaction_id")
    if not isinstance(tx_id, str) or not tx_id.strip():
        errors.append("MISSING_TRANSACTION_ID")
    account_id = normalize_account_id(record.get("account_id"))
    if not account_id:
        errors.append("MISSING_ACCOUNT_ID")
    amount = record.get("amount")
    if amount is None:
        errors.append("AMOUNT_MISSING")
    elif not is_number(amount):
        errors.append("AMOUNT_NOT_NUMERIC")
    elif amount <= 0:
        errors.append("AMOUNT_NOT_POSITIVE")
    event_ts = None
    if record.get("timestamp") is None:
        errors.append("TIMESTAMP_MISSING")
    else:
        event_ts = parse_timestamp(record["timestamp"])
        if event_ts is None:
            errors.append("TIMESTAMP_INVALID")
        elif event_ts > now + FUTURE_TOLERANCE:
            errors.append("TIMESTAMP_IN_FUTURE")
    if normalize_label(record.get("transaction_type")) is None:
        errors.append("MISSING_TRANSACTION_TYPE")
    clean = {
        "transaction_id": tx_id,
        "account_id": account_id,
        "amount": Decimal(amount) if is_number(amount) else None,
        "event_ts": event_ts,
    }
    return clean, errors


def normalize_label(value):
    """Lowercase, trim, spaces and dashes to underscore. Blank or non-string becomes None."""
    if not isinstance(value, str) or not value.strip():
        return None
    return re.sub(r"[\s\-]+", "_", value.strip().lower())


def map_value(raw, known, synonyms, flag_prefix):
    """Return (canonical, soft flags). Unknown or missing values become 'unknown' (D9)."""
    label = normalize_label(raw)
    if label is None:
        return "unknown", [f"{flag_prefix}_MISSING"]
    label = synonyms.get(label, label)
    if label in known:
        return label, []
    return "unknown", [f"{flag_prefix}_UNKNOWN"]


def map_channel(raw):
    return map_value(raw, CHANNELS, CHANNEL_SYNONYMS, "CHANNEL")


def map_transaction_type(raw):
    return map_value(raw, TRANSACTION_TYPES, {}, "TYPE")


def flatten_details(details):
    """Return (typed columns, soft flags, unknown keys). A bad optional field becomes None, the tx is kept (D6)."""
    typed = {key: None for key in (*TEXT_DETAILS, "risk_score")}
    if details is None:
        return typed, [], []
    if not isinstance(details, dict):
        return typed, ["DETAILS_INVALID"], []
    flags = []
    for key in TEXT_DETAILS:
        value = details.get(key)
        if isinstance(value, str):
            typed[key] = value
        elif value is not None:
            flags.append(f"{key.upper()}_INVALID")
    score = details.get("risk_score")
    if is_number(score) and 0 <= score <= 1:
        typed["risk_score"] = float(score)
    elif score is not None:
        flags.append("RISK_SCORE_INVALID")
    return typed, flags, sorted(set(details) - KNOWN_DETAILS)


def canonical_numbers(value):
    """Numbers become one decimal text form, so 1200 and 1200.00 hash the same."""
    if isinstance(value, bool) or value is None or isinstance(value, str):
        return value
    if isinstance(value, int | float | Decimal):
        return format(Decimal(str(value)).normalize(), "f")
    if isinstance(value, dict):
        return {k: canonical_numbers(v) for k, v in value.items()}
    if isinstance(value, list):
        return [canonical_numbers(v) for v in value]
    return value


def payload_hash(record):
    """SHA-256 of canonical JSON: keys sorted, no spaces, normalized numbers (D8)."""
    text = json.dumps(canonical_numbers(record), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def account_token(account_id, key):
    """Keyed HMAC-SHA256 token for BI. Cannot be reversed without the key (D17)."""
    return hmac.new(key, account_id.encode("utf-8"), hashlib.sha256).hexdigest()


def lookup_blacklist(account_id, blacklist):
    """blacklist = {normalized account_id: reason}. Return (is_blacklisted, reason)."""
    reason = blacklist.get(account_id) if account_id else None
    return reason is not None, reason
