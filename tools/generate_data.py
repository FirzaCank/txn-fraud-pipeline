"""Generate test transactions with a known count per case."""

import argparse
import json
import random
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path

ACCOUNTS = ["ACCT_1001", "ACCT_2002", "ACCT_3003"]
TYPES = ["transfer", "card_payment", "deposit", "withdrawal"]
CHANNEL_BY_TYPE = {"transfer": "mobile_app", "card_payment": "in_person", "deposit": "atm", "withdrawal": "atm"}
BANKS = ["Bank Mandiri", "BCA", "BNI", "BRI"]
TS_FORMAT = "%Y-%m-%dT%H:%M:%SZ"

# case -> (count, expected outcome): fact, fact_soft (kept with dq flag), dlq, dropped
CASES = {
    "valid": (200, "fact"),
    "channel_variant": (3, "fact"),
    "account_id_format": (3, "fact"),
    "orphan_account": (2, "fact"),
    "unknown_details_key": (2, "fact"),
    "unknown_transaction_type": (2, "fact_soft"),
    "missing_channel": (2, "fact_soft"),
    "unknown_channel": (2, "fact_soft"),
    "bad_risk_score": (2, "fact_soft"),
    "missing_transaction_id": (2, "dlq"),
    "null_account_id": (2, "dlq"),
    "blank_account_id": (2, "dlq"),
    "negative_amount": (3, "dlq"),
    "zero_amount": (2, "dlq"),
    "non_numeric_amount": (2, "dlq"),
    "missing_timestamp": (2, "dlq"),
    "bad_timestamp": (2, "dlq"),
    "future_timestamp": (2, "dlq"),
    "missing_transaction_type": (2, "dlq"),
    "bad_json": (2, "dlq"),
    "conflicting_duplicate": (2, "dlq"),
    "exact_duplicate": (3, "dropped"),
}
DUPLICATE_CASES = {"exact_duplicate", "conflicting_duplicate"}


def without(tx, key):
    return {k: v for k, v in tx.items() if k != key}


def make_details(rng, tx_type):
    if tx_type == "transfer":
        return {"recipient_bank": rng.choice(BANKS), "risk_score": round(rng.random(), 2)}
    if tx_type == "card_payment":
        return {"merchant_id": f"merc_{rng.randint(1, 999)}"}
    return {"machine_id": f"atm_{rng.randint(1, 99)}"}


def make_tx(rng, n, now, id_prefix="tx"):
    tx_type = rng.choice(TYPES)
    ts = now - timedelta(seconds=rng.randint(60, 6 * 24 * 3600))
    return {
        "transaction_id": f"{id_prefix}{n:06d}",
        "account_id": rng.choice(ACCOUNTS),
        "transaction_type": tx_type,
        "channel": CHANNEL_BY_TYPE[tx_type],
        "amount": round(rng.uniform(10, 5_000_000), 2),
        "timestamp": ts.strftime(TS_FORMAT),
        "details": make_details(rng, tx_type),
    }


def bad_risk_score(tx, i):
    details = {"recipient_bank": "BCA", "risk_score": ["abc", 1.7][i % 2]}
    return {**tx, "transaction_type": "transfer", "channel": "mobile_app", "details": details}


# each mutation takes (tx, now, i) and returns a dict, or a raw string for broken JSON
MUTATIONS = {
    "channel_variant": lambda tx, now, i: {**tx, "channel": ["Mobile App", "mobile", " MOBILE_APP "][i % 3]},
    "account_id_format": lambda tx, now, i: {**tx, "account_id": ["acct_1001", " ACCT_2002 ", "Acct_3003"][i % 3]},
    "orphan_account": lambda tx, now, i: {**tx, "account_id": "ACCT_9999"},
    "unknown_details_key": lambda tx, now, i: {**tx, "details": {**tx["details"], "device_os": "android"}},
    "unknown_transaction_type": lambda tx, now, i: {**tx, "transaction_type": "crypto_swap"},
    "missing_channel": lambda tx, now, i: without(tx, "channel"),
    "unknown_channel": lambda tx, now, i: {**tx, "channel": "carrier_pigeon"},
    "bad_risk_score": lambda tx, now, i: bad_risk_score(tx, i),
    "missing_transaction_id": lambda tx, now, i: without(tx, "transaction_id"),
    "null_account_id": lambda tx, now, i: {**tx, "account_id": None},
    "blank_account_id": lambda tx, now, i: {**tx, "account_id": "   "},
    "negative_amount": lambda tx, now, i: {**tx, "amount": -tx["amount"]},
    "zero_amount": lambda tx, now, i: {**tx, "amount": 0},
    "non_numeric_amount": lambda tx, now, i: {**tx, "amount": "abc"},
    "missing_timestamp": lambda tx, now, i: without(tx, "timestamp"),
    "bad_timestamp": lambda tx, now, i: {**tx, "timestamp": "15/03/2024 14:30"},
    "future_timestamp": lambda tx, now, i: {**tx, "timestamp": (now + timedelta(days=1)).strftime(TS_FORMAT)},
    "missing_transaction_type": lambda tx, now, i: without(tx, "transaction_type"),
    "bad_json": lambda tx, now, i: json.dumps(tx)[:-10],
}


def make_duplicates(originals):
    """Exact: same content, reversed key order, whole amount without decimals. Conflict: same id, new amount."""
    n_exact = CASES["exact_duplicate"][0]
    n_conflict = CASES["conflicting_duplicate"][0]
    rows = []
    for orig in originals[:n_exact]:
        orig["amount"] = float(round(orig["amount"]))
        dup = dict(reversed(list(orig.items())))
        dup["amount"] = int(orig["amount"])
        rows.append(("exact_duplicate", dup))
    for orig in originals[n_exact : n_exact + n_conflict]:
        rows.append(("conflicting_duplicate", {**orig, "amount": round(orig["amount"] + 1, 2)}))
    return rows


def generate(seed=42, now=None, id_prefix="tx"):
    """Return a list of (case, line). Duplicates come last, after their originals."""
    now = now or datetime.now(UTC)
    rng = random.Random(seed)
    rows = []
    n = 0
    for case, (count, _) in CASES.items():
        if case in DUPLICATE_CASES:
            continue
        for i in range(count):
            n += 1
            tx = make_tx(rng, n, now, id_prefix)
            rows.append((case, tx if case == "valid" else MUTATIONS[case](tx, now, i)))
    rng.shuffle(rows)
    rows += make_duplicates([tx for case, tx in rows if case == "valid"])
    return [(case, row if isinstance(row, str) else json.dumps(row)) for case, row in rows]


def expected_counts():
    outcomes = Counter()
    for count, outcome in CASES.values():
        outcomes[outcome] += count
    return {
        "input_lines": sum(outcomes.values()),
        "outcomes": dict(outcomes),
        "cases": {case: count for case, (count, _) in CASES.items()},
    }


def write(out_dir, seed, now, id_prefix="tx"):
    out_dir.mkdir(parents=True, exist_ok=True)
    lines = generate(seed, now, id_prefix)
    (out_dir / "transactions.ndjson").write_text("".join(line + "\n" for _, line in lines))
    manifest = {"seed": seed, "now": now.strftime(TS_FORMAT), **expected_counts()}
    (out_dir / "expected.json").write_text(json.dumps(manifest, indent=2) + "\n")
    return len(lines)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", default="data/generated", type=Path)
    parser.add_argument("--seed", default=42, type=int)
    parser.add_argument("--id-prefix", default="tx", help="use a new prefix per demo batch, so ids never collide")
    args = parser.parse_args()
    count = write(args.out, args.seed, datetime.now(UTC), args.id_prefix)
    print(f"wrote {count} lines to {args.out}")
