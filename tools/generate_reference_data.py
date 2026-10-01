"""Generate customer and blacklist CSV files, including bad files for the load guards."""

import argparse
import csv
import io
import json
import random
from datetime import UTC, date, datetime, timedelta, timezone
from pathlib import Path

WIB = timezone(timedelta(hours=7))
CUSTOMER_HEADER = ["account_id", "creation_date", "branch_location", "customer_tier", "credit_score"]
BLACKLIST_HEADER = ["account_id", "blacklist_reason", "last_updated_date"]
PDF_ACCOUNTS = [
    ["ACCT_1001", "2021-05-20", "Jakarta", "Gold", "750"],
    ["ACCT_2002", "2023-11-10", "Surabaya", "Silver", "680"],
    ["ACCT_3003", "2020-01-01", "Bandung", "Bronze", "590"],
]
PDF_BLACKLIST = [
    ["ACCT_2002", "AML_Violation", "2024-03-14"],
    ["ACCT_5005", "Identity_Theft", "2024-03-10"],
]
BRANCHES = ["Jakarta", "Surabaya", "Bandung", "Medan", "Makassar"]
TIERS = ["Gold", "Silver", "Bronze"]

# case -> expected result of the load guard (D11) or the blacklist validator (D5)
CUSTOMER_CASES = {
    "empty": "FAILED",
    "cut_half": "FAILED",
    "duplicate_account_id": "FAILED",
    "bad_tier": "FAILED",
    "late_file": "STALE",
}
BLACKLIST_CASES = {
    "normal": "PROMOTED",
    "normal_v2": "PROMOTED",
    "empty": "REJECTED",
    "duplicate_id": "REJECTED",
    "big_drop": "REJECTED",
    "bad_schema": "REJECTED",
}


def baseline_accounts(rng, extra=17):
    rows = [list(row) for row in PDF_ACCOUNTS]
    for n in range(extra):
        created = date(2019, 1, 1) + timedelta(days=rng.randint(0, 2000))
        rows.append(
            [
                f"ACCT_{1100 + n}",
                created.isoformat(),
                rng.choice(BRANCHES),
                rng.choice(TIERS),
                str(rng.randint(450, 850)),
            ]
        )
    return rows


def customer_timeline(rng, today):
    """Two daily snapshots. The second has one real tier change, one format-only change, and one new account."""
    d1, d2 = today - timedelta(days=7), today - timedelta(days=3)
    v1 = baseline_accounts(rng)
    v2 = [list(row) for row in v1]
    for row in v2:
        if row[0] == "ACCT_2002":
            row[3] = "Gold"
        if row[0] == "ACCT_1001":
            row[2], row[3] = " Jakarta", "gold "
    v2.append(["ACCT_4004", (d2 - timedelta(days=1)).isoformat(), "Medan", "Silver", "700"])
    return {d1: v1, d2: v2}


def customer_cases(timeline):
    (d1, v1), (d2, v2) = sorted(timeline.items())
    newer = d2 + timedelta(days=1)
    bad_tier = [list(row) for row in v2]
    bad_tier[-1][3] = "Platinum"
    return {
        "empty": (newer, []),
        "cut_half": (newer, v2[: len(v2) // 2]),
        "duplicate_account_id": (newer, v2 + [list(v2[0])]),
        "bad_tier": (newer, bad_tier),
        "late_file": (d2 - timedelta(days=1), v1),
    }


def blacklist_cases(today):
    added = today.isoformat()
    return {
        "normal": (BLACKLIST_HEADER, PDF_BLACKLIST),
        "normal_v2": (BLACKLIST_HEADER, PDF_BLACKLIST + [["acct_3003", "Fraud_Ring", added]]),
        "empty": (BLACKLIST_HEADER, []),
        "duplicate_id": (BLACKLIST_HEADER, PDF_BLACKLIST + [[" acct_2002 ", "AML_Violation", added]]),
        "big_drop": (BLACKLIST_HEADER, PDF_BLACKLIST[:1]),
        "bad_schema": (["account_id", "reason"], [row[:2] for row in PDF_BLACKLIST]),
    }


def to_csv(header, rows):
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(header)
    writer.writerows(rows)
    return buf.getvalue()


def write(out_dir, seed, now):
    rng = random.Random(seed)
    today = now.astimezone(WIB).date()
    timeline = customer_timeline(rng, today)

    def write_file(path, text):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)

    for dt, rows in timeline.items():
        write_file(out_dir / "customer" / f"dt={dt}" / "accounts.csv", to_csv(CUSTOMER_HEADER, rows))
    for case, (dt, rows) in customer_cases(timeline).items():
        write_file(out_dir / "customer_cases" / case / f"dt={dt}" / "accounts.csv", to_csv(CUSTOMER_HEADER, rows))
    for case, (header, rows) in blacklist_cases(today).items():
        write_file(out_dir / "blacklist" / f"{case}.csv", to_csv(header, rows))

    manifest = {
        "seed": seed,
        "today_wib": today.isoformat(),
        "customer_timeline": [dt.isoformat() for dt in sorted(timeline)],
        "customer_cases": CUSTOMER_CASES,
        "blacklist_cases": BLACKLIST_CASES,
    }
    write_file(out_dir / "reference_expected.json", json.dumps(manifest, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", default="data/generated", type=Path)
    parser.add_argument("--seed", default=42, type=int)
    args = parser.parse_args()
    write(args.out, args.seed, datetime.now(UTC))
    print(f"wrote customer and blacklist files to {args.out}")
