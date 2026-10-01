"""Validate a new blacklist file and promote it by moving the CURRENT pointer. Works on local paths and gs://."""

import argparse
import csv
import io
import json
import posixpath
import sys
from datetime import UTC, datetime

from apache_beam.io.filesystems import FileSystems

from common.normalize import normalize_account_id

HEADER = ["account_id", "blacklist_reason", "last_updated_date"]
TS_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
MAX_DROP = 0.20


def read_text(path):
    with FileSystems.open(path) as f:
        return f.read().decode("utf-8")


def write_text(path, text):
    with FileSystems.create(path) as f:
        f.write(text.encode("utf-8"))


def move(src, dst):
    try:
        # local disk needs the folder first, GCS has no folders
        FileSystems.mkdirs(posixpath.dirname(dst))
    except OSError:
        pass
    FileSystems.rename([src], [dst])


def parse(text):
    rows = list(csv.reader(io.StringIO(text)))
    return (rows[0] if rows else []), rows[1:]


def validate(header, rows, snapshot_ts, current=None, override=False):
    """Return a list of error codes. Only BIG_DROP can be overridden."""
    if header != HEADER:
        return ["BAD_SCHEMA"]
    errors = []
    ids = [normalize_account_id(row[0]) for row in rows]
    if not rows:
        errors.append("EMPTY")
    if any(not account_id for account_id in ids):
        errors.append("BLANK_ID")
    if len(ids) != len(set(ids)):
        errors.append("DUPLICATE_ID")
    if current:
        if snapshot_ts <= current["snapshot_ts"]:
            errors.append("NOT_NEWER")
        dropped = (current["row_count"] - len(rows)) / current["row_count"]
        if rows and dropped > MAX_DROP and not override:
            errors.append("BIG_DROP")
    return errors


def read_current(base):
    path = posixpath.join(base, "CURRENT")
    return json.loads(read_text(path)) if FileSystems.exists(path) else None


def snapshot_csv(rows, snapshot_ts):
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(HEADER + ["snapshot_ts"])
    for account_id, reason, updated in rows:
        writer.writerow([normalize_account_id(account_id), reason.strip(), updated.strip(), snapshot_ts])
    return buf.getvalue()


def promote(base, incoming, snapshot_ts=None, override=False):
    """Return a result dict. The pointer is written last, so it never points to a missing snapshot."""
    if snapshot_ts is None:
        snapshot_ts = datetime.fromtimestamp(FileSystems.last_updated(incoming), UTC).strftime(TS_FORMAT)
    current = read_current(base)
    header, rows = parse(read_text(incoming))
    errors = validate(header, rows, snapshot_ts, current, override)
    name = posixpath.basename(incoming)
    result = {"file": name, "snapshot_ts": snapshot_ts, "override": override, "errors": errors}

    if errors:
        move(incoming, posixpath.join(base, "rejected", name))
        result["status"] = "REJECTED"
    else:
        snapshot = posixpath.join(base, "snapshots", f"snapshot_ts={snapshot_ts}", "blacklist.csv")
        write_text(snapshot, snapshot_csv(rows, snapshot_ts))
        write_text(
            posixpath.join(base, "CURRENT"),
            json.dumps({"snapshot_ts": snapshot_ts, "path": snapshot, "row_count": len(rows)}),
        )
        move(incoming, posixpath.join(base, "processed", name))
        result.update(status="PROMOTED", snapshot=snapshot)

    write_text(posixpath.join(base, "log", f"{snapshot_ts}_{result['status']}.json"), json.dumps(result))
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("incoming", help="path of the new file, e.g. gs://bucket/blacklist/incoming/x.csv")
    parser.add_argument("--base", required=True, help="blacklist root, e.g. gs://bucket/blacklist")
    parser.add_argument("--snapshot-ts", help="override the file time, format 2026-10-01T10:05:00Z")
    parser.add_argument("--override", action="store_true", help="accept a big drop (risk approved)")
    args = parser.parse_args()
    result = promote(args.base, args.incoming, args.snapshot_ts, args.override)
    print(json.dumps(result, indent=2))
    sys.exit(0 if result["status"] == "PROMOTED" else 1)
