"""Beam transforms. They only wire the pure logic in logic.py and add state, side inputs, and metrics."""

import csv
import io
import json
import logging
import posixpath
from datetime import UTC, datetime

import apache_beam as beam
from apache_beam.coders import StrUtf8Coder
from apache_beam.io.filesystems import FileSystems
from apache_beam.metrics import Metrics
from apache_beam.transforms import window
from apache_beam.transforms.periodicsequence import PeriodicImpulse
from apache_beam.transforms.userstate import ReadModifyWriteStateSpec, TimerSpec, on_timer
from apache_beam.utils.timestamp import MAX_TIMESTAMP, Duration, Timestamp

from common.normalize import normalize_account_id
from s2_transform import logic

DLQ = "dlq"
DEFAULT_CURRENCY = "IDR"


def utc_now():
    return datetime.now(UTC)


def to_json(value):
    return json.dumps(value, default=float)


def dlq_row(data, message_id, stage, errors, account_id=None, blacklist=None, now=None):
    return {
        "raw_payload": data.decode("utf-8", errors="replace"),
        "error_codes": errors,
        "stage": stage,
        "ingest_ts": now,
        "message_id": message_id,
        "account_id": account_id,
        "is_blacklisted": bool(blacklist and account_id in blacklist["entries"]),
        "blacklist_snapshot_ts": blacklist["snapshot_ts"] if blacklist else None,
    }


def load_token_key(ref):
    """'secret:<version name>' reads Secret Manager, anything else is a file path (local or gs://)."""
    if ref.startswith("secret:"):
        from google.cloud import secretmanager

        return secretmanager.SecretManagerServiceClient().access_secret_version(name=ref[7:]).payload.data
    with FileSystems.open(ref) as f:
        return f.read().strip()


class ProcessTransaction(beam.DoFn):
    """Parse, flag, check rules, build the fact row. Order follows D7: the flag comes before the rules."""

    def __init__(self, token_key=None, token_key_ref=None, clock=utc_now):
        # production passes only the ref, so the key is never stored in the job graph
        self.token_key = token_key
        self.token_key_ref = token_key_ref
        self.clock = clock

    def setup(self):
        if self.token_key is None:
            self.token_key = load_token_key(self.token_key_ref)

    def process(self, element, blacklist):
        data, message_id = element
        now = self.clock()
        record, errors = logic.parse_message(data)
        if errors:
            Metrics.counter("dq", "INVALID_JSON").inc()
            yield beam.pvalue.TaggedOutput(DLQ, dlq_row(data, message_id, "parse", errors, now=now))
            return

        account_id = normalize_account_id(record.get("account_id"))
        is_blacklisted, reason = logic.lookup_blacklist(account_id, blacklist["entries"])
        clean, errors = logic.check_hard_rules(record, now)
        if errors:
            for code in errors:
                Metrics.counter("dq", code).inc()
            yield beam.pvalue.TaggedOutput(
                DLQ, dlq_row(data, message_id, "validate", errors, account_id, blacklist, now)
            )
            return

        tx_type, type_flags = logic.map_transaction_type(record["transaction_type"])
        channel, channel_flags = logic.map_channel(record.get("channel"))
        typed, detail_flags, unknown_keys = logic.flatten_details(record.get("details"))
        for key in unknown_keys:
            Metrics.counter("unknown_details_key", key).inc()
        yield {
            "transaction_id": clean["transaction_id"],
            "account_id": account_id,
            "account_token": logic.account_token(account_id, self.token_key),
            "event_ts": clean["event_ts"],
            "ingest_ts": now,
            "message_id": message_id,
            "payload_hash": logic.payload_hash(record),
            "transaction_type": tx_type,
            "transaction_type_raw": record["transaction_type"],
            "channel": channel,
            "channel_raw": record.get("channel"),
            "amount": clean["amount"],
            "currency": record.get("currency") or DEFAULT_CURRENCY,
            **typed,
            "details": to_json(record["details"]) if "details" in record else None,
            "is_blacklisted": is_blacklisted,
            "blacklist_reason": reason,
            "blacklist_snapshot_ts": blacklist["snapshot_ts"],
            "dq_flags": type_flags + channel_flags + detail_flags,
            "_raw": data,
        }


class Dedupe(beam.DoFn):
    """Keyed by transaction_id. Same hash = drop, different hash = DLQ conflict (D8)."""

    FIRST_HASH = ReadModifyWriteStateSpec("first_hash", StrUtf8Coder())
    EXPIRY = TimerSpec("expiry", beam.TimeDomain.WATERMARK)

    def __init__(self, window_sec=600):
        self.window_sec = window_sec

    def process(
        self,
        element,
        ts=beam.DoFn.TimestampParam,
        first_hash=beam.DoFn.StateParam(FIRST_HASH),
        expiry=beam.DoFn.TimerParam(EXPIRY),
    ):
        _, row = element
        seen = first_hash.read()
        if seen is None:
            first_hash.write(row["payload_hash"])
            expiry.set(ts + Duration(seconds=self.window_sec))
            yield row
        elif seen == row["payload_hash"]:
            Metrics.counter("dedupe", "duplicates_dropped").inc()
        else:
            Metrics.counter("dq", "DUPLICATE_CONFLICT").inc()
            snapshot = {"snapshot_ts": row["blacklist_snapshot_ts"], "entries": {}}
            conflict = dlq_row(
                row["_raw"], row["message_id"], "dedupe", ["DUPLICATE_CONFLICT"], None, snapshot, row["ingest_ts"]
            )
            conflict.update(account_id=row["account_id"], is_blacklisted=row["is_blacklisted"])
            yield beam.pvalue.TaggedOutput(DLQ, conflict)

    @on_timer(EXPIRY)
    def clear(self, first_hash=beam.DoFn.StateParam(FIRST_HASH)):
        first_hash.clear()


def load_blacklist(base):
    """Read the snapshot that CURRENT points to. Return {snapshot_ts, entries} or None on any error."""
    try:
        with FileSystems.open(posixpath.join(base, "CURRENT")) as f:
            current = json.loads(f.read())
        with FileSystems.open(current["path"]) as f:
            rows = csv.DictReader(io.StringIO(f.read().decode("utf-8")))
            entries = {normalize_account_id(r["account_id"]): r["blacklist_reason"] for r in rows}
        return {"snapshot_ts": current["snapshot_ts"], "entries": entries}
    except Exception:
        # a failed refresh must never stop the stream, the previous list stays in use
        logging.exception("blacklist refresh failed, keeping the previous list")
        return None


_LAST_GOOD = {}
LOOKBACK_WINDOWS = 5


class StampProcessingTime(beam.DoFn):
    """Move each record to processing time. Later is allowed in Beam, earlier is not.

    Every record then lands in a current window, which always has a snapshot. A backlog at startup would otherwise
    land in windows from before the first refresh and wait forever. It also matches D4: known at processing time.
    """

    def process(self, element):
        yield window.TimestampedValue(element, Timestamp.now())


def load_or_last_good(_, base):
    """Each refresh window needs exactly one snapshot. A failed read reuses the last good one (D5)."""
    snapshot = load_blacklist(base)
    if snapshot is not None:
        _LAST_GOOD[base] = snapshot
        return snapshot
    if base in _LAST_GOOD:
        return _LAST_GOOD[base]
    raise RuntimeError(f"no valid blacklist at {base}/CURRENT")


class BlacklistSideInput(beam.PTransform):
    """refresh_sec = 0: load once (bounded runs). refresh_sec > 0: one snapshot per fixed window of refresh_sec.

    Fixed windows, not a global window: the Python SDK keeps a globally windowed side input for the life of the
    DoFn, so it never refreshes (runners/common.py). The main input must use the same FixedWindows (see pipeline.py).
    """

    def __init__(self, base, refresh_sec, stop_timestamp=MAX_TIMESTAMP):
        super().__init__()
        self.base = base
        self.refresh_sec = refresh_sec
        self.stop_timestamp = stop_timestamp

    def first_window_start(self):
        """Aligned to window boundaries and a few windows back, so the first windows are never empty."""
        now = int(Timestamp.now().micros // 1_000_000)
        return Timestamp(seconds=(now // self.refresh_sec - LOOKBACK_WINDOWS) * self.refresh_sec)

    def expand(self, pbegin):
        if self.refresh_sec == 0:
            return pbegin | "once" >> beam.Create([self.base]) | "load" >> beam.Map(load_once)
        return (
            pbegin
            | "tick"
            >> PeriodicImpulse(
                start_timestamp=self.first_window_start(),
                stop_timestamp=self.stop_timestamp,
                fire_interval=self.refresh_sec,
                apply_windowing=True,
            )
            | "load" >> beam.Map(load_or_last_good, base=self.base)
        )


def load_once(base):
    """Fail closed: without a first list, the pipeline must not start."""
    snapshot = load_blacklist(base)
    if snapshot is None:
        raise RuntimeError(f"no valid blacklist at {base}/CURRENT")
    return snapshot
