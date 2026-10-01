"""Publish NDJSON lines to Pub/Sub, one message per line, bytes unchanged."""

import argparse
import os
import sys
import time

from google.cloud import pubsub_v1


def read_lines(path):
    """Skip blank lines. Keep every other line as-is, broken JSON included, so the pipeline sees it."""
    with open(path, "rb") as f:
        return [line.rstrip(b"\r\n") for line in f if line.strip()]


def publish(lines, project, topic, rate=0.0):
    """Return the number of messages published. rate = messages per second, 0 = no limit."""
    publisher = pubsub_v1.PublisherClient()
    topic_path = publisher.topic_path(project, topic)
    futures = []
    for line in lines:
        futures.append(publisher.publish(topic_path, line))
        if rate:
            time.sleep(1 / rate)
    for future in futures:
        future.result()
    return len(futures)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--file", default="data/generated/transactions.ndjson")
    parser.add_argument("--topic", default="txn-demo-transactions")
    parser.add_argument(
        "--project", default=os.environ.get("PUBSUB_PROJECT_ID") or os.environ.get("GOOGLE_CLOUD_PROJECT")
    )
    parser.add_argument("--rate", default=0.0, type=float)
    args = parser.parse_args()
    if not args.project:
        sys.exit("Set --project, PUBSUB_PROJECT_ID, or GOOGLE_CLOUD_PROJECT.")
    target = (
        f"emulator {os.environ['PUBSUB_EMULATOR_HOST']}" if os.environ.get("PUBSUB_EMULATOR_HOST") else "real Pub/Sub"
    )
    count = publish(read_lines(args.file), args.project, args.topic, args.rate)
    print(f"published {count} messages to {args.topic} on {target}")
