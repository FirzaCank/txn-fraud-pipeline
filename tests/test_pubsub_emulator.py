import os
import urllib.request
import uuid
from datetime import UTC, datetime

import pytest
from google.cloud import pubsub_v1

from s1_ingestion.producer import publish
from s1_ingestion.pubsub_setup import setup
from tools.generate_data import generate

PROJECT = "local-dev"


def emulator_up():
    host = os.environ.get("PUBSUB_EMULATOR_HOST")
    if not host:
        return False
    try:
        return urllib.request.urlopen(f"http://{host}", timeout=2).read().strip() == b"Ok"
    except OSError:
        return False


pytestmark = [pytest.mark.emulator, pytest.mark.skipif(not emulator_up(), reason="Pub/Sub emulator not running")]


def pull_all(subscription, expected, max_rounds=20):
    subscriber = pubsub_v1.SubscriberClient()
    received = []
    for _ in range(max_rounds):
        response = subscriber.pull(subscription=subscription, max_messages=100, timeout=5)
        if not response.received_messages and len(received) >= expected:
            break
        received += [m.message.data for m in response.received_messages]
        if response.received_messages:
            subscriber.acknowledge(subscription=subscription, ack_ids=[m.ack_id for m in response.received_messages])
    subscriber.close()
    return received


def test_setup_is_idempotent():
    name = f"test-{uuid.uuid4().hex[:8]}"
    topics, subs = [name], {f"{name}-sub": name}
    assert setup(PROJECT, topics, subs) == [name, f"{name}-sub"]
    assert setup(PROJECT, topics, subs) == []


def test_every_line_arrives_byte_exact():
    name = f"test-{uuid.uuid4().hex[:8]}"
    setup(PROJECT, [name], {f"{name}-sub": name})
    lines = [line.encode() for _, line in generate(seed=42, now=datetime.now(UTC))]
    assert publish(lines, PROJECT, name) == len(lines)
    received = pull_all(f"projects/{PROJECT}/subscriptions/{name}-sub", expected=len(lines))
    assert len(received) == len(lines)
    assert sorted(received) == sorted(lines)
