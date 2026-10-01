"""Create the Pub/Sub topics and subscriptions on the local emulator. Safe to run again."""

import argparse
import os
import sys

from google.api_core.exceptions import AlreadyExists
from google.cloud import pubsub_v1

TOPICS = ["txn-demo-transactions", "txn-demo-alerts"]
SUBSCRIPTIONS = {
    "txn-demo-transactions-pipeline": "txn-demo-transactions",
    "txn-demo-alerts-check": "txn-demo-alerts",
}


def setup(project, topics=TOPICS, subscriptions=SUBSCRIPTIONS):
    """Return the names that were created. Existing ones are skipped."""
    publisher = pubsub_v1.PublisherClient()
    subscriber = pubsub_v1.SubscriberClient()
    created = []
    for topic in topics:
        try:
            publisher.create_topic(name=publisher.topic_path(project, topic))
            created.append(topic)
        except AlreadyExists:
            pass
    for sub, topic in subscriptions.items():
        try:
            subscriber.create_subscription(
                name=subscriber.subscription_path(project, sub),
                topic=publisher.topic_path(project, topic),
            )
            created.append(sub)
        except AlreadyExists:
            pass
    subscriber.close()
    return created


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", default=os.environ.get("PUBSUB_PROJECT_ID"))
    args = parser.parse_args()
    # real GCP resources come from infra/setup.sh, so never create them from here by mistake
    if not os.environ.get("PUBSUB_EMULATOR_HOST"):
        sys.exit("PUBSUB_EMULATOR_HOST is not set. Run `source .env` first.")
    if not args.project:
        sys.exit("Set --project or PUBSUB_PROJECT_ID.")
    print("created:", setup(args.project) or "nothing, all exist")
