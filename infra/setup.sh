#!/usr/bin/env bash
# Create every demo resource. Safe to rerun: each step checks before it creates.
# Usage: PROJECT=<project id> infra/setup.sh
set -euo pipefail

: "${PROJECT:?set PROJECT}"
REGION=asia-southeast2
SUFFIX=$(printf '%s' "$PROJECT" | shasum | cut -c1-8)
RAW_BUCKET="gs://txn-demo-raw-$SUFFIX"
WORK_BUCKET="gs://txn-demo-work-$SUFFIX"
SA_NAME=txn-demo-dataflow
SA="$SA_NAME@$PROJECT.iam.gserviceaccount.com"
SECRET=txn-demo-token-key
BI_SA_NAME=txn-demo-bi
BI_SA="$BI_SA_NAME@$PROJECT.iam.gserviceaccount.com"
ME=$(gcloud config get-value account)
HERE=$(cd "$(dirname "$0")" && pwd)
PUBSUB_AGENT="service-$(gcloud projects describe "$PROJECT" --format='value(projectNumber)')@gcp-sa-pubsub.iam.gserviceaccount.com"

gcloud services enable pubsub.googleapis.com dataflow.googleapis.com compute.googleapis.com \
  storage.googleapis.com secretmanager.googleapis.com bigquery.googleapis.com \
  datacatalog.googleapis.com iamcredentials.googleapis.com --project "$PROJECT"

for bucket in "$RAW_BUCKET" "$WORK_BUCKET"; do
  gcloud storage buckets describe "$bucket" >/dev/null 2>&1 ||
    gcloud storage buckets create "$bucket" --project "$PROJECT" --location "$REGION" --uniform-bucket-level-access
done
gcloud storage buckets update "$RAW_BUCKET" --lifecycle-file "$HERE/lifecycle-raw.json"
gcloud storage buckets update "$WORK_BUCKET" --lifecycle-file "$HERE/lifecycle-work.json"
# temp and staging files churn, soft delete would bill them for 7 more days. Raw keeps it as protection.
gcloud storage buckets update "$WORK_BUCKET" --clear-soft-delete
# demo keeps 1 day and never locks, production uses 7 years + Bucket Lock (lock is irreversible)
gcloud storage buckets update "$RAW_BUCKET" --retention-period 1d

gcloud pubsub topics describe txn-demo-transactions --project "$PROJECT" >/dev/null 2>&1 ||
  gcloud pubsub topics create txn-demo-transactions --project "$PROJECT" --message-retention-duration 7d
gcloud pubsub topics describe txn-demo-alerts --project "$PROJECT" >/dev/null 2>&1 ||
  gcloud pubsub topics create txn-demo-alerts --project "$PROJECT"
for pair in txn-demo-transactions-pipeline:txn-demo-transactions txn-demo-alerts-check:txn-demo-alerts; do
  sub=${pair%%:*} topic=${pair##*:}
  gcloud pubsub subscriptions describe "$sub" --project "$PROJECT" >/dev/null 2>&1 ||
    gcloud pubsub subscriptions create "$sub" --project "$PROJECT" --topic "$topic" --ack-deadline 60
done

gcloud storage buckets add-iam-policy-binding "$RAW_BUCKET" --member "serviceAccount:$PUBSUB_AGENT" \
  --role roles/storage.objectCreator >/dev/null
gcloud storage buckets add-iam-policy-binding "$RAW_BUCKET" --member "serviceAccount:$PUBSUB_AGENT" \
  --role roles/storage.legacyBucketReader >/dev/null
gcloud pubsub subscriptions describe txn-demo-transactions-archive --project "$PROJECT" >/dev/null 2>&1 ||
  gcloud pubsub subscriptions create txn-demo-transactions-archive --project "$PROJECT" --topic txn-demo-transactions \
    --cloud-storage-bucket "${RAW_BUCKET#gs://}" --cloud-storage-file-prefix transactions/ \
    --cloud-storage-output-format avro --cloud-storage-write-metadata --cloud-storage-max-duration 1m

gcloud iam service-accounts describe "$SA" --project "$PROJECT" >/dev/null 2>&1 ||
  gcloud iam service-accounts create "$SA_NAME" --project "$PROJECT" --display-name "txn demo dataflow worker"
for role in roles/dataflow.worker roles/bigquery.jobUser; do
  gcloud projects add-iam-policy-binding "$PROJECT" --member "serviceAccount:$SA" --role "$role" \
    --condition None >/dev/null
done
gcloud pubsub subscriptions add-iam-policy-binding txn-demo-transactions-pipeline --project "$PROJECT" \
  --member "serviceAccount:$SA" --role roles/pubsub.subscriber >/dev/null
gcloud pubsub topics add-iam-policy-binding txn-demo-alerts --project "$PROJECT" \
  --member "serviceAccount:$SA" --role roles/pubsub.publisher >/dev/null
gcloud storage buckets add-iam-policy-binding "$WORK_BUCKET" --member "serviceAccount:$SA" \
  --role roles/storage.objectAdmin >/dev/null

gcloud secrets describe "$SECRET" --project "$PROJECT" >/dev/null 2>&1 || {
  gcloud secrets create "$SECRET" --project "$PROJECT" --replication-policy user-managed --locations "$REGION"
  openssl rand -hex 32 | tr -d '\n' | gcloud secrets versions add "$SECRET" --project "$PROJECT" --data-file -
}
gcloud secrets add-iam-policy-binding "$SECRET" --project "$PROJECT" --member "serviceAccount:$SA" \
  --role roles/secretmanager.secretAccessor >/dev/null

# BI stand-in principal. You impersonate it to prove what BI sees (D17).
gcloud iam service-accounts describe "$BI_SA" --project "$PROJECT" >/dev/null 2>&1 ||
  gcloud iam service-accounts create "$BI_SA_NAME" --project "$PROJECT" --display-name "txn demo BI reader"
gcloud projects add-iam-policy-binding "$PROJECT" --member "serviceAccount:$BI_SA" --role roles/bigquery.jobUser \
  --condition None >/dev/null
gcloud iam service-accounts add-iam-policy-binding "$BI_SA" --project "$PROJECT" --member "user:$ME" \
  --role roles/iam.serviceAccountTokenCreator >/dev/null

cd "$HERE/.."
.venv/bin/python -m s3_model.bq apply --project "$PROJECT"
.venv/bin/python - "$PROJECT" "$SA" <<'EOF'
import sys
from google.cloud import bigquery

project, sa = sys.argv[1:]
client = bigquery.Client(project=project)
dataset = client.get_dataset(f"{project}.txn_demo_curated")
entry = bigquery.AccessEntry("WRITER", "userByEmail", sa)
if entry not in dataset.access_entries:
    dataset.access_entries = [*dataset.access_entries, entry]
    client.update_dataset(dataset, ["access_entries"])
EOF

# you stand in for the risk group: clear values on restricted columns
.venv/bin/python -m s5_governance.policy_tags apply --project "$PROJECT" --risk-member "user:$ME" --bi-email "$BI_SA"

echo "raw bucket:  $RAW_BUCKET"
echo "work bucket: $WORK_BUCKET"
echo "worker SA:   $SA"
