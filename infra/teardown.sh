#!/usr/bin/env bash
# Delete every demo resource created by setup.sh. APIs stay enabled, other work in the project may use them.
# Usage: PROJECT=<project id> infra/teardown.sh
set -uo pipefail

: "${PROJECT:?set PROJECT}"
cd "$(dirname "$0")/.."
REGION=asia-southeast2
SUFFIX=$(printf '%s' "$PROJECT" | shasum | cut -c1-8)
SA="txn-demo-dataflow@$PROJECT.iam.gserviceaccount.com"
BI_SA="txn-demo-bi@$PROJECT.iam.gserviceaccount.com"
PUBSUB_AGENT="service-$(gcloud projects describe "$PROJECT" --format='value(projectNumber)')@gcp-sa-pubsub.iam.gserviceaccount.com"

for job in $(gcloud dataflow jobs list --project "$PROJECT" --region "$REGION" --status active \
  --filter "name~^txn-demo" --format 'value(id)'); do
  gcloud dataflow jobs cancel "$job" --project "$PROJECT" --region "$REGION"
done

for sub in txn-demo-transactions-pipeline txn-demo-transactions-archive txn-demo-alerts-check; do
  gcloud pubsub subscriptions delete "$sub" --project "$PROJECT" --quiet
done
for topic in txn-demo-transactions txn-demo-alerts; do
  gcloud pubsub topics delete "$topic" --project "$PROJECT" --quiet
done

for bucket in "gs://txn-demo-raw-$SUFFIX" "gs://txn-demo-work-$SUFFIX"; do
  gcloud storage buckets update "$bucket" --clear-retention-period
  gcloud storage rm --recursive "$bucket"
done

gcloud secrets delete txn-demo-token-key --project "$PROJECT" --quiet
for role in roles/dataflow.worker roles/bigquery.jobUser; do
  gcloud projects remove-iam-policy-binding "$PROJECT" --member "serviceAccount:$SA" --role "$role" \
    --condition None >/dev/null
done
gcloud iam service-accounts delete "$SA" --project "$PROJECT" --quiet

gcloud projects remove-iam-policy-binding "$PROJECT" --member "serviceAccount:$BI_SA" --role roles/bigquery.jobUser \
  --condition None >/dev/null
gcloud iam service-accounts delete "$BI_SA" --project "$PROJECT" --quiet
TOKEN=$(gcloud auth print-access-token)
for taxonomy in $(curl -sf -H "Authorization: Bearer $TOKEN" -H "x-goog-user-project: $PROJECT" \
  "https://datacatalog.googleapis.com/v1/projects/$PROJECT/locations/$REGION/taxonomies" |
  .venv/bin/python -c 'import json,sys; print(*[t["name"] for t in json.load(sys.stdin).get("taxonomies", []) if t["displayName"] == "txn_demo_sensitivity"])'); do
  curl -sf -X DELETE -H "Authorization: Bearer $TOKEN" -H "x-goog-user-project: $PROJECT" \
    "https://datacatalog.googleapis.com/v1/$taxonomy"
done

for dataset in txn_demo_curated txn_demo_reporting; do
  bq rm -r -f --dataset "$PROJECT:$dataset"
done
echo "teardown done. Pub/Sub agent binding was on the raw bucket and went with it: $PUBSUB_AGENT"
