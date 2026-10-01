# Real-time fraud flag for bank transactions

A streaming pipeline on GCP. Transactions come in through Pub/Sub, a Dataflow job checks each one against a fraud blacklist and cleans it, and the result lands in BigQuery for the risk and BI teams. Customer data is loaded once a day and joined at query time.

The reasoning behind each choice (and what I rejected) is in [DECISIONS.md](DECISIONS.md). The full diagram is in [docs/architecture.drawio](docs/architecture.drawio).

```
transactions (JSON) -> Pub/Sub -> Dataflow -> BigQuery: fact_transactions, txn_dlq
                          |          |
                          |          +-> alerts topic (blacklisted transactions)
                          +-> Cloud Storage raw archive (7 years)

blacklist CSV (hourly) -> validate, then promote -> read by Dataflow every 60 s
customer CSV (daily)   -> loader + SCD2 script   -> dim_account
```

What the Dataflow job does to each message: parse it, normalize `account_id`, set the blacklist flag, run the data quality rules (bad records go to `txn_dlq` with an error code), map channel and type values to one set of names, replace `account_id` with a keyed token for BI, and drop duplicates.

## Repo layout

| Folder | Contents |
|---|---|
| `tools/` | Test data generator. It also writes the counts each run should produce. |
| `common/` | `account_id` normalization, shared by the pipeline and the loaders |
| `s1_ingestion/` | Pub/Sub producer, emulator setup, blacklist validation and promotion |
| `s2_transform/` | The Beam pipeline. Business rules are plain functions in `logic.py`. |
| `s3_model/` | BigQuery tables, views, the SCD2 customer load, and a small CLI (`bq.py`) |
| `s4_consume/` | The risk analyst query |
| `s5_governance/` | Policy tags, and a check that runs as a BI user |
| `infra/` | `setup.sh` and `teardown.sh` for the GCP resources |
| `spikes/` | Small experiments that decided how to test locally |

## Requirements

- Python 3.12
- Docker, only for the Pub/Sub emulator tests
- `gcloud` and `bq`, only for the GCP run

## Run it locally

```bash
python3.12 -m venv .venv
.venv/bin/pip install -r requirements-dev.txt

# test data goes to data/generated/ (not committed)
.venv/bin/python -m tools.generate_data
.venv/bin/python -m tools.generate_reference_data

.venv/bin/python -m pytest
```

To run the pipeline on the generated file and look at the output:

```bash
mkdir -p data/generated/bl/incoming
cp data/generated/blacklist/normal.csv data/generated/bl/incoming/
.venv/bin/python -m s1_ingestion.promote_blacklist data/generated/bl/incoming/normal.csv --base data/generated/bl
openssl rand -hex 32 > data/generated/token.key

.venv/bin/python -m s2_transform.pipeline \
  --input_file data/generated/transactions.ndjson \
  --blacklist_base data/generated/bl --blacklist_refresh_sec 0 \
  --token_key_ref data/generated/token.key --output output
```

`output/` then has `fact.ndjson` (218 rows), `dlq.ndjson` (25) and `alerts.ndjson` (65). The other 3 input lines were duplicates.

Pub/Sub emulator tests:

```bash
docker run -d --name pubsub-emu -p 8085:8085 gcr.io/google.com/cloudsdktool/google-cloud-cli:emulators \
  gcloud beta emulators pubsub start --host-port=0.0.0.0:8085
export PUBSUB_EMULATOR_HOST=localhost:8085 PUBSUB_PROJECT_ID=local-dev
.venv/bin/python -m pytest -m emulator
```

BigQuery tests need a real project. They create a temporary dataset and delete it at the end:

```bash
RUN_BQ_TESTS=1 BQ_PROJECT=<project> .venv/bin/python -m pytest tests/test_bigquery.py
```

## Run it on GCP

Everything is created in `asia-southeast2` and named `txn-demo-*` or `txn_demo_*`, so it is easy to find and remove.

```bash
export PROJECT=<project>
infra/setup.sh            # safe to run again; prints the bucket names at the end
export WORK=gs://txn-demo-work-<suffix printed by setup.sh>
KEY=secret:projects/$PROJECT/secrets/txn-demo-token-key/versions/latest
```

Start the streaming job:

```bash
.venv/bin/python -m s2_transform.pipeline \
  --runner=DataflowRunner --project=$PROJECT --region=asia-southeast2 --job_name=txn-demo-pipeline \
  --temp_location=$WORK/tmp --staging_location=$WORK/staging --setup_file=./setup.py \
  --service_account_email=txn-demo-dataflow@$PROJECT.iam.gserviceaccount.com --enable_streaming_engine \
  --num_workers=1 --max_num_workers=1 --autoscaling_algorithm=NONE --machine_type=n1-standard-2 \
  --input_subscription=projects/$PROJECT/subscriptions/txn-demo-transactions-pipeline \
  --blacklist_base=$WORK/blacklist --blacklist_refresh_sec=60 --token_key_ref=$KEY \
  --sink=bigquery --bq_dataset=$PROJECT:txn_demo_curated --dead_letter_path=$WORK/dead-letter \
  --alert_topic=projects/$PROJECT/topics/txn-demo-alerts
```

Feed it and query the result:

```bash
# blacklist first: the job waits until a valid list exists
gcloud storage cp data/generated/blacklist/normal.csv $WORK/blacklist/incoming/
.venv/bin/python -m s1_ingestion.promote_blacklist $WORK/blacklist/incoming/normal.csv --base $WORK/blacklist

.venv/bin/python -m s3_model.bq load-customers --project $PROJECT --path data/generated/customer --token-key-ref $KEY
.venv/bin/python -m s1_ingestion.producer --project $PROJECT --rate 0.5

.venv/bin/python -m s3_model.bq query --project $PROJECT --path s4_consume/risk_gold_transfers.sql
.venv/bin/python -m s5_governance.policy_tags prove --project $PROJECT --bi-email txn-demo-bi@$PROJECT.iam.gserviceaccount.com
```

When you are done, cancel the Dataflow job and remove everything:

```bash
infra/teardown.sh
```

If your application default credentials point to a different quota project, set `GOOGLE_CLOUD_QUOTA_PROJECT=$PROJECT` before running the Python commands.

## Results from the GCP run

| Check | Result |
|---|---|
| 246 messages through Dataflow | 218 in the fact table, 25 in the DLQ, 3 duplicates dropped. Same as the generator's expected counts. |
| Blacklist update | A removed account stopped being flagged 1 min 45 s after the new list was promoted. |
| Partition filter | A query on the fact table without a time filter is rejected. |
| Clustering (20M test rows) | One account over 7 days scans 76 MB, against 648 MB without clustering. |
| BI access | As a BI user, the BI view returns tokens. The risk view and the fact table are denied. |

## What is simplified here

The logic is the same as in a production setup, but some parts run differently in this repo:

- The blacklist validator and the customer loader are run by hand. In production they would be a Cloud Run function (on file upload) and a Cloud Run job on Cloud Scheduler.
- The raw bucket keeps data for 1 day and is not locked. Production keeps 7 years and locks the policy after legal sign-off.
- Monitoring alerts, the Dataplex catalog and CMEK are part of the design but not set up here.
- BigQuery writes use streaming inserts. The Storage Write API is cheaper but needs a Java expansion service when submitting from Python.
