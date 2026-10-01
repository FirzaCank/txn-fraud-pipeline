-- Tables for the transaction model (DECISIONS D15, D18). Safe to rerun.

CREATE SCHEMA IF NOT EXISTS `${project}.${curated}` OPTIONS (location = '${location}');
CREATE SCHEMA IF NOT EXISTS `${project}.${reporting}` OPTIONS (location = '${location}');

CREATE TABLE IF NOT EXISTS `${project}.${curated}.fact_transactions` (
  transaction_id STRING NOT NULL,
  account_id STRING NOT NULL,
  account_token STRING NOT NULL,
  event_ts TIMESTAMP NOT NULL,
  ingest_ts TIMESTAMP NOT NULL,
  message_id STRING,
  payload_hash STRING NOT NULL,
  transaction_type STRING NOT NULL,
  transaction_type_raw STRING,
  channel STRING NOT NULL,
  channel_raw STRING,
  amount NUMERIC NOT NULL,
  currency STRING NOT NULL,
  recipient_bank STRING,
  risk_score FLOAT64,
  merchant_id STRING,
  machine_id STRING,
  details JSON,
  is_blacklisted BOOL NOT NULL,
  blacklist_reason STRING,
  blacklist_snapshot_ts TIMESTAMP,
  dq_flags ARRAY<STRING>
)
PARTITION BY DATE(event_ts)
CLUSTER BY account_id, transaction_type, channel
OPTIONS (require_partition_filter = TRUE, partition_expiration_days = 2557);

CREATE TABLE IF NOT EXISTS `${project}.${curated}.txn_dlq` (
  raw_payload STRING,
  error_codes ARRAY<STRING>,
  stage STRING,
  ingest_ts TIMESTAMP NOT NULL,
  message_id STRING,
  account_id STRING,
  is_blacklisted BOOL,
  blacklist_snapshot_ts TIMESTAMP
)
PARTITION BY DATE(ingest_ts)
OPTIONS (partition_expiration_days = 180);

CREATE TABLE IF NOT EXISTS `${project}.${curated}.dim_account` (
  account_id STRING NOT NULL,
  account_token STRING NOT NULL,
  creation_date DATE,
  branch_location STRING,
  customer_tier STRING,
  credit_score INT64,
  valid_from TIMESTAMP NOT NULL,
  valid_to TIMESTAMP NOT NULL
)
CLUSTER BY account_id;

-- raw customer files as they arrive, all text, plus the token the loader adds (D17)
CREATE TABLE IF NOT EXISTS `${project}.${curated}.customer_snapshot_source` (
  dt DATE NOT NULL,
  account_id STRING,
  account_token STRING,
  creation_date STRING,
  branch_location STRING,
  customer_tier STRING,
  credit_score STRING
);

CREATE TABLE IF NOT EXISTS `${project}.${curated}.customer_load_log` (
  dt DATE NOT NULL,
  status STRING NOT NULL,
  row_count INT64,
  loaded_at TIMESTAMP NOT NULL,
  note STRING
);

CREATE TABLE IF NOT EXISTS `${project}.${curated}.blacklist_snapshots` (
  account_id STRING NOT NULL,
  blacklist_reason STRING,
  last_updated_date STRING,
  snapshot_ts TIMESTAMP NOT NULL
)
PARTITION BY DATE(snapshot_ts)
CLUSTER BY account_id;
