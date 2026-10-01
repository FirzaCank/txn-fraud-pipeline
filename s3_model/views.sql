-- Reporting views (DECISIONS D3, D4, D7). No window function over the fact, so partition filters prune.

CREATE OR REPLACE VIEW `${project}.${reporting}.v_blacklist_current` AS
SELECT account_id, blacklist_reason, snapshot_ts
FROM `${project}.${curated}.blacklist_snapshots`
WHERE snapshot_ts = (SELECT MAX(snapshot_ts) FROM `${project}.${curated}.blacklist_snapshots`);

CREATE OR REPLACE VIEW `${project}.${reporting}.v_transactions_enriched` AS
SELECT
  f.*,
  d.branch_location,
  d.customer_tier,
  d.credit_score,
  b.account_id IS NOT NULL AS is_blacklisted_now
FROM `${project}.${curated}.fact_transactions` AS f
LEFT JOIN `${project}.${curated}.dim_account` AS d
  ON d.account_id = f.account_id AND f.event_ts >= d.valid_from AND f.event_ts < d.valid_to
LEFT JOIN `${project}.${reporting}.v_blacklist_current` AS b
  ON b.account_id = f.account_id;

-- BI (D16, D17): joins on the token, so it reads no restricted column. Policy tags apply inside views too.
CREATE OR REPLACE VIEW `${project}.${reporting}.bi_transactions` AS
SELECT
  f.transaction_id,
  f.account_token,
  f.event_ts,
  f.transaction_type,
  f.channel,
  f.amount,
  f.currency,
  f.recipient_bank,
  f.merchant_id,
  f.machine_id,
  f.risk_score,
  f.is_blacklisted,
  f.dq_flags,
  d.branch_location,
  d.customer_tier
FROM `${project}.${curated}.fact_transactions` AS f
LEFT JOIN `${project}.${curated}.dim_account` AS d
  ON d.account_token = f.account_token AND f.event_ts >= d.valid_from AND f.event_ts < d.valid_to;

-- at-rest checks: each view returns the rows to alert on, empty = healthy

CREATE OR REPLACE VIEW `${project}.${reporting}.dq_orphan_transactions` AS
SELECT transaction_id, account_id, event_ts
FROM `${project}.${reporting}.v_transactions_enriched`
WHERE event_ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY) AND customer_tier IS NULL;

CREATE OR REPLACE VIEW `${project}.${reporting}.dq_late_duplicates` AS
SELECT transaction_id, COUNT(*) AS copies, COUNT(DISTINCT payload_hash) AS versions
FROM `${project}.${curated}.fact_transactions`
WHERE event_ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
GROUP BY transaction_id
HAVING COUNT(*) > 1;

-- as-of join: each tx gets the snapshot that was newest at its event time
CREATE OR REPLACE VIEW `${project}.${reporting}.dq_blacklist_refresh_misses` AS
WITH versions AS (
  SELECT snapshot_ts, LEAD(snapshot_ts) OVER (ORDER BY snapshot_ts) AS next_ts
  FROM (SELECT DISTINCT snapshot_ts FROM `${project}.${curated}.blacklist_snapshots`)
)
SELECT f.transaction_id, f.account_id, f.event_ts, f.blacklist_snapshot_ts AS stream_snapshot_ts,
       v.snapshot_ts AS event_time_snapshot_ts
FROM `${project}.${curated}.fact_transactions` AS f
JOIN versions AS v
  ON f.event_ts >= v.snapshot_ts AND (v.next_ts IS NULL OR f.event_ts < v.next_ts)
JOIN `${project}.${curated}.blacklist_snapshots` AS s
  ON s.snapshot_ts = v.snapshot_ts AND s.account_id = f.account_id
WHERE f.event_ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 2 HOUR) AND NOT f.is_blacklisted;

CREATE OR REPLACE VIEW `${project}.${reporting}.dq_customer_load_status` AS
SELECT
  MAX(IF(status = 'LOADED', dt, NULL)) AS last_loaded_dt,
  DATE_DIFF(CURRENT_DATE('Asia/Jakarta'), MAX(IF(status = 'LOADED', dt, NULL)), DAY) AS days_behind,
  COUNTIF(status IN ('FAILED', 'STALE') AND loaded_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY))
    AS problems_last_7_days
FROM `${project}.${curated}.customer_load_log`;
