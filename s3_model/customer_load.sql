-- Customer SCD2 load, one snapshot date per run. Runs hourly, safe to rerun (DECISIONS D3, D11).
DECLARE override_dt DATE DEFAULT ${override_dt};
DECLARE open_end TIMESTAMP DEFAULT TIMESTAMP '9999-12-31 00:00:00+00';
DECLARE last_dt DATE DEFAULT (
  SELECT MAX(dt) FROM `${project}.${curated}.customer_load_log` WHERE status = 'LOADED'
);
DECLARE prev_rows INT64 DEFAULT (
  SELECT row_count FROM `${project}.${curated}.customer_load_log`
  WHERE status = 'LOADED' ORDER BY dt DESC LIMIT 1
);
DECLARE next_dt DATE DEFAULT COALESCE(override_dt, (
  SELECT MIN(dt) FROM `${project}.${curated}.customer_snapshot_source`
  WHERE dt NOT IN (SELECT dt FROM `${project}.${curated}.customer_load_log`)
));
DECLARE n INT64;
DECLARE problems ARRAY<STRING>;

IF next_dt IS NULL THEN
  RETURN;
END IF;

-- loading an older snapshot would rewrite SCD2 history
IF last_dt IS NOT NULL AND next_dt <= last_dt THEN
  INSERT INTO `${project}.${curated}.customer_load_log` VALUES
    (next_dt, 'STALE', NULL, CURRENT_TIMESTAMP(), 'older than the last loaded snapshot');
  RETURN;
END IF;

CREATE TEMP TABLE snap AS
SELECT
  UPPER(TRIM(account_id)) AS account_id,
  account_token,
  SAFE_CAST(TRIM(creation_date) AS DATE) AS creation_date,
  TRIM(branch_location) AS branch_location,
  INITCAP(TRIM(customer_tier)) AS customer_tier,
  SAFE_CAST(TRIM(credit_score) AS INT64) AS credit_score
FROM `${project}.${curated}.customer_snapshot_source`
WHERE dt = next_dt;

SET n = (SELECT COUNT(*) FROM snap);
SET problems = ARRAY(
  SELECT p FROM UNNEST([
    IF(n = 0, 'EMPTY', NULL),
    IF((SELECT COUNT(DISTINCT account_id) FROM snap) != n, 'DUPLICATE_ACCOUNT_ID', NULL),
    IF(EXISTS(SELECT 1 FROM snap WHERE account_id IS NULL OR account_id = ''), 'BLANK_ACCOUNT_ID', NULL),
    IF(EXISTS(SELECT 1 FROM snap WHERE customer_tier IS NULL OR customer_tier NOT IN ('Gold', 'Silver', 'Bronze')),
       'BAD_TIER', NULL),
    -- the only rule an override can skip
    IF(override_dt IS NULL AND prev_rows IS NOT NULL AND n > 0 AND ABS(n - prev_rows) / prev_rows > ${max_row_change},
       'ROW_COUNT_CHANGE', NULL)
  ]) AS p
  WHERE p IS NOT NULL
);

IF ARRAY_LENGTH(problems) > 0 THEN
  INSERT INTO `${project}.${curated}.customer_load_log` VALUES
    (next_dt, 'FAILED', n, CURRENT_TIMESTAMP(), ARRAY_TO_STRING(problems, ','));
  SELECT ERROR(CONCAT('customer snapshot dt=', CAST(next_dt AS STRING), ' failed: ', ARRAY_TO_STRING(problems, ',')));
END IF;

CREATE TEMP TABLE changed AS
SELECT s.*
FROM snap AS s
JOIN `${project}.${curated}.dim_account` AS d
  ON d.account_id = s.account_id AND d.valid_to = open_end
WHERE TO_JSON_STRING(STRUCT(s.branch_location, s.customer_tier, s.credit_score))
   != TO_JSON_STRING(STRUCT(d.branch_location, d.customer_tier, d.credit_score));

CREATE TEMP TABLE brand_new AS
SELECT s.*
FROM snap AS s
WHERE NOT EXISTS (SELECT 1 FROM `${project}.${curated}.dim_account` AS d WHERE d.account_id = s.account_id);

BEGIN TRANSACTION;

UPDATE `${project}.${curated}.dim_account`
SET valid_to = TIMESTAMP(next_dt, 'Asia/Jakarta')
WHERE valid_to = open_end AND account_id IN (SELECT account_id FROM changed);

INSERT INTO `${project}.${curated}.dim_account`
SELECT account_id, account_token, creation_date, branch_location, customer_tier, credit_score,
       TIMESTAMP(next_dt, 'Asia/Jakarta'), open_end
FROM changed;

-- first version starts at creation_date, so accounts opened before their first file still match
INSERT INTO `${project}.${curated}.dim_account`
SELECT account_id, account_token, creation_date, branch_location, customer_tier, credit_score,
       TIMESTAMP(IF(creation_date IS NULL OR creation_date > next_dt, next_dt, creation_date), 'Asia/Jakarta'),
       open_end
FROM brand_new;

INSERT INTO `${project}.${curated}.customer_load_log` VALUES
  (next_dt, 'LOADED', n, CURRENT_TIMESTAMP(), IF(override_dt IS NULL, NULL, 'override'));

COMMIT TRANSACTION;
