-- Model tests. Each ASSERT stops the script with its message (DECISIONS D3, D11).

ASSERT (
  SELECT COUNT(*) FROM `${project}.${reporting}.v_transactions_enriched`
  WHERE event_ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY)
) = (
  SELECT COUNT(*) FROM `${project}.${curated}.fact_transactions`
  WHERE event_ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY)
) AS 'the enriched view must not multiply fact rows';

ASSERT NOT EXISTS (
  SELECT account_id FROM `${project}.${curated}.dim_account`
  WHERE valid_to = TIMESTAMP '9999-12-31 00:00:00+00'
  GROUP BY account_id HAVING COUNT(*) > 1
) AS 'each account has exactly one active version';

ASSERT NOT EXISTS (
  SELECT 1
  FROM `${project}.${curated}.dim_account` AS a
  JOIN `${project}.${curated}.dim_account` AS b
    ON a.account_id = b.account_id AND a.valid_from < b.valid_from AND a.valid_to > b.valid_from
) AS 'SCD2 versions of one account must not overlap';

ASSERT NOT EXISTS (
  SELECT 1 FROM `${project}.${curated}.dim_account` WHERE valid_from >= valid_to
) AS 'valid_from must be before valid_to';
