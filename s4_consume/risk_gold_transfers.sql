-- Total amount transferred per branch for Gold customers over the last 7 days,
-- with the count of those transfers from a blacklisted account (DECISIONS D10).
SELECT
  branch_location,
  SUM(amount) AS total_transferred,
  COUNT(*) AS transfer_count,
  COUNTIF(is_blacklisted) AS blacklisted_transfer_count
FROM `${project}.${reporting}.v_transactions_enriched`
WHERE transaction_type = 'transfer'
  AND customer_tier = 'Gold'
  AND event_ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
GROUP BY branch_location
ORDER BY total_transferred DESC;
