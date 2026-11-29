
SELECT account_id, owner, valid_from, valid_to
FROM iceberg.silver.dim_account_scd2
WHERE account_id = 101 AND NOT is_deleted
  AND valid_from <= TIMESTAMP '2026-03-01 00:00:00'
  AND (valid_to IS NULL OR TIMESTAMP '2026-03-01 00:00:00' < valid_to);


SELECT order_id, status AS status_before_cancel, valid_from, valid_to
FROM (SELECT *, lead(status) OVER (PARTITION BY order_id ORDER BY valid_from) AS next_status
      FROM iceberg.silver.dim_order_scd2 WHERE order_id = 5001)
WHERE next_status = 'CANCELLED';


SELECT * FROM iceberg.silver.dim_account_scd2 WHERE account_id = 101 ORDER BY valid_from;


SELECT * FROM iceberg.silver.quarantine_accounts ORDER BY event_time;

SELECT account_id FROM iceberg.silver.dim_account_scd2
GROUP BY account_id HAVING sum(CASE WHEN is_current THEN 1 ELSE 0 END) <> 1;
