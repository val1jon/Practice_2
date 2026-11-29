
CREATE OR REPLACE VIEW iceberg.silver.v_account_current AS
SELECT account_id, owner, address, status, valid_from AS since
FROM iceberg.silver.dim_account_scd2 WHERE is_current AND NOT is_deleted;

CREATE OR REPLACE VIEW iceberg.silver.v_order_current AS
SELECT order_id, account_id, status, amount, valid_from AS since
FROM iceberg.silver.dim_order_scd2 WHERE is_current AND NOT is_deleted;
