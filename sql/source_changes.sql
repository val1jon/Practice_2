
INSERT INTO accounts VALUES (101, 'Иванов Иван', 'Москва, Тверская 1', 'ACTIVE', '2026-01-10 09:00');
UPDATE accounts SET address = 'Санкт-Петербург, Невский 20', updated_at = '2026-02-20 12:00' WHERE account_id = 101;   -- переезд
UPDATE accounts SET owner   = 'Петров Пётр',               updated_at = '2026-03-05 14:00' WHERE account_id = 101;   -- смена владельца
INSERT INTO orders VALUES (5001, 101, 'NEW', 1500.00, '2026-02-01 10:00');
UPDATE orders SET status = 'PAID',      updated_at = '2026-02-02 10:00' WHERE order_id = 5001;
UPDATE orders SET status = 'SHIPPED',   updated_at = '2026-02-05 10:00' WHERE order_id = 5001;
UPDATE orders SET status = 'CANCELLED', updated_at = '2026-02-07 10:00' WHERE order_id = 5001;                        -- отмена
UPDATE orders SET updated_at = '2026-02-08 10:00' WHERE order_id = 5001;   
