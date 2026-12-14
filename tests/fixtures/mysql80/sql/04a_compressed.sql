USE shop;
SET SESSION binlog_transaction_compression=ON;
BEGIN;
INSERT INTO shop.items_basic (id, payload, status) VALUES
    (201, REPEAT(X'41', 64), 1),
    (202, REPEAT(X'42', 64), 2);
COMMIT;
SET SESSION binlog_transaction_compression=OFF;
