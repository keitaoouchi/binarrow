USE shop;
BEGIN;
INSERT INTO shop.orders (id, customer_id, status) VALUES (1, 100, 'created');
INSERT INTO shop.order_items (id, order_id, sku, qty) VALUES (1, 1, 'SKU-A', 2);
UPDATE shop.orders SET status = 'confirmed' WHERE id = 1;
COMMIT;

BEGIN;
INSERT INTO shop.excluded_audit (id, msg) VALUES (1, 'audit-only-tx');
COMMIT;

ALTER TABLE shop.orders ADD COLUMN note VARCHAR(32) NULL;
BEGIN;
INSERT INTO shop.orders (id, customer_id, status, note) VALUES (2, 101, 'created', 'rush');
COMMIT;

BEGIN;
INSERT INTO shop.temp_reuse (id, old_code) VALUES (1, 10);
COMMIT;
DROP TABLE shop.temp_reuse;
CREATE TABLE shop.temp_reuse (id INT UNSIGNED PRIMARY KEY, val VARCHAR(16) CHARACTER SET utf8mb4) ENGINE=InnoDB;
BEGIN;
INSERT INTO shop.temp_reuse (id, val) VALUES (1, 'reused-1'), (2, 'reused-2');
COMMIT;

FLUSH BINARY LOGS;

BEGIN;
INSERT INTO shop.orders (id, customer_id, status, note) VALUES (3, 102, 'created', NULL);
UPDATE shop.orders SET status = 'shipped', note = 'boxed' WHERE id = 2;
COMMIT;
