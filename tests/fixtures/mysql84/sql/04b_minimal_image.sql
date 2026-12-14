USE shop;
SET SESSION binlog_row_image=MINIMAL;
BEGIN;
INSERT INTO shop.items_basic (id, status) VALUES (101, 2);
COMMIT;

BEGIN;
UPDATE shop.items_basic SET status = 99 WHERE id = 1;
COMMIT;
SET SESSION binlog_row_image=FULL;
