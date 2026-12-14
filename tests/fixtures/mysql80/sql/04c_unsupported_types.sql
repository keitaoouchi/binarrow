USE shop;
BEGIN;
INSERT INTO shop.extra_types (id, dec_col, dt, j) VALUES
    (1, 12.34, '2026-12-14 01:02:03', '{"a": 1, "b": "hello world padding for partial json update"}');
COMMIT;

SET SESSION binlog_row_value_options='PARTIAL_JSON';
BEGIN;
UPDATE shop.extra_types SET j = JSON_SET(j, '$.a', 2) WHERE id = 1;
COMMIT;
SET SESSION binlog_row_value_options='';
