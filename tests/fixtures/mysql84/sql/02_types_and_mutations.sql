USE shop;
BEGIN;
INSERT INTO shop.all_types (id, i8, u8, i16, u16, i24, u24, i32, u32, i64, u64, txt, bin) VALUES
    (0, -128, 0, -32768, 0, -8388608, 0, -2147483648, 0, -9223372036854775808, 0, '', X'');
COMMIT;

BEGIN;
INSERT INTO shop.all_types (id, i8, u8, i16, u16, i24, u24, i32, u32, i64, u64, txt, bin) VALUES
    (18446744073709551615, 127, 255, 32767, 65535, 8388607, 16777215, 2147483647, 4294967295, 9223372036854775807, 18446744073709551615, '東京', UNHEX('610062'));
COMMIT;

BEGIN;
INSERT INTO shop.all_types (id, i8, u8, i16, u16, i24, u24, i32, u32, i64, u64, txt, bin) VALUES
    (10, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
    (20, -1, 1, -1, 1, -1, 1, -1, 1, -1, 1, '🍣', UNHEX('00ff7f80'));
COMMIT;

BEGIN;
UPDATE shop.all_types SET i8 = -42, u8 = 42, i32 = 42, txt = '東京🍣', bin = UNHEX('deadbeef') WHERE id = 20;
COMMIT;

BEGIN;
UPDATE shop.all_types SET id = 21 WHERE id = 20;
COMMIT;

BEGIN;
DELETE FROM shop.all_types WHERE id = 10;
COMMIT;

BEGIN;
INSERT INTO shop.all_types (id, i8, txt, bin) VALUES (999, 7, 'rolled_back', UNHEX('cafe'));
ROLLBACK;
