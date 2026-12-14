USE shop;
BEGIN;
INSERT INTO shop.items_basic (id, payload, status) VALUES
    (1, X'0001ff1330', 1),
    (2, X'', 2),
    (3, X'0003ff39567390', 3),
    (4, X'0004ff4c6986a3c0', 4),
    (5, X'0005ff5f7c99b6d3f0', 0),
    (6, X'0006ff728facc9e60320', 1),
    (7, X'0007ff85a2bfdcf9163350', 2),
    (8, X'0008ff98b5d2ef0c29466380', 3),
    (9, X'0009ffabc8e5021f3c597693b0', 4),
    (10, X'000affbedbf815324f6c89a6c3e0', 0),
    (11, NULL, 1),
    (12, X'000cffe4011e3b587592afcce9062340', 2),
    (13, X'000dfff714314e6b88a5c2dffc19365370', 3),
    (14, X'000eff0a2744617e9bb8d5f20f2c496683a0', 4),
    (15, X'000fff1d3a577491aecbe805223f5c7996b3d0', 0),
    (16, X'0010ff30', 1);
COMMIT;
