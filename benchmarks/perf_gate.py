"""Statistical gate for paired lower-is-better benchmark CSV files (columns: base,candidate)."""

from __future__ import annotations

import csv
import json
import math
import sys


def assess(pairs: list[tuple[float, float]], tolerance: float = 0.10) -> dict[str, float | str]:
    if len(pairs) != 15 or not 0 < tolerance < 1:
        raise ValueError("expected 15 paired positive measurements and 0 < tolerance < 1")
    if any(not math.isfinite(v) or v <= 0 for pair in pairs for v in pair):
        raise ValueError("invalid sample")
    ratios = sorted(c / b for b, c in pairs)
    if not all(math.isfinite(x) and x > 0 for x in ratios):
        raise ValueError("invalid ratio")
    lower, median, upper = ratios[3], ratios[7], ratios[11]
    label = "review" if lower > 1 + tolerance else ("pass" if upper <= 1 + tolerance else "inconclusive")
    return {"status": label, "median_ratio": median, "lower": lower, "upper": upper}


if __name__ == "__main__":
    with open(sys.argv[1], newline="", encoding="utf-8") as f:
        result = assess(
            [(float(r["base"]), float(r["candidate"])) for r in csv.DictReader(f)],
            float(sys.argv[2]) if len(sys.argv) > 2 else 0.10,
        )
    print(json.dumps(result))
    exit_codes = {"review": 1, "inconclusive": 2, "pass": 0}
    sys.exit(exit_codes[str(result["status"])])
