import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from activities import manufacture


def test_manufacture_returns_expected_weights_and_defects():
    toys = ["TRAIN", "DOLL", "KITE", "ROBOT", "YOYO", "DRUM"]
    results = [manufacture.__wrapped__(None, t) for t in toys]
    defective = [r["toy"] for r in results if r["defective"]]
    total_weight = sum(r["weightGrams"] for r in results if not r["defective"])
    assert defective == ["YOYO"]
    assert total_weight == 5000
