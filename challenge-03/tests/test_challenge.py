import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from activities import score_conduct
from workflow import classify_band


def test_score_conduct_and_band():
    payload = {
        "childId": "C-104",
        "child": "Bo",
        "deeds": [
            {"deed": "shared sledge", "points": 20},
            {"deed": "fed reindeer", "points": 15},
            {"deed": "snowball at elf", "points": -10},
            {"deed": "tidied workshop", "points": 25},
        ],
    }
    score = score_conduct.__wrapped__(None, payload)
    assert score == 50
    assert classify_band(score) == "grey"
    assert classify_band(39) == "naughty"
    assert classify_band(40) == "grey"
    assert classify_band(60) == "grey"
    assert classify_band(61) == "nice"
