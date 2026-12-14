import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from activities import read_telemetry


def test_read_telemetry_comet_cycles():
    rows = [
        read_telemetry.__wrapped__(None, {"reindeer": "Comet", "cycle": c})
        for c in range(1, 5)
    ]
    assert rows[0]["heartRate"] == 62 and not rows[0]["flightReady"]
    assert rows[1]["heartRate"] == 91
    assert rows[2]["harnessTension"] == 455
    assert rows[3]["flightReady"] is True
