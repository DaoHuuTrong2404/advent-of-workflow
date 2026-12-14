import sys
from pathlib import Path
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from activities import (
    assign_pilot,
    release_sleigh_bay,
    release_stock,
    release_wrapping_line,
    reserve_sleigh_bay,
    reserve_stock,
    reserve_wrapping_line,
)


def test_reservations_and_pilot_failure():
    booking = {
        "bookingId": "BK-12",
        "toy": "TRAIN",
        "quantity": 40,
        "wrappingLine": "WL-2",
        "sleighBay": "BAY-4",
        "pilot": "Rudolph",
        "pilotAvailable": False,
    }
    assert reserve_stock.__wrapped__(None, booking)["step"] == "reserve-stock"
    assert (
        reserve_wrapping_line.__wrapped__(None, booking)["step"]
        == "reserve-wrapping-line"
    )
    assert reserve_sleigh_bay.__wrapped__(None, booking)["step"] == "reserve-sleigh-bay"
    with pytest.raises(RuntimeError, match="unavailable"):
        assign_pilot.__wrapped__(None, booking)

    assert release_sleigh_bay.__wrapped__(None, booking)["step"] == "release-sleigh-bay"
    assert (
        release_wrapping_line.__wrapped__(None, booking)["step"]
        == "release-wrapping-line"
    )
    assert release_stock.__wrapped__(None, booking)["step"] == "release-stock"
