import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from activities import assign_gift, check_nice_list, extract_wishes


def test_chaining_activities_for_ada():
    letter = {
        "letterId": "L-0042",
        "child": "Ada",
        "text": "Dear Santa, I would like a Bicycle, a Chemistry Set and a puppy. Love, Ada",
    }
    extracted = extract_wishes.__wrapped__(None, letter)
    assert extracted["wishes"] == ["BIK", "CHM", "PUP"]

    scored = check_nice_list.__wrapped__(None, extracted)
    assert scored["niceScore"] == 92
    assert scored["wishes"] == ["BIK", "CHM", "PUP"]

    assigned = assign_gift.__wrapped__(None, scored)
    assert assigned["giftCode"] == "GIFT-BIK-0042"
    assert assigned["niceScore"] == 92


def test_catalogue_order_over_letter_order_and_coal_threshold():
    letter = {
        "letterId": "L-0007",
        "child": "Bo",
        "text": "A puppy and a kite and a bicycle please",
    }
    extracted = extract_wishes.__wrapped__(None, letter)
    assert extracted["wishes"] == ["BIK", "KIT", "PUP"]

    scored = check_nice_list.__wrapped__(None, extracted)
    assert scored["niceScore"] == 50

    assigned = assign_gift.__wrapped__(None, scored)
    assert assigned["giftCode"] == "COAL-0007"
