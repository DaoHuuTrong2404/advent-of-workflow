import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from activities import allocate_capacity, load_roster, seal_manifest


def test_district_activity_chain_and_loads():
    districts = [
        {"district": "north-ridge", "households": 120},
        {"district": "glacier-bay", "households": 75},
        {"district": "aurora-flats", "households": 210},
    ]
    results = []
    for d in districts:
        r1 = load_roster.__wrapped__(None, d)
        r2 = allocate_capacity.__wrapped__(None, r1)
        r3 = seal_manifest.__wrapped__(None, r2)
        results.append(r3)

    assert [r["sleighLoads"] for r in results] == [3, 2, 5]
    assert sum(r["sleighLoads"] for r in results) == 10
    assert [r["manifestId"] for r in results] == [
        "MAN-north-ridge",
        "MAN-glacier-bay",
        "MAN-aurora-flats",
    ]
