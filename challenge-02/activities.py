from dapr.ext.workflow import WorkflowActivityContext
from runtime import wfr

TOY_CATALOGUE: dict[str, dict] = {
    "TRAIN": {"weightGrams": 1200, "defective": False},
    "DOLL": {"weightGrams": 450, "defective": False},
    "KITE": {"weightGrams": 300, "defective": False},
    "ROBOT": {"weightGrams": 2100, "defective": False},
    "DRUM": {"weightGrams": 950, "defective": False},
    "BLOCKS": {"weightGrams": 600, "defective": False},
    "PUZZLE": {"weightGrams": 350, "defective": False},
    "YOYO": {"weightGrams": 80, "defective": True},
}


@wfr.activity(name="manufacture")
def manufacture(ctx: WorkflowActivityContext, toy_code: str) -> dict:
    """Manufacture one toy from the catalogue without raising on defects."""
    if toy_code not in TOY_CATALOGUE:
        raise ValueError(f"Unknown toy code: {toy_code}")
    spec = TOY_CATALOGUE[toy_code]
    return {
        "toy": toy_code,
        "weightGrams": spec["weightGrams"],
        "defective": spec["defective"],
    }
