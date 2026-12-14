from dapr.ext.workflow import WorkflowActivityContext
from runtime import wfr

TELEMETRY_TABLE: dict[str, dict[int, dict]] = {
    "Comet": {
        1: {"heartRate": 62, "harnessTension": 310, "flightReady": False},
        2: {"heartRate": 91, "harnessTension": 320, "flightReady": False},
        3: {"heartRate": 70, "harnessTension": 455, "flightReady": False},
        4: {"heartRate": 66, "harnessTension": 300, "flightReady": True},
    }
}


@wfr.activity(name="read-telemetry")
def read_telemetry(ctx: WorkflowActivityContext, request: dict) -> dict:
    """Return the telemetry reading for the given reindeer and cycle number."""
    reindeer = str(request["reindeer"])
    cycle = int(request["cycle"])
    rows = TELEMETRY_TABLE.get(reindeer, {})
    if cycle not in rows:
        raise ValueError(f"No telemetry row for reindeer={reindeer}, cycle={cycle}")
    row = rows[cycle]
    return {
        "reindeer": reindeer,
        "cycle": cycle,
        "heartRate": row["heartRate"],
        "harnessTension": row["harnessTension"],
        "flightReady": row["flightReady"],
    }
