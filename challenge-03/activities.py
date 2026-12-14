from dapr.ext.workflow import WorkflowActivityContext
from runtime import wfr


@wfr.activity(name="score-conduct")
def score_conduct(ctx: WorkflowActivityContext, payload: dict) -> int:
    """Sum the child's deed points into a conduct score."""
    deeds = payload.get("deeds", [])
    return sum(int(item["points"]) for item in deeds)
