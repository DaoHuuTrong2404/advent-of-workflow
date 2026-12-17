import os

from dapr.clients import DaprClient
from dapr.ext.workflow import WorkflowActivityContext
from runtime import wfr

STATE_STORE_NAME = os.environ.get("STATE_STORE_NAME", "statestore")

REGION_LEGS = {
    "north": 4,
    "east": 3,
    "south": 5,
    "west": 2,
}


@wfr.activity(name="plan-region")
def plan_region(ctx: WorkflowActivityContext, request: dict) -> dict:
    """Plan flight legs for a single region using the static legs table."""
    region = str(request["region"]).strip().lower()
    if region not in REGION_LEGS:
        raise ValueError(f"Unknown region: {region!r}")
    return {
        "region": region,
        "legs": REGION_LEGS[region],
    }


@wfr.activity(name="check-airspace")
def check_airspace(ctx: WorkflowActivityContext, request: dict) -> str:
    """Check airspace clearance, failing on attempt 1 and returning 'clear' on attempt 2."""
    instance_id = str(request.get("instanceId") or getattr(ctx, "workflow_id", "")).strip()
    if not instance_id:
        raise ValueError("instanceId is required for check-airspace")

    state_key = f"check-airspace-{instance_id}"
    with DaprClient() as client:
        existing = client.get_state(STATE_STORE_NAME, state_key)
        prior_attempts = int(existing.data.decode("utf-8")) if existing.data else 0
        attempt = prior_attempts + 1
        client.save_state(STATE_STORE_NAME, state_key, str(attempt))

    if attempt == 1:
        raise RuntimeError(f"Airspace check failed on attempt {attempt} for {instance_id}")

    return "clear"
