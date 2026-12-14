import math
from dapr.ext.workflow import WorkflowActivityContext
from runtime import wfr


@wfr.activity(name="load-roster")
def load_roster(ctx: WorkflowActivityContext, district_input: dict) -> dict:
    """Return the district name and household count from the district input."""
    return {
        "district": str(district_input["district"]),
        "households": int(district_input["households"]),
    }


@wfr.activity(name="allocate-capacity")
def allocate_capacity(ctx: WorkflowActivityContext, rostered: dict) -> dict:
    """Compute sleigh loads (50 households per sleigh, rounded up) from rostered count."""
    households = int(rostered["households"])
    sleigh_loads = math.ceil(households / 50)
    return {
        "district": rostered["district"],
        "households": households,
        "sleighLoads": sleigh_loads,
    }


@wfr.activity(name="seal-manifest")
def seal_manifest(ctx: WorkflowActivityContext, allocated: dict) -> dict:
    """Seal the district manifest with its manifest ID."""
    district = str(allocated["district"])
    return {
        "district": district,
        "households": int(allocated["households"]),
        "sleighLoads": int(allocated["sleighLoads"]),
        "manifestId": f"MAN-{district}",
    }
