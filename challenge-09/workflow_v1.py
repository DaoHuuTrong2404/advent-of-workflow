from dapr.ext.workflow import DaprWorkflowContext

from activities import plan_region
from runtime import wfr


@wfr.workflow(name="route-planner-v1")
def route_planner_v1(ctx: DaprWorkflowContext, payload: dict):
    """Wait for dispatch, then plan each region sequentially via activities (v1 untouched)."""
    yield ctx.wait_for_external_event("dispatch")

    route_id = str(payload["routeId"])
    planned: list[dict] = []
    for region in list(payload["regions"]):
        result = yield ctx.call_activity(
            plan_region,
            input={"region": str(region)},
        )
        planned.append(result)

    return {
        "routeId": route_id,
        "version": "v1",
        "regions": planned,
        "totalLegs": sum(int(item["legs"]) for item in planned),
    }
