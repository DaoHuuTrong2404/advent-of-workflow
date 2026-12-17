from datetime import timedelta

from dapr.ext.workflow import DaprWorkflowContext, RetryPolicy

from activities import check_airspace, plan_region
from runtime import wfr

AIRSPACE_RETRY_POLICY = RetryPolicy(
    first_retry_interval=timedelta(seconds=1),
    max_number_of_attempts=3,
    backoff_coefficient=2.0,
    max_retry_interval=timedelta(seconds=5),
)


@wfr.workflow(name="plan-region-workflow")
def plan_region_workflow(ctx: DaprWorkflowContext, region_input: dict):
    """Child workflow that plans a single region using the plan-region activity."""
    result = yield ctx.call_activity(
        plan_region,
        input={"region": str(region_input["region"])},
    )
    return result


@wfr.workflow(name="route-planner-v2")
def route_planner_v2(ctx: DaprWorkflowContext, payload: dict):
    """Wait for dispatch, plan each region via child workflows, and check airspace with retries."""
    yield ctx.wait_for_external_event("dispatch")

    route_id = str(payload["routeId"])
    planned: list[dict] = []
    for region in list(payload["regions"]):
        result = yield ctx.call_child_workflow(
            plan_region_workflow,
            input={"region": str(region)},
        )
        planned.append(result)

    airspace = yield ctx.call_activity(
        check_airspace,
        input={
            "instanceId": ctx.instance_id,
            "routeId": route_id,
            "regions": [item["region"] for item in planned],
        },
        retry_policy=AIRSPACE_RETRY_POLICY,
    )

    return {
        "routeId": route_id,
        "version": "v2",
        "regions": planned,
        "airspace": airspace,
        "totalLegs": sum(int(item["legs"]) for item in planned),
    }
