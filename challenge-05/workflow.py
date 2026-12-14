import dapr.ext.workflow as wf
from dapr.ext.workflow import DaprWorkflowContext
from runtime import wfr
from activities import load_roster, allocate_capacity, seal_manifest


@wfr.workflow(name="district-plan-child")
def district_plan_child(ctx: DaprWorkflowContext, district_input: dict):
    """Plan a single district through three sequential activities."""
    rostered = yield ctx.call_activity(load_roster, input=district_input)
    allocated = yield ctx.call_activity(allocate_capacity, input=rostered)
    sealed = yield ctx.call_activity(seal_manifest, input=allocated)
    return sealed


@wfr.workflow(name="the-district-relay")
def the_district_relay(ctx: DaprWorkflowContext, plan: dict):
    """Run one child workflow per district and aggregate the station-wide delivery plan."""
    child_tasks = [
        ctx.call_child_workflow(
            district_plan_child,
            input=district,
            instance_id=f"{ctx.instance_id}-{district['district']}",
        )
        for district in plan["districts"]
    ]
    district_plans = yield wf.when_all(child_tasks)

    total_households = sum(int(item["households"]) for item in district_plans)
    total_sleigh_loads = sum(int(item["sleighLoads"]) for item in district_plans)

    return {
        "planId": plan["planId"],
        "districts": district_plans,
        "totalHouseholds": total_households,
        "totalSleighLoads": total_sleigh_loads,
    }
