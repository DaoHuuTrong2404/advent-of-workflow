import json
from datetime import timedelta
from dapr.ext.workflow import DaprWorkflowContext
from runtime import wfr


@wfr.workflow(name="launch-stage")
def launch_stage(ctx: DaprWorkflowContext, stage_input: dict):
    """Execute a single launch stage child workflow and return completion status."""
    stage_name = str(stage_input["stage"])
    return {
        "stage": stage_name,
        "status": "complete",
    }


@wfr.workflow(name="mission-control-launch")
def mission_control_launch(ctx: DaprWorkflowContext, payload: dict):
    """Run staged launch child workflows with durable holds and wait for go-no-go before ignite."""
    mission_id = str(payload.get("missionId", "XMAS-26"))
    stages = list(payload.get("stages", ["fuel", "align-gyros", "warm-engines"]))
    hold_seconds = int(payload.get("holdSeconds", 30))

    completed_stages: list[dict] = []
    for idx, stage_name in enumerate(stages):
        stage_result = yield ctx.call_child_workflow(
            launch_stage,
            input={"stage": str(stage_name)},
        )
        completed_stages.append(stage_result)

        if idx < len(stages) - 1 and hold_seconds > 0:
            yield ctx.create_timer(timedelta(seconds=hold_seconds))

    raw_decision = yield ctx.wait_for_external_event("go-no-go")
    if isinstance(raw_decision, str):
        raw_decision = json.loads(raw_decision)
    decision = (
        str(raw_decision.get("decision", "")).strip().lower()
        if isinstance(raw_decision, dict)
        else ""
    )

    if decision == "go":
        ignite_result = yield ctx.call_child_workflow(
            launch_stage,
            input={"stage": "ignite"},
        )
        completed_stages.append(ignite_result)
        return {
            "missionId": mission_id,
            "status": "launched",
            "decision": "go",
            "stages": completed_stages,
            "stagesCompleted": len(completed_stages),
        }

    return {
        "missionId": mission_id,
        "status": "scrubbed",
        "decision": decision or "no-go",
        "stages": completed_stages,
        "stagesCompleted": len(completed_stages),
    }
