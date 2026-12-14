from datetime import timedelta
from dapr.ext.workflow import DaprWorkflowContext
from runtime import wfr
from activities import read_telemetry

MONITOR_INTERVAL = timedelta(seconds=2)
HEART_RATE_THRESHOLD = 85
HARNESS_TENSION_THRESHOLD = 400


@wfr.workflow(name="reindeer-telemetry-array")
def reindeer_telemetry_array(ctx: DaprWorkflowContext, state: dict):
    """Run one telemetry monitoring cycle per generation and continue-as-new until ready."""
    reindeer = str(state["reindeer"])
    cycle = int(state["cycle"])
    cycle_budget = int(state["cycleBudget"])
    alerts = list(state.get("alerts", []))

    reading = yield ctx.call_activity(
        read_telemetry,
        input={"reindeer": reindeer, "cycle": cycle},
    )

    if int(reading["heartRate"]) > HEART_RATE_THRESHOLD:
        alerts.append(
            {"cycle": cycle, "metric": "heartRate", "value": int(reading["heartRate"])}
        )
    if int(reading["harnessTension"]) > HARNESS_TENSION_THRESHOLD:
        alerts.append(
            {
                "cycle": cycle,
                "metric": "harnessTension",
                "value": int(reading["harnessTension"]),
            }
        )

    if bool(reading["flightReady"]):
        return {
            "reindeer": reindeer,
            "status": "flight-ready",
            "cyclesRun": cycle,
            "alerts": alerts,
            "alertCount": len(alerts),
        }

    if cycle >= cycle_budget:
        return {
            "reindeer": reindeer,
            "status": "budget-exhausted",
            "cyclesRun": cycle,
            "alerts": alerts,
            "alertCount": len(alerts),
        }

    yield ctx.create_timer(MONITOR_INTERVAL)
    ctx.continue_as_new(
        {
            "reindeer": reindeer,
            "cycle": cycle + 1,
            "cycleBudget": cycle_budget,
            "alerts": alerts,
        }
    )
    return None
