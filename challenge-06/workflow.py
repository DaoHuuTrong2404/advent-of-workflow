from datetime import timedelta
import dapr.ext.workflow as wf
from dapr.ext.workflow import DaprWorkflowContext, RetryPolicy
from runtime import wfr
from activities import test_tube, order_replacement

TUBE_RETRY_POLICY = RetryPolicy(
    first_retry_interval=timedelta(seconds=1),
    max_number_of_attempts=3,
    backoff_coefficient=2.0,
    max_retry_interval=timedelta(seconds=5),
)


@wfr.workflow(name="vacuum-tube-failure")
def vacuum_tube_failure(ctx: DaprWorkflowContext, bank: dict):
    """Test all tubes in parallel with retries, then attempt replacement without retries."""
    tube_tasks = [
        ctx.call_activity(
            test_tube,
            input={
                "instanceId": ctx.instance_id,
                "tubeId": tube["tubeId"],
                "failFirst": tube["failFirst"],
            },
            retry_policy=TUBE_RETRY_POLICY,
        )
        for tube in bank["tubes"]
    ]
    tube_results = yield wf.when_all(tube_tasks)

    worn_tubes = [item["tubeId"] for item in tube_results if int(item["attempts"]) > 1]
    total_attempts = sum(int(item["attempts"]) for item in tube_results)

    try:
        replacement_order = yield ctx.call_activity(
            order_replacement,
            input={
                "wornTubes": worn_tubes,
                "supplier": bank["supplier"],
            },
        )
    except Exception as exc:  # noqa: BLE001 — expected non-retryable supplier failure
        reason = "supplier closed" if "supplier closed" in str(exc) else str(exc)
        replacement_order = {
            "status": "failed",
            "reason": reason,
        }

    return {
        "bankId": bank["bankId"],
        "tubes": tube_results,
        "totalAttempts": total_attempts,
        "wornTubes": worn_tubes,
        "wornCount": len(worn_tubes),
        "replacementOrder": replacement_order,
    }
