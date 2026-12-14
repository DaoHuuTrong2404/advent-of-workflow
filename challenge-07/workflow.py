from datetime import timedelta
from dapr.ext.workflow import DaprWorkflowContext, RetryPolicy
from runtime import wfr
from activities import (
    reserve_stock,
    reserve_wrapping_line,
    reserve_sleigh_bay,
    assign_pilot,
    release_sleigh_bay,
    release_wrapping_line,
    release_stock,
)

RESERVATION_RETRY_POLICY = RetryPolicy(
    first_retry_interval=timedelta(seconds=1),
    max_number_of_attempts=3,
    backoff_coefficient=2.0,
    max_retry_interval=timedelta(seconds=5),
)


@wfr.workflow(name="sleigh-bay-rollback")
def sleigh_bay_rollback(ctx: DaprWorkflowContext, booking: dict):
    """Execute four sequential reservations with retries and compensate in reverse on failure."""
    completed_steps: list[str] = []
    compensations_stack: list[tuple[str, object]] = []
    current_step = "reserve-stock"

    try:
        current_step = "reserve-stock"
        yield ctx.call_activity(
            reserve_stock,
            input=booking,
            retry_policy=RESERVATION_RETRY_POLICY,
        )
        completed_steps.append("reserve-stock")
        compensations_stack.append(("release-stock", release_stock))

        current_step = "reserve-wrapping-line"
        yield ctx.call_activity(
            reserve_wrapping_line,
            input=booking,
            retry_policy=RESERVATION_RETRY_POLICY,
        )
        completed_steps.append("reserve-wrapping-line")
        compensations_stack.append(("release-wrapping-line", release_wrapping_line))

        current_step = "reserve-sleigh-bay"
        yield ctx.call_activity(
            reserve_sleigh_bay,
            input=booking,
            retry_policy=RESERVATION_RETRY_POLICY,
        )
        completed_steps.append("reserve-sleigh-bay")
        compensations_stack.append(("release-sleigh-bay", release_sleigh_bay))

        current_step = "assign-pilot"
        yield ctx.call_activity(
            assign_pilot,
            input=booking,
            retry_policy=RESERVATION_RETRY_POLICY,
        )
        completed_steps.append("assign-pilot")

        return {
            "bookingId": booking["bookingId"],
            "status": "booked",
            "completedSteps": completed_steps,
            "compensations": [],
            "compensationsRun": 0,
        }
    except Exception:  # noqa: BLE001 — compensate completed steps after retry exhaustion
        compensations_ran: list[str] = []
        for comp_name, comp_activity in reversed(compensations_stack):
            yield ctx.call_activity(comp_activity, input=booking)
            compensations_ran.append(comp_name)

        return {
            "bookingId": booking["bookingId"],
            "status": "compensated",
            "failedStep": current_step,
            "completedSteps": completed_steps,
            "compensations": compensations_ran,
            "compensationsRun": len(compensations_ran),
        }
