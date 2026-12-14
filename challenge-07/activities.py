from dapr.ext.workflow import WorkflowActivityContext
from runtime import wfr


@wfr.activity(name="reserve-stock")
def reserve_stock(ctx: WorkflowActivityContext, booking: dict) -> dict:
    """Reserve toy stock from the warehouse."""
    return {
        "step": "reserve-stock",
        "bookingId": booking["bookingId"],
        "toy": booking["toy"],
        "quantity": booking["quantity"],
    }


@wfr.activity(name="reserve-wrapping-line")
def reserve_wrapping_line(ctx: WorkflowActivityContext, booking: dict) -> dict:
    """Reserve a slot on the wrapping line."""
    return {
        "step": "reserve-wrapping-line",
        "bookingId": booking["bookingId"],
        "wrappingLine": booking["wrappingLine"],
    }


@wfr.activity(name="reserve-sleigh-bay")
def reserve_sleigh_bay(ctx: WorkflowActivityContext, booking: dict) -> dict:
    """Reserve a sleigh bay."""
    return {
        "step": "reserve-sleigh-bay",
        "bookingId": booking["bookingId"],
        "sleighBay": booking["sleighBay"],
    }


@wfr.activity(name="assign-pilot")
def assign_pilot(ctx: WorkflowActivityContext, booking: dict) -> dict:
    """Assign a pilot to the sleigh run, failing if the pilot is unavailable."""
    if not bool(booking.get("pilotAvailable", False)):
        raise RuntimeError(f"Pilot {booking['pilot']} is unavailable")
    return {
        "step": "assign-pilot",
        "bookingId": booking["bookingId"],
        "pilot": booking["pilot"],
    }


@wfr.activity(name="release-sleigh-bay")
def release_sleigh_bay(ctx: WorkflowActivityContext, booking: dict) -> dict:
    """Release the reserved sleigh bay."""
    return {
        "step": "release-sleigh-bay",
        "bookingId": booking["bookingId"],
        "sleighBay": booking["sleighBay"],
    }


@wfr.activity(name="release-wrapping-line")
def release_wrapping_line(ctx: WorkflowActivityContext, booking: dict) -> dict:
    """Release the reserved wrapping line slot."""
    return {
        "step": "release-wrapping-line",
        "bookingId": booking["bookingId"],
        "wrappingLine": booking["wrappingLine"],
    }


@wfr.activity(name="release-stock")
def release_stock(ctx: WorkflowActivityContext, booking: dict) -> dict:
    """Release the reserved toy stock back to warehouse inventory."""
    return {
        "step": "release-stock",
        "bookingId": booking["bookingId"],
        "toy": booking["toy"],
        "quantity": booking["quantity"],
    }
