from dapr.clients import DaprClient
from dapr.ext.workflow import WorkflowActivityContext
from runtime import wfr

STATE_STORE_NAME = "statestore"


class SupplierClosedError(Exception):
    """Non-retryable error raised when the replacement supplier is closed."""


@wfr.activity(name="test-tube")
def test_tube(ctx: WorkflowActivityContext, request: dict) -> dict:
    """Test one vacuum tube, tracking cumulative attempts in the Dapr state store."""
    instance_id = str(request["instanceId"])
    tube_id = str(request["tubeId"])
    fail_first = int(request["failFirst"])
    state_key = f"{instance_id}-{tube_id}"

    with DaprClient() as client:
        existing = client.get_state(STATE_STORE_NAME, state_key)
        prior_attempts = int(existing.data.decode("utf-8")) if existing.data else 0
        attempt = prior_attempts + 1
        client.save_state(STATE_STORE_NAME, state_key, str(attempt))

    if attempt <= fail_first:
        raise RuntimeError(f"Tube {tube_id} flickered on attempt {attempt}")

    return {
        "tubeId": tube_id,
        "attempts": attempt,
    }


@wfr.activity(name="order-replacement")
def order_replacement(ctx: WorkflowActivityContext, order_request: dict) -> dict:
    """Order replacement tubes from supplier, failing fast if supplier is closed."""
    supplier = str(order_request.get("supplier", ""))
    worn_tubes = list(order_request.get("wornTubes", []))
    if supplier == "closed":
        raise SupplierClosedError("supplier closed")
    return {
        "status": "ordered",
        "supplier": supplier,
        "tubes": worn_tubes,
    }
