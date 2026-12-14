import argparse
import json
import os
import time
from datetime import datetime, timezone
from dapr.ext.workflow import DaprWorkflowClient

from runtime import wfr
from workflow import reindeer_telemetry_array

DEFAULT_INPUT = {
    "reindeer": "Comet",
    "cycle": 1,
    "cycleBudget": 6,
    "alerts": [],
}


def wait_for_sidecar_ready(client: DaprWorkflowClient, timeout_s: int = 20) -> None:
    """Wait briefly for the Dapr sidecar gRPC workflow endpoint to accept requests."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            client.get_workflow_state("__probe__")
            return
        except Exception as exc:  # noqa: BLE001
            msg = str(exc)
            if (
                "not found" in msg.lower()
                or "no such instance" in msg.lower()
                or "NOT_FOUND" in msg
            ):
                return
            time.sleep(0.5)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Challenge 04: Reindeer Telemetry Array"
    )
    parser.add_argument("--instance-id", default="")
    parser.add_argument("--output-file", default="")
    parser.add_argument("--hold-seconds", type=int, default=0)
    args = parser.parse_args()

    instance_id = (
        args.instance_id
        or f"ch04-{datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S')}"
    )

    wfr.start()
    try:
        time.sleep(2)
        client = DaprWorkflowClient()
        wait_for_sidecar_ready(client)

        scheduled_id = client.schedule_new_workflow(
            workflow=reindeer_telemetry_array,
            input=DEFAULT_INPUT,
            instance_id=instance_id,
        )
        state = client.wait_for_workflow_completion(
            instance_id=scheduled_id,
            timeout_in_seconds=90,
        )
        result = json.loads(state.serialized_output)
        payload = {
            "instanceId": scheduled_id,
            "runtimeStatus": state.runtime_status.name,
            "output": result,
        }
        print(json.dumps(payload, indent=2))
        if args.output_file:
            os.makedirs(os.path.dirname(args.output_file) or ".", exist_ok=True)
            with open(args.output_file, "w", encoding="utf-8") as fh:
                json.dump(payload, fh, indent=2)
        if args.hold_seconds > 0:
            time.sleep(args.hold_seconds)
    finally:
        wfr.shutdown()


if __name__ == "__main__":
    main()
