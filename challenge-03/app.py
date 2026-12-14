import argparse
import json
import os
import time
from datetime import datetime, timezone
from dapr.ext.workflow import DaprWorkflowClient

from runtime import wfr
from workflow import nice_list_terminal

DEFAULT_INPUT = {
    "childId": "C-104",
    "child": "Bo",
    "deeds": [
        {"deed": "shared sledge", "points": 20},
        {"deed": "fed reindeer", "points": 15},
        {"deed": "snowball at elf", "points": -10},
        {"deed": "tidied workshop", "points": 25},
    ],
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


def run_operator_path(client: DaprWorkflowClient, instance_id: str) -> dict:
    """Run A: raise the operator verdict event before the durable timer expires."""
    scheduled_id = client.schedule_new_workflow(
        workflow=nice_list_terminal,
        input=DEFAULT_INPUT,
        instance_id=instance_id,
    )
    time.sleep(3)
    client.raise_workflow_event(
        instance_id=scheduled_id,
        event_name="verdict",
        data={"verdict": "naughty"},
    )
    state = client.wait_for_workflow_completion(
        instance_id=scheduled_id,
        timeout_in_seconds=60,
    )
    return {
        "instanceId": scheduled_id,
        "runtimeStatus": state.runtime_status.name,
        "output": json.loads(state.serialized_output),
    }


def run_timeout_path(client: DaprWorkflowClient, instance_id: str) -> dict:
    """Run B: raise nothing and allow the durable timer to apply the default verdict."""
    scheduled_id = client.schedule_new_workflow(
        workflow=nice_list_terminal,
        input=DEFAULT_INPUT,
        instance_id=instance_id,
    )
    state = client.wait_for_workflow_completion(
        instance_id=scheduled_id,
        timeout_in_seconds=60,
    )
    return {
        "instanceId": scheduled_id,
        "runtimeStatus": state.runtime_status.name,
        "output": json.loads(state.serialized_output),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Challenge 03: The Nice List Terminal")
    parser.add_argument("--mode", choices=["both", "run-a", "run-b"], default="both")
    parser.add_argument("--instance-prefix", default="")
    parser.add_argument("--output-file", default="")
    parser.add_argument("--hold-seconds", type=int, default=0)
    args = parser.parse_args()

    prefix = (
        args.instance_prefix
        or f"ch03-{datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S')}"
    )

    wfr.start()
    try:
        time.sleep(2)
        client = DaprWorkflowClient()
        wait_for_sidecar_ready(client)

        results: dict = {}
        if args.mode in ("both", "run-a"):
            results["runA"] = run_operator_path(client, f"{prefix}-run-a")
        if args.mode in ("both", "run-b"):
            results["runB"] = run_timeout_path(client, f"{prefix}-run-b")

        print(json.dumps(results, indent=2))
        if args.output_file:
            os.makedirs(os.path.dirname(args.output_file) or ".", exist_ok=True)
            with open(args.output_file, "w", encoding="utf-8") as fh:
                json.dump(results, fh, indent=2)
        if args.hold_seconds > 0:
            time.sleep(args.hold_seconds)
    finally:
        wfr.shutdown()


if __name__ == "__main__":
    main()
