import argparse
from contextlib import suppress
from datetime import datetime, timezone
import json
import os
import signal
import sys
import threading
import time
from typing import Any

import grpc
from dapr.clients import DaprClient
from dapr.ext.workflow import DaprWorkflowClient

from activities import STATE_STORE_NAME
from runtime import wfr

DEFAULT_INPUT = {
    "routeId": "R-9",
    "regions": ["north", "east"],
}


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _close_client(client: DaprWorkflowClient) -> None:
    close_fn = getattr(client, "close", None)
    if callable(close_fn):
        with suppress(Exception):
            close_fn()


def _write_json(path: str, payload: dict[str, Any]) -> None:
    if not path:
        return
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, indent=2)


def wait_for_sidecar_ready(client: DaprWorkflowClient, timeout_s: int = 30) -> None:
    """Wait until the Dapr sidecar workflow endpoint accepts requests."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            client.get_workflow_state("__probe__")
            return
        except Exception as exc:  # noqa: BLE001
            msg = str(exc).lower()
            if "not found" in msg or "no such instance" in msg or "not_found" in msg:
                return
            time.sleep(0.5)
    raise TimeoutError(f"Dapr workflow sidecar was not ready within {timeout_s}s")


def _safe_history(client: DaprWorkflowClient, instance_id: str) -> dict[str, Any]:
    try:
        events = client.get_workflow_history(instance_id)
    except grpc.RpcError as exc:
        return {
            "historyUnavailable": True,
            "code": str(exc.code()),
            "error": exc.details() or str(exc),
            "events": [],
        }
    except Exception as exc:  # noqa: BLE001
        return {
            "historyUnavailable": True,
            "error": str(exc),
            "events": [],
        }
    serialized = [
        {
            "eventId": int(e.event_id),
            "eventType": str(getattr(e.event_type, "value", e.event_type)),
            "name": getattr(e, "name", None),
            "timestamp": e.timestamp.isoformat()
            if getattr(e, "timestamp", None)
            else None,
        }
        for e in events
    ]
    return {"historyUnavailable": False, "events": serialized}


def wait_until_running(
    client: DaprWorkflowClient, instance_id: str, timeout_s: int = 30
) -> dict[str, Any]:
    """Wait until the workflow enters RUNNING and parks at wait_for_external_event."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            state = client.get_workflow_state(instance_id, fetch_payloads=True)
            if state is not None and state.runtime_status.name == "RUNNING":
                # Allow the first workflow turn to park on 'dispatch' in the state store.
                time.sleep(1.5)
                hist = _safe_history(client, instance_id)
                return {
                    "instanceId": state.instance_id,
                    "runtimeStatus": state.runtime_status.name,
                    "history": hist,
                }
        except grpc.RpcError:
            pass
        time.sleep(0.5)
    raise TimeoutError(f"Workflow {instance_id} did not reach RUNNING within {timeout_s}s")


def _read_airspace_attempts(instance_id: str) -> int:
    state_key = f"check-airspace-{instance_id}"
    with DaprClient() as client:
        res = client.get_state(STATE_STORE_NAME, state_key)
        if not res.data:
            return 0
        return int(res.data.decode("utf-8"))


def run_start_v1(args: argparse.Namespace) -> dict[str, Any]:
    """Phase 1: start v1-only app, launch one route-planner-v1 instance, leave waiting for dispatch."""
    import workflow_v1  # noqa: F401 — register ONLY v1 workflow in phase 1

    v1_id = (
        args.instance_id
        or f"ch09-v1-{datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S')}"
    )

    wfr.start()
    client = DaprWorkflowClient()
    try:
        wait_for_sidecar_ready(client)
        scheduled_id = client.schedule_new_workflow(
            workflow="route-planner-v1",
            input=DEFAULT_INPUT,
            instance_id=v1_id,
        )
        running_info = wait_until_running(client, scheduled_id)
        started_at = _utc_now()
        payload = {
            "instanceId": scheduled_id,
            "workflowName": "route-planner-v1",
            "runtimeStatus": running_info["runtimeStatus"],
            "startedAt": started_at,
            "input": DEFAULT_INPUT,
            "history": running_info["history"],
        }
        print(json.dumps(payload, indent=2), flush=True)
        _write_json(args.output_file, payload)
        return payload
    finally:
        _close_client(client)
        wfr.shutdown()


def run_upgrade_and_dispatch(
    args: argparse.Namespace, stop_event: threading.Event
) -> dict[str, Any]:
    """Phase 2: restart with v1 untouched + v2 side by side, start v2, then dispatch both."""
    import workflow  # noqa: F401 — registers route-planner-v1 untouched + v2 side by side

    v1_id = args.v1_id
    v2_id = (
        args.v2_id
        or f"ch09-v2-{datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S')}"
    )

    wfr.start()
    v2_app_started_at = _utc_now()
    client = DaprWorkflowClient()
    try:
        wait_for_sidecar_ready(client)

        v1_state_before = client.get_workflow_state(v1_id, fetch_payloads=True)
        if v1_state_before is None or v1_state_before.runtime_status.name != "RUNNING":
            status_name = (
                v1_state_before.runtime_status.name if v1_state_before else "MISSING"
            )
            raise RuntimeError(
                f"Expected in-flight v1 instance {v1_id} to remain RUNNING across restart, got {status_name}"
            )

        scheduled_v2 = client.schedule_new_workflow(
            workflow="route-planner-v2",
            input=DEFAULT_INPUT,
            instance_id=v2_id,
        )
        wait_until_running(client, scheduled_v2)
        v2_started_at = _utc_now()

        v1_dispatched_at = _utc_now()
        client.raise_workflow_event(v1_id, "dispatch", data=None)

        v2_dispatched_at = _utc_now()
        client.raise_workflow_event(scheduled_v2, "dispatch", data=None)

        v1_final = client.wait_for_workflow_completion(v1_id, timeout_in_seconds=90)
        v2_final = client.wait_for_workflow_completion(
            scheduled_v2, timeout_in_seconds=90
        )

        if v1_final is None or v1_final.runtime_status.name != "COMPLETED":
            raise RuntimeError(
                f"v1 workflow {v1_id} failed to complete: {getattr(v1_final, 'runtime_status', None)}"
            )
        if v2_final is None or v2_final.runtime_status.name != "COMPLETED":
            raise RuntimeError(
                f"v2 workflow {scheduled_v2} failed to complete: {getattr(v2_final, 'runtime_status', None)}"
            )

        v1_out = json.loads(v1_final.serialized_output)
        v2_out = json.loads(v2_final.serialized_output)

        assert v1_out.get("version") == "v1", f"Unexpected v1 version: {v1_out}"
        assert v1_out.get("totalLegs") == 7, f"Unexpected v1 totalLegs: {v1_out}"
        assert v2_out.get("version") == "v2", f"Unexpected v2 version: {v2_out}"
        assert v2_out.get("airspace") == "clear", f"Unexpected v2 airspace: {v2_out}"
        assert v2_out.get("totalLegs") == 7, f"Unexpected v2 totalLegs: {v2_out}"

        airspace_attempts = _read_airspace_attempts(scheduled_v2)
        assert (
            airspace_attempts == 2
        ), f"Expected persisted check-airspace attempt count 2, got {airspace_attempts}"

        v1_history = _safe_history(client, v1_id)
        v2_history = _safe_history(client, scheduled_v2)

        payload = {
            "timeline": {
                "v2AppStartedAt": v2_app_started_at,
                "v2StartedAt": v2_started_at,
                "v1DispatchedAt": v1_dispatched_at,
                "v2DispatchedAt": v2_dispatched_at,
            },
            "v1": {
                "instanceId": v1_id,
                "workflowName": "route-planner-v1",
                "runtimeStatus": v1_final.runtime_status.name,
                "output": v1_out,
                "history": v1_history,
            },
            "v2": {
                "instanceId": scheduled_v2,
                "workflowName": "route-planner-v2",
                "runtimeStatus": v2_final.runtime_status.name,
                "airspaceAttempts": airspace_attempts,
                "output": v2_out,
                "history": v2_history,
            },
        }
        _write_json(args.output_file, payload)
        print(json.dumps(payload, indent=2), flush=True)

        if args.hold_until_file:
            hold_deadline = time.monotonic() + 240.0
            while not stop_event.is_set() and time.monotonic() < hold_deadline:
                if os.path.exists(args.hold_until_file):
                    break
                stop_event.wait(0.5)
        elif args.hold_seconds > 0:
            stop_event.wait(args.hold_seconds)

        return payload
    finally:
        _close_client(client)
        wfr.shutdown()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Challenge 09: Firmware Upgrade, Engines Running"
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p1 = sub.add_parser("start-v1", help="Start v1-only app and park v1 on dispatch")
    p1.add_argument("--instance-id", default="")
    p1.add_argument("--output-file", default="")

    p2 = sub.add_parser(
        "upgrade-and-dispatch",
        help="Restart app with v1 + v2 side by side, start v2, and dispatch both",
    )
    p2.add_argument("--v1-id", required=True)
    p2.add_argument("--v2-id", default="")
    p2.add_argument("--output-file", default="")
    p2.add_argument("--hold-until-file", default="")
    p2.add_argument("--hold-seconds", type=int, default=0)

    return parser


def main() -> None:
    stop_event = threading.Event()

    def _handle_sig(_signum: int, _frame: Any) -> None:
        stop_event.set()

    signal.signal(signal.SIGTERM, _handle_sig)
    signal.signal(signal.SIGINT, _handle_sig)

    args = build_parser().parse_args()
    if args.command == "start-v1":
        run_start_v1(args)
    elif args.command == "upgrade-and-dispatch":
        run_upgrade_and_dispatch(args, stop_event)


if __name__ == "__main__":
    main()
