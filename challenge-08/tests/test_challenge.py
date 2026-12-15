from datetime import datetime, timedelta, timezone
from http.server import ThreadingHTTPServer
import json
import sys
import threading
import urllib.error
import urllib.request
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app import MissionControlService, make_handler
from workflow import launch_stage, mission_control_launch


class FakeTask:
    def __init__(self, kind: str, **kwargs):
        self.kind = kind
        self.kwargs = kwargs


class FakeContext:
    def __init__(self, decisions: dict[str, dict]):
        self.child_calls: list[tuple[str, dict]] = []
        self.timers: list[timedelta] = []
        self.events_waited: list[str] = []
        self.decisions = decisions

    def call_child_workflow(self, wf, *, input=None):
        name = getattr(wf, "__name__", str(wf))
        self.child_calls.append((name, input))
        return FakeTask("child", wf=wf, input=input)

    def create_timer(self, delay: timedelta):
        self.timers.append(delay)
        return FakeTask("timer", delay=delay)

    def wait_for_external_event(self, event_name: str):
        self.events_waited.append(event_name)
        return FakeTask("event", name=event_name)


def _drive_mission_workflow(payload: dict, decision: dict) -> tuple[dict, FakeContext]:
    ctx = FakeContext({"go-no-go": decision})
    gen = mission_control_launch.__wrapped__(ctx, payload)
    next_send = None
    while True:
        try:
            task = gen.send(next_send)
        except StopIteration as stop:
            return stop.value, ctx
        if task.kind == "child":
            next_send = launch_stage.__wrapped__(ctx, task.kwargs["input"])
        elif task.kind == "timer":
            next_send = None
        elif task.kind == "event":
            next_send = ctx.decisions[task.kwargs["name"]]
        else:
            raise AssertionError(f"Unexpected task {task.kind}")


def test_launch_stage_child_workflow():
    res = launch_stage.__wrapped__(None, {"stage": "fuel"})
    assert res == {"stage": "fuel", "status": "complete"}


def test_mission_control_go_runs_children_timers_and_ignite():
    payload = {
        "missionId": "XMAS-26",
        "stages": ["fuel", "align-gyros", "warm-engines"],
        "holdSeconds": 30,
    }
    out, ctx = _drive_mission_workflow(payload, {"decision": "go"})
    assert out["missionId"] == "XMAS-26"
    assert out["status"] == "launched"
    assert out["stagesCompleted"] == 4
    assert [c[1]["stage"] for c in ctx.child_calls] == [
        "fuel",
        "align-gyros",
        "warm-engines",
        "ignite",
    ]
    assert ctx.timers == [timedelta(seconds=30), timedelta(seconds=30)]
    assert ctx.events_waited == ["go-no-go"]


def test_mission_control_no_go_scrubs_without_ignite():
    payload = {
        "missionId": "XMAS-26",
        "stages": ["fuel", "align-gyros", "warm-engines"],
        "holdSeconds": 15,
    }
    out, ctx = _drive_mission_workflow(payload, {"decision": "no-go"})
    assert out["status"] == "scrubbed"
    assert out["stagesCompleted"] == 3
    assert [c[1]["stage"] for c in ctx.child_calls] == [
        "fuel",
        "align-gyros",
        "warm-engines",
    ]


class FakeDaprClient:
    def __init__(self):
        self.calls: list[tuple] = []

    def schedule_new_workflow(self, workflow, *, input=None, instance_id=None):
        self.calls.append(
            (
                "schedule",
                getattr(workflow, "__name__", str(workflow)),
                input,
                instance_id,
            )
        )
        return instance_id or "launch-001"

    def get_workflow_state(self, instance_id: str, *, fetch_payloads: bool = True):
        self.calls.append(("state", instance_id))
        if instance_id == "purged-id":
            return None
        return SimpleNamespace(
            instance_id=instance_id,
            name="mission-control-launch",
            runtime_status=SimpleNamespace(name="COMPLETED"),
            serialized_input='{"missionId": "XMAS-26"}',
            serialized_output='{"status": "launched", "stagesCompleted": 4}',
            created_at=datetime(2026, 12, 15, 8, 40, 0, tzinfo=timezone.utc),
            last_updated_at=datetime(2026, 12, 15, 8, 41, 0, tzinfo=timezone.utc),
        )

    def get_workflow_history(self, instance_id: str):
        self.calls.append(("history", instance_id))
        return [
            SimpleNamespace(
                event_id=7,
                event_type=SimpleNamespace(value="subOrchestrationCreated"),
                is_rerunnable=True,
                name="launch-stage",
                timestamp=datetime(2026, 12, 15, 8, 40, 5, tzinfo=timezone.utc),
            )
        ]

    def pause_workflow(self, instance_id: str):
        self.calls.append(("pause", instance_id))

    def resume_workflow(self, instance_id: str):
        self.calls.append(("resume", instance_id))

    def terminate_workflow(self, instance_id: str, *, output=None):
        self.calls.append(("terminate", instance_id, output))

    def raise_workflow_event(self, instance_id: str, event_name: str, *, data=None):
        self.calls.append(("raise", instance_id, event_name, data))

    def rerun_workflow_from_event(
        self, instance_id: str, event_id: int, *, new_instance_id=None
    ):
        self.calls.append(("rerun", instance_id, event_id, new_instance_id))
        return new_instance_id or f"{instance_id}-rerun"

    def purge_workflow(self, instance_id: str, *, recursive: bool = True):
        self.calls.append(("purge", instance_id, recursive))


def _req(
    base: str, method: str, path: str, body: dict | None = None
) -> tuple[int, dict]:
    raw = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(
        f"{base}{path}",
        data=raw,
        method=method,
        headers={"Content-Type": "application/json"} if raw is not None else {},
    )
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as err:
        return err.code, json.loads(err.read().decode("utf-8"))


def test_http_async_and_management_routes():
    fake_client = FakeDaprClient()
    service = MissionControlService(client_factory=lambda: fake_client)
    server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(service))
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{port}"
    try:
        code, data = _req(
            base,
            "POST",
            "/launches",
            {
                "missionId": "XMAS-26",
                "stages": ["fuel", "align-gyros", "warm-engines"],
                "holdSeconds": 30,
            },
        )
        assert code == 202
        assert data == {"instanceId": "launch-001", "statusUrl": "/launches/launch-001"}

        code, data = _req(base, "GET", "/launches/launch-001")
        assert code == 200
        assert data["output"]["stagesCompleted"] == 4

        code, _ = _req(base, "POST", "/launches/launch-001/pause", {})
        assert code == 202
        code, _ = _req(base, "POST", "/launches/launch-001/resume", {})
        assert code == 202
        code, _ = _req(
            base, "POST", "/launches/launch-001/events/go-no-go", {"decision": "go"}
        )
        assert code == 202
        code, hist = _req(base, "GET", "/launches/launch-001/history")
        assert code == 200
        assert hist["events"][0]["isRerunnable"] is True

        code, rr = _req(base, "POST", "/launches/launch-001/rerun", {"eventId": 7})
        assert code == 202
        assert rr["instanceId"] == "launch-001-rerun"

        code, _ = _req(
            base, "POST", "/launches/launch-001/terminate", {"reason": "test"}
        )
        assert code == 202
        code, _ = _req(base, "DELETE", "/launches/launch-001")
        assert code == 200
        code, _ = _req(base, "GET", "/launches/purged-id")
        assert code == 404
    finally:
        server.shutdown()
        server.server_close()

    actions = [c[0] for c in fake_client.calls]
    assert actions == [
        "schedule",
        "state",
        "pause",
        "resume",
        "raise",
        "history",
        "rerun",
        "terminate",
        "purge",
        "state",
    ]
