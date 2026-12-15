import argparse
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import signal
import sys
import time
from typing import Any, Callable, Optional
from urllib.parse import unquote, urlparse

import grpc
from dapr.ext.workflow import DaprWorkflowClient

from runtime import wfr
from workflow import mission_control_launch

DEFAULT_LAUNCH_INPUT = {
    "missionId": "XMAS-26",
    "stages": ["fuel", "align-gyros", "warm-engines"],
    "holdSeconds": 30,
}


def wait_for_sidecar_ready(client: DaprWorkflowClient, timeout_s: int = 30) -> None:
    """Wait until the Dapr sidecar gRPC workflow endpoint accepts requests."""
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


def _decode_json_field(raw: Optional[str]) -> Any:
    if raw is None or raw == "":
        return None
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return raw


def _serialize_state(state: Any) -> dict[str, Any]:
    return {
        "instanceId": state.instance_id,
        "name": getattr(state, "name", None),
        "runtimeStatus": state.runtime_status.name,
        "input": _decode_json_field(getattr(state, "serialized_input", None)),
        "output": _decode_json_field(getattr(state, "serialized_output", None)),
        "createdAt": state.created_at.isoformat()
        if getattr(state, "created_at", None)
        else None,
        "lastUpdatedAt": (
            state.last_updated_at.isoformat()
            if getattr(state, "last_updated_at", None)
            else None
        ),
    }


def _grpc_status_to_http(exc: grpc.RpcError) -> tuple[int, str]:
    code = exc.code()
    details = exc.details() or str(exc)
    if code == grpc.StatusCode.NOT_FOUND:
        return HTTPStatus.NOT_FOUND, details
    if code == grpc.StatusCode.INVALID_ARGUMENT:
        return HTTPStatus.BAD_REQUEST, details
    if code == grpc.StatusCode.ALREADY_EXISTS:
        return HTTPStatus.CONFLICT, details
    return HTTPStatus.INTERNAL_SERVER_ERROR, details


class MissionControlService:
    """Facade wrapping DaprWorkflowClient for the async Mission Control HTTP API."""

    def __init__(
        self, client_factory: Callable[[], DaprWorkflowClient] = DaprWorkflowClient
    ):
        self._client_factory = client_factory

    def _run_with_client(self, fn: Callable[[DaprWorkflowClient], Any]) -> Any:
        client = self._client_factory()
        try:
            return fn(client)
        finally:
            close_fn = getattr(client, "close", None)
            if callable(close_fn):
                close_fn()

    def start_launch(
        self, body: dict[str, Any]
    ) -> tuple[int, dict[str, Any], dict[str, str]]:
        instance_id = str(body.get("instanceId") or "").strip() or None
        payload = body.get("input") if isinstance(body.get("input"), dict) else body
        if not payload:
            payload = dict(DEFAULT_LAUNCH_INPUT)
        try:
            scheduled_id = self._run_with_client(
                lambda client: client.schedule_new_workflow(
                    workflow=mission_control_launch,
                    input=payload,
                    instance_id=instance_id,
                )
            )
        except grpc.RpcError as exc:
            status, detail = _grpc_status_to_http(exc)
            return status, {"error": detail}, {}
        status_url = f"/launches/{scheduled_id}"
        return (
            HTTPStatus.ACCEPTED,
            {"instanceId": scheduled_id, "statusUrl": status_url},
            {"Location": status_url},
        )

    def get_status(self, instance_id: str) -> tuple[int, dict[str, Any]]:
        try:
            state = self._run_with_client(
                lambda client: client.get_workflow_state(
                    instance_id, fetch_payloads=True
                )
            )
        except grpc.RpcError as exc:
            status, detail = _grpc_status_to_http(exc)
            return status, {"error": detail}
        if state is None:
            return HTTPStatus.NOT_FOUND, {"error": f"Launch {instance_id} not found"}
        return HTTPStatus.OK, _serialize_state(state)

    def get_history(self, instance_id: str) -> tuple[int, dict[str, Any]]:
        try:
            events = self._run_with_client(
                lambda client: client.get_workflow_history(instance_id)
            )
        except grpc.RpcError as exc:
            status, detail = _grpc_status_to_http(exc)
            return status, {"error": detail}
        serialized = [
            {
                "eventId": int(e.event_id),
                "eventType": str(getattr(e.event_type, "value", e.event_type)),
                "isRerunnable": bool(e.is_rerunnable),
                "name": getattr(e, "name", None),
                "timestamp": e.timestamp.isoformat()
                if getattr(e, "timestamp", None)
                else None,
            }
            for e in events
        ]
        return HTTPStatus.OK, {"instanceId": instance_id, "events": serialized}

    def pause(self, instance_id: str) -> tuple[int, dict[str, Any]]:
        try:
            self._run_with_client(lambda client: client.pause_workflow(instance_id))
        except grpc.RpcError as exc:
            status, detail = _grpc_status_to_http(exc)
            return status, {"error": detail}
        return HTTPStatus.ACCEPTED, {"instanceId": instance_id, "action": "paused"}

    def resume(self, instance_id: str) -> tuple[int, dict[str, Any]]:
        try:
            self._run_with_client(lambda client: client.resume_workflow(instance_id))
        except grpc.RpcError as exc:
            status, detail = _grpc_status_to_http(exc)
            return status, {"error": detail}
        return HTTPStatus.ACCEPTED, {"instanceId": instance_id, "action": "resumed"}

    def terminate(
        self, instance_id: str, body: dict[str, Any]
    ) -> tuple[int, dict[str, Any]]:
        reason = body.get("reason") if isinstance(body, dict) else None
        try:
            self._run_with_client(
                lambda client: client.terminate_workflow(instance_id, output=reason)
            )
        except grpc.RpcError as exc:
            status, detail = _grpc_status_to_http(exc)
            return status, {"error": detail}
        return HTTPStatus.ACCEPTED, {"instanceId": instance_id, "action": "terminated"}

    def raise_go_no_go(
        self, instance_id: str, body: dict[str, Any]
    ) -> tuple[int, dict[str, Any]]:
        decision = str((body or {}).get("decision", "")).strip().lower()
        if decision not in ("go", "no-go"):
            return HTTPStatus.BAD_REQUEST, {"error": "decision must be 'go' or 'no-go'"}
        try:
            self._run_with_client(
                lambda client: client.raise_workflow_event(
                    instance_id,
                    "go-no-go",
                    data={"decision": decision},
                )
            )
        except grpc.RpcError as exc:
            status, detail = _grpc_status_to_http(exc)
            return status, {"error": detail}
        return HTTPStatus.ACCEPTED, {
            "instanceId": instance_id,
            "event": "go-no-go",
            "decision": decision,
        }

    def rerun(
        self, instance_id: str, body: dict[str, Any]
    ) -> tuple[int, dict[str, Any]]:
        if "eventId" not in (body or {}) or body["eventId"] is None:
            return HTTPStatus.BAD_REQUEST, {"error": "eventId is required"}
        try:
            event_id = int(body["eventId"])
        except (TypeError, ValueError):
            return HTTPStatus.BAD_REQUEST, {"error": "eventId must be an integer"}
        new_id = str(body.get("newInstanceId") or "").strip() or None
        try:
            rerun_id = self._run_with_client(
                lambda client: client.rerun_workflow_from_event(
                    instance_id,
                    event_id,
                    new_instance_id=new_id,
                )
            )
        except ValueError as exc:
            return HTTPStatus.BAD_REQUEST, {"error": str(exc)}
        except grpc.RpcError as exc:
            status, detail = _grpc_status_to_http(exc)
            return status, {"error": detail}
        return HTTPStatus.ACCEPTED, {
            "sourceInstanceId": instance_id,
            "instanceId": rerun_id,
            "eventId": event_id,
            "statusUrl": f"/launches/{rerun_id}",
        }

    def purge(self, instance_id: str) -> tuple[int, dict[str, Any]]:
        try:
            self._run_with_client(
                lambda client: client.purge_workflow(instance_id, recursive=True)
            )
        except grpc.RpcError as exc:
            status, detail = _grpc_status_to_http(exc)
            return status, {"error": detail}
        return HTTPStatus.OK, {"instanceId": instance_id, "purged": True}


def make_handler(service: MissionControlService) -> type[BaseHTTPRequestHandler]:
    class MissionControlHandler(BaseHTTPRequestHandler):
        def _read_json(self) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length", "0") or "0")
            if length <= 0:
                return {}
            raw = self.rfile.read(length).decode("utf-8")
            if not raw.strip():
                return {}
            parsed = json.loads(raw)
            return parsed if isinstance(parsed, dict) else {}

        def _send_json(
            self,
            status: int,
            payload: dict[str, Any],
            extra_headers: Optional[dict[str, str]] = None,
        ) -> None:
            body = json.dumps(payload, indent=2).encode("utf-8")
            self.send_response(int(status))
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            if extra_headers:
                for k, v in extra_headers.items():
                    self.send_header(k, v)
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            sys.stderr.write(f"[http] {self.address_string()} - {format % args}\n")

        def do_GET(self) -> None:  # noqa: N802
            parts = [
                unquote(p) for p in urlparse(self.path).path.strip("/").split("/") if p
            ]
            if parts == ["health"]:
                self._send_json(HTTPStatus.OK, {"ok": True})
                return
            if len(parts) == 2 and parts[0] == "launches":
                status, data = service.get_status(parts[1])
                self._send_json(status, data)
                return
            if len(parts) == 3 and parts[0] == "launches" and parts[2] == "history":
                status, data = service.get_history(parts[1])
                self._send_json(status, data)
                return
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Route not found"})

        def do_POST(self) -> None:  # noqa: N802
            parts = [
                unquote(p) for p in urlparse(self.path).path.strip("/").split("/") if p
            ]
            try:
                body = self._read_json()
            except json.JSONDecodeError as exc:
                self._send_json(
                    HTTPStatus.BAD_REQUEST, {"error": f"Invalid JSON: {exc}"}
                )
                return

            if parts == ["launches"]:
                status, data, headers = service.start_launch(body)
                self._send_json(status, data, headers)
                return
            if len(parts) == 3 and parts[0] == "launches":
                instance_id, action = parts[1], parts[2]
                if action == "pause":
                    status, data = service.pause(instance_id)
                elif action == "resume":
                    status, data = service.resume(instance_id)
                elif action == "terminate":
                    status, data = service.terminate(instance_id, body)
                elif action == "rerun":
                    status, data = service.rerun(instance_id, body)
                else:
                    status, data = HTTPStatus.NOT_FOUND, {"error": "Route not found"}
                self._send_json(status, data)
                return
            if (
                len(parts) == 4
                and parts[0] == "launches"
                and parts[2] == "events"
                and parts[3] == "go-no-go"
            ):
                status, data = service.raise_go_no_go(parts[1], body)
                self._send_json(status, data)
                return
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Route not found"})

        def do_DELETE(self) -> None:  # noqa: N802
            parts = [
                unquote(p) for p in urlparse(self.path).path.strip("/").split("/") if p
            ]
            if len(parts) == 2 and parts[0] == "launches":
                status, data = service.purge(parts[1])
                self._send_json(status, data)
                return
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Route not found"})

    return MissionControlHandler


def run_server(host: str = "0.0.0.0", port: int = 8088) -> None:
    service = MissionControlService()
    server = ThreadingHTTPServer((host, port), make_handler(service))

    wfr.start()
    try:
        time.sleep(2)
        wait_for_sidecar_ready(DaprWorkflowClient())

        def _handle_sig(_signum: int, _frame: Any) -> None:
            server.shutdown()

        signal.signal(signal.SIGTERM, _handle_sig)
        print(f"Mission Control API listening on http://{host}:{port}", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
    finally:
        server.server_close()
        wfr.shutdown()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Challenge 08: Mission Control HTTP + Workflow API"
    )
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8088)
    args = parser.parse_args()
    run_server(host=args.host, port=args.port)


if __name__ == "__main__":
    main()
