# Challenge 08: Mission Control

Async HTTP API + Workflow Management API (`status`, `pause`, `resume`, `terminate`, `raise_workflow_event`, `rerun`, `purge`) fronting a parent `mission-control-launch` workflow that runs each stage (plus `ignite` on `go`) as `launch-stage` child workflows separated by durable timers.

## Run with Dapr

```bash
pip install -r requirements.txt
dapr run --app-id challenge-08 --dapr-grpc-port 50001 -- python app.py --port 8088
```

## Run unit tests

```bash
python -m pytest tests -v
```
