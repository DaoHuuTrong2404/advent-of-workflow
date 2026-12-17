# Challenge 09: Firmware Upgrade, Engines Running

Side-by-side workflow versioning with Dapr Workflow while keeping an in-flight v1 instance waiting on an external event across an application upgrade and restart.

## Architecture

- **v1 (`workflow_v1.py`, untouched):** `route-planner-v1` waits for an empty `dispatch` external event and executes `plan-region` sequentially as activities.
- **v2 (`workflow_v2.py`):** `route-planner-v2` waits for `dispatch`, plans each region via the `plan-region-workflow` child workflow (which calls `plan-region`), and calls `check-airspace` with SDK `RetryPolicy` (`AIRSPACE_RETRY_POLICY`).
- **State-backed retry check (`activities.py`):** `check-airspace` persists attempt counts in Dapr state store `statestore` under `check-airspace-<instanceId>`, raising an error on attempt 1 and returning `"clear"` on attempt 2.
- **Side-by-side registration (`workflow.py` & `app.py`):** Every instance is scheduled by its explicit version workflow name (`"route-planner-v1"` or `"route-planner-v2"`), never an unpinned family alias, so in-flight v1 instances resume on v1 after v2 ships.

## Run with Dapr (Two-Phase Upgrade)

```bash
pip install -r requirements.txt

# Phase 1: v1-only release starts v1 instance and parks on 'dispatch'
dapr run --app-id challenge-09 --dapr-grpc-port 50001 -- python app.py start-v1 --instance-id ch09-v1-demo

# Phase 2: ship v2 alongside untouched v1, start v2 instance, dispatch both
dapr run --app-id challenge-09 --dapr-grpc-port 50001 -- python app.py upgrade-and-dispatch --v1-id ch09-v1-demo --v2-id ch09-v2-demo
```

## Run unit tests

```bash
python -m pytest tests -v
```
