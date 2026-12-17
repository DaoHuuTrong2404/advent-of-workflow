import importlib
from pathlib import Path
import sys
from unittest.mock import MagicMock, patch

import pytest
from dapr.ext.workflow import RetryPolicy

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import activities
import workflow
import workflow_v1
import workflow_v2


class FakeTask:
    def __init__(self, kind: str, **kwargs):
        self.kind = kind
        self.kwargs = kwargs


class FakeWorkflowContext:
    def __init__(self, instance_id: str = "test-inst-1"):
        self.instance_id = instance_id
        self.steps: list[tuple] = []

    def wait_for_external_event(self, name: str):
        self.steps.append(("event", name))
        return FakeTask("event", name=name)

    def call_activity(self, activity, *, input=None, retry_policy=None):
        name = getattr(activity, "__name__", str(activity))
        self.steps.append(("activity", name, input, retry_policy))
        return FakeTask(
            "activity", activity=activity, input=input, retry_policy=retry_policy
        )

    def call_child_workflow(self, child_wf, *, input=None):
        name = getattr(child_wf, "__name__", str(child_wf))
        self.steps.append(("child", name, input))
        return FakeTask("child", child_wf=child_wf, input=input)


def test_plan_region_all_regions_and_invalid():
    assert activities.plan_region.__wrapped__(None, {"region": "north"}) == {
        "region": "north",
        "legs": 4,
    }
    assert activities.plan_region.__wrapped__(None, {"region": "east"}) == {
        "region": "east",
        "legs": 3,
    }
    assert activities.plan_region.__wrapped__(None, {"region": "south"}) == {
        "region": "south",
        "legs": 5,
    }
    assert activities.plan_region.__wrapped__(None, {"region": "west"}) == {
        "region": "west",
        "legs": 2,
    }
    with pytest.raises(ValueError, match="Unknown region"):
        activities.plan_region.__wrapped__(None, {"region": "central"})


def test_check_airspace_persists_attempt_count_and_recovers_on_second():
    mock_client = MagicMock()
    mock_client.get_state.side_effect = [
        MagicMock(data=b""),
        MagicMock(data=b"1"),
    ]
    with patch("activities.DaprClient") as dapr_cls:
        dapr_cls.return_value.__enter__.return_value = mock_client
        req = {"instanceId": "v2-run-1", "routeId": "R-9", "regions": ["north", "east"]}

        with pytest.raises(RuntimeError, match="attempt 1"):
            activities.check_airspace.__wrapped__(None, req)

        res = activities.check_airspace.__wrapped__(None, req)
        assert res == "clear"

    assert mock_client.get_state.call_count == 2
    assert mock_client.get_state.call_args_list[0].args == (
        "statestore",
        "check-airspace-v2-run-1",
    )
    assert mock_client.save_state.call_args_list[0].args == (
        "statestore",
        "check-airspace-v2-run-1",
        "1",
    )
    assert mock_client.save_state.call_args_list[1].args == (
        "statestore",
        "check-airspace-v2-run-1",
        "2",
    )


def test_check_airspace_requires_instance_id():
    with pytest.raises(ValueError, match="instanceId is required"):
        activities.check_airspace.__wrapped__(MagicMock(workflow_id=""), {})


def test_route_planner_v1_waits_for_dispatch_then_calls_plan_region_activities():
    ctx = FakeWorkflowContext(instance_id="v1-run-1")
    gen = workflow_v1.route_planner_v1.__wrapped__(
        ctx, {"routeId": "R-9", "regions": ["north", "east"]}
    )
    next_val = None
    while True:
        try:
            task = gen.send(next_val)
        except StopIteration as stop:
            result = stop.value
            break
        if task.kind == "event":
            next_val = None
        elif task.kind == "activity":
            next_val = task.kwargs["activity"].__wrapped__(None, task.kwargs["input"])
        else:
            raise AssertionError(f"v1 should not invoke {task.kind}")

    assert ctx.steps[0] == ("event", "dispatch")
    assert [s for s in ctx.steps if s[0] == "child"] == []
    assert [s[2]["region"] for s in ctx.steps if s[0] == "activity"] == [
        "north",
        "east",
    ]
    assert result == {
        "routeId": "R-9",
        "version": "v1",
        "regions": [
            {"region": "north", "legs": 4},
            {"region": "east", "legs": 3},
        ],
        "totalLegs": 7,
    }


def test_plan_region_workflow_calls_plan_region_activity():
    ctx = FakeWorkflowContext(instance_id="child-1")
    gen = workflow_v2.plan_region_workflow.__wrapped__(ctx, {"region": "north"})
    task = next(gen)
    assert task.kind == "activity"
    assert task.kwargs["input"] == {"region": "north"}
    act_result = task.kwargs["activity"].__wrapped__(None, task.kwargs["input"])
    with pytest.raises(StopIteration) as stop:
        gen.send(act_result)
    assert stop.value.value == {"region": "north", "legs": 4}


def test_route_planner_v2_uses_child_workflows_and_airspace_retry_policy():
    ctx = FakeWorkflowContext(instance_id="v2-run-1")
    gen = workflow_v2.route_planner_v2.__wrapped__(
        ctx, {"routeId": "R-9", "regions": ["north", "east"]}
    )

    mock_client = MagicMock()
    mock_client.get_state.side_effect = [MagicMock(data=b""), MagicMock(data=b"1")]

    with patch("activities.DaprClient") as dapr_cls:
        dapr_cls.return_value.__enter__.return_value = mock_client
        next_val = None
        while True:
            try:
                task = gen.send(next_val)
            except StopIteration as stop:
                result = stop.value
                break
            if task.kind == "event":
                next_val = None
            elif task.kind == "child":
                child_ctx = FakeWorkflowContext(instance_id="child")
                cgen = task.kwargs["child_wf"].__wrapped__(
                    child_ctx, task.kwargs["input"]
                )
                c_next = None
                while True:
                    try:
                        ctask = cgen.send(c_next)
                    except StopIteration as cstop:
                        next_val = cstop.value
                        break
                    c_next = ctask.kwargs["activity"].__wrapped__(
                        None, ctask.kwargs["input"]
                    )
            elif task.kind == "activity":
                act = task.kwargs["activity"]
                policy = task.kwargs["retry_policy"]
                assert isinstance(policy, RetryPolicy)
                assert policy.max_number_of_attempts >= 2
                # Simulate retry policy re-invoking check-airspace after attempt 1 fails
                with pytest.raises(RuntimeError, match="attempt 1"):
                    act.__wrapped__(None, task.kwargs["input"])
                next_val = act.__wrapped__(None, task.kwargs["input"])

    assert ctx.steps[0] == ("event", "dispatch")
    child_steps = [s for s in ctx.steps if s[0] == "child"]
    assert len(child_steps) == 2
    assert [s[2]["region"] for s in child_steps] == ["north", "east"]

    act_steps = [s for s in ctx.steps if s[0] == "activity"]
    assert len(act_steps) == 1
    assert act_steps[0][1] == "check_airspace"
    assert isinstance(act_steps[0][3], RetryPolicy)
    assert result == {
        "routeId": "R-9",
        "version": "v2",
        "regions": [
            {"region": "north", "legs": 4},
            {"region": "east", "legs": 3},
        ],
        "airspace": "clear",
        "totalLegs": 7,
    }


def test_version_isolation_and_side_by_side_registration():
    v1_source = Path(workflow_v1.__file__).read_text(encoding="utf-8")
    assert "workflow_v2" not in v1_source
    assert "check_airspace" not in v1_source
    importlib.reload(workflow)
    assert hasattr(workflow, "route_planner_v1")
    assert hasattr(workflow, "route_planner_v2")
    assert hasattr(workflow, "plan_region_workflow")
