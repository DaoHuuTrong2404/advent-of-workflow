import json
from datetime import timedelta
import dapr.ext.workflow as wf
from dapr.ext.workflow import DaprWorkflowContext
from runtime import wfr
from activities import score_conduct

VERDICT_TIMEOUT = timedelta(seconds=15)


def classify_band(score: int) -> str:
    """Classify a numeric conduct score into naughty, grey, or nice."""
    if score < 40:
        return "naughty"
    if score <= 60:
        return "grey"
    return "nice"


@wfr.workflow(name="nice-list-terminal")
def nice_list_terminal(ctx: DaprWorkflowContext, payload: dict):
    """Score conduct and, when borderline, race an operator verdict against a durable timer."""
    score = yield ctx.call_activity(score_conduct, input=payload)
    band = classify_band(int(score))

    if band != "grey":
        verdict = band
        decided_by = "automatic"
    else:
        verdict_event = ctx.wait_for_external_event("verdict")
        timeout_timer = ctx.create_timer(VERDICT_TIMEOUT)
        winner = yield wf.when_any([verdict_event, timeout_timer])

        if winner == timeout_timer:
            verdict = "nice"
            decided_by = "timeout"
        else:
            raw_event = yield verdict_event
            if isinstance(raw_event, str):
                raw_event = json.loads(raw_event)
            verdict = str(raw_event["verdict"]).lower()
            decided_by = "operator"

    gift_budget = 100 if verdict == "nice" else 0
    return {
        "childId": payload["childId"],
        "child": payload["child"],
        "score": int(score),
        "band": band,
        "verdict": verdict,
        "decidedBy": decided_by,
        "giftBudget": gift_budget,
    }
