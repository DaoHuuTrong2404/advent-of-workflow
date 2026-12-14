from dapr.ext.workflow import DaprWorkflowContext
from runtime import wfr
from activities import extract_wishes, check_nice_list, assign_gift


@wfr.workflow(name="pneumatic-letter-tube")
def pneumatic_letter_tube(ctx: DaprWorkflowContext, letter: dict):
    """Process one letter sequentially through three chained activities."""
    extracted = yield ctx.call_activity(extract_wishes, input=letter)
    scored = yield ctx.call_activity(check_nice_list, input=extracted)
    assignment = yield ctx.call_activity(assign_gift, input=scored)
    return assignment
