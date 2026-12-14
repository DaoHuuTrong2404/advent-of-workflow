import dapr.ext.workflow as wf
from dapr.ext.workflow import DaprWorkflowContext
from runtime import wfr
from activities import manufacture


@wfr.workflow(name="assembly-bay-seven")
def assembly_bay_seven(ctx: DaprWorkflowContext, crate: dict):
    """Fan out manufacturing across all toys in parallel, then aggregate manifest."""
    tasks = [ctx.call_activity(manufacture, input=toy) for toy in crate["toys"]]
    results = yield wf.when_all(tasks)

    defective_toys = [item["toy"] for item in results if item["defective"]]
    built_toys = [item["toy"] for item in results if not item["defective"]]
    total_weight_grams = sum(
        int(item["weightGrams"]) for item in results if not item["defective"]
    )

    return {
        "crateId": crate["crateId"],
        "totalToys": len(results),
        "builtCount": len(built_toys),
        "defectiveToys": defective_toys,
        "totalWeightGrams": total_weight_grams,
        "items": results,
    }
