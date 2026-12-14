import re
from dapr.ext.workflow import WorkflowActivityContext
from runtime import wfr

WISH_CATALOGUE: list[tuple[str, str]] = [
    ("bicycle", "BIK"),
    ("chemistry set", "CHM"),
    ("kite", "KIT"),
    ("puppy", "PUP"),
]

NICE_LIST: dict[str, int] = {
    "Ada": 92,
    "Bo": 50,
    "Cy": 31,
}


@wfr.activity(name="extract-wishes")
def extract_wishes(ctx: WorkflowActivityContext, letter: dict) -> dict:
    """Extract wish codes from letter text in catalogue order."""
    text = str(letter.get("text", "")).lower()
    wishes = [
        code
        for keyword, code in WISH_CATALOGUE
        if re.search(rf"\b{re.escape(keyword)}\b", text)
    ]
    return {
        "letterId": letter["letterId"],
        "child": letter["child"],
        "wishes": wishes,
    }


@wfr.activity(name="check-nice-list")
def check_nice_list(ctx: WorkflowActivityContext, extracted: dict) -> dict:
    """Look up the child's nice-list score and forward extracted wishes."""
    child = extracted["child"]
    if child not in NICE_LIST:
        raise ValueError(f"Unknown child in nice list: {child}")
    return {
        "letterId": extracted["letterId"],
        "child": child,
        "wishes": extracted["wishes"],
        "niceScore": NICE_LIST[child],
    }


@wfr.activity(name="assign-gift")
def assign_gift(ctx: WorkflowActivityContext, scored: dict) -> dict:
    """Assign gift code from the forwarded wishes and nice-list score."""
    wishes = scored["wishes"]
    score = int(scored["niceScore"])
    digits = "".join(ch for ch in str(scored["letterId"]) if ch.isdigit())

    if score >= 70 and wishes:
        gift_code = f"GIFT-{wishes[0]}-{digits}"
    else:
        gift_code = f"COAL-{digits}"

    return {
        "letterId": scored["letterId"],
        "child": scored["child"],
        "wishes": wishes,
        "niceScore": score,
        "giftCode": gift_code,
    }
