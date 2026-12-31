"""Reader-facing statechart view for OneQuestion.tla."""

title = "One question per IP address in a DHT crawler lane"

colors = {
    "idle": "blue",
    "queued": "yellow",
    "asking": "teal",
    "stopped": "purple",
    "broken": "pink",
}


def state(v):
    lane = "samples"
    stopped = v["stopped"][lane]
    queued = v["queued"][lane]
    asking = v["asking"][lane]
    permits = v["permits"][lane]
    gone = v["gone"]
    waiting = v["waiting"]

    if v["badRefusal"]:
        return "An eligible address was wrongfully refused without a permit"
    if v["askedGone"]:
        return "A worker queried a node that was already dropped or moved"
    if stopped:
        if asking:
            return "The lane is stopped while an in-flight query finishes"
        if permits:
            return "The lane is stopped, idle, and still leaks a permit"
        return "The lane is stopped with all permits released"
    if asking:
        return "A worker is asking the address while holding its permit"
    if queued:
        if gone:
            return "The address is queued, marked gone, and awaits worker skip"
        return "The address is queued in the lane with a permit held"
    if waiting:
        return "An offer is waiting for queue room with its permit held"
    if permits:
        return "The lane is empty but still leaks an unreleased permit"
    return "The lane is idle and ready to accept an address"


def group(v):
    lane = "samples"
    if v["badRefusal"] or v["askedGone"]:
        return "broken"
    if v["stopped"][lane]:
        if v["permits"][lane] and not v["asking"][lane]:
            return "broken"
        return "stopped"
    if v["asking"][lane]:
        return "asking"
    if v["queued"][lane] or v["waiting"]:
        return "queued"
    if v["permits"][lane]:
        return "broken"
    return "idle"


def step(action, from_, to):
    labels = {
        "Offer": "a producer offers an address to the lane",
        "OfferRefused": "a duplicate or blocked offer is refused",
        "OfferToAny": "the scheduler offers an address to any open lane",
        "EnterFromWaiting": "a waiting offer enters queue room",
        "EnterWaitingAny": "a waiting offer enters queue room",
        "GiveUp": "a waiting offer cancels and releases its permit",
        "GiveUpAny": "a waiting offer cancels and releases its permit",
        "StartWork": "a worker starts asking the queued address",
        "DropGone": "a worker skips the gone node and releases its permit",
        "FinishWork": "the worker finishes and drops the held permit",
        "FinishAny": "the worker finishes and drops the held permit",
        "MarkGone": "the table drops or moves the queued node",
        "Stop": "shutdown closes and drains the lane queue",
        "Idle": None,
    }
    return labels.get(action, action)
