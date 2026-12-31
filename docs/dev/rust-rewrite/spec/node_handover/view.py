"""Reader-facing statechart view for the bounded non-blocking DHT node handover."""

title = "Bounded non-blocking DHT node handover"


def state(v):
    if v["workerBlocked"]:
        return "A crawler worker is blocked waiting for discovery room"
    if v["stopped"]:
        if v["activeHandovers"] > 0:
            return "The handover stopped, and waiting replies are stuck"
        return "The handover stopped, and all waiting replies have drained"
    if v["receiverClosed"]:
        return "Maintenance closed discovery, and waiting replies have drained"
    active = v["activeHandovers"]
    if active == 0:
        if v["queue"] == 0:
            return "Discovery has room, and no reply waits to hand over nodes"
        return "Discovery is full, and no reply waits to hand over nodes"
    if active == 1:
        return "Discovery is full, and one reply waits within its timeout"
    if active == 2:
        return "Handover is at capacity, and excess replies drop immediately"
    return "Handover exceeded its concurrency limit"


def step(action, from_, to):
    if action == "Offer":
        if to["workerBlocked"]:
            return "a worker offers nodes and blocks on full discovery"
        if to["droppedFull"] > from_["droppedFull"]:
            return "a reply arrives at capacity and its nodes drop immediately"
        if to["droppedStopped"] > from_["droppedStopped"]:
            return "a reply arrives after stop and its nodes drop immediately"
        if to["droppedClosed"] > from_["droppedClosed"]:
            return "a reply arrives after close and its nodes drop immediately"
        if to["activeHandovers"] > from_["activeHandovers"]:
            return "a reply starts a bounded handover task and frees the worker"
        return "a reply queues its nodes directly without waiting"
    if action == "Drain":
        if to["activeHandovers"] < from_["activeHandovers"]:
            return "maintenance drains a node and finishes a waiting handover"
        if to["queued"] > from_["queued"]:
            return "maintenance drains a node and a waiting handover delivers one"
        return "maintenance drains a queued node"
    if action in ("Timeout", "TimeoutOne") or (
        action == "Next" and to["droppedTimedOut"] > from_["droppedTimedOut"]
    ):
        return "a handover reaches its 1s timeout and drops remaining nodes"
    if action == "Next":
        if to["workerBlocked"]:
            return "a worker offers nodes and blocks on full discovery"
        if to["droppedFull"] > from_["droppedFull"]:
            return "a reply arrives at capacity and its nodes drop immediately"
        if to["droppedStopped"] > from_["droppedStopped"]:
            return "a reply arrives after stop and its nodes drop immediately"
        if to["droppedClosed"] > from_["droppedClosed"]:
            return "a reply arrives after close and its nodes drop immediately"
        if to["activeHandovers"] > from_["activeHandovers"]:
            return "a reply starts a bounded handover task and frees the worker"
        if to["offered"] > from_["offered"]:
            return "a reply queues its nodes directly without waiting"
    if action == "CloseReceiver":
        return "maintenance closes discovery and drops waiting nodes"
    if action == "Stop":
        return "shutdown stops handover and drains waiting tasks"
    if action == "Done":
        return None
    return action


def group(v):
    if v["workerBlocked"] or v["activeHandovers"] > 2:
        return "bad"
    if v["stopped"] or v["receiverClosed"]:
        return "closed"
    if v["activeHandovers"] >= 2:
        return "full"
    return "active"


colors = {
    "active": "blue",
    "full": "orange",
    "closed": "pink",
    "bad": "purple",
}
