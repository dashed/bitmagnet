"""Plain-language statechart view for the BitMagnet Effects Runtime."""

title = "Effects runtime lifecycle and conservation"

colors = {
    "running": "teal",
    "draining": "orange",
    "stopped_clean": "blue",
    "stopped_unclean": "pink",
}


def state(v):
    phase = v["phase"]
    in_flight = v["in_flight"]
    if phase == "Running":
        if in_flight == 0:
            return "The runtime is running with no active effects"
        return "The runtime is running with effects in flight"
    if phase == "Draining":
        if in_flight == 0:
            return "The runtime is draining and ready to stop"
        return "The runtime is draining while active effects finish"
    if v["exit_verdict"] == "Clean":
        return "The runtime stopped cleanly with all effects accounted"
    return "The runtime stopped uncleanly with failures or uncertainty"


def group(v):
    phase = v["phase"]
    if phase == "Running":
        return "running"
    if phase == "Draining":
        return "draining"
    if v["exit_verdict"] == "Clean":
        return "stopped_clean"
    return "stopped_unclean"


def step(action, from_, to):
    if action == "AttenuateCaps":
        return "the caller narrows granted capabilities"
    if action == "SubmitAdmit":
        if from_["phase"] == "Draining":
            return "the runtime admits a cleanup effect"
        return "the runtime admits an authorized effect"
    if action == "SubmitRefuse":
        return "the runtime refuses an unauthorized or over-budget effect"
    if action == "SettleSucceeded":
        return "an active effect succeeds and releases permits"
    if action == "SettleRetry":
        return "a retryable effect retries after transient failure"
    if action in ("SettleTransientExhausted", "SettlePermanentFailed"):
        return "an active effect fails permanently"
    if action == "SettleCancelled":
        return "an active effect settles as cancelled"
    if action == "SettleUncertain":
        return "an active effect settles with uncertain outcome"
    if action == "BeginDrain":
        return "shutdown starts draining the runtime"
    if action == "AbortInFlight":
        return "the runtime aborts remaining active effects as uncertain"
    if action == "Finish":
        if to["exit_verdict"] == "Clean":
            return "the runtime finishes cleanly"
        return "the runtime finishes uncleanly"
    if action == "Done":
        return None
    return None
