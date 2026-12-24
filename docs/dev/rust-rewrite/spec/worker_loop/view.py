"""The words and phases of WorkerLoop's chart (see the README beside the specs)."""

title = "The Rust worker's loop"

_WHERE = {
    "top": "The worker looks for the next job",
    "polling": "The worker looks for the next job",
    "job": "A job is running",
    "idle": "The worker sleeps until the next check",
    "flushing": "The worker saves the blocked hashes",
    "final": "The worker makes its last flush",
}


def state(v):
    if v["loop"] == "killed":
        return "The process was killed, and the hashes in memory are gone"
    if v["loop"] == "exited":
        if v["outcome"] == "failed":
            return "The worker stopped, and reported that its last flush failed"
        return "The worker stopped, and every blocked hash is saved"
    return ["The process is alive", _WHERE[v["loop"]]]


_STEPS = {
    "Claim": "a job is due",
    "PollWithoutJob": "no job is due",
    "IdleEnds": "the check interval ends",
    "FlushAtTop": "a flush is due",
    "FlushWhileIdle": "a flush is due",
    "StopAtTop": "it is told to stop",
    "StopWhilePolling": "it is told to stop",
    "StopWhileIdle": "it is told to stop",
    "Settle": "the job is processed",
    "FailJob": "the job fails, and is retried later",
    "Abandon": "the grace of a stop ends",
    "LoseJob": "the database is lost",
    "ExitFlushed": "the flush commits, or nothing was pending",
    "ExitNothingPending": "the flush commits, or nothing was pending",
    "ExitFlushFailed": "the flush fails",
    "Kill": "the process is killed",
    "Restart": "it starts again",
}


def step(action, from_, to):
    if action == "Abstain":
        if to["loop"] == "idle":
            return "the worker refuses the job, and its exclusion list is full"
        return "the worker refuses the job, and excludes it"
    if action in ("TimedFlushCommits", "TimedFlushFails"):
        if to["loop"] == "final":
            return "the flush ends, and it was told to stop"
        return "the flush ends"
    return _STEPS.get(action)


def group(v):
    if v["loop"] in ("exited", "killed"):
        return "off"
    return "stopping" if v["loop"] == "final" else "running"


colors = {"running": "blue", "stopping": "orange", "off": "pink"}
