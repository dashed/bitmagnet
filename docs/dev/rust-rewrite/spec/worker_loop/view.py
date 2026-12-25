"""The words and phases of WorkerLoop's chart (see the README beside the specs)."""

title = "The Rust worker's loop"

_WHERE = {
    "top": "The worker looks for the next job",
    "polling": "The worker looks for the next job",
    "job": "A job is running",
    "idle": "The worker sleeps until the next check",
}


def state(v):
    if v["loop"] == "killed":
        return "The process was killed"
    if v["loop"] == "exited":
        return "The worker stopped"
    return ["The process is alive", _WHERE[v["loop"]]]


_STEPS = {
    "Claim": "a job is due",
    "PollWithoutJob": "no job is due",
    "IdleEnds": "the check interval ends",
    "Exit": "it is told to stop",
    "Settle": "the job is processed",
    "FailJob": "the job fails, and is retried later",
    "Abandon": "the grace of a stop ends",
    "LoseJob": "the database is lost",
    "Kill": "the process is killed",
    "Restart": "it starts again",
}


def step(action, from_, to):
    if action == "Abstain":
        if to["loop"] == "idle":
            return "the worker refuses the job, and its exclusion list is full"
        return "the worker refuses the job, and excludes it"
    return _STEPS.get(action)


def group(v):
    return "off" if v["loop"] in ("exited", "killed") else "running"


colors = {"running": "blue", "off": "pink"}
