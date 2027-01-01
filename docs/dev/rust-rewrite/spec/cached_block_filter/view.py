"""Reader-facing statechart view for the cached blocked-torrents filter."""

title = "In-memory cached blocked-torrents filter for DHT triage"


def _local_keys(v):
    return {k for k, ep in v["locallyBlocked"].items() if ep > 0}


def state(v):
    if v["failedOpen"]:
        return "The cache failed open after a database read error"
    if v["servedExpired"]:
        return "The cache served an expired snapshot past its TTL"
    if v["refusedValid"]:
        return "The cache refused a valid filter request"
    local_keys = _local_keys(v)
    db = set(v["dbBlocked"])
    if not local_keys.issubset(db):
        return "The cache holds an uncommitted local block override"
    if v["hasSnapshot"] and not set(v["localCommitted"]).issubset(
        set(v["snapshotBlocked"]) | local_keys
    ):
        return "A locally committed block is missing from the active cache"
    if v["refreshInflight"]:
        if v["refreshAge"] >= 2:
            return "A slow refresh already exceeded the 60s TTL and will fail closed"
        if v["refreshStartEpoch"] < v["evictedAtEpoch"]:
            return "A refresh is in flight and will retry after cap eviction"
        return "A single-flight refresh is reading the filter from PostgreSQL"
    if not v["hasSnapshot"]:
        if v["evictedAtEpoch"] > 0:
            return "Cap overflow invalidated the snapshot until the next reload"
        return "No snapshot is loaded yet, and triage must read PostgreSQL"
    if v["snapshotAge"] >= 2:
        return "The cached snapshot expired and awaits a single-flight refresh"
    if local_keys:
        return "A fresh snapshot and local write-through overrides serve triage"
    return "A fresh snapshot serves triage lock-free in RAM"


def step(action, from_, to):
    if action == "FilterFast":
        if to["servedExpired"]:
            return "triage reads an expired snapshot past its TTL"
        return "triage filters hashes lock-free in RAM"
    if action == "RefreshStart":
        if to["refusedValid"]:
            return "triage refuses a valid refresh request"
        return "triage starts a single-flight filter read from PostgreSQL"
    if action == "RefreshOk":
        if to["servedExpired"]:
            return "a slow read is clocked from install and serves an already-expired snapshot"
        if to["refreshInflight"]:
            return "a stale read after cap eviction is discarded and retried"
        return "PostgreSQL returns the filter within TTL and triage installs a capture-clocked snapshot"
    if action == "RefreshExpired":
        return "a slow read exceeds TTL before returning and fails closed without installing"
    if action == "RefreshFail":
        if to["failedOpen"]:
            return "a read error installs an empty snapshot instead of failing closed"
        return "a read error fails closed without installing or extending the cache"
    if action == "LocalBlockCommit":
        if to["evictedAtEpoch"] > from_["evictedAtEpoch"]:
            return "a committed local block overflows overrides and invalidates the snapshot"
        return "a committed local block records an epoch-tagged RAM override"
    if action == "LocalBlockFail":
        if _local_keys(to) != _local_keys(from_):
            return "a failed local block pollutes the RAM overrides before commit"
        return None
    if action == "ExternalBlockCommit":
        return "another writer commits a block in PostgreSQL"
    if action == "Tick":
        return "time advances toward the 60s snapshot TTL"
    return action


def group(v):
    local_keys = _local_keys(v)
    db = set(v["dbBlocked"])
    if (
        v["failedOpen"]
        or v["servedExpired"]
        or v["refusedValid"]
        or not local_keys.issubset(db)
        or (
            v["hasSnapshot"]
            and not set(v["localCommitted"]).issubset(
                set(v["snapshotBlocked"]) | local_keys
            )
        )
    ):
        return "bad"
    if v["refreshInflight"]:
        return "refreshing"
    if not v["hasSnapshot"] or v["snapshotAge"] >= 2:
        return "stale"
    return "fresh"


colors = {
    "fresh": "blue",
    "refreshing": "orange",
    "stale": "pink",
    "bad": "purple",
}
