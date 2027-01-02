"""Reader-facing statechart view for adaptive blob rewrite and placement lifecycle (#807)."""

title = "Adaptive blob rewrite, dictionary lifetime, and placement lifecycle (#807)"


def state(v):
    if v["readerDecodeCrashed"]:
        return "Reader decode crashed on unreadable format or missing dictionary"
    if v["staleAdmissionObserved"]:
        return "Search refinement observed stale compressed_bytes metadata"
    if v["followerMissedChange"]:
        return "Path follower settled while missing a committed blob change"
    if v["partialRewriteExposed"]:
        return "Interrupted rewrite exposed a partial blob after crash"
    stage = v["rewriteStage"]
    fmt = v["blobFormat"]
    if stage == "staging":
        return "Adaptive rewrite is staging while committed blob stays readable"
    if stage == "committed":
        if v["followerIndexedEpoch"] == v["dataEpoch"]:
            return "Adaptive V2Dict rewrite committed and path follower caught up"
        return "Adaptive V2Dict rewrite committed, awaiting path follower refresh"
    if stage == "rolled_back":
        return "Adaptive rewrite rolled back cleanly to V1 baseline"
    if fmt == "v2_dict":
        return "Committed V2Dict blob active with dictionary available"
    return "Committed V1 baseline blob active"


def step(action, from_, to):
    labels = {
        "UpgradeReaders": "readers advance rolling upgrade generation",
        "MixedVersionWrite": "concurrent write commits a new file-list epoch",
        "StartRewrite": "adaptive rewrite starts staging",
        "CommitRewrite": "adaptive V2Dict rewrite commits transactionally",
        "InterruptRewriteAndCrash": "rewrite crashes mid-staging and restarts",
        "LoseDictionary": "shared dictionary is evicted or lost",
        "RestoreDictionary": "shared dictionary is restored from catalog",
        "RollbackRewrite": "operator rolls rewrite back to V1 baseline",
        "ReaderPointRead": "reader decodes committed blob",
        "RefinementAdmitCheck": "search composer checks compressed_bytes admission",
        "FollowerRefresh": "path follower indexes notified changes",
        "FollowerSettleCheck": "path follower verifies epoch completeness",
        "PublishSidecarOk": "Parquet sidecar publishes current epoch",
        "PublishSidecarFail": "Parquet sidecar publish fails cleanly",
        "Done": None,
    }
    return labels.get(action, action)


def group(v):
    if (
        v["readerDecodeCrashed"]
        or v["staleAdmissionObserved"]
        or v["followerMissedChange"]
        or v["partialRewriteExposed"]
    ):
        return "bad"
    if v["rewriteStage"] == "committed" and v["followerIndexedEpoch"] == v["dataEpoch"]:
        return "done"
    if v["rewriteStage"] == "staging":
        return "staging"
    return "active"


colors = {
    "active": "blue",
    "staging": "teal",
    "done": "pink",
    "bad": "purple",
}
