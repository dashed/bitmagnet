"""Reader-facing statechart view for the torrent_files 7-stage retirement lifecycle."""

title = "torrent_files 7-stage retirement lifecycle and rollback boundary"


def state(v):
    if v["violatedBoundary"]:
        return "Stage reverted past rollback boundary after table drop"
    if v["oldBinaryAdmitted"]:
        return "An older binary bypassed the DB compatibility generation"
    if v["legacyAccessAfterFence"]:
        return "Legacy torrent_files access occurred after blob-only fence"
    if v["unsafeRetirement"]:
        return "torrent_files was retired without all safety gates"
    stage = v["stage"]
    if stage == "dual_write":
        return "Stage 1 (Gen 1): dual-writing blobs and torrent_files"
    if stage == "backfill":
        return "Stage 2 (Gen 1): backfill finished, awaiting full comparison"
    if stage == "full_comparison":
        if v["parityEpoch"] == v["epoch"]:
            return "Stage 3 (Gen 1): full comparison current, awaiting shadow reads"
        return "Stage 3 (Gen 1): corpus changed after full comparison"
    if stage == "shadow_reads":
        if v["legacyWritersActive"]:
            return "Stage 4 (Gen 1): shadow reads passed, draining legacy writers"
        return "Stage 4 (Gen 1): legacy writers drained, ready for blob-only fence"
    if stage == "blob_only":
        return "Stage 5 (Gen 2): blob-only fence active before rollback boundary"
    if stage == "final_validation":
        if v["peakOverlapChecked"] and v["backupVerified"] and v["finalValidatedEpoch"] == v["epoch"]:
            return "Stage 6 (Gen 2): final validation, capacity, and backup ready"
        return "Stage 6 (Gen 2): final validation active before rollback boundary"
    return "Stage 7 (Gen 3): torrent_files retired past rollback boundary"


def step(action, from_, to):
    labels = {
        "CompleteBackfill": "backfill migrates all legacy rows",
        "CompleteFullComparison": "full parity comparison passes",
        "CompleteShadowReads": "shadow reads confirm query parity",
        "CheckPeakOverlap": "peak-overlap storage capacity is verified",
        "VerifyBackup": "backup and restore route is verified",
        "DrainLegacyWriters": "all legacy torrent_files writers drain",
        "ToggleLocalFlag": None,
        "EnterBlobOnly": "DB advances to Gen 2 blob-only fence",
        "CompleteFinalValidation": "writer-fenced final validation passes",
        "RetireTable": "DB advances to Gen 3 and drops torrent_files",
        "LocalFlagShortcutRetire": "local flag bypasses DB generation to drop table",
        "ConcurrentWrite": "concurrent write invalidates prior validation",
        "LiveRepair": "pre-DROP live repair clears blob and resets to dual-write",
        "CrashAndRestart": "process crashes and restarts reading DB generation",
        "RollbackBeforeBoundary": "operator rolls back before physical table removal",
        "IllegalRollbackPastBoundary": "illegal rollback reverts stage after table drop",
        "RestoreFromBackup": "operator restores from verified backup after boundary",
        "AttemptOldBinary": "old-generation binary checks DB compatibility",
        "AttemptLegacyAccess": "legacy reader or writer checks DB fence",
        "Done": None,
    }
    return labels.get(action, action)


def group(v):
    if v["unsafeRetirement"] or v["oldBinaryAdmitted"] or v["legacyAccessAfterFence"] or v["violatedBoundary"]:
        return "bad"
    if v["stage"] == "retired":
        return "done"
    if v["stage"] in ("blob_only", "final_validation"):
        return "fenced"
    return "legacy"


colors = {
    "legacy": "blue",
    "fenced": "teal",
    "done": "pink",
    "bad": "purple",
}
