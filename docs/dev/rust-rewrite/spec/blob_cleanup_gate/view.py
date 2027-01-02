"""Reader-facing statechart view for the blob cleanup parity record and writer fence."""

title = "Blob cleanup parity verification and writer-fenced retirement"


def state(v):
    if v["dropped"]:
        if v["droppedUnsafely"]:
            return "Cleanup dropped torrent_files without current full parity"
        return "Cleanup retired torrent_files after current full parity"
    if v["cleanupPreFence"]:
        if v["corpusValid"] and v["recordMode"] == "FullParity" and v["recordEpoch"] == v["epoch"] and v["recordTime"] == "Fresh" and v["recordSchemaOk"] and not v["recordInvalidated"]:
            return "Cleanup passed pre-fence checks and waits to acquire writer fence"
        return "Cleanup waits for writer fence after corpus or record became invalid"
    if v["scanActive"]:
        if v["scanSawChange"]:
            return "Full verification is running, and a concurrent corpus write occurred"
        return "Full verification is scanning the corpus for parity"
    if v["recordMode"] in ("Sampled", "StrictExt"):
        return "A diagnostic run wrote a non-authoritative verification record"
    if v["recordMode"] == "FullParity":
        if v["recordInvalidated"]:
            return "The prior full parity record was invalidated"
        if v["recordTime"] != "Fresh" or not v["recordSchemaOk"]:
            return "The stored full parity record is stale, future-dated, or mismatched"
        if v["recordEpoch"] != v["epoch"]:
            return "The corpus changed after full parity verification completed"
        if v["corpusValid"]:
            return "Current full parity is recorded, including valid no-blob torrents"
    if v["corpusValid"]:
        return "The corpus is valid with no-blob torrents, awaiting full verification"
    return "The corpus has unverified or invalid blob parity"


def step(action, from_, to):
    if action == "BeginFullVerify":
        return "operator starts full parity verification"
    if action == "FinishFullVerify":
        if to["recordMode"] == "FullParity" and not to["recordInvalidated"] and to["recordEpoch"] == to["epoch"]:
            return "full verification passes and saves a durable parity record"
        return "full verification fails or sees concurrent edits and invalidates prior proof"
    if action == "RunSampledDiagnostic":
        return "sampled diagnostic runs"
    if action == "RunStrictEDiagnostic":
        return "strict-extension diagnostic runs"
    if action == "InterveningSave":
        return "crawler or importer saves a torrent and advances the watermark"
    if action == "InterveningLiveRepair":
        return "live repair clears a blob and advances the watermark"
    if action == "CompleteMigrationOrRepair":
        return "migration or repair restores blob parity"
    if action == "Restart":
        return "process restarts while durable verification record persists"
    if action == "RecordAgesOrSkews":
        return "clock advances or skews the verification timestamp"
    if action == "SchemaOrDbChanges":
        return "schema version or database identity changes"
    if action == "CleanupPreFenceCheck":
        return "cleanup checks gates before acquiring the writer fence"
    if action == "CleanupExecuteFenced":
        if to["dropped"]:
            return "cleanup acquires writer fence and drops torrent_files"
        return "cleanup revalidates under writer fence and aborts safely"
    if action == "Done":
        return None
    return action


def group(v):
    if v["droppedUnsafely"] or v["recordMode"] in ("Sampled", "StrictExt"):
        return "bad"
    if v["dropped"]:
        return "done"
    if v["recordMode"] == "FullParity" and v["recordEpoch"] == v["epoch"] and v["recordTime"] == "Fresh" and v["recordSchemaOk"] and not v["recordInvalidated"] and v["corpusValid"]:
        return "ready"
    return "active"


colors = {
    "active": "blue",
    "ready": "teal",
    "done": "pink",
    "bad": "purple",
}
