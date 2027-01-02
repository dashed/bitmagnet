"""Reader-facing statechart view for the bounded internal-key migration lifecycle (#808)."""

title = "Bounded internal-key migration lifecycle, fencing, and rollback"


def state(v):
    if v["reusedSurrogate"]:
        return "A deleted surrogate ID was reused for a recreated torrent"
    if v["hashOnlyCollapsed"]:
        return "A hash-only key collapsed distinct content rows for one torrent"
    if v["servedStale"]:
        return "A reader served a stale surrogate mapping after deletion"
    if v["seqWrapped"]:
        return "The surrogate sequence wrapped around past its width ceiling"
    if v["mixedBinaryDiverged"]:
        return "An unfenced old binary bypassed Gen 2 and diverged mappings"
    if v["seqExhausted"]:
        return "Sequence ceiling reached; allocator failed closed safely"
    stage = v["stage"]
    if stage == "natural_only":
        return "Natural keys only (Gen 1): no internal surrogate mapping active"
    if stage == "dual_write_backfill":
        if v["backfillPaused"]:
            return "Dual-write backfill (Gen 1): backfill interrupted, awaiting resume"
        return "Dual-write backfill (Gen 1): scanning existing torrents into mapping"
    if stage == "dual_read_verify":
        if v["dualReadVerified"]:
            return "Dual-read verify (Gen 2): equivalence verified, ready to activate"
        return "Dual-read verify (Gen 2): comparing natural and internal reads"
    if stage == "internal_active":
        return "Internal keys active (Gen 2): reversible before destructive cutover"
    return "Rolled back cleanly to natural keys (Gen 1)"


def step(action, from_, to):
    labels = {
        "StartBackfill": "operator starts online backfill and dual-write",
        "InterruptBackfill": "backfill pauses or crashes mid-scan",
        "ResumeBackfill": "backfill resumes from remaining unmapped rows",
        "BackfillStep": "backfill maps one existing torrent and its classifications",
        "InsertOrRecreate": "writer inserts or recreates a torrent with a fresh ID",
        "AddClassification": "classifier attaches another content row to a torrent",
        "DeleteTorrent": "deletion removes a torrent and retires its surrogate ID",
        "ReaderCacheMapping": "reader caches a live surrogate mapping",
        "ReaderServeCached": "reader revalidates or serves its cached mapping",
        "MixedBinaryWrite": "older binary attempts a natural-only write",
        "EnterDualRead": "DB advances to Gen 2 fence and begins dual reads",
        "DualReadCheck": "dual read verifies natural and internal view parity",
        "ActivateInternal": "reads switch to internal keys while rollback stays open",
        "Rollback": "operator rolls back cleanly to natural keys",
        "Done": None,
    }
    return labels.get(action, action)


def group(v):
    if (
        v["reusedSurrogate"]
        or v["hashOnlyCollapsed"]
        or v["servedStale"]
        or v["seqWrapped"]
        or v["mixedBinaryDiverged"]
    ):
        return "bad"
    if v["stage"] in ("internal_active", "rolled_back"):
        return "done"
    if v["stage"] == "dual_read_verify":
        return "fenced"
    return "legacy"


colors = {
    "legacy": "blue",
    "fenced": "teal",
    "done": "pink",
    "bad": "purple",
}
