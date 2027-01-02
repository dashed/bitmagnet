------------------------- MODULE InternalKeyMigration -------------------------
\* Bounded internal-key migration statechart (#808).
\*
\* Models reversible online migration from natural keys (`BYTEA info_hash` +
\* composite `torrent_contents.id`) to monotonic surrogate keys with `#801`
\* compatibility-generation fencing, interrupted backfill, stale mapping reads,
\* concurrent delete/recreate, multi-classification preservation, sequence
\* exhaustion, dual reads, and clean rollback.
\*
\* Writers of modeled variables:
\*   stage             : StartBackfill, EnterDualRead, ActivateInternal, Rollback
\*   dbGen             : EnterDualRead (Gen 2 fence), Rollback (returns to Gen 1)
\*   natTorrents       : InsertOrRecreate, DeleteTorrent, MixedBinaryWrite
\*   natContents       : AddClassification, DeleteTorrent
\*   liveMap           : BackfillStep, InsertOrRecreate, DeleteTorrent, Rollback
\*   internalContents  : BackfillStep, AddClassification, DeleteTorrent, Rollback
\*   nextId            : BackfillStep, InsertOrRecreate
\*   retiredIds        : DeleteTorrent
\*   seqExhausted      : BackfillStep, InsertOrRecreate
\*   backfillPaused    : StartBackfill, InterruptBackfill, ResumeBackfill
\*   dualReadVerified  : DualReadCheck, InsertOrRecreate, AddClassification, DeleteTorrent, Rollback
\*   readerCacheSid/H  : ReaderCacheMapping, ReaderServeCached, Rollback
\*
\* Guard provenance:
\*   - Gen 2 fence on MixedBinaryWrite: `#801` DB compatibility generation check
\*     (relaxed by Fault = "mixed_binary").
\*   - Surrogate monotonicity on InsertOrRecreate: monotonic BIGSERIAL sequence
\*     without reuse (relaxed by Fault = "reuse_surrogate").
\*   - Composite content key on AddClassification/BackfillStep: preserves
\*     `(info_hash, content_type, content_source, content_id)` (relaxed by Fault = "hash_only").
\*   - Revalidation on ReaderServeCached: snapshot/live-map check before serving
\*     (relaxed by Fault = "stale_mapping").
\*   - Sequence ceiling check: fail closed at MaxSeq instead of wrapping
\*     (relaxed by Fault = "seq_wrap").
EXTENDS Integers, FiniteSets

CONSTANTS Fault, MaxSeq, MaxOps

Hashes == {"h1", "h2"}
Classes == {"c1", "c2"}

VARIABLES
    stage, dbGen, ops,
    natTorrents, natContents,
    liveMap, internalContents,
    nextId, retiredIds, seqExhausted,
    backfillPaused, dualReadVerified,
    hasCache, cacheSid, cacheHash,
    reusedSurrogate, hashOnlyCollapsed, servedStale,
    seqWrapped, mixedBinaryDiverged

vars == <<
    stage, dbGen, ops,
    natTorrents, natContents,
    liveMap, internalContents,
    nextId, retiredIds, seqExhausted,
    backfillPaused, dualReadVerified,
    hasCache, cacheSid, cacheHash,
    reusedSurrogate, hashOnlyCollapsed, servedStale,
    seqWrapped, mixedBinaryDiverged
>>

AllNaturalMapped == \A h \in natTorrents : liveMap[h] > 0

AllContentsMapped ==
    \A h \in natTorrents :
      \A c \in Classes :
        (<<h, c>> \in natContents) =>
          (liveMap[h] > 0 /\ <<liveMap[h], c>> \in internalContents)

Init ==
    /\ stage = "natural_only"
    /\ dbGen = 1
    /\ ops = 0
    /\ natTorrents = {"h1"}
    /\ natContents = {<<"h1", "c1">>}
    /\ liveMap = [h \in Hashes |-> 0]
    /\ internalContents = {}
    /\ nextId = 1
    /\ retiredIds = {}
    /\ seqExhausted = FALSE
    /\ backfillPaused = FALSE
    /\ dualReadVerified = FALSE
    /\ hasCache = FALSE /\ cacheSid = 0 /\ cacheHash = "h1"
    /\ reusedSurrogate = FALSE
    /\ hashOnlyCollapsed = FALSE
    /\ servedStale = FALSE
    /\ seqWrapped = FALSE
    /\ mixedBinaryDiverged = FALSE

StartBackfill ==
    /\ stage = "natural_only"
    /\ stage' = "dual_write_backfill"
    /\ backfillPaused' = FALSE
    /\ UNCHANGED <<dbGen, ops, natTorrents, natContents, liveMap, internalContents,
                   nextId, retiredIds, seqExhausted, dualReadVerified,
                   hasCache, cacheSid, cacheHash,
                   reusedSurrogate, hashOnlyCollapsed, servedStale,
                   seqWrapped, mixedBinaryDiverged>>

InterruptBackfill ==
    /\ stage = "dual_write_backfill" /\ ~backfillPaused /\ ops < MaxOps
    /\ ops' = ops + 1
    /\ backfillPaused' = TRUE
    /\ UNCHANGED <<stage, dbGen, natTorrents, natContents, liveMap, internalContents,
                   nextId, retiredIds, seqExhausted, dualReadVerified,
                   hasCache, cacheSid, cacheHash,
                   reusedSurrogate, hashOnlyCollapsed, servedStale,
                   seqWrapped, mixedBinaryDiverged>>

ResumeBackfill ==
    /\ stage = "dual_write_backfill" /\ backfillPaused
    /\ backfillPaused' = FALSE
    /\ UNCHANGED <<stage, dbGen, ops, natTorrents, natContents, liveMap, internalContents,
                   nextId, retiredIds, seqExhausted, dualReadVerified,
                   hasCache, cacheSid, cacheHash,
                   reusedSurrogate, hashOnlyCollapsed, servedStale,
                   seqWrapped, mixedBinaryDiverged>>

BackfillStep(h) ==
    /\ stage = "dual_write_backfill" /\ ~backfillPaused
    /\ h \in natTorrents /\ liveMap[h] = 0
    /\ IF nextId > MaxSeq THEN
          IF Fault = "seq_wrap" THEN
             LET wrapped == 1
                 rows == IF Fault = "hash_only"
                         THEN {<<wrapped, "c1">> : c \in {x \in Classes : <<h, x>> \in natContents}}
                         ELSE {<<wrapped, c>> : c \in {x \in Classes : <<h, x>> \in natContents}}
             IN /\ liveMap' = [liveMap EXCEPT ![h] = wrapped]
                /\ internalContents' = internalContents \cup rows
                /\ nextId' = 2
                /\ seqWrapped' = TRUE
                /\ reusedSurrogate' = (reusedSurrogate \/ (wrapped \in retiredIds))
                /\ UNCHANGED <<stage, dbGen, ops, natTorrents, natContents, retiredIds,
                               seqExhausted, backfillPaused, dualReadVerified,
                               hasCache, cacheSid, cacheHash,
                               hashOnlyCollapsed, servedStale, mixedBinaryDiverged>>
          ELSE
             /\ seqExhausted' = TRUE
             /\ UNCHANGED <<stage, dbGen, ops, natTorrents, natContents, liveMap, internalContents,
                            nextId, retiredIds, backfillPaused, dualReadVerified,
                            hasCache, cacheSid, cacheHash,
                            reusedSurrogate, hashOnlyCollapsed, servedStale,
                            seqWrapped, mixedBinaryDiverged>>
       ELSE
          LET sid == nextId
              rows == IF Fault = "hash_only"
                      THEN {<<sid, "c1">> : c \in {x \in Classes : <<h, x>> \in natContents}}
                      ELSE {<<sid, c>> : c \in {x \in Classes : <<h, x>> \in natContents}}
              collapsed == (Fault = "hash_only") /\ (<<h, "c1">> \in natContents) /\ (<<h, "c2">> \in natContents)
          IN /\ liveMap' = [liveMap EXCEPT ![h] = sid]
             /\ internalContents' = internalContents \cup rows
             /\ nextId' = nextId + 1
             /\ hashOnlyCollapsed' = (hashOnlyCollapsed \/ collapsed)
             /\ UNCHANGED <<stage, dbGen, ops, natTorrents, natContents, retiredIds,
                            seqExhausted, backfillPaused, dualReadVerified,
                            hasCache, cacheSid, cacheHash,
                            reusedSurrogate, servedStale, seqWrapped, mixedBinaryDiverged>>

InsertOrRecreate(h) ==
    /\ ops < MaxOps
    /\ stage # "rolled_back"
    /\ ~(h \in natTorrents)
    /\ ops' = ops + 1
    /\ IF stage = "natural_only" THEN
          /\ natTorrents' = natTorrents \cup {h}
          /\ UNCHANGED <<stage, dbGen, natContents, liveMap, internalContents,
                         nextId, retiredIds, seqExhausted, backfillPaused, dualReadVerified,
                         hasCache, cacheSid, cacheHash,
                         reusedSurrogate, hashOnlyCollapsed, servedStale,
                         seqWrapped, mixedBinaryDiverged>>
       ELSE IF Fault = "reuse_surrogate" /\ retiredIds # {} THEN
          \E rid \in retiredIds :
            /\ natTorrents' = natTorrents \cup {h}
            /\ liveMap' = [liveMap EXCEPT ![h] = rid]
            /\ dualReadVerified' = FALSE
            /\ reusedSurrogate' = TRUE
            /\ UNCHANGED <<stage, dbGen, natContents, internalContents,
                           nextId, retiredIds, seqExhausted, backfillPaused,
                           hasCache, cacheSid, cacheHash,
                           hashOnlyCollapsed, servedStale, seqWrapped, mixedBinaryDiverged>>
       ELSE IF nextId > MaxSeq THEN
          IF Fault = "seq_wrap" THEN
             /\ natTorrents' = natTorrents \cup {h}
             /\ liveMap' = [liveMap EXCEPT ![h] = 1]
             /\ nextId' = 2
             /\ dualReadVerified' = FALSE
             /\ seqWrapped' = TRUE
             /\ UNCHANGED <<stage, dbGen, natContents, internalContents,
                            retiredIds, seqExhausted, backfillPaused,
                            hasCache, cacheSid, cacheHash,
                            reusedSurrogate, hashOnlyCollapsed, servedStale, mixedBinaryDiverged>>
          ELSE
             /\ seqExhausted' = TRUE
             /\ UNCHANGED <<stage, dbGen, natTorrents, natContents, liveMap, internalContents,
                            nextId, retiredIds, backfillPaused, dualReadVerified,
                            hasCache, cacheSid, cacheHash,
                            reusedSurrogate, hashOnlyCollapsed, servedStale,
                            seqWrapped, mixedBinaryDiverged>>
       ELSE
          /\ natTorrents' = natTorrents \cup {h}
          /\ liveMap' = [liveMap EXCEPT ![h] = nextId]
          /\ nextId' = nextId + 1
          /\ dualReadVerified' = FALSE
          /\ UNCHANGED <<stage, dbGen, natContents, internalContents,
                         retiredIds, seqExhausted, backfillPaused,
                         hasCache, cacheSid, cacheHash,
                         reusedSurrogate, hashOnlyCollapsed, servedStale,
                         seqWrapped, mixedBinaryDiverged>>

AddClassification(h, c) ==
    /\ ops < MaxOps
    /\ stage # "rolled_back"
    /\ h \in natTorrents /\ ~(<<h, c>> \in natContents)
    /\ ops' = ops + 1
    /\ LET newNat == natContents \cup {<<h, c>>}
       IN /\ natContents' = newNat
          /\ IF stage = "natural_only" \/ liveMap[h] = 0 THEN
                UNCHANGED <<stage, dbGen, natTorrents, liveMap, internalContents,
                            nextId, retiredIds, seqExhausted, backfillPaused, dualReadVerified,
                            hasCache, cacheSid, cacheHash,
                            reusedSurrogate, hashOnlyCollapsed, servedStale,
                            seqWrapped, mixedBinaryDiverged>>
             ELSE
                LET sid == liveMap[h]
                    tag == IF Fault = "hash_only" THEN "c1" ELSE c
                    collapsed == (Fault = "hash_only") /\ (<<h, "c1">> \in newNat) /\ (<<h, "c2">> \in newNat)
                IN /\ internalContents' = internalContents \cup {<<sid, tag>>}
                   /\ dualReadVerified' = FALSE
                   /\ hashOnlyCollapsed' = (hashOnlyCollapsed \/ collapsed)
                   /\ UNCHANGED <<stage, dbGen, natTorrents, liveMap,
                                  nextId, retiredIds, seqExhausted, backfillPaused,
                                  hasCache, cacheSid, cacheHash,
                                  reusedSurrogate, servedStale, seqWrapped, mixedBinaryDiverged>>

DeleteTorrent(h) ==
    /\ ops < MaxOps
    /\ stage # "rolled_back"
    /\ h \in natTorrents
    /\ ops' = ops + 1
    /\ natTorrents' = natTorrents \ {h}
    /\ natContents' = {p \in natContents : p[1] # h}
    /\ IF liveMap[h] > 0 THEN
          LET sid == liveMap[h]
          IN /\ liveMap' = [liveMap EXCEPT ![h] = 0]
             /\ internalContents' = {p \in internalContents : p[1] # sid}
             /\ retiredIds' = retiredIds \cup {sid}
             /\ dualReadVerified' = FALSE
             /\ UNCHANGED <<stage, dbGen, nextId, seqExhausted, backfillPaused,
                            hasCache, cacheSid, cacheHash,
                            reusedSurrogate, hashOnlyCollapsed, servedStale,
                            seqWrapped, mixedBinaryDiverged>>
       ELSE
          UNCHANGED <<stage, dbGen, liveMap, internalContents,
                      nextId, retiredIds, seqExhausted, backfillPaused, dualReadVerified,
                      hasCache, cacheSid, cacheHash,
                      reusedSurrogate, hashOnlyCollapsed, servedStale,
                      seqWrapped, mixedBinaryDiverged>>

ReaderCacheMapping(h) ==
    /\ stage \in {"dual_read_verify", "internal_active"}
    /\ liveMap[h] > 0
    /\ hasCache' = TRUE /\ cacheSid' = liveMap[h] /\ cacheHash' = h
    /\ UNCHANGED <<stage, dbGen, ops, natTorrents, natContents, liveMap, internalContents,
                   nextId, retiredIds, seqExhausted, backfillPaused, dualReadVerified,
                   reusedSurrogate, hashOnlyCollapsed, servedStale,
                   seqWrapped, mixedBinaryDiverged>>

ReaderServeCached ==
    /\ stage \in {"dual_read_verify", "internal_active"}
    /\ hasCache
    /\ hasCache' = FALSE
    /\ LET stillLive == liveMap[cacheHash] = cacheSid /\ cacheSid > 0
       IN /\ servedStale' = (servedStale \/ (~stillLive /\ Fault = "stale_mapping"))
          /\ UNCHANGED <<stage, dbGen, ops, natTorrents, natContents, liveMap, internalContents,
                         nextId, retiredIds, seqExhausted, backfillPaused, dualReadVerified,
                         cacheSid, cacheHash,
                         reusedSurrogate, hashOnlyCollapsed, seqWrapped, mixedBinaryDiverged>>

MixedBinaryWrite(h) ==
    /\ ops < MaxOps
    /\ stage \in {"dual_read_verify", "internal_active"}
    /\ ~(h \in natTorrents)
    /\ ops' = ops + 1
    /\ IF dbGen >= 2 /\ Fault # "mixed_binary" THEN
          UNCHANGED <<stage, dbGen, natTorrents, natContents, liveMap, internalContents,
                      nextId, retiredIds, seqExhausted, backfillPaused, dualReadVerified,
                      hasCache, cacheSid, cacheHash,
                      reusedSurrogate, hashOnlyCollapsed, servedStale,
                      seqWrapped, mixedBinaryDiverged>>
       ELSE
          /\ natTorrents' = natTorrents \cup {h}
          /\ mixedBinaryDiverged' = TRUE
          /\ UNCHANGED <<stage, dbGen, natContents, liveMap, internalContents,
                         nextId, retiredIds, seqExhausted, backfillPaused, dualReadVerified,
                         hasCache, cacheSid, cacheHash,
                         reusedSurrogate, hashOnlyCollapsed, servedStale, seqWrapped>>

EnterDualRead ==
    /\ stage = "dual_write_backfill" /\ ~backfillPaused /\ ~seqExhausted
    /\ AllNaturalMapped /\ AllContentsMapped
    /\ stage' = "dual_read_verify"
    /\ dbGen' = 2
    /\ dualReadVerified' = FALSE
    /\ UNCHANGED <<ops, natTorrents, natContents, liveMap, internalContents,
                   nextId, retiredIds, seqExhausted, backfillPaused,
                   hasCache, cacheSid, cacheHash,
                   reusedSurrogate, hashOnlyCollapsed, servedStale,
                   seqWrapped, mixedBinaryDiverged>>

DualReadCheck ==
    /\ stage = "dual_read_verify" /\ ~dualReadVerified
    /\ AllNaturalMapped /\ AllContentsMapped
    /\ dualReadVerified' = TRUE
    /\ UNCHANGED <<stage, dbGen, ops, natTorrents, natContents, liveMap, internalContents,
                   nextId, retiredIds, seqExhausted, backfillPaused,
                   hasCache, cacheSid, cacheHash,
                   reusedSurrogate, hashOnlyCollapsed, servedStale,
                   seqWrapped, mixedBinaryDiverged>>

ActivateInternal ==
    /\ stage = "dual_read_verify" /\ dualReadVerified /\ ~seqExhausted
    /\ AllNaturalMapped /\ AllContentsMapped
    /\ stage' = "internal_active"
    /\ UNCHANGED <<dbGen, ops, natTorrents, natContents, liveMap, internalContents,
                   nextId, retiredIds, seqExhausted, backfillPaused, dualReadVerified,
                   hasCache, cacheSid, cacheHash,
                   reusedSurrogate, hashOnlyCollapsed, servedStale,
                   seqWrapped, mixedBinaryDiverged>>

Rollback ==
    /\ stage \in {"dual_write_backfill", "dual_read_verify", "internal_active"}
    /\ stage' = "rolled_back"
    /\ dbGen' = 1
    /\ liveMap' = [h \in Hashes |-> 0]
    /\ internalContents' = {}
    /\ hasCache' = FALSE
    /\ dualReadVerified' = FALSE
    /\ UNCHANGED <<ops, natTorrents, natContents, nextId, retiredIds, seqExhausted,
                   backfillPaused, cacheSid, cacheHash,
                   reusedSurrogate, hashOnlyCollapsed, servedStale,
                   seqWrapped, mixedBinaryDiverged>>

Done ==
    /\ stage \in {"internal_active", "rolled_back"} \/ seqExhausted
    /\ UNCHANGED vars

Next ==
    \/ StartBackfill
    \/ InterruptBackfill
    \/ ResumeBackfill
    \/ \E h \in Hashes :
         BackfillStep(h) \/ InsertOrRecreate(h) \/ DeleteTorrent(h) \/
         ReaderCacheMapping(h) \/ MixedBinaryWrite(h)
    \/ \E h \in Hashes, c \in Classes : AddClassification(h, c)
    \/ ReaderServeCached
    \/ EnterDualRead
    \/ DualReadCheck
    \/ ActivateInternal
    \/ Rollback
    \/ Done

Spec == Init /\ [][Next]_vars

ProgressSpec ==
    /\ Spec
    /\ WF_vars(StartBackfill)
    /\ WF_vars(ResumeBackfill)
    /\ WF_vars(BackfillStep("h1"))
    /\ WF_vars(BackfillStep("h2"))
    /\ WF_vars(EnterDualRead)
    /\ WF_vars(DualReadCheck)
    /\ WF_vars(ActivateInternal)

\* --- Invariants ---

NoSurrogateReuse ==
    /\ ~reusedSurrogate
    /\ \A h \in Hashes : liveMap[h] = 0 \/ ~(liveMap[h] \in retiredIds)

NoHashOnlyCollapse == ~hashOnlyCollapsed

NoStaleMappingServed == ~servedStale

NoSequenceWrap == ~seqWrapped /\ nextId <= MaxSeq + 1

NoMixedBinaryMismatch ==
    /\ ~mixedBinaryDiverged
    /\ (stage \in {"dual_read_verify", "internal_active"} => AllNaturalMapped)

RollbackPreservesPublicState ==
    stage = "rolled_back" => (dbGen = 1 /\ \A h \in Hashes : liveMap[h] = 0)

\* --- Liveness Property ---

ReachesTerminalStage ==
    <>(stage \in {"internal_active", "rolled_back"} \/ seqExhausted)
=============================================================================
