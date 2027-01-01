------------------------- MODULE CachedBlockFilter -------------------------
\* Authoritative in-memory cached blocked-torrents filter for DHT crawler triage.
\*
\* Authoritative code:
\*   - bitmagnet-rs/crates/bitmagnet-blocking/src/filter.rs (`read_filter`)
\*   - bitmagnet-rs/crates/bitmagnet-dht-crawler/src/cached_blocked_torrents.rs (`CachedBlockedTorrents`)
\*   - bitmagnet-rs/crates/bitmagnet-dht-crawler/src/downstream_composition.rs (composition wiring)
\*
\* Variable writers:
\*   - dbBlocked: LocalBlockCommit (PgBlockedTorrents::block / mark_if_absent commit),
\*                ExternalBlockCommit (GraphQL, classifier, or another crawler)
\*   - localCommitted: LocalBlockCommit (tracks committed blocks from this crawler instance)
\*   - epoch: LocalBlockCommit (+1 on commit; also bumped in Fault = "MarksBeforeCommit")
\*   - evictedAtEpoch: LocalBlockCommit (when locallyBlocked overflows MaxLocal)
\*   - locallyBlocked: LocalBlockCommit (insert/update or clear on overflow),
\*                     RefreshOk (retains only entries with entryEpoch > refreshStartEpoch),
\*                     LocalBlockFail (only under Fault = "MarksBeforeCommit")
\*   - hasSnapshot, snapshotBlocked, snapshotAge, snapshotCaptureAge:
\*       RefreshOk (installs fresh snapshot with age = refreshAge from capture start, or 0 under
\*                  Fault = "ClocksFromInstall"),
\*       LocalBlockCommit (invalidates snapshot on cap overflow),
\*       Tick (increments snapshotAge and snapshotCaptureAge up to TTL),
\*       RefreshFail (only under Fault = "FailsOpenOnRefreshError")
\*   - refreshInflight, refreshStartEpoch, refreshAge, refreshSnapshot:
\*       RefreshStart (acquires refresh_lock, captures epoch, load_started_at, and DB snapshot),
\*       Tick (increments refreshAge up to TTL while refreshInflight),
\*       RefreshOk (when refreshAge < TTL: retries if refreshStartEpoch < evictedAtEpoch,
\*                  else installs and clears),
\*       RefreshExpired (when refreshAge >= TTL: discards already-expired read and fails closed),
\*       RefreshFail (clears inflight without modifying snapshot)
\*   - lastFilterOk, failedOpen, servedExpired, refusedValid:
\*       FilterFast, RefreshStart, RefreshOk, RefreshExpired, RefreshFail.

EXTENDS Naturals, FiniteSets

CONSTANTS
    Hashes,
    TTL,
    MaxLocal,
    MaxEpoch,
    Fault

VARIABLES
    dbBlocked,
    localCommitted,
    epoch,
    evictedAtEpoch,
    locallyBlocked,
    hasSnapshot,
    snapshotBlocked,
    snapshotAge,
    snapshotCaptureAge,
    refreshInflight,
    refreshStartEpoch,
    refreshAge,
    refreshSnapshot,
    lastFilterOk,
    failedOpen,
    servedExpired,
    refusedValid

vars == <<
    dbBlocked, localCommitted, epoch, evictedAtEpoch, locallyBlocked,
    hasSnapshot, snapshotBlocked, snapshotAge, snapshotCaptureAge,
    refreshInflight, refreshStartEpoch, refreshAge, refreshSnapshot,
    lastFilterOk, failedOpen, servedExpired, refusedValid
>>

\* Helper: domain of the partial map `locallyBlocked` (represented as a function
\* from `Hashes` to `0..MaxEpoch`, where `0` means absent and `> 0` is commit epoch).
LocalKeys(m) == { h \in Hashes : m[h] > 0 }

EmptyMap == [h \in Hashes |-> 0]

Init ==
    /\ dbBlocked = {}
    /\ localCommitted = {}
    /\ epoch = 0
    /\ evictedAtEpoch = 0
    /\ locallyBlocked = EmptyMap
    /\ hasSnapshot = FALSE
    /\ snapshotBlocked = {}
    /\ snapshotAge = 0
    /\ snapshotCaptureAge = 0
    /\ refreshInflight = FALSE
    /\ refreshStartEpoch = 0
    /\ refreshAge = 0
    /\ refreshSnapshot = {}
    /\ lastFilterOk = FALSE
    /\ failedOpen = FALSE
    /\ servedExpired = FALSE
    /\ refusedValid = FALSE

\* Guard provenance: CachedBlockedTorrents::try_filter_cached checks snapshot.is_some()
\* and now.saturating_duration_since(snapshot.loaded_at) < self.refresh_interval.
FilterFast ==
    /\ ~refreshInflight
    /\ hasSnapshot
    /\ (snapshotAge < TTL \/ Fault = "NeverRefreshesExpired")
    /\ lastFilterOk' = TRUE
    /\ servedExpired' = (servedExpired \/ snapshotAge >= TTL \/ snapshotCaptureAge >= TTL)
    /\ UNCHANGED <<dbBlocked, localCommitted, epoch, evictedAtEpoch, locallyBlocked,
                   hasSnapshot, snapshotBlocked, snapshotAge, snapshotCaptureAge,
                   refreshInflight, refreshStartEpoch, refreshAge, refreshSnapshot,
                   failedOpen, refusedValid>>

\* Guard provenance: CachedBlockedTorrents::filter acquires single-flight refresh_lock
\* when snapshot is absent or expired, captures load_start_epoch = state.epoch and
\* load_started_at = Instant::now(), and starts read_filter().
RefreshStart ==
    /\ ~refreshInflight
    /\ (~hasSnapshot \/ (snapshotAge >= TTL /\ Fault # "NeverRefreshesExpired"))
    /\ IF Fault = "RefusesEverything" THEN
           /\ lastFilterOk' = FALSE
           /\ refusedValid' = TRUE
           /\ UNCHANGED <<dbBlocked, localCommitted, epoch, evictedAtEpoch, locallyBlocked,
                          hasSnapshot, snapshotBlocked, snapshotAge, snapshotCaptureAge,
                          refreshInflight, refreshStartEpoch, refreshAge, refreshSnapshot,
                          failedOpen, servedExpired>>
       ELSE
           /\ refreshInflight' = TRUE
           /\ refreshStartEpoch' = epoch
           /\ refreshAge' = 0
           /\ refreshSnapshot' = dbBlocked
           /\ UNCHANGED <<dbBlocked, localCommitted, epoch, evictedAtEpoch, locallyBlocked,
                          hasSnapshot, snapshotBlocked, snapshotAge, snapshotCaptureAge,
                          lastFilterOk, failedOpen, servedExpired, refusedValid>>

\* Guard provenance: CachedBlockedTorrents::filter verifies finished_at - load_started_at <
\* refresh_interval, checks load_start_epoch < state.evicted_at_epoch (retrying under
\* refresh_lock if true), otherwise installs snapshot with loaded_at = load_started_at
\* and retains only locally_blocked entries with entry_epoch > load_start_epoch.
RefreshOk ==
    /\ refreshInflight
    /\ (refreshAge < TTL \/ Fault = "ClocksFromInstall")
    /\ IF refreshStartEpoch < evictedAtEpoch /\ Fault # "StaleRefreshAfterEviction" THEN
           /\ refreshInflight' = TRUE
           /\ refreshStartEpoch' = epoch
           /\ refreshAge' = 0
           /\ refreshSnapshot' = dbBlocked
           /\ UNCHANGED <<dbBlocked, localCommitted, epoch, evictedAtEpoch, locallyBlocked,
                          hasSnapshot, snapshotBlocked, snapshotAge, snapshotCaptureAge,
                          lastFilterOk, failedOpen, servedExpired, refusedValid>>
       ELSE
           LET nextLocal ==
               IF Fault = "ClearsLocalOnStaleRefresh" THEN EmptyMap
               ELSE [h \in Hashes |->
                       IF locallyBlocked[h] > refreshStartEpoch THEN locallyBlocked[h] ELSE 0]
               installedAge ==
               IF Fault = "ClocksFromInstall" THEN 0 ELSE refreshAge
           IN
           /\ hasSnapshot' = TRUE
           /\ snapshotBlocked' = refreshSnapshot
           /\ snapshotAge' = installedAge
           /\ snapshotCaptureAge' = refreshAge
           /\ locallyBlocked' = nextLocal
           /\ refreshInflight' = FALSE
           /\ refreshStartEpoch' = 0
           /\ refreshAge' = 0
           /\ refreshSnapshot' = {}
           /\ lastFilterOk' = TRUE
           /\ servedExpired' = (servedExpired \/ refreshAge >= TTL)
           /\ UNCHANGED <<dbBlocked, localCommitted, epoch, evictedAtEpoch,
                          failedOpen, refusedValid>>

\* Guard provenance: CachedBlockedTorrents::filter discards a slow read when
\* finished_at.saturating_duration_since(load_started_at) >= self.refresh_interval and
\* returns Err(DhtLookupError::NoAnswer) without mutating snapshot or locally_blocked.
RefreshExpired ==
    /\ refreshInflight
    /\ refreshAge >= TTL
    /\ Fault # "ClocksFromInstall"
    /\ refreshInflight' = FALSE
    /\ refreshStartEpoch' = 0
    /\ refreshAge' = 0
    /\ refreshSnapshot' = {}
    /\ lastFilterOk' = FALSE
    /\ UNCHANGED <<dbBlocked, localCommitted, epoch, evictedAtEpoch, locallyBlocked,
                   hasSnapshot, snapshotBlocked, snapshotAge, snapshotCaptureAge,
                   failedOpen, servedExpired, refusedValid>>

\* Guard provenance: CachedBlockedTorrents::filter propagates `source.read_filter().await?`
\* without mutating snapshot, loaded_at, or locally_blocked (fail closed).
RefreshFail ==
    /\ refreshInflight
    /\ IF Fault = "FailsOpenOnRefreshError" THEN
           /\ hasSnapshot' = TRUE
           /\ snapshotBlocked' = {}
           /\ snapshotAge' = 0
           /\ snapshotCaptureAge' = 0
           /\ refreshInflight' = FALSE
           /\ refreshStartEpoch' = 0
           /\ refreshAge' = 0
           /\ refreshSnapshot' = {}
           /\ lastFilterOk' = TRUE
           /\ failedOpen' = TRUE
           /\ UNCHANGED <<dbBlocked, localCommitted, epoch, evictedAtEpoch,
                          locallyBlocked, servedExpired, refusedValid>>
       ELSE
           /\ refreshInflight' = FALSE
           /\ refreshStartEpoch' = 0
           /\ refreshAge' = 0
           /\ refreshSnapshot' = {}
           /\ lastFilterOk' = FALSE
           /\ UNCHANGED <<dbBlocked, localCommitted, epoch, evictedAtEpoch, locallyBlocked,
                          hasSnapshot, snapshotBlocked, snapshotAge, snapshotCaptureAge,
                          failedOpen, servedExpired, refusedValid>>

\* Guard provenance: CachedBlockedTorrents::block and mark_if_absent call record_local_block
\* only after the underlying PgBlockedTorrents write commits.
LocalBlockCommit(h) ==
    /\ h \in Hashes
    /\ epoch < MaxEpoch
    /\ LET nextEpoch == epoch + 1
           alreadyLocal == locallyBlocked[h] > 0
           overflow == ~alreadyLocal /\ Cardinality(LocalKeys(locallyBlocked)) >= MaxLocal
       IN
       /\ dbBlocked' = dbBlocked \cup {h}
       /\ localCommitted' = localCommitted \cup {h}
       /\ epoch' = nextEpoch
       /\ IF overflow THEN
              /\ evictedAtEpoch' = nextEpoch
              /\ locallyBlocked' = EmptyMap
              /\ hasSnapshot' = FALSE
              /\ snapshotBlocked' = {}
              /\ snapshotAge' = 0
              /\ snapshotCaptureAge' = 0
          ELSE
              /\ locallyBlocked' = [locallyBlocked EXCEPT ![h] = nextEpoch]
              /\ UNCHANGED <<evictedAtEpoch, hasSnapshot, snapshotBlocked, snapshotAge, snapshotCaptureAge>>
       /\ UNCHANGED <<refreshInflight, refreshStartEpoch, refreshAge, refreshSnapshot,
                      lastFilterOk, failedOpen, servedExpired, refusedValid>>

\* Guard provenance: failed block / mark_if_absent returns Err (or Ok(false)) before
\* record_local_block, leaving cache state unchanged.
LocalBlockFail(h) ==
    /\ h \in Hashes
    /\ epoch < MaxEpoch
    /\ IF Fault = "MarksBeforeCommit" THEN
           LET nextEpoch == epoch + 1
           IN
           /\ epoch' = nextEpoch
           /\ locallyBlocked' = [locallyBlocked EXCEPT ![h] = nextEpoch]
           /\ UNCHANGED <<dbBlocked, localCommitted, evictedAtEpoch, hasSnapshot,
                          snapshotBlocked, snapshotAge, snapshotCaptureAge,
                          refreshInflight, refreshStartEpoch, refreshAge, refreshSnapshot,
                          lastFilterOk, failedOpen, servedExpired, refusedValid>>
       ELSE
           UNCHANGED vars

\* Another writer (GraphQL, classifier, or another crawler) commits a block to PostgreSQL.
ExternalBlockCommit(h) ==
    /\ h \in Hashes
    /\ h \notin dbBlocked
    /\ dbBlocked' = dbBlocked \cup {h}
    /\ UNCHANGED <<localCommitted, epoch, evictedAtEpoch, locallyBlocked, hasSnapshot,
                   snapshotBlocked, snapshotAge, snapshotCaptureAge,
                   refreshInflight, refreshStartEpoch, refreshAge, refreshSnapshot,
                   lastFilterOk, failedOpen, servedExpired, refusedValid>>

\* Monotonic clock tick advancing installed snapshot age and/or in-flight refresh age toward TTL.
Tick ==
    /\ (hasSnapshot /\ (snapshotAge < TTL \/ snapshotCaptureAge < TTL))
       \/ (refreshInflight /\ refreshAge < TTL)
    /\ snapshotAge' = IF hasSnapshot /\ snapshotAge < TTL THEN snapshotAge + 1 ELSE snapshotAge
    /\ snapshotCaptureAge' = IF hasSnapshot /\ snapshotCaptureAge < TTL
                             THEN snapshotCaptureAge + 1 ELSE snapshotCaptureAge
    /\ refreshAge' = IF refreshInflight /\ refreshAge < TTL THEN refreshAge + 1 ELSE refreshAge
    /\ UNCHANGED <<dbBlocked, localCommitted, epoch, evictedAtEpoch, locallyBlocked,
                   hasSnapshot, snapshotBlocked, refreshInflight, refreshStartEpoch,
                   refreshSnapshot, lastFilterOk, failedOpen, servedExpired, refusedValid>>

Next ==
    \/ FilterFast
    \/ RefreshStart
    \/ RefreshOk
    \/ RefreshExpired
    \/ RefreshFail
    \/ \E h \in Hashes : LocalBlockCommit(h)
    \/ \E h \in Hashes : LocalBlockFail(h)
    \/ \E h \in Hashes : ExternalBlockCommit(h)
    \/ Tick

Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(Tick)
    /\ WF_vars(RefreshStart)
    /\ SF_vars(RefreshOk)
    /\ WF_vars(RefreshExpired)

\* ---- Safety invariants ----

LocalBlocksNeverLost ==
    hasSnapshot => \A h \in localCommitted :
        h \in snapshotBlocked \/ h \in LocalKeys(locallyBlocked)

NoUncommittedLocalOverride ==
    /\ LocalKeys(locallyBlocked) \subseteq dbBlocked
    /\ snapshotBlocked \subseteq dbBlocked

LocalOverridesBounded ==
    Cardinality(LocalKeys(locallyBlocked)) <= MaxLocal

FailClosedOnRefreshError ==
    ~failedOpen

ExpiredSnapshotNotServed ==
    ~servedExpired

NeverRefusesValid ==
    ~refusedValid

SnapshotAgeBounded ==
    /\ snapshotAge <= TTL
    /\ snapshotCaptureAge <= TTL
    /\ refreshAge <= TTL

SnapshotClockedFromCapture ==
    hasSnapshot => snapshotAge = snapshotCaptureAge

Safety ==
    /\ LocalBlocksNeverLost
    /\ NoUncommittedLocalOverride
    /\ LocalOverridesBounded
    /\ FailClosedOnRefreshError
    /\ ExpiredSnapshotNotServed
    /\ NeverRefusesValid
    /\ SnapshotAgeBounded
    /\ SnapshotClockedFromCapture

\* ---- Liveness properties ----

ExternalBlockEventuallyObserved ==
    \A h \in Hashes :
        (h \in dbBlocked) ~>
            (hasSnapshot /\ snapshotAge < TTL /\ (h \in snapshotBlocked \/ h \in LocalKeys(locallyBlocked)))

InflightRefreshCompletes ==
    refreshInflight ~> ~refreshInflight

Progress ==
    /\ ExternalBlockEventuallyObserved
    /\ InflightRefreshCompletes

=============================================================================
