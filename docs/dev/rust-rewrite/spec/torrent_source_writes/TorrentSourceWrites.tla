------------------------- MODULE TorrentSourceWrites -------------------------
\* Simultaneous first save, DHT scrape/rescrape, import, delete, rescrape clock
\* read, and classifier job execution over `torrents` and `torrents_torrent_sources` (#804).
\*
\* Writers of modeled state:
\*   torrentExists : FirstSave, ImportCommit, DeleteTorrent
\*   dhtPresent    : FirstSave, ScrapeCommit, ImportCommit(dht), DeleteTorrent
\*   rarbgPresent  : ImportCommit(rarbg), DeleteTorrent, (buggy ScrapeCommit)
\*   dhtSeeders    : ScrapeCommit, FirstSave/ImportCommit(reset to -1), DeleteTorrent
\*   dhtUpdatedAt  : FirstSave, ScrapeCommit, ImportCommit(dht), DeleteTorrent
\*   dhtSeenCount  : FirstSave, ScrapeCommit, ImportCommit(dht), DeleteTorrent
\*   dhtPubDate    : FirstSave, ScrapeCommit(NULLIF legacy zero), ImportCommit(dht), DeleteTorrent
\*   jobPending    : FirstSave, ImportCommit, RunClassifyJob, DeleteTorrent, (buggy ScrapeCommit)
\*
\* Guard provenance:
\*   - ScrapeCommit parent check: `WHERE EXISTS (SELECT FROM torrents WHERE info_hash = ... FOR KEY SHARE)`
\*     in `pg_source_batch_writer.rs` (relaxed by Fault = "orphan_delete").
\*   - ScrapeCommit published_at rule: `NULLIF(old.published_at, '0001-01-01 00:00:00+00')`
\*     in `pg_source_batch_writer.rs` (relaxed by Fault = "clobber_pub").
\*   - ImportCommit change gate: `WHERE old.published_at IS DISTINCT FROM EXCLUDED.published_at`
\*     in `bitmagnet-importer/src/rows.rs`.
\*   - RescrapeClockRead staleness: `info_hash_triage.rs::DhtInfoHashTriageConfig::lacks`.
EXTENDS Integers

CONSTANTS Fault, MaxTime, MaxOps

VARIABLES
    now, ops, torrentExists,
    dhtPresent, rarbgPresent,
    dhtSeeders, dhtUpdatedAt, dhtSeenCount, dhtPubDate,
    scraping, scrapeVal,
    importing, importSrc, importPub,
    classifyVer, classifiedVer, jobPending,
    expectedObs, lastScrapeAt, validDhtPubSet,
    scrapeEnqueuedJob, lostSourceOnContention, sawStaleAfterRescrape

vars == <<
    now, ops, torrentExists,
    dhtPresent, rarbgPresent,
    dhtSeeders, dhtUpdatedAt, dhtSeenCount, dhtPubDate,
    scraping, scrapeVal,
    importing, importSrc, importPub,
    classifyVer, classifiedVer, jobPending,
    expectedObs, lastScrapeAt, validDhtPubSet,
    scrapeEnqueuedJob, lostSourceOnContention, sawStaleAfterRescrape
>>

\* PubDate values: "none", "legacy_zero", "d1", "d2"
IsValidPub(p) == p \in {"d1", "d2"}

DhtNeedsRescrape ==
    /\ torrentExists
    /\ (~dhtPresent \/ dhtSeeders = -1 \/ dhtUpdatedAt + 1 <= now)

Init ==
    /\ now = 0 /\ ops = 0 /\ torrentExists = FALSE
    /\ dhtPresent = FALSE /\ rarbgPresent = FALSE
    /\ dhtSeeders = -1 /\ dhtUpdatedAt = 0 /\ dhtSeenCount = 0 /\ dhtPubDate = "none"
    /\ scraping = FALSE /\ scrapeVal = 0
    /\ importing = FALSE /\ importSrc = "dht" /\ importPub = "none"
    /\ classifyVer = 0 /\ classifiedVer = 0 /\ jobPending = FALSE
    /\ expectedObs = 0 /\ lastScrapeAt = -1 /\ validDhtPubSet = FALSE
    /\ scrapeEnqueuedJob = FALSE /\ lostSourceOnContention = FALSE /\ sawStaleAfterRescrape = FALSE

Tick ==
    /\ now < MaxTime
    /\ now' = now + 1
    /\ UNCHANGED <<ops, torrentExists, dhtPresent, rarbgPresent,
                   dhtSeeders, dhtUpdatedAt, dhtSeenCount, dhtPubDate,
                   scraping, scrapeVal, importing, importSrc, importPub,
                   classifyVer, classifiedVer, jobPending,
                   expectedObs, lastScrapeAt, validDhtPubSet,
                   scrapeEnqueuedJob, lostSourceOnContention, sawStaleAfterRescrape>>

FirstSave(legacyZero) ==
    /\ ops < MaxOps
    /\ ops' = ops + 1
    /\ torrentExists' = TRUE
    /\ dhtPresent' = TRUE
    /\ dhtSeeders' = IF dhtPresent THEN dhtSeeders ELSE -1
    /\ dhtUpdatedAt' = IF dhtPresent THEN dhtUpdatedAt ELSE now
    /\ dhtSeenCount' = IF dhtPresent THEN dhtSeenCount ELSE 1
    /\ dhtPubDate' = IF dhtPresent THEN dhtPubDate ELSE (IF legacyZero THEN "legacy_zero" ELSE "none")
    /\ classifyVer' = classifyVer + 1
    /\ jobPending' = TRUE
    /\ expectedObs' = IF dhtPresent THEN expectedObs ELSE 1
    /\ UNCHANGED <<now, rarbgPresent, scraping, scrapeVal, importing, importSrc, importPub,
                   classifiedVer, lastScrapeAt, validDhtPubSet,
                   scrapeEnqueuedJob, lostSourceOnContention, sawStaleAfterRescrape>>

ScrapeStart(v) ==
    /\ ops < MaxOps /\ ~scraping /\ torrentExists
    /\ ops' = ops + 1
    /\ scraping' = TRUE /\ scrapeVal' = v
    /\ UNCHANGED <<now, torrentExists, dhtPresent, rarbgPresent,
                   dhtSeeders, dhtUpdatedAt, dhtSeenCount, dhtPubDate,
                   importing, importSrc, importPub,
                   classifyVer, classifiedVer, jobPending,
                   expectedObs, lastScrapeAt, validDhtPubSet,
                   scrapeEnqueuedJob, lostSourceOnContention, sawStaleAfterRescrape>>

ScrapeCommit ==
    /\ scraping
    /\ scraping' = FALSE
    /\ IF ~torrentExists /\ Fault # "orphan_delete" THEN
          UNCHANGED <<now, ops, torrentExists, dhtPresent, rarbgPresent,
                      dhtSeeders, dhtUpdatedAt, dhtSeenCount, dhtPubDate,
                      scrapeVal, importing, importSrc, importPub,
                      classifyVer, classifiedVer, jobPending,
                      expectedObs, lastScrapeAt, validDhtPubSet,
                      scrapeEnqueuedJob, lostSourceOnContention, sawStaleAfterRescrape>>
       ELSE
          LET sameCounts == dhtPresent /\ dhtSeeders = scrapeVal
              dropTsOnly == (Fault = "drop_ts_only") /\ sameCounts
              lostOther  == (Fault = "drop_contention") /\ importing /\ rarbgPresent
              nextPub    == IF ~dhtPresent THEN "none"
                            ELSE IF Fault = "clobber_pub" THEN "none"
                            ELSE IF dhtPubDate = "legacy_zero" THEN "none"
                            ELSE dhtPubDate
          IN IF dropTsOnly THEN
                /\ expectedObs' = expectedObs + 1
                /\ lastScrapeAt' = now
                /\ UNCHANGED <<now, ops, torrentExists, dhtPresent, rarbgPresent,
                               dhtSeeders, dhtUpdatedAt, dhtSeenCount, dhtPubDate,
                               scrapeVal, importing, importSrc, importPub,
                               classifyVer, classifiedVer, jobPending,
                               validDhtPubSet, scrapeEnqueuedJob, lostSourceOnContention,
                               sawStaleAfterRescrape>>
             ELSE
                /\ dhtPresent' = TRUE
                /\ rarbgPresent' = IF lostOther THEN FALSE ELSE rarbgPresent
                /\ dhtSeeders' = scrapeVal
                /\ dhtUpdatedAt' = now
                /\ dhtSeenCount' = IF dhtPresent THEN dhtSeenCount + 1 ELSE 1
                /\ dhtPubDate' = nextPub
                /\ jobPending' = (jobPending \/ (Fault = "scrape_enqueues_job"))
                /\ expectedObs' = expectedObs + 1
                /\ lastScrapeAt' = now
                /\ scrapeEnqueuedJob' = (scrapeEnqueuedJob \/ (Fault = "scrape_enqueues_job"))
                /\ lostSourceOnContention' = (lostSourceOnContention \/ lostOther)
                /\ UNCHANGED <<now, ops, torrentExists, scrapeVal, importing, importSrc, importPub,
                               classifyVer, classifiedVer, validDhtPubSet, sawStaleAfterRescrape>>

ImportStart(src, pub) ==
    /\ ops < MaxOps /\ ~importing
    /\ ops' = ops + 1
    /\ importing' = TRUE /\ importSrc' = src /\ importPub' = pub
    /\ UNCHANGED <<now, torrentExists, dhtPresent, rarbgPresent,
                   dhtSeeders, dhtUpdatedAt, dhtSeenCount, dhtPubDate,
                   scraping, scrapeVal, classifyVer, classifiedVer, jobPending,
                   expectedObs, lastScrapeAt, validDhtPubSet,
                   scrapeEnqueuedJob, lostSourceOnContention, sawStaleAfterRescrape>>

ImportCommit ==
    /\ importing
    /\ importing' = FALSE
    /\ torrentExists' = TRUE
    /\ IF importSrc = "dht" THEN
          LET effPub == IF dhtPresent /\ importPub = "none" /\ Fault # "clobber_pub"
                        THEN dhtPubDate ELSE importPub
              changed == ~torrentExists \/ ~dhtPresent \/ (dhtPubDate # effPub)
          IN /\ dhtPresent' = TRUE
             /\ dhtSeeders' = IF dhtPresent THEN dhtSeeders ELSE -1
             /\ dhtSeenCount' = IF dhtPresent THEN dhtSeenCount ELSE 1
             /\ dhtPubDate' = effPub
             /\ dhtUpdatedAt' = IF changed THEN now ELSE dhtUpdatedAt
             /\ classifyVer' = IF changed THEN classifyVer + 1 ELSE classifyVer
             /\ jobPending' = (jobPending \/ (changed /\ Fault # "skip_import_job"))
             /\ expectedObs' = IF dhtPresent THEN expectedObs ELSE expectedObs + 1
             /\ validDhtPubSet' = (validDhtPubSet \/ IsValidPub(effPub))
             /\ UNCHANGED <<now, ops, rarbgPresent, scraping, scrapeVal, importSrc, importPub,
                            classifiedVer, lastScrapeAt, scrapeEnqueuedJob,
                            lostSourceOnContention, sawStaleAfterRescrape>>
       ELSE
          LET changed == ~torrentExists \/ ~rarbgPresent \/ (importPub # "none")
          IN /\ rarbgPresent' = TRUE
             /\ classifyVer' = IF changed THEN classifyVer + 1 ELSE classifyVer
             /\ jobPending' = (jobPending \/ (changed /\ Fault # "skip_import_job"))
             /\ UNCHANGED <<now, ops, dhtPresent, dhtSeeders, dhtUpdatedAt, dhtSeenCount, dhtPubDate,
                            scraping, scrapeVal, importSrc, importPub, classifiedVer,
                            expectedObs, lastScrapeAt, validDhtPubSet,
                            scrapeEnqueuedJob, lostSourceOnContention, sawStaleAfterRescrape>>

DeleteTorrent ==
    /\ ops < MaxOps /\ torrentExists
    /\ ops' = ops + 1
    /\ torrentExists' = FALSE
    /\ dhtPresent' = FALSE /\ rarbgPresent' = FALSE
    /\ dhtSeeders' = -1 /\ dhtUpdatedAt' = 0 /\ dhtSeenCount' = 0 /\ dhtPubDate' = "none"
    /\ classifiedVer' = classifyVer /\ jobPending' = FALSE
    /\ expectedObs' = 0 /\ lastScrapeAt' = -1 /\ validDhtPubSet' = FALSE
    /\ sawStaleAfterRescrape' = FALSE
    /\ UNCHANGED <<now, scraping, scrapeVal, importing, importSrc, importPub,
                   classifyVer, scrapeEnqueuedJob, lostSourceOnContention>>

RescrapeClockRead ==
    /\ torrentExists /\ dhtPresent
    /\ sawStaleAfterRescrape' =
        (sawStaleAfterRescrape \/ (lastScrapeAt >= 0 /\ lastScrapeAt + 1 > now /\ DhtNeedsRescrape))
    /\ UNCHANGED <<now, ops, torrentExists, dhtPresent, rarbgPresent,
                   dhtSeeders, dhtUpdatedAt, dhtSeenCount, dhtPubDate,
                   scraping, scrapeVal, importing, importSrc, importPub,
                   classifyVer, classifiedVer, jobPending,
                   expectedObs, lastScrapeAt, validDhtPubSet,
                   scrapeEnqueuedJob, lostSourceOnContention>>

RunClassifyJob ==
    /\ jobPending
    /\ classifiedVer' = classifyVer
    /\ jobPending' = FALSE
    /\ UNCHANGED <<now, ops, torrentExists, dhtPresent, rarbgPresent,
                   dhtSeeders, dhtUpdatedAt, dhtSeenCount, dhtPubDate,
                   scraping, scrapeVal, importing, importSrc, importPub,
                   classifyVer, expectedObs, lastScrapeAt, validDhtPubSet,
                   scrapeEnqueuedJob, lostSourceOnContention, sawStaleAfterRescrape>>

Done == ops = MaxOps /\ ~scraping /\ ~importing /\ ~jobPending /\ UNCHANGED vars

Next ==
    \/ Tick
    \/ FirstSave(FALSE) \/ FirstSave(TRUE)
    \/ \E v \in {0, 1}: ScrapeStart(v)
    \/ ScrapeCommit
    \/ \E src \in {"dht", "rarbg"}, pub \in {"none", "d1", "d2"}: ImportStart(src, pub)
    \/ ImportCommit
    \/ DeleteTorrent
    \/ RescrapeClockRead
    \/ RunClassifyJob
    \/ Done

Spec == Init /\ [][Next]_vars

\* --- Invariants ---
NoOrphanSources == ~torrentExists => (~dhtPresent /\ ~rarbgPresent)
SeenCountMatchesObservations ==
    IF torrentExists /\ dhtPresent THEN dhtSeenCount = expectedObs ELSE expectedObs = 0
PublishedAtPreserved ==
    (torrentExists /\ validDhtPubSet) => (dhtPresent /\ IsValidPub(dhtPubDate))
RescrapeClockAdvances ==
    /\ ~sawStaleAfterRescrape
    /\ (lastScrapeAt >= 0 /\ torrentExists) => (dhtPresent /\ dhtUpdatedAt >= lastScrapeAt)
RequiredWorkScheduled ==
    ~torrentExists \/ classifiedVer = classifyVer \/ jobPending
ScopedScrapeException == ~scrapeEnqueuedJob
NoLostSourceUnderContention == ~lostSourceOnContention
=============================================================================
