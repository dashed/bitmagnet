------------------------ MODULE TorrentFilesRetirement ------------------------
\* End-to-end 7-stage retirement lifecycle for `torrent_files` (#801):
\*   dual_write -> backfill -> full_comparison -> shadow_reads
\*   -> blob_only -> final_validation -> retired
\*
\* Authoritative code:
\*   - bitmagnet-rs/crates/bitmagnet-db/src/compatibility.rs
\*   - bitmagnet-rs/crates/bitmagnet-service/src/catalog/stored_files.rs
\*   - internal/blobmigration/consistency/compatibility_generation.go
\*   - internal/app/cmd/blobmigrationcmd/command.go
\*
\* Variable writers:
\*   - stage, dbGeneration, tableExists:
\*       CompleteBackfill, CompleteFullComparison, CompleteShadowReads,
\*       EnterBlobOnly, CompleteFinalValidation, RetireTable,
\*       LocalFlagShortcutRetire (Fault = "LocalFlagBypass"),
\*       RollbackBeforeBoundary, IllegalRollbackPastBoundary (Fault = "RollbackPastBoundary"),
\*       RestoreFromBackup, LiveRepair, ConcurrentWrite
\*   - localFlag: ToggleLocalFlag
\*   - epoch, backfillDone, parityEpoch, shadowOk, finalValidatedEpoch:
\*       CompleteBackfill, CompleteFullComparison, CompleteShadowReads,
\*       CompleteFinalValidation, ConcurrentWrite, LiveRepair, CrashAndRestart,
\*       RollbackBeforeBoundary, RestoreFromBackup
\*   - legacyWritersActive: DrainLegacyWriters, RollbackBeforeBoundary, RestoreFromBackup
\*   - peakOverlapChecked: CheckPeakOverlap
\*   - backupVerified: VerifyBackup
\*   - crashed: CrashAndRestart
\*   - oldBinaryAdmitted, legacyAccessAfterFence, unsafeRetirement, violatedBoundary:
\*       AttemptOldBinary, AttemptLegacyAccess, RetireTable,
\*       LocalFlagShortcutRetire, IllegalRollbackPastBoundary

EXTENDS Naturals

CONSTANTS
    MaxEpoch,
    QuiescedProgress,
    Fault

VARIABLES
    stage,
    dbGeneration,
    tableExists,
    localFlag,
    epoch,
    backfillDone,
    parityEpoch,
    shadowOk,
    legacyWritersActive,
    finalValidatedEpoch,
    peakOverlapChecked,
    backupVerified,
    crashed,
    oldBinaryAdmitted,
    legacyAccessAfterFence,
    unsafeRetirement,
    violatedBoundary

vars == <<
    stage, dbGeneration, tableExists, localFlag,
    epoch, backfillDone, parityEpoch, shadowOk,
    legacyWritersActive, finalValidatedEpoch,
    peakOverlapChecked, backupVerified, crashed,
    oldBinaryAdmitted, legacyAccessAfterFence,
    unsafeRetirement, violatedBoundary
>>

GenerationFor(s) ==
    CASE s \in {"dual_write", "backfill", "full_comparison", "shadow_reads"} -> 1
      [] s \in {"blob_only", "final_validation"} -> 2
      [] OTHER -> 3

Init ==
    /\ stage = "dual_write"
    /\ dbGeneration = 1
    /\ tableExists = TRUE
    /\ localFlag \in (IF QuiescedProgress THEN {TRUE} ELSE {FALSE, TRUE})
    /\ epoch = 1
    /\ backfillDone = FALSE
    /\ parityEpoch = 0
    /\ shadowOk = FALSE
    /\ legacyWritersActive = TRUE
    /\ finalValidatedEpoch = 0
    /\ peakOverlapChecked = FALSE
    /\ backupVerified = FALSE
    /\ crashed = FALSE
    /\ oldBinaryAdmitted = FALSE
    /\ legacyAccessAfterFence = FALSE
    /\ unsafeRetirement = FALSE
    /\ violatedBoundary = FALSE

TrulySafeToRetire ==
    /\ stage = "final_validation"
    /\ dbGeneration = 2
    /\ tableExists
    /\ backfillDone
    /\ parityEpoch = epoch
    /\ shadowOk
    /\ ~legacyWritersActive
    /\ finalValidatedEpoch = epoch
    /\ peakOverlapChecked
    /\ backupVerified

\* Guard provenance: blob-migration queue workers finish migrating all legacy rows.
CompleteBackfill ==
    /\ stage = "dual_write"
    /\ tableExists
    /\ stage' = "backfill"
    /\ backfillDone' = TRUE
    /\ UNCHANGED <<dbGeneration, tableExists, localFlag, epoch, parityEpoch, shadowOk,
                   legacyWritersActive, finalValidatedEpoch, peakOverlapChecked, backupVerified,
                   crashed, oldBinaryAdmitted, legacyAccessAfterFence, unsafeRetirement, violatedBoundary>>

\* Guard provenance: CheckFullParity compares every torrent's blob, extensions, and summary.
CompleteFullComparison ==
    /\ stage = "backfill"
    /\ backfillDone
    /\ tableExists
    /\ stage' = "full_comparison"
    /\ parityEpoch' = epoch
    /\ UNCHANGED <<dbGeneration, tableExists, localFlag, epoch, backfillDone, shadowOk,
                   legacyWritersActive, finalValidatedEpoch, peakOverlapChecked, backupVerified,
                   crashed, oldBinaryAdmitted, legacyAccessAfterFence, unsafeRetirement, violatedBoundary>>

\* Guard provenance: shadow reads validate file browser and sidecar queries against torrent_files.
CompleteShadowReads ==
    /\ stage = "full_comparison"
    /\ parityEpoch = epoch
    /\ tableExists
    /\ stage' = "shadow_reads"
    /\ shadowOk' = TRUE
    /\ UNCHANGED <<dbGeneration, tableExists, localFlag, epoch, backfillDone, parityEpoch,
                   legacyWritersActive, finalValidatedEpoch, peakOverlapChecked, backupVerified,
                   crashed, oldBinaryAdmitted, legacyAccessAfterFence, unsafeRetirement, violatedBoundary>>

\* Guard provenance: storage capacity check confirms peak-overlap headroom before cutover.
CheckPeakOverlap ==
    /\ stage # "retired"
    /\ ~peakOverlapChecked
    /\ peakOverlapChecked' = TRUE
    /\ UNCHANGED <<stage, dbGeneration, tableExists, localFlag, epoch, backfillDone, parityEpoch,
                   shadowOk, legacyWritersActive, finalValidatedEpoch, backupVerified,
                   crashed, oldBinaryAdmitted, legacyAccessAfterFence, unsafeRetirement, violatedBoundary>>

\* Guard provenance: verified backup/restore route is recorded before crossing the rollback boundary.
VerifyBackup ==
    /\ stage # "retired"
    /\ ~backupVerified
    /\ backupVerified' = TRUE
    /\ UNCHANGED <<stage, dbGeneration, tableExists, localFlag, epoch, backfillDone, parityEpoch,
                   shadowOk, legacyWritersActive, finalValidatedEpoch, peakOverlapChecked,
                   crashed, oldBinaryAdmitted, legacyAccessAfterFence, unsafeRetirement, violatedBoundary>>

\* Guard provenance: all legacy writers (Go & Rust crawlers writing torrent_files) drain before fence.
DrainLegacyWriters ==
    /\ stage \in {"shadow_reads", "blob_only"}
    /\ legacyWritersActive
    /\ legacyWritersActive' = FALSE
    /\ UNCHANGED <<stage, dbGeneration, tableExists, localFlag, epoch, backfillDone, parityEpoch,
                   shadowOk, finalValidatedEpoch, peakOverlapChecked, backupVerified,
                   crashed, oldBinaryAdmitted, legacyAccessAfterFence, unsafeRetirement, violatedBoundary>>

ToggleLocalFlag(enabled) ==
    /\ ~QuiescedProgress
    /\ localFlag # enabled
    /\ localFlag' = enabled
    /\ UNCHANGED <<stage, dbGeneration, tableExists, epoch, backfillDone, parityEpoch, shadowOk,
                   legacyWritersActive, finalValidatedEpoch, peakOverlapChecked, backupVerified,
                   crashed, oldBinaryAdmitted, legacyAccessAfterFence, unsafeRetirement, violatedBoundary>>

\* Guard provenance: compatibility_generation.go / compatibility.rs publishes Gen 2 (`blob_only`) in DB.
EnterBlobOnly ==
    /\ stage = "shadow_reads"
    /\ shadowOk
    /\ parityEpoch = epoch
    /\ tableExists
    /\ (Fault = "SkipsWriterDrain" \/ ~legacyWritersActive)
    /\ stage' = "blob_only"
    /\ dbGeneration' = 2
    /\ finalValidatedEpoch' = 0
    /\ UNCHANGED <<tableExists, localFlag, epoch, backfillDone, parityEpoch, shadowOk,
                   legacyWritersActive, peakOverlapChecked, backupVerified,
                   crashed, oldBinaryAdmitted, legacyAccessAfterFence, unsafeRetirement, violatedBoundary>>

\* Guard provenance: writer-fenced full parity revalidation succeeds while in `blob_only`.
CompleteFinalValidation ==
    /\ stage = "blob_only"
    /\ dbGeneration = 2
    /\ tableExists
    /\ (Fault = "SkipsWriterDrain" \/ ~legacyWritersActive)
    /\ stage' = "final_validation"
    /\ parityEpoch' = epoch
    /\ finalValidatedEpoch' = epoch
    /\ UNCHANGED <<dbGeneration, tableExists, localFlag, epoch, backfillDone, shadowOk,
                   legacyWritersActive, peakOverlapChecked, backupVerified,
                   crashed, oldBinaryAdmitted, legacyAccessAfterFence, unsafeRetirement, violatedBoundary>>

\* Guard provenance: crossing the rollback boundary physically drops torrent_files and commits Gen 3.
RetireTable ==
    /\ Fault # "NeverRetires"
    /\ tableExists
    /\ stage # "retired"
    /\ (stage = "final_validation" \/ (Fault = "SkipsFinalValidation" /\ stage = "blob_only"))
    /\ (Fault = "SkipsFinalValidation" \/ (finalValidatedEpoch = epoch /\ parityEpoch = epoch))
    /\ (Fault = "SkipsWriterDrain" \/ ~legacyWritersActive)
    /\ (Fault = "SkipsPeakOverlapCheck" \/ peakOverlapChecked)
    /\ backupVerified
    /\ stage' = "retired"
    /\ dbGeneration' = 3
    /\ tableExists' = FALSE
    /\ unsafeRetirement' = (unsafeRetirement \/ ~TrulySafeToRetire)
    /\ UNCHANGED <<localFlag, epoch, backfillDone, parityEpoch, shadowOk,
                   legacyWritersActive, finalValidatedEpoch, peakOverlapChecked, backupVerified,
                   crashed, oldBinaryAdmitted, legacyAccessAfterFence, violatedBoundary>>

LocalFlagShortcutRetire ==
    /\ ~QuiescedProgress
    /\ Fault = "LocalFlagBypass"
    /\ localFlag
    /\ tableExists
    /\ stage # "retired"
    /\ stage' = "retired"
    /\ dbGeneration' = 3
    /\ tableExists' = FALSE
    /\ unsafeRetirement' = (unsafeRetirement \/ ~TrulySafeToRetire)
    /\ UNCHANGED <<localFlag, epoch, backfillDone, parityEpoch, shadowOk,
                   legacyWritersActive, finalValidatedEpoch, peakOverlapChecked, backupVerified,
                   crashed, oldBinaryAdmitted, legacyAccessAfterFence, violatedBoundary>>

ConcurrentWrite ==
    /\ ~QuiescedProgress
    /\ stage # "retired"
    /\ epoch < MaxEpoch
    /\ epoch' = epoch + 1
    /\ finalValidatedEpoch' = 0
    /\ stage' = IF stage = "final_validation" THEN "blob_only" ELSE stage
    /\ UNCHANGED <<dbGeneration, tableExists, localFlag, backfillDone, parityEpoch, shadowOk,
                   legacyWritersActive, peakOverlapChecked, backupVerified,
                   crashed, oldBinaryAdmitted, legacyAccessAfterFence, unsafeRetirement, violatedBoundary>>

LiveRepair ==
    /\ ~QuiescedProgress
    /\ stage \in {"backfill", "full_comparison", "shadow_reads"}
    /\ epoch < MaxEpoch
    /\ stage' = "dual_write"
    /\ epoch' = epoch + 1
    /\ backfillDone' = FALSE
    /\ parityEpoch' = 0
    /\ shadowOk' = FALSE
    /\ finalValidatedEpoch' = 0
    /\ UNCHANGED <<dbGeneration, tableExists, localFlag, legacyWritersActive,
                   peakOverlapChecked, backupVerified, crashed,
                   oldBinaryAdmitted, legacyAccessAfterFence, unsafeRetirement, violatedBoundary>>

CrashAndRestart ==
    /\ ~QuiescedProgress
    /\ ~crashed
    /\ crashed' = TRUE
    /\ shadowOk' = IF stage \in {"dual_write", "backfill", "full_comparison"} THEN FALSE ELSE shadowOk
    /\ UNCHANGED <<stage, dbGeneration, tableExists, localFlag, epoch, backfillDone, parityEpoch,
                   legacyWritersActive, finalValidatedEpoch, peakOverlapChecked, backupVerified,
                   oldBinaryAdmitted, legacyAccessAfterFence, unsafeRetirement, violatedBoundary>>

\* Guard provenance: rollback before the rollback boundary is permitted while tableExists = TRUE.
RollbackBeforeBoundary ==
    /\ ~QuiescedProgress
    /\ tableExists
    /\ stage \in {"blob_only", "final_validation"}
    /\ stage' = "shadow_reads"
    /\ dbGeneration' = 1
    /\ legacyWritersActive' = TRUE
    /\ finalValidatedEpoch' = 0
    /\ UNCHANGED <<tableExists, localFlag, epoch, backfillDone, parityEpoch, shadowOk,
                   peakOverlapChecked, backupVerified, crashed,
                   oldBinaryAdmitted, legacyAccessAfterFence, unsafeRetirement, violatedBoundary>>

IllegalRollbackPastBoundary ==
    /\ ~QuiescedProgress
    /\ Fault = "RollbackPastBoundary"
    /\ stage = "retired"
    /\ ~tableExists
    /\ stage' = "blob_only"
    /\ dbGeneration' = 2
    /\ violatedBoundary' = TRUE
    /\ UNCHANGED <<tableExists, localFlag, epoch, backfillDone, parityEpoch, shadowOk,
                   legacyWritersActive, finalValidatedEpoch, peakOverlapChecked, backupVerified,
                   crashed, oldBinaryAdmitted, legacyAccessAfterFence, unsafeRetirement>>

\* Guard provenance: recovery after physical table removal requires restoring from verified backup.
RestoreFromBackup ==
    /\ ~QuiescedProgress
    /\ stage = "retired"
    /\ ~tableExists
    /\ backupVerified
    /\ stage' = "shadow_reads"
    /\ dbGeneration' = 1
    /\ tableExists' = TRUE
    /\ legacyWritersActive' = TRUE
    /\ finalValidatedEpoch' = 0
    /\ UNCHANGED <<localFlag, epoch, backfillDone, parityEpoch, shadowOk,
                   peakOverlapChecked, backupVerified, crashed,
                   oldBinaryAdmitted, legacyAccessAfterFence, unsafeRetirement, violatedBoundary>>

\* Guard provenance: startup & mutation admission rejects any binary whose max generation < dbGeneration.
AttemptOldBinary(binMaxGen) ==
    /\ ~QuiescedProgress
    /\ binMaxGen \in {1, 2}
    /\ IF dbGeneration > binMaxGen /\ Fault = "IgnoresDbGeneration" THEN
           /\ oldBinaryAdmitted' = TRUE
           /\ legacyAccessAfterFence' = (legacyAccessAfterFence \/ dbGeneration >= 2)
           /\ UNCHANGED <<stage, dbGeneration, tableExists, localFlag, epoch, backfillDone, parityEpoch,
                          shadowOk, legacyWritersActive, finalValidatedEpoch, peakOverlapChecked,
                          backupVerified, crashed, unsafeRetirement, violatedBoundary>>
       ELSE
           UNCHANGED vars

AttemptLegacyAccess ==
    /\ ~QuiescedProgress
    /\ dbGeneration >= 2
    /\ IF Fault = "IgnoresDbGeneration" \/ (~localFlag /\ Fault = "LocalFlagBypass") THEN
           /\ legacyAccessAfterFence' = TRUE
           /\ UNCHANGED <<stage, dbGeneration, tableExists, localFlag, epoch, backfillDone, parityEpoch,
                          shadowOk, legacyWritersActive, finalValidatedEpoch, peakOverlapChecked,
                          backupVerified, crashed, oldBinaryAdmitted, unsafeRetirement, violatedBoundary>>
       ELSE
           UNCHANGED vars

Done ==
    /\ stage = "retired"
    /\ UNCHANGED vars

Next ==
    \/ CompleteBackfill
    \/ CompleteFullComparison
    \/ CompleteShadowReads
    \/ CheckPeakOverlap
    \/ VerifyBackup
    \/ DrainLegacyWriters
    \/ ToggleLocalFlag(FALSE)
    \/ ToggleLocalFlag(TRUE)
    \/ EnterBlobOnly
    \/ CompleteFinalValidation
    \/ RetireTable
    \/ LocalFlagShortcutRetire
    \/ ConcurrentWrite
    \/ LiveRepair
    \/ CrashAndRestart
    \/ RollbackBeforeBoundary
    \/ IllegalRollbackPastBoundary
    \/ RestoreFromBackup
    \/ AttemptOldBinary(1)
    \/ AttemptOldBinary(2)
    \/ AttemptLegacyAccess
    \/ Done

Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(CompleteBackfill)
    /\ WF_vars(CompleteFullComparison)
    /\ WF_vars(CompleteShadowReads)
    /\ WF_vars(CheckPeakOverlap)
    /\ WF_vars(VerifyBackup)
    /\ WF_vars(DrainLegacyWriters)
    /\ WF_vars(EnterBlobOnly)
    /\ WF_vars(CompleteFinalValidation)
    /\ WF_vars(RetireTable)

\* ---- Safety invariants ----

NoUnsafeRetirement == ~unsafeRetirement
NoOldBinaryAfterFence == ~oldBinaryAdmitted
NoLegacyAccessAfterFence == ~legacyAccessAfterFence
NoRollbackPastBoundary == ~violatedBoundary /\ ((stage = "retired") <=> ~tableExists)
GenerationMatchesStage == dbGeneration = GenerationFor(stage)

Safety ==
    /\ NoUnsafeRetirement
    /\ NoOldBinaryAfterFence
    /\ NoLegacyAccessAfterFence
    /\ NoRollbackPastBoundary
    /\ GenerationMatchesStage

\* ---- Liveness property ----

ReachesRetired == <>(stage = "retired" /\ ~unsafeRetirement)

=============================================================================
