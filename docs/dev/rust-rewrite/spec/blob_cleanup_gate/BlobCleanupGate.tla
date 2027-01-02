--------------------------- MODULE BlobCleanupGate ---------------------------
\* Full-corpus blob parity verification record and writer-fenced cleanup gate.
\*
\* Authoritative Go code:
\*   - internal/blobmigration/consistency/verification_record.go
\*   - internal/blobmigration/consistency/checker.go (CheckFullParity)
\*   - internal/app/cmd/blobmigrationcmd/command.go (verifyCmd, cleanupCmdWithOptions, evaluateCleanupGates)
\*
\* Variable writers:
\*   - epoch, corpusValid: InterveningSave, InterveningLiveRepair, CompleteMigrationOrRepair
\*   - hasValidNoBlob: constant TRUE (dataset contains valid single/over_threshold rows without blobs)
\*   - scanActive, scanStartEpoch, scanSawChange:
\*       BeginFullVerify, FinishFullVerify, InterveningSave, InterveningLiveRepair,
\*       CompleteMigrationOrRepair, Restart
\*   - recordMode, recordEpoch, recordTime, recordSchemaOk, recordInvalidated:
\*       FinishFullVerify, RunSampledDiagnostic (Fault = "AcceptsSampled"),
\*       RunStrictEDiagnostic (Fault = "AcceptsStrictE"),
\*       RecordAgesOrSkews, SchemaOrDbChanges
\*   - cleanupPreFence: CleanupPreFenceCheck, CleanupExecuteFenced, Restart
\*   - restarted: Restart
\*   - dropped, droppedUnsafely: CleanupExecuteFenced

EXTENDS Naturals

CONSTANTS
    MaxEpoch,
    QuiescedProgress,
    Fault

VARIABLES
    epoch,
    corpusValid,
    hasValidNoBlob,
    scanActive,
    scanStartEpoch,
    scanSawChange,
    recordMode,
    recordEpoch,
    recordTime,
    recordSchemaOk,
    recordInvalidated,
    cleanupPreFence,
    restarted,
    dropped,
    droppedUnsafely

vars == <<
    epoch, corpusValid, hasValidNoBlob,
    scanActive, scanStartEpoch, scanSawChange,
    recordMode, recordEpoch, recordTime, recordSchemaOk, recordInvalidated,
    cleanupPreFence, restarted, dropped, droppedUnsafely
>>

Init ==
    /\ epoch = 1
    /\ corpusValid \in (IF QuiescedProgress THEN {TRUE} ELSE {FALSE, TRUE})
    /\ hasValidNoBlob = TRUE
    /\ scanActive = FALSE
    /\ scanStartEpoch = 0
    /\ scanSawChange = FALSE
    /\ recordMode = "None"
    /\ recordEpoch = 0
    /\ recordTime = "Fresh"
    /\ recordSchemaOk = TRUE
    /\ recordInvalidated = FALSE
    /\ cleanupPreFence = FALSE
    /\ restarted = FALSE
    /\ dropped = FALSE
    /\ droppedUnsafely = FALSE

\* Authoritative safety predicate: live corpus is valid AND backed by a current,
\* non-invalidated, fresh, full-parity record matching exact epoch & schema/DB.
TrulySafeToDrop ==
    /\ corpusValid
    /\ recordMode = "FullParity"
    /\ recordEpoch = epoch
    /\ recordTime = "Fresh"
    /\ recordSchemaOk
    /\ ~recordInvalidated

\* Implementation gate check in evaluateCleanupGates + ValidateVerificationRecord.
GateAllows ==
    /\ ~(Fault = "RejectsValidNoBlob" /\ hasValidNoBlob)
    /\ (recordMode = "FullParity"
        \/ (Fault = "AcceptsSampled" /\ recordMode = "Sampled")
        \/ (Fault = "AcceptsStrictE" /\ recordMode = "StrictExt"))
    /\ (Fault = "IgnoresInterveningSave" \/ recordEpoch = epoch)
    /\ (Fault = "AcceptsStaleOrFuture" \/ (recordTime = "Fresh" /\ recordSchemaOk))
    /\ ~recordInvalidated

\* Guard provenance: verifyCmd(--full) captures pre-scan watermark before CheckFullParity.
BeginFullVerify ==
    /\ ~dropped
    /\ ~scanActive
    /\ scanActive' = TRUE
    /\ scanStartEpoch' = epoch
    /\ scanSawChange' = FALSE
    /\ UNCHANGED <<epoch, corpusValid, hasValidNoBlob,
                   recordMode, recordEpoch, recordTime, recordSchemaOk, recordInvalidated,
                   cleanupPreFence, restarted, dropped, droppedUnsafely>>

\* Guard provenance: runFullParityVerify checks summary + snapBefore == snapAfter;
\* writes VerificationRecord on pass, invalidates any prior record on failure/change.
FinishFullVerify ==
    /\ ~dropped
    /\ scanActive
    /\ scanActive' = FALSE
    /\ scanStartEpoch' = 0
    /\ scanSawChange' = FALSE
    /\ IF corpusValid /\ ~scanSawChange /\ scanStartEpoch = epoch THEN
           /\ recordMode' = "FullParity"
           /\ recordEpoch' = epoch
           /\ recordTime' = "Fresh"
           /\ recordSchemaOk' = TRUE
           /\ recordInvalidated' = FALSE
       ELSE
           /\ recordInvalidated' = (recordMode # "None")
           /\ UNCHANGED <<recordMode, recordEpoch, recordTime, recordSchemaOk>>
    /\ UNCHANGED <<epoch, corpusValid, hasValidNoBlob, cleanupPreFence, restarted, dropped, droppedUnsafely>>

\* Guard provenance: verifyCmd(--sample-rate) is diagnostic-only and never writes VerificationRecord.
RunSampledDiagnostic ==
    /\ ~QuiescedProgress
    /\ ~dropped
    /\ IF Fault = "AcceptsSampled" THEN
           /\ recordMode' = "Sampled"
           /\ recordEpoch' = epoch
           /\ recordTime' = "Fresh"
           /\ recordSchemaOk' = TRUE
           /\ recordInvalidated' = FALSE
           /\ UNCHANGED <<epoch, corpusValid, hasValidNoBlob,
                          scanActive, scanStartEpoch, scanSawChange,
                          cleanupPreFence, restarted, dropped, droppedUnsafely>>
       ELSE
           UNCHANGED vars

\* Guard provenance: verifyCmd(--strict-e) checks raw blob `e` only and never writes VerificationRecord.
RunStrictEDiagnostic ==
    /\ ~QuiescedProgress
    /\ ~dropped
    /\ IF Fault = "AcceptsStrictE" THEN
           /\ recordMode' = "StrictExt"
           /\ recordEpoch' = epoch
           /\ recordTime' = "Fresh"
           /\ recordSchemaOk' = TRUE
           /\ recordInvalidated' = FALSE
           /\ UNCHANGED <<epoch, corpusValid, hasValidNoBlob,
                          scanActive, scanStartEpoch, scanSawChange,
                          cleanupPreFence, restarted, dropped, droppedUnsafely>>
       ELSE
           UNCHANGED vars

\* Concurrent crawler/importer save advances corpus watermark (counts / updated_at / xmin).
InterveningSave(becomesValid) ==
    /\ ~QuiescedProgress
    /\ ~dropped
    /\ epoch < MaxEpoch
    /\ epoch' = epoch + 1
    /\ corpusValid' = becomesValid
    /\ scanSawChange' = IF scanActive THEN TRUE ELSE scanSawChange
    /\ UNCHANGED <<hasValidNoBlob, scanActive, scanStartEpoch,
                   recordMode, recordEpoch, recordTime, recordSchemaOk, recordInvalidated,
                   cleanupPreFence, restarted, dropped, droppedUnsafely>>

\* LiveChecker clears files_data & compressed_bytes (advances xmin/counts, breaks eligibility).
InterveningLiveRepair ==
    /\ ~QuiescedProgress
    /\ ~dropped
    /\ epoch < MaxEpoch
    /\ epoch' = epoch + 1
    /\ corpusValid' = FALSE
    /\ scanSawChange' = IF scanActive THEN TRUE ELSE scanSawChange
    /\ UNCHANGED <<hasValidNoBlob, scanActive, scanStartEpoch,
                   recordMode, recordEpoch, recordTime, recordSchemaOk, recordInvalidated,
                   cleanupPreFence, restarted, dropped, droppedUnsafely>>

\* Migration / backfill repairs corpus parity at a newer epoch.
CompleteMigrationOrRepair ==
    /\ ~QuiescedProgress
    /\ ~dropped
    /\ ~corpusValid
    /\ epoch < MaxEpoch
    /\ epoch' = epoch + 1
    /\ corpusValid' = TRUE
    /\ scanSawChange' = IF scanActive THEN TRUE ELSE scanSawChange
    /\ UNCHANGED <<hasValidNoBlob, scanActive, scanStartEpoch,
                   recordMode, recordEpoch, recordTime, recordSchemaOk, recordInvalidated,
                   cleanupPreFence, restarted, dropped, droppedUnsafely>>

\* Process restart preserves durable DB state & VerificationRecord, resets transient scan/pre-fence.
Restart ==
    /\ ~dropped
    /\ ~restarted
    /\ scanActive' = FALSE
    /\ scanStartEpoch' = 0
    /\ scanSawChange' = FALSE
    /\ cleanupPreFence' = FALSE
    /\ restarted' = TRUE
    /\ UNCHANGED <<epoch, corpusValid, hasValidNoBlob,
                   recordMode, recordEpoch, recordTime, recordSchemaOk, recordInvalidated,
                   dropped, droppedUnsafely>>

\* Clock advances (>24h stale) or clock skew makes record future-dated.
RecordAgesOrSkews(nextTime) ==
    /\ ~QuiescedProgress
    /\ ~dropped
    /\ recordMode # "None"
    /\ recordTime = "Fresh"
    /\ nextTime \in {"Stale", "Future"}
    /\ recordTime' = nextTime
    /\ UNCHANGED <<epoch, corpusValid, hasValidNoBlob,
                   scanActive, scanStartEpoch, scanSawChange,
                   recordMode, recordEpoch, recordSchemaOk, recordInvalidated,
                   cleanupPreFence, restarted, dropped, droppedUnsafely>>

\* Schema migration or copied record from another database breaks DB/schema identity.
SchemaOrDbChanges ==
    /\ ~QuiescedProgress
    /\ ~dropped
    /\ recordMode # "None"
    /\ recordSchemaOk
    /\ recordSchemaOk' = FALSE
    /\ UNCHANGED <<epoch, corpusValid, hasValidNoBlob,
                   scanActive, scanStartEpoch, scanSawChange,
                   recordMode, recordEpoch, recordTime, recordInvalidated,
                   cleanupPreFence, restarted, dropped, droppedUnsafely>>

\* Pre-fence cleanup check passes before writer fence is acquired.
CleanupPreFenceCheck ==
    /\ ~dropped
    /\ ~cleanupPreFence
    /\ GateAllows
    /\ cleanupPreFence' = TRUE
    /\ UNCHANGED <<epoch, corpusValid, hasValidNoBlob,
                   scanActive, scanStartEpoch, scanSawChange,
                   recordMode, recordEpoch, recordTime, recordSchemaOk, recordInvalidated,
                   restarted, dropped, droppedUnsafely>>

\* Guard provenance: cleanupCmdWithOptions acquires advisory + SHARE table writer fence,
\* revalidates every gate inside the same tx, and drops only when all gates still hold.
CleanupExecuteFenced ==
    /\ ~dropped
    /\ cleanupPreFence
    /\ cleanupPreFence' = FALSE
    /\ IF Fault = "SkipsWriterFence" \/ GateAllows THEN
           /\ dropped' = TRUE
           /\ droppedUnsafely' = ~TrulySafeToDrop
       ELSE
           /\ UNCHANGED <<dropped, droppedUnsafely>>
    /\ UNCHANGED <<epoch, corpusValid, hasValidNoBlob,
                   scanActive, scanStartEpoch, scanSawChange,
                   recordMode, recordEpoch, recordTime, recordSchemaOk, recordInvalidated,
                   restarted>>

Done ==
    /\ dropped
    /\ UNCHANGED vars

Next ==
    \/ BeginFullVerify
    \/ FinishFullVerify
    \/ RunSampledDiagnostic
    \/ RunStrictEDiagnostic
    \/ InterveningSave(FALSE)
    \/ InterveningSave(TRUE)
    \/ InterveningLiveRepair
    \/ CompleteMigrationOrRepair
    \/ Restart
    \/ RecordAgesOrSkews("Stale")
    \/ RecordAgesOrSkews("Future")
    \/ SchemaOrDbChanges
    \/ CleanupPreFenceCheck
    \/ CleanupExecuteFenced
    \/ Done

Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(BeginFullVerify)
    /\ WF_vars(FinishFullVerify)
    /\ WF_vars(CleanupPreFenceCheck)
    /\ WF_vars(CleanupExecuteFenced)

\* ---- Safety invariants ----

NoUnsafeDrop ==
    ~droppedUnsafely

DiagnosticsNeverWriteRecord ==
    recordMode \in {"None", "FullParity"}

Safety ==
    /\ NoUnsafeDrop
    /\ DiagnosticsNeverWriteRecord

\* ---- Liveness property (rules out permanent refusal of valid no-blob datasets) ----

ValidDatasetCanDrop ==
    <>(dropped)

=============================================================================
