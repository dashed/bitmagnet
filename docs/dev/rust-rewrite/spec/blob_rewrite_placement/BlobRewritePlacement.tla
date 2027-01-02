------------------------ MODULE BlobRewritePlacement ------------------------
\* Lifecycle verification of adaptive file-list blob rewrites, dictionary
\* lifetime, mixed-version reader compatibility, transactional `compressed_bytes`,
\* separate payload table path-follower notification, Parquet sidecar publication,
\* crash/restart recovery, and rollback (#807).
\*
\* Authoritative code references:
\*   - bitmagnet-rs/crates/bitmagnet-model/src/blob.rs
\*   - bitmagnet-rs/crates/bitmagnet-search-serve/src/composer.rs (L472-L577)
\*   - bitmagnet-rs/crates/bitmagnet-search/src/pathsearch/follow.rs (L14-L23)
\*   - bitmagnet-rs/crates/bitmagnet-storage-bench/src/adaptive_codec.rs
\*
\* Variable writers:
\*   - blobFormat, fallbackV1Retained, dataEpoch:
\*       MixedVersionWrite, CommitRewrite, RollbackRewrite
\*   - compressedBytesEpoch:
\*       MixedVersionWrite, CommitRewrite, RollbackRewrite
\*   - dictPresent: LoseDictionary, RestoreDictionary
\*   - rewriteStage: StartRewrite, CommitRewrite, InterruptRewriteAndCrash, RollbackRewrite
\*   - readerGen: UpgradeReaders
\*   - followerNotifiedEpoch: MixedVersionWrite, CommitRewrite
\*   - followerIndexedEpoch: FollowerRefresh
\*   - sidecarEpoch, sidecarPublishFailed: PublishSidecarOk, PublishSidecarFail
\*   - crashed: InterruptRewriteAndCrash
\*   - readerDecodeCrashed, staleAdmissionObserved, followerMissedChange, partialRewriteExposed:
\*       ReaderPointRead, RefinementAdmitCheck, FollowerSettleCheck, InterruptRewriteAndCrash

EXTENDS Naturals

CONSTANTS
    MaxEpoch,
    UseSeparateTable,
    QuiescedProgress,
    Fault

VARIABLES
    blobFormat,
    dictPresent,
    fallbackV1Retained,
    dataEpoch,
    compressedBytesEpoch,
    followerNotifiedEpoch,
    followerIndexedEpoch,
    rewriteStage,
    readerGen,
    sidecarEpoch,
    sidecarPublishFailed,
    crashed,
    readerDecodeCrashed,
    staleAdmissionObserved,
    followerMissedChange,
    partialRewriteExposed

vars == <<
    blobFormat, dictPresent, fallbackV1Retained,
    dataEpoch, compressedBytesEpoch,
    followerNotifiedEpoch, followerIndexedEpoch,
    rewriteStage, readerGen,
    sidecarEpoch, sidecarPublishFailed, crashed,
    readerDecodeCrashed, staleAdmissionObserved,
    followerMissedChange, partialRewriteExposed
>>

Init ==
    /\ blobFormat = "v1_baseline"
    /\ dictPresent = TRUE
    /\ fallbackV1Retained = TRUE
    /\ dataEpoch = 1
    /\ compressedBytesEpoch = 1
    /\ followerNotifiedEpoch = IF Fault = "NeverNotifies" THEN 0 ELSE 1
    /\ followerIndexedEpoch = 0
    /\ rewriteStage = "idle"
    /\ readerGen = IF QuiescedProgress THEN "new_v2" ELSE "old_v1_only"
    /\ sidecarEpoch = 0
    /\ sidecarPublishFailed = FALSE
    /\ crashed = FALSE
    /\ readerDecodeCrashed = FALSE
    /\ staleAdmissionObserved = FALSE
    /\ followerMissedChange = FALSE
    /\ partialRewriteExposed = FALSE

UpgradeReaders ==
    /\ readerGen # "new_v2"
    /\ readerGen' = IF readerGen = "old_v1_only" THEN "mixed_v1_v2" ELSE "new_v2"
    /\ UNCHANGED <<blobFormat, dictPresent, fallbackV1Retained,
                   dataEpoch, compressedBytesEpoch,
                   followerNotifiedEpoch, followerIndexedEpoch,
                   rewriteStage, sidecarEpoch, sidecarPublishFailed, crashed,
                   readerDecodeCrashed, staleAdmissionObserved,
                   followerMissedChange, partialRewriteExposed>>

MixedVersionWrite ==
    /\ ~QuiescedProgress
    /\ dataEpoch < MaxEpoch
    /\ LET nextEpoch == dataEpoch + 1
           nextCb == IF Fault = "StaleCompressedBytes" THEN compressedBytesEpoch ELSE nextEpoch
           notifies == (Fault # "NeverNotifies") /\ ~(UseSeparateTable /\ Fault = "SeparateSkipsNotify")
           nextNotified == IF notifies THEN nextEpoch ELSE followerNotifiedEpoch
           canWriteV2 == dictPresent /\ (readerGen = "new_v2" \/ Fault = "MixedReaderCrash")
           nextFmt == IF canWriteV2 THEN "v2_dict" ELSE "v1_baseline"
       IN /\ blobFormat' = nextFmt
          /\ fallbackV1Retained' = (nextFmt = "v1_baseline" \/ fallbackV1Retained)
          /\ dataEpoch' = nextEpoch
          /\ compressedBytesEpoch' = nextCb
          /\ followerNotifiedEpoch' = nextNotified
          /\ rewriteStage' = "idle"
    /\ UNCHANGED <<dictPresent, followerIndexedEpoch, readerGen,
                   sidecarEpoch, sidecarPublishFailed, crashed,
                   readerDecodeCrashed, staleAdmissionObserved,
                   followerMissedChange, partialRewriteExposed>>

StartRewrite ==
    /\ rewriteStage \in {"idle", "rolled_back"}
    /\ dictPresent
    /\ (readerGen = "new_v2" \/ Fault = "MixedReaderCrash")
    /\ rewriteStage' = "staging"
    /\ UNCHANGED <<blobFormat, dictPresent, fallbackV1Retained,
                   dataEpoch, compressedBytesEpoch,
                   followerNotifiedEpoch, followerIndexedEpoch,
                   readerGen, sidecarEpoch, sidecarPublishFailed, crashed,
                   readerDecodeCrashed, staleAdmissionObserved,
                   followerMissedChange, partialRewriteExposed>>

CommitRewrite ==
    /\ rewriteStage = "staging"
    /\ dictPresent
    /\ LET nextCb == IF Fault = "StaleCompressedBytes" THEN compressedBytesEpoch ELSE dataEpoch
           notifies == (Fault # "NeverNotifies") /\ ~(UseSeparateTable /\ Fault = "SeparateSkipsNotify")
           nextNotified == IF notifies THEN dataEpoch ELSE followerNotifiedEpoch
       IN /\ blobFormat' = "v2_dict"
          /\ fallbackV1Retained' = TRUE
          /\ compressedBytesEpoch' = nextCb
          /\ followerNotifiedEpoch' = nextNotified
          /\ rewriteStage' = "committed"
    /\ UNCHANGED <<dictPresent, dataEpoch, followerIndexedEpoch, readerGen,
                   sidecarEpoch, sidecarPublishFailed, crashed,
                   readerDecodeCrashed, staleAdmissionObserved,
                   followerMissedChange, partialRewriteExposed>>

InterruptRewriteAndCrash ==
    /\ ~QuiescedProgress
    /\ rewriteStage = "staging"
    /\ rewriteStage' = "idle"
    /\ crashed' = TRUE
    /\ partialRewriteExposed' = (partialRewriteExposed \/ Fault = "CorruptInterrupted")
    /\ UNCHANGED <<blobFormat, dictPresent, fallbackV1Retained,
                   dataEpoch, compressedBytesEpoch,
                   followerNotifiedEpoch, followerIndexedEpoch,
                   readerGen, sidecarEpoch, sidecarPublishFailed,
                   readerDecodeCrashed, staleAdmissionObserved,
                   followerMissedChange>>

LoseDictionary ==
    /\ ~QuiescedProgress
    /\ dictPresent
    /\ (blobFormat = "v1_baseline" \/ Fault = "DictLossNoFallback")
    /\ dictPresent' = FALSE
    /\ fallbackV1Retained' = IF Fault = "DictLossNoFallback" THEN FALSE ELSE fallbackV1Retained
    /\ UNCHANGED <<blobFormat, dataEpoch, compressedBytesEpoch,
                   followerNotifiedEpoch, followerIndexedEpoch,
                   rewriteStage, readerGen, sidecarEpoch, sidecarPublishFailed, crashed,
                   readerDecodeCrashed, staleAdmissionObserved,
                   followerMissedChange, partialRewriteExposed>>

RestoreDictionary ==
    /\ ~dictPresent
    /\ dictPresent' = TRUE
    /\ UNCHANGED <<blobFormat, fallbackV1Retained,
                   dataEpoch, compressedBytesEpoch,
                   followerNotifiedEpoch, followerIndexedEpoch,
                   rewriteStage, readerGen, sidecarEpoch, sidecarPublishFailed, crashed,
                   readerDecodeCrashed, staleAdmissionObserved,
                   followerMissedChange, partialRewriteExposed>>

RollbackRewrite ==
    /\ ~QuiescedProgress
    /\ rewriteStage \in {"staging", "committed"}
    /\ fallbackV1Retained
    /\ blobFormat' = "v1_baseline"
    /\ compressedBytesEpoch' = dataEpoch
    /\ rewriteStage' = "rolled_back"
    /\ UNCHANGED <<dictPresent, fallbackV1Retained,
                   dataEpoch, followerNotifiedEpoch, followerIndexedEpoch,
                   readerGen, sidecarEpoch, sidecarPublishFailed, crashed,
                   readerDecodeCrashed, staleAdmissionObserved,
                   followerMissedChange, partialRewriteExposed>>

ReaderPointRead ==
    /\ LET oldReaderSeesV2 == (readerGen # "new_v2") /\ (blobFormat = "v2_dict")
           dictMissingUnreadable == (blobFormat = "v2_dict") /\ ~dictPresent /\ ~fallbackV1Retained
       IN readerDecodeCrashed' = (readerDecodeCrashed \/ oldReaderSeesV2 \/ dictMissingUnreadable)
    /\ UNCHANGED <<blobFormat, dictPresent, fallbackV1Retained,
                   dataEpoch, compressedBytesEpoch,
                   followerNotifiedEpoch, followerIndexedEpoch,
                   rewriteStage, readerGen, sidecarEpoch, sidecarPublishFailed, crashed,
                   staleAdmissionObserved, followerMissedChange, partialRewriteExposed>>

RefinementAdmitCheck ==
    /\ staleAdmissionObserved' = (staleAdmissionObserved \/ (compressedBytesEpoch # dataEpoch))
    /\ UNCHANGED <<blobFormat, dictPresent, fallbackV1Retained,
                   dataEpoch, compressedBytesEpoch,
                   followerNotifiedEpoch, followerIndexedEpoch,
                   rewriteStage, readerGen, sidecarEpoch, sidecarPublishFailed, crashed,
                   readerDecodeCrashed, followerMissedChange, partialRewriteExposed>>

FollowerRefresh ==
    /\ followerIndexedEpoch < followerNotifiedEpoch
    /\ followerIndexedEpoch' = followerNotifiedEpoch
    /\ UNCHANGED <<blobFormat, dictPresent, fallbackV1Retained,
                   dataEpoch, compressedBytesEpoch,
                   followerNotifiedEpoch, rewriteStage, readerGen,
                   sidecarEpoch, sidecarPublishFailed, crashed,
                   readerDecodeCrashed, staleAdmissionObserved,
                   followerMissedChange, partialRewriteExposed>>

FollowerSettleCheck ==
    /\ followerIndexedEpoch = followerNotifiedEpoch
    /\ followerMissedChange' = (followerMissedChange \/ (followerIndexedEpoch < dataEpoch))
    /\ UNCHANGED <<blobFormat, dictPresent, fallbackV1Retained,
                   dataEpoch, compressedBytesEpoch,
                   followerNotifiedEpoch, followerIndexedEpoch,
                   rewriteStage, readerGen, sidecarEpoch, sidecarPublishFailed, crashed,
                   readerDecodeCrashed, staleAdmissionObserved, partialRewriteExposed>>

PublishSidecarOk ==
    /\ sidecarEpoch < dataEpoch
    /\ sidecarEpoch' = dataEpoch
    /\ sidecarPublishFailed' = FALSE
    /\ UNCHANGED <<blobFormat, dictPresent, fallbackV1Retained,
                   dataEpoch, compressedBytesEpoch,
                   followerNotifiedEpoch, followerIndexedEpoch,
                   rewriteStage, readerGen, crashed,
                   readerDecodeCrashed, staleAdmissionObserved,
                   followerMissedChange, partialRewriteExposed>>

PublishSidecarFail ==
    /\ ~QuiescedProgress
    /\ ~sidecarPublishFailed
    /\ sidecarPublishFailed' = TRUE
    /\ UNCHANGED <<blobFormat, dictPresent, fallbackV1Retained,
                   dataEpoch, compressedBytesEpoch,
                   followerNotifiedEpoch, followerIndexedEpoch,
                   rewriteStage, readerGen, sidecarEpoch, crashed,
                   readerDecodeCrashed, staleAdmissionObserved,
                   followerMissedChange, partialRewriteExposed>>

Done ==
    /\ rewriteStage = "committed"
    /\ followerIndexedEpoch = dataEpoch
    /\ sidecarEpoch = dataEpoch
    /\ UNCHANGED vars

Next ==
    \/ UpgradeReaders
    \/ MixedVersionWrite
    \/ StartRewrite
    \/ CommitRewrite
    \/ InterruptRewriteAndCrash
    \/ LoseDictionary
    \/ RestoreDictionary
    \/ RollbackRewrite
    \/ ReaderPointRead
    \/ RefinementAdmitCheck
    \/ FollowerRefresh
    \/ FollowerSettleCheck
    \/ PublishSidecarOk
    \/ PublishSidecarFail
    \/ Done

Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(StartRewrite)
    /\ WF_vars(CommitRewrite)
    /\ WF_vars(FollowerRefresh)
    /\ WF_vars(PublishSidecarOk)

ReadersAlwaysDecode == ~readerDecodeCrashed
CompressedBytesConsistent == ~staleAdmissionObserved /\ compressedBytesEpoch = dataEpoch
FollowerNeverMissesChange == ~followerMissedChange
NoPartialRewriteExposed == ~partialRewriteExposed

Safety ==
    /\ ReadersAlwaysDecode
    /\ CompressedBytesConsistent
    /\ FollowerNeverMissesChange
    /\ NoPartialRewriteExposed

FollowerCatchesUp ==
    <>(rewriteStage = "committed" /\ followerIndexedEpoch = dataEpoch /\ sidecarEpoch = dataEpoch)

===============================================================================
