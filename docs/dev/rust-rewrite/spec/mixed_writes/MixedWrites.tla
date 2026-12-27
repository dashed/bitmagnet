--------------------------- MODULE MixedWrites ---------------------------
\* Both writers save the same ordered pair. The old claim has read version 1.
\* A wait identifies who commits first. At that commit's observation, the
\* other writer has already reached its own commit and holds the copy.
\* See tests/save_pg/imports.rs. The individual SQL steps of the look for
\* work, including workers that race it, belong to ensure_job.spock.
EXTENDS Integers

CONSTANTS ForgetsHint, NeverClaims

VARIABLES first, seen, version, fresh, jobs, priority, oldHeld, copyHeld,
          processed, readVersion

vars == <<first, seen, version, fresh, jobs, priority, oldHeld, copyHeld,
          processed, readVersion>>

Init ==
    /\ first = "none" /\ seen = 0
    /\ version = 1 /\ fresh = FALSE
    /\ jobs = 1 /\ priority = 0 /\ oldHeld = TRUE /\ copyHeld = FALSE
    /\ processed = 0 /\ readVersion = 0

Wait ==
    /\ seen = 0 /\ seen' = 1
    /\ UNCHANGED <<version, fresh, jobs, priority, oldHeld, copyHeld,
                   processed, readVersion>>

WaitForImport == Wait /\ first' = "import"
WaitForCrawler == Wait /\ first' = "crawler"

\* Only a crawler writes a new version. Only an import changes the hints.
\* A writer finds a waiting copy, or queues one at its own priority.
Commit(writer) ==
    LET insert == jobs = 1 /\ ~(ForgetsHint /\ writer = "import")
    IN  /\ seen' = seen + 1
        /\ version' = IF writer = "crawler" THEN version + 1 ELSE version
        /\ fresh' = (fresh \/ writer = "import")
        /\ jobs' = IF insert THEN jobs + 1 ELSE jobs
        /\ priority' = IF insert /\ writer = "import" THEN 20 ELSE priority
        /\ copyHeld' = (seen = 1 /\ insert)
        /\ UNCHANGED <<first, oldHeld, processed, readVersion>>

FirstCommit == seen = 1 /\ Commit(first)
SecondCommit == seen = 2 /\ Commit(IF first = "crawler" THEN "import" ELSE "crawler")

\* The test settles the old claim and makes the waiting copy due.
ReadCopy ==
    /\ seen = 3 /\ jobs = 2 /\ ~copyHeld /\ ~NeverClaims
    /\ seen' = 4 /\ oldHeld' = FALSE /\ copyHeld' = TRUE /\ processed' = 1
    /\ readVersion' = version
    /\ UNCHANGED <<first, version, fresh, jobs, priority>>

Finish ==
    /\ seen = 4 /\ copyHeld
    /\ seen' = 5 /\ copyHeld' = FALSE /\ processed' = 2 /\ readVersion' = 0
    /\ UNCHANGED <<first, version, fresh, jobs, priority, oldHeld>>

Next ==
    \/ WaitForImport \/ WaitForCrawler
    \/ FirstCommit \/ SecondCommit \/ ReadCopy \/ Finish

\* The fixture releases each writer and advances due times. No other worker
\* claims either job and each released operation eventually gets to run.
Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

EachChangeHasWork == (fresh \/ version > 1) => jobs = 2
CopyIsHeld == seen = 2 => (oldHeld /\ copyHeld)
ReadsBothChanges == seen = 4 => (fresh /\ version = 2 /\ readVersion = 2)
KeepsPriority == seen >= 2 => priority = (IF first = "import" THEN 20 ELSE 0)
BothFinish == <> (processed = 2)
=============================================================================
