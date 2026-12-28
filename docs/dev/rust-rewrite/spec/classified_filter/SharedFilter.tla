------------------------------ MODULE SharedFilter ------------------------------
\* Two immediate single-row deletions beside an earlier mark. The trigger
\* first refuses the classified deletion. Its retry and the ordinary flush
\* can reach the advisory lock in either order. Every step has an observation.
EXTENDS Integers

CONSTANTS ReadsEarly, NeverPublishes

VARIABLES seen, seed, ordinary, held, manager, classified, denied, failed

vars == <<seen, seed, ordinary, held, manager, classified, denied, failed>>
rows == <<seed, ordinary, held>>
writers == <<manager, classified>>
fault == <<denied, failed>>
Step == seen' = seen + 1

Init ==
    /\ seen = 0 /\ seed = "Live" /\ ordinary = "Live" /\ held = "Live"
    /\ manager = "Idle" /\ classified = "Idle"
    /\ denied = FALSE /\ failed = FALSE

Warm ==
    /\ Step /\ seen = 0 /\ manager' = "ToCommit"
    /\ UNCHANGED <<rows, classified, fault>>
PublishSeed ==
    /\ Step /\ seen = 1 /\ manager = "ToCommit"
    /\ manager' = "Idle" /\ seed' = "Blocked"
    /\ UNCHANGED <<ordinary, held, classified, fault>>
Refuse ==
    /\ Step /\ seen = 2 /\ denied' = TRUE
    /\ UNCHANGED <<rows, writers, failed>>
Decline ==
    /\ Step /\ seen = 3 /\ denied /\ failed' = TRUE
    /\ UNCHANGED <<rows, writers, denied>>
Allow ==
    /\ Step /\ seen = 4 /\ denied /\ failed /\ denied' = FALSE
    /\ UNCHANGED <<rows, writers, failed>>

Position(peer) == IF peer = "ToCommit" THEN "ForTheFilter" ELSE "ToCommit"
Released(peer) == IF peer = "ForTheFilter" THEN "ToCommit" ELSE peer

BeginGo ==
    /\ Step /\ seen \in {5,6} /\ manager = "Idle"
    /\ manager' = Position(classified)
    /\ UNCHANGED <<rows, classified, fault>>
BeginClassified ==
    /\ Step /\ seen \in {5,6} /\ classified = "Idle" /\ ~denied /\ failed
    /\ classified' = Position(manager) /\ failed' = FALSE
    /\ UNCHANGED <<rows, manager, denied>>
CommitGo ==
    /\ Step /\ seen \in {7,8} /\ manager = "ToCommit"
    /\ ordinary' = "Blocked" /\ manager' = "Idle"
    /\ classified' = Released(classified)
    /\ UNCHANGED <<seed, held, fault>>
CommitClassified ==
    /\ ~NeverPublishes /\ Step /\ seen \in {7,8} /\ classified = "ToCommit"
    /\ held' = "Blocked" /\ classified' = "Idle"
    /\ manager' = Released(manager)
    /\ ordinary' = IF ReadsEarly /\ ordinary = "Blocked" THEN "Gone" ELSE ordinary
    /\ UNCHANGED <<seed, fault>>

Next ==
    \/ Warm \/ PublishSeed \/ Refuse \/ Decline \/ Allow
    \/ BeginGo \/ BeginClassified \/ CommitGo \/ CommitClassified

\* The driver releases every attempted commit. A released operation
\* eventually gets to run, and the fixture injects just one refusal.
Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

EveryDeletionMarked == seed # "Gone" /\ ordinary # "Gone" /\ held # "Gone"
BothFinish == <> (seen = 9 /\ manager = "Idle" /\ classified = "Idle")
=================================================================================
