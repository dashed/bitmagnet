--------------------------- MODULE WorkerLoopTrace ---------------------------
\* WorkerLoop as a recorder beside the real worker sees it (tests/worker_pg/worker_loop.rs).
\* A step the recorder reports counts one more in `seen`, so a run in which the
\* model needs a claim that was not recorded does not match. `rested`
\* says whether the loop slept between the last two claims.
EXTENDS WorkerLoop

VARIABLES seen, slept, rested

Report == seen' = seen + 1
Quiet == UNCHANGED <<slept, rested>>

TraceInit == Init /\ seen = 0 /\ slept = FALSE /\ rested = FALSE

SawClaim(j) == Claim(j) /\ Report /\ rested' = slept /\ slept' = FALSE
SawSettle(j) == Settle(j) /\ Report /\ Quiet
SawFailure(j) == FailJob(j) /\ Report /\ Quiet
SawRefusal(j) == Abstain(j) /\ Report /\ rested' = rested /\ slept' = (loop' = "idle")
SawLock == LockFilter /\ Report /\ Quiet
SawFree == FreeFilter /\ Report /\ Quiet
SawStop == Terminate /\ Report /\ Quiet
SawExit == Exit /\ Report /\ Quiet
SawStart == Restart /\ Report /\ rested' = FALSE /\ slept' = FALSE

Unseen ==
    /\ UNCHANGED <<seen, rested>>
    /\ \/ (PollWithoutJob /\ slept' = TRUE)
       \/ /\ UNCHANGED slept
          /\ \/ StartPoll \/ IdleEnds
             \/ \E j \in Jobs : Persist(j) \/ Abandon(j)

TraceNext ==
    \/ Unseen
    \/ \E j \in Jobs : SawClaim(j) \/ SawSettle(j) \/ SawFailure(j) \/ SawRefusal(j)
    \/ SawLock \/ SawFree \/ SawStop \/ SawExit \/ SawStart
=============================================================================
