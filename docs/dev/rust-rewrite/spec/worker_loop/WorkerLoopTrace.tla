--------------------------- MODULE WorkerLoopTrace ---------------------------
\* WorkerLoop as a recorder beside the real worker sees it (tests/worker_pg/worker_loop.rs).
\* A step the recorder reports counts one more in `seen`, so a run in which the
\* model needs a claim or a flush that was not recorded does not match. `rested`
\* says whether the loop slept between the last two claims.
EXTENDS WorkerLoop

VARIABLES seen, slept, rested

Report == seen' = seen + 1
Quiet == UNCHANGED <<slept, rested>>

TraceInit == Init /\ seen = 0 /\ slept = FALSE /\ rested = FALSE

SawClaim(j) == Claim(j) /\ Report /\ rested' = slept /\ slept' = FALSE
SawBlock(j) == (BlockBuffers(j) \/ BlockFlushes(j)) /\ Report /\ Quiet
SawBlockFail(j) == BlockFails(j) /\ Report /\ Quiet
SawSettle(j) == Settle(j) /\ Report /\ Quiet
SawFailure(j) == FailJob(j) /\ Report /\ Quiet
SawRefusal(j) == Abstain(j) /\ Report /\ rested' = rested /\ slept' = (loop' = "idle")
SawFlushStart == (FlushAtTop \/ FlushWhileIdle) /\ Report /\ Quiet
SawFlush(hashes) == TimedFlushCommits /\ Cardinality(buffer) = hashes /\ Report /\ Quiet
SawFlushFail == TimedFlushFails /\ Report /\ Quiet
SawStop == Terminate /\ Report /\ Quiet
SawExit(result, hashes) ==
    /\ ExitFlushed \/ ExitNothingPending \/ ExitFlushFailed
    /\ outcome' = result /\ (result = "flushed" => Cardinality(buffer) = hashes)
    /\ Report /\ Quiet
SawStart == Restart /\ Report /\ rested' = FALSE /\ slept' = FALSE

\* A stop without grace drops a job inside its block, which then reports nothing.
\* The job cannot go on from here: it is abandoned, or fails.
CutOff(j) == stop /\ (BlockFails(j) \/ BlockUnanswered(j))

Unseen ==
    /\ UNCHANGED <<seen, rested>>
    /\ \/ (PollWithoutJob /\ slept' = TRUE)
       \/ /\ UNCHANGED slept
          /\ \/ StopAtTop \/ StartPoll \/ StopWhilePolling \/ IdleEnds
             \/ StopWhileIdle \/ FlushFallsDue
             \/ \E j \in Jobs : Persist(j) \/ Abandon(j) \/ CutOff(j)

TraceNext ==
    \/ Unseen
    \/ \E j \in Jobs : SawClaim(j) \/ SawBlock(j) \/ SawBlockFail(j) \/ SawSettle(j)
                       \/ SawFailure(j) \/ SawRefusal(j)
    \/ SawFlushStart \/ SawFlushFail \/ SawStop \/ SawStart
    \/ \E hashes \in 0..Cardinality(Blocking) :
         \/ SawFlush(hashes)
         \/ \E result \in {"nothing", "flushed", "failed"} : SawExit(result, hashes)
=============================================================================
