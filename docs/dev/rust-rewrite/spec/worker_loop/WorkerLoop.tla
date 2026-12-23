----------------------------- MODULE WorkerLoop -----------------------------
\* The Rust process_torrent worker's own loop: polls, jobs, the exclusion list,
\* the timed flush of blocked hashes, shutdown and restart.
\* sole_settlement.spock covers what happens to the torrents inside a job.
\*
\* Variable   Written in the code by
\* loop       ProcessTorrentWorker::run_until, drain, run_then_flush (worker.rs)
\* status     the claim transaction (claim.rs); retry backoff
\* step       persist_writer_plan and persist_write_set: block, then the write
\*            transaction (writer_plan.rs, persist.rs)
\* buffer     BlockingManager::block and flush_locked (bitmagnet-blocking)
\* gone       both of the above: flush_locked deletes the torrents it adds
\* filter     flush_locked only, in the transaction that deletes the torrents
\* excluded   ProcessTorrentWorker::exclude and excluded_ids
\* flushDue   the clock; cleared by flush_if_due
\* stop       SIGTERM
EXTENDS Integers, Sequences, FiniteSets

CONSTANTS
    Blocking,           \* jobs whose torrent is blocked and deleted
    Stuck,              \* jobs the worker abstains from
    Plain,              \* every other job
    MaxExcluded,        \* length of the exclusion list
    \* Each of these, when TRUE, breaks the design on purpose.
    ForgetsOldest,      \* a full exclusion list drops its oldest entry and polls at once
    NoTimedFlush,       \* hashes are flushed only by a later job or at shutdown
    NoFinalFlush,       \* the process exits without flushing
    DropsFailedFlush,   \* a failed flush empties the buffer
    PollsAfterStop,     \* a stop that arrives during a flush is not noticed
    SkipsDeletes        \* a job may be processed without blocking and deleting its torrent

Jobs == Blocking \cup Stuck \cup Plain      \* numbers, in claim order
None == 0

VARIABLES
    loop, back,         \* where the loop is, and where a timed flush returns to
    job, step,          \* the claimed job and how far it is
    status,             \* each job's row; a retry is "waiting" until its backoff ends
    buffer,             \* blocked hashes held in memory only
    gone,               \* torrents deleted from the database
    filter,             \* hashes in the persisted filter, which the crawler reads
    lost,               \* hashes that a kill or a failed last flush dropped
    excluded,           \* the exclusion list, oldest first
    refused,            \* jobs refused since the loop last slept
    flushDue, stop,
    outcome             \* what the shutdown reported

vars == <<loop, back, job, step, status, buffer, gone, filter, lost, excluded,
          refused, flushDue, stop, outcome>>
jobVars == <<job, step, status>>
hashVars == <<buffer, gone, filter, lost>>
listVars == <<excluded, refused>>

Range(s) == {s[i] : i \in 1..Len(s)}
Off == {"exited", "killed"}
Settled == {"processed", "failed"}
Claimable == {j \in Jobs : status[j] \in {"pending", "retry"} /\ j \notin Range(excluded)}
\* ORDER BY (status = 'retry'), priority, run_after
ClaimedBefore(j, k) == \/ status[j] = "pending" /\ status[k] = "retry"
                       \/ status[j] = status[k] /\ j <= k

Init ==
    /\ loop = "top" /\ back = "top" /\ job = None /\ step = "none"
    /\ status = [j \in Jobs |-> "pending"]
    /\ buffer = {} /\ gone = {} /\ filter = {} /\ lost = {}
    /\ excluded = <<>> /\ refused = {}
    /\ flushDue = FALSE /\ stop = FALSE /\ outcome = "none"

---------------------------------------------------------------------------
\* The outside world

Terminate ==
    /\ loop \notin Off /\ ~stop
    /\ stop' = TRUE
    /\ UNCHANGED <<loop, back, jobVars, hashVars, listVars, flushDue, outcome>>

FlushFallsDue ==
    /\ ~NoTimedFlush /\ ~flushDue /\ loop \notin Off \cup {"final"}
    /\ flushDue' = TRUE
    /\ UNCHANGED <<loop, back, jobVars, hashVars, listVars, stop, outcome>>

RetryFallsDue(j) ==
    /\ status[j] = "waiting"
    /\ status' = [status EXCEPT ![j] = "retry"]
    /\ UNCHANGED <<loop, back, job, step, hashVars, listVars, flushDue, stop, outcome>>

\* The cool-off (10 minutes) outlasts a poll, so an exclusion ends only while the
\* loop is in one of its long waits.
Assume_CoolOffOutlastsAPoll == loop \in {"idle", "job"}

\* Beside Go an exclusion ends after the cool-off. In sole mode it never does.
ExclusionExpires ==
    /\ loop \notin Off /\ excluded # <<>> /\ Assume_CoolOffOutlastsAPoll
    /\ excluded' = Tail(excluded)
    /\ refused' = refused \ {Head(excluded)}
    /\ UNCHANGED <<loop, back, jobVars, hashVars, flushDue, stop, outcome>>

Kill ==
    /\ loop \notin Off
    /\ loop' = "killed" /\ job' = None /\ step' = "none"
    /\ lost' = lost \cup buffer /\ buffer' = {}
    /\ UNCHANGED <<back, status, gone, filter, listVars, flushDue, stop, outcome>>

Restart ==
    /\ loop \in Off
    /\ loop' = "top" /\ stop' = FALSE /\ flushDue' = FALSE /\ outcome' = "none"
    /\ excluded' = <<>> /\ refused' = {}
    /\ lost' = lost \cup buffer /\ buffer' = {}
    /\ UNCHANGED <<back, jobVars, gone, filter>>

---------------------------------------------------------------------------
\* The loop

StopAtTop ==
    /\ loop = "top" /\ stop
    /\ loop' = "final"
    /\ UNCHANGED <<back, jobVars, hashVars, listVars, flushDue, stop, outcome>>

FlushAtTop ==
    /\ loop = "top" /\ ~stop /\ flushDue
    /\ loop' = "flushing" /\ back' = "top"
    /\ UNCHANGED <<jobVars, hashVars, listVars, flushDue, stop, outcome>>

StartPoll ==
    /\ loop = "top" /\ ~stop /\ ~flushDue
    /\ loop' = "polling"
    /\ UNCHANGED <<back, jobVars, hashVars, listVars, flushDue, stop, outcome>>

Claim(j) ==
    /\ loop = "polling" /\ j \in Claimable /\ \A k \in Claimable : ClaimedBefore(j, k)
    /\ loop' = "job" /\ job' = j /\ step' = "claimed"
    /\ UNCHANGED <<back, status, hashVars, listVars, flushDue, stop, outcome>>

\* No job is due, or the claim failed.
PollWithoutJob ==
    /\ loop = "polling"
    /\ loop' = "idle" /\ refused' = {}
    /\ UNCHANGED <<back, jobVars, hashVars, excluded, flushDue, stop, outcome>>

IdleEnds ==
    /\ loop = "idle"
    /\ loop' = "top"
    /\ UNCHANGED <<back, jobVars, hashVars, listVars, flushDue, stop, outcome>>

FlushWhileIdle ==
    /\ loop = "idle" /\ flushDue
    /\ loop' = "flushing" /\ back' = "idle"
    /\ UNCHANGED <<jobVars, hashVars, listVars, flushDue, stop, outcome>>

StopWhileIdle ==
    /\ loop = "idle" /\ stop
    /\ loop' = "final"
    /\ UNCHANGED <<back, jobVars, hashVars, listVars, flushDue, stop, outcome>>

---------------------------------------------------------------------------
\* A job

\* A job that was abandoned after its flush finds its torrent gone the next time,
\* and has nothing to block.
MustBlock(j) == j \in Blocking /\ j \notin gone

BlockBuffers(j) ==
    /\ loop = "job" /\ job = j /\ step = "claimed" /\ MustBlock(j)
    /\ step' = "blocked" /\ buffer' = buffer \cup {j}
    /\ UNCHANGED <<loop, back, job, status, gone, filter, lost, listVars, flushDue, stop, outcome>>

\* The manager flushes by itself on its first block, when full, or when late.
BlockFlushes(j) ==
    /\ loop = "job" /\ job = j /\ step = "claimed" /\ MustBlock(j)
    /\ step' = "blocked"
    /\ filter' = filter \cup buffer \cup {j} /\ gone' = gone \cup buffer \cup {j}
    /\ buffer' = {}
    /\ UNCHANGED <<loop, back, job, status, lost, listVars, flushDue, stop, outcome>>

\* The hash is buffered before the flush that fails.
BlockFails(j) ==
    /\ loop = "job" /\ job = j /\ step = "claimed" /\ MustBlock(j)
    /\ step' = "failed" /\ buffer' = buffer \cup {j}
    /\ UNCHANGED <<loop, back, job, status, gone, filter, lost, listVars, flushDue, stop, outcome>>

\* The flush commits and its answer is lost: the connection broke, or the job was
\* cut off while it waited. The worker still holds the hashes, and flushes them again.
BlockUnanswered(j) ==
    /\ loop = "job" /\ job = j /\ step = "claimed" /\ MustBlock(j)
    /\ step' = "failed" /\ buffer' = buffer \cup {j}
    /\ filter' = filter \cup buffer' /\ gone' = gone \cup buffer'
    /\ UNCHANGED <<loop, back, job, status, lost, listVars, flushDue, stop, outcome>>

Persist(j) ==
    /\ loop = "job" /\ job = j /\ j \notin Stuck
    /\ step = "blocked" \/ (step = "claimed" /\ ~MustBlock(j))
    /\ step' = "persisted"
    /\ gone' = IF j \in Blocking THEN gone \cup {j} ELSE gone
    /\ UNCHANGED <<loop, back, job, status, buffer, filter, lost, listVars, flushDue, stop, outcome>>

\* Go, and the worker before #47, when no other torrent of the job is classified.
SkipDelete(j) ==
    /\ SkipsDeletes
    /\ loop = "job" /\ job = j /\ step = "claimed" /\ MustBlock(j)
    /\ step' = "persisted"
    /\ UNCHANGED <<loop, back, job, status, hashVars, listVars, flushDue, stop, outcome>>

EndJob(j, next) ==
    /\ job' = None /\ step' = "none"
    /\ status' = [status EXCEPT ![j] = next]
    /\ UNCHANGED <<back, hashVars, flushDue, stop, outcome>>

Settle(j) ==
    /\ loop = "job" /\ job = j /\ step = "persisted"
    /\ loop' = "top" /\ EndJob(j, "processed") /\ UNCHANGED listVars

\* A database error, a panic or the job timeout, at any step. One retry here.
FailJob(j) ==
    /\ loop = "job" /\ job = j /\ j \notin Stuck
    /\ loop' = "top" /\ EndJob(j, IF status[j] = "pending" THEN "waiting" ELSE "failed") /\ UNCHANGED listVars

Abstain(j) ==
    /\ loop = "job" /\ job = j /\ j \in Stuck
    /\ EndJob(j, status[j])
    /\ IF Len(excluded) < MaxExcluded
       THEN /\ excluded' = Append(excluded, j) /\ refused' = refused \cup {j}
            /\ loop' = "top"
       ELSE IF ForgetsOldest
       THEN /\ excluded' = Append(Tail(excluded), j) /\ refused' = refused \cup {j}
            /\ loop' = "top"
       ELSE /\ excluded' = excluded /\ refused' = {}
            /\ loop' = "idle"

\* The job outlived the shutdown grace. Its claim rolls back.
Abandon(j) ==
    /\ loop = "job" /\ job = j /\ stop
    /\ loop' = "final" /\ EndJob(j, status[j]) /\ UNCHANGED listVars

---------------------------------------------------------------------------
\* The blocking manager's flush, on its timer or at shutdown

AfterTimedFlush ==
    /\ flushDue' = FALSE
    /\ loop' = IF back = "idle" THEN "idle"
               ELSE IF stop /\ ~PollsAfterStop THEN "final" ELSE "polling"
    /\ UNCHANGED <<back, jobVars, listVars, stop, outcome>>

TimedFlushCommits ==
    /\ loop = "flushing" /\ AfterTimedFlush
    /\ filter' = filter \cup buffer /\ gone' = gone \cup buffer /\ buffer' = {}
    /\ UNCHANGED lost

\* A failed flush changed nothing, or committed and lost its answer.
FlushedOrNot ==
    \/ UNCHANGED <<gone, filter>>
    \/ filter' = filter \cup buffer /\ gone' = gone \cup buffer

TimedFlushFails ==
    /\ loop = "flushing" /\ buffer # {} /\ AfterTimedFlush
    /\ buffer' = IF DropsFailedFlush THEN {} ELSE buffer
    /\ FlushedOrNot /\ UNCHANGED lost

Exit(result) ==
    /\ loop' = "exited" /\ outcome' = result
    /\ UNCHANGED <<back, jobVars, listVars, flushDue, stop>>

ExitFlushed ==
    /\ loop = "final" /\ ~NoFinalFlush /\ buffer # {} /\ Exit("flushed")
    /\ filter' = filter \cup buffer /\ gone' = gone \cup buffer /\ buffer' = {}
    /\ UNCHANGED lost

ExitNothingPending ==
    /\ loop = "final" /\ (buffer = {} \/ NoFinalFlush) /\ Exit("nothing")
    /\ UNCHANGED hashVars

ExitFlushFailed ==
    /\ loop = "final" /\ ~NoFinalFlush /\ buffer # {} /\ Exit("failed")
    /\ FlushedOrNot /\ UNCHANGED <<buffer, lost>>

---------------------------------------------------------------------------
LoopStep ==
    \/ StopAtTop \/ FlushAtTop \/ StartPoll \/ IdleEnds
    \/ \E j \in Jobs : Claim(j) \/ BlockBuffers(j) \/ BlockFlushes(j) \/ Persist(j)
                       \/ SkipDelete(j) \/ Settle(j) \/ Abstain(j)
    \/ TimedFlushCommits \/ ExitFlushed \/ ExitNothingPending

Next ==
    \/ LoopStep
    \/ PollWithoutJob \/ FlushWhileIdle \/ StopWhileIdle
    \/ \E j \in Jobs : BlockFails(j) \/ BlockUnanswered(j) \/ FailJob(j) \/ Abandon(j) \/ RetryFallsDue(j)
    \/ TimedFlushFails \/ ExitFlushFailed
    \/ Terminate \/ FlushFallsDue \/ ExclusionExpires \/ Kill \/ Restart

\* The loop keeps running, a job whose block failed ends, and a flush that is tried
\* again and again commits in the end.
Spec ==
    /\ Init /\ [][Next]_vars
    /\ WF_vars(LoopStep) /\ WF_vars(FlushFallsDue)
    /\ WF_vars(PollWithoutJob /\ Claimable = {})
    /\ SF_vars(IdleEnds)        \* its end is fixed, so flushes do not put it off
    /\ SF_vars(FlushWhileIdle) /\ SF_vars(StopWhileIdle)
    /\ SF_vars(TimedFlushCommits)
    /\ \A j \in Jobs : SF_vars(Claim(j)) /\ WF_vars(RetryFallsDue(j))
                       /\ WF_vars(FailJob(j) /\ step = "failed")

---------------------------------------------------------------------------
\* Rules

TypeOK ==
    /\ loop \in {"top", "polling", "job", "idle", "flushing", "final"} \cup Off
    /\ step \in {"none", "claimed", "blocked", "failed", "persisted"}
    /\ status \in [Jobs -> {"pending", "waiting", "retry"} \cup Settled]
    /\ buffer \subseteq Blocking /\ gone \subseteq Blocking /\ filter \subseteq Blocking
    /\ Len(excluded) <= MaxExcluded
    /\ (loop = "job") <=> (job # None)

\* A deleted torrent's hash is in the filter or on its way there, so the crawler
\* does not bring the torrent back. Only a kill or a failed last flush loses one.
DeletedIsRemembered == gone \subseteq buffer \cup filter \cup lost

\* A job that is reported as processed has deleted its torrent.
ProcessedMeansDeleted == \A j \in Blocking : status[j] = "processed" => j \in gone

\* An exit that reports success leaves nothing in memory.
CleanExitFlushesAll == loop = "exited" /\ outcome # "failed" => buffer = {}

\* The loop sleeps before it takes a job that it has just refused.
NoSpin == loop = "job" => job \notin refused

\* Known limit, as in Go: false.
NeverLosesAHash == lost \cap gone = {}

NoPollAfterStop == [][loop # "polling" /\ loop' = "polling" => ~stop]_vars

StopsWhenTold == stop ~> loop \in Off
FilterCatchesUp == \A j \in Blocking : j \in buffer ~> (j \in filter \/ loop \in Off)
GoodJobsSettle ==
    \A j \in Jobs \ Stuck : status[j] = "pending" ~> (status[j] \in Settled \/ stop \/ loop \in Off)
=============================================================================
