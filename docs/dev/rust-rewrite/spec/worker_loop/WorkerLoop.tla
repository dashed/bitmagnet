----------------------------- MODULE WorkerLoop -----------------------------
\* The Rust process_torrent worker's own loop: polls, jobs, the exclusion list,
\* shutdown and restart. A job deletes its torrent and blocks the hash in one
\* transaction, so the loop has nothing in memory that it must write at the end.
\* sole_settlement.spock covers what happens to the torrents inside a job, and
\* blocked_hashes.spock how a hash gets into the filter.
\*
\* Variable   Written in the code by
\* loop       ProcessTorrentWorker::run_until, drain (worker.rs)
\* status     the claim transaction (claim.rs); retry backoff
\* step       persist_for_job: one transaction (writer_plan.rs, persist.rs)
\* deleted    the same transaction, with the hash in the filter
\* excluded   ProcessTorrentWorker::exclude and excluded_ids
\* stop       SIGTERM
\* filter     whoever holds the filter's advisory lock: Go's flush, or another worker
\* database   PostgreSQL, or the network to it
EXTENDS Integers, Sequences, FiniteSets

CONSTANTS
    Deleting,           \* jobs whose torrent is deleted and blocked
    Stuck,              \* jobs the worker abstains from
    Plain,              \* every other job
    MaxExcluded,        \* length of the exclusion list
    \* Each of these, when TRUE, breaks the design on purpose.
    ForgetsOldest,      \* a full exclusion list drops its oldest entry and polls at once
    SkipsDeletes,       \* a job may be processed without deleting its torrent
    WaitsForItsJob,     \* a stop waits until the job ends, however long that takes (Consumer, pg.rs)
    ClaimsAfterStop,    \* a claim in flight at a stop may still take a job (run_until, worker.rs)
    RetriesAtOnce,      \* a job whose claim was lost with its connection is claimed again at once
    FilterLasts,        \* a job that the locked filter kept from its work is left alone for good
    \* These do not: they allow one outage of the database, and one long lock of the filter.
    MayStall, MayLock

Jobs == Deleting \cup Stuck \cup Plain      \* numbers, in claim order
None == 0

VARIABLES
    loop,               \* where the loop is
    job, step,          \* the claimed job and how far it is
    status,             \* each job's row; a retry is "waiting" until its backoff ends
    deleted,            \* the torrents that are deleted, and whose hashes are blocked
    excluded,           \* the exclusion list, oldest first
    refused,            \* jobs refused since the loop last slept
    stop,
    filter,             \* "free", "locked" while someone else has it for too long, "back" after that
    database            \* "up", "stalled" while it does not answer, "back" after that

vars == <<loop, job, step, status, deleted, excluded, refused, stop, filter, database>>
jobVars == <<job, step, status, deleted>>
listVars == <<excluded, refused>>
outside == <<stop, filter, database>>

Range(s) == {s[i] : i \in 1..Len(s)}
Without(s, j) == SelectSeq(s, LAMBDA k : k # j)
Off == {"exited", "killed"}
Settled == {"processed", "failed"}
Answers == database # "stalled"
Claimable == {j \in Jobs : status[j] \in {"pending", "retry"} /\ j \notin Range(excluded)}
\* ORDER BY (status = 'retry'), priority, run_after
ClaimedBefore(j, k) == \/ status[j] = "pending" /\ status[k] = "retry"
                       \/ status[j] = status[k] /\ j <= k

Init ==
    /\ loop = "top" /\ job = None /\ step = "none"
    /\ status = [j \in Jobs |-> "pending"] /\ deleted = {}
    /\ excluded = <<>> /\ refused = {}
    /\ stop = FALSE /\ filter = "free" /\ database = "up"

---------------------------------------------------------------------------
\* The outside world

Terminate ==
    /\ loop \notin Off /\ ~stop
    /\ stop' = TRUE
    /\ UNCHANGED <<loop, jobVars, listVars, filter, database>>

RetryFallsDue(j) ==
    /\ status[j] = "waiting"
    /\ status' = [status EXCEPT ![j] = "retry"]
    /\ UNCHANGED <<loop, job, step, deleted, listVars, outside>>

\* The cool-off (10 minutes) outlasts a poll, so an exclusion ends only while the
\* loop is in one of its long waits.
Assume_CoolOffOutlastsAPoll == loop \in {"idle", "job"}

ExclusionEnds(j) ==
    /\ loop \notin Off /\ j \in Range(excluded) /\ Assume_CoolOffOutlastsAPoll
    /\ ~(FilterLasts /\ j \in Deleting)
    /\ excluded' = Without(excluded, j) /\ refused' = refused \ {j}
    /\ UNCHANGED <<loop, jobVars, outside>>

\* A lock, a broken network or a server that is gone. Steps that need an answer wait.
Stall ==
    /\ MayStall /\ database = "up"
    /\ database' = "stalled"
    /\ UNCHANGED <<loop, jobVars, listVars, stop, filter>>

Recover ==
    /\ database = "stalled"
    /\ database' = "back"
    /\ UNCHANGED <<loop, jobVars, listVars, stop, filter>>

LockFilter ==
    /\ MayLock /\ filter = "free"
    /\ filter' = "locked"
    /\ UNCHANGED <<loop, jobVars, listVars, stop, database>>

FreeFilter ==
    /\ filter = "locked"
    /\ filter' = "back"
    /\ UNCHANGED <<loop, jobVars, listVars, stop, database>>

\* A COMMIT that was on its way may still get through.
Kill ==
    /\ loop \notin Off
    /\ loop' = "killed" /\ job' = None /\ step' = "none"
    /\ deleted' \in {deleted, deleted \cup ({job} \cap Deleting)}
    /\ UNCHANGED <<status, listVars, outside>>

Restart ==
    /\ loop \in Off
    /\ loop' = "top" /\ stop' = FALSE
    /\ excluded' = <<>> /\ refused' = {}
    /\ UNCHANGED <<jobVars, filter, database>>

---------------------------------------------------------------------------
\* The loop

StartPoll ==
    /\ loop = "top" /\ ~stop
    /\ loop' = "polling"
    /\ UNCHANGED <<jobVars, listVars, outside>>

Claim(j) ==
    /\ Answers /\ (~stop \/ ClaimsAfterStop)
    /\ loop = "polling" /\ j \in Claimable /\ \A k \in Claimable : ClaimedBefore(j, k)
    /\ loop' = "job" /\ job' = j /\ step' = "claimed"
    /\ UNCHANGED <<status, deleted, listVars, outside>>

\* No job is due, or the claim failed.
PollWithoutJob ==
    /\ loop = "polling"
    /\ loop' = "idle" /\ refused' = {}
    /\ UNCHANGED <<jobVars, excluded, outside>>

IdleEnds ==
    /\ loop = "idle"
    /\ loop' = "top"
    /\ UNCHANGED <<jobVars, listVars, outside>>

\* A claim that is on its way is dropped, so its transaction rolls back.
Exit ==
    /\ loop \in {"top", "polling", "idle"} /\ stop
    /\ loop' = "exited"
    /\ UNCHANGED <<jobVars, listVars, outside>>

---------------------------------------------------------------------------
\* A job

\* A job that ran before and was cut off after its transaction finds its torrent
\* deleted and blocked, and has nothing to do.
MustDelete(j) == j \in Deleting /\ j \notin deleted

Persist(j) ==
    /\ Answers /\ (MustDelete(j) => filter # "locked")
    /\ loop = "job" /\ job = j /\ j \notin Stuck /\ step = "claimed"
    /\ step' = "persisted" /\ deleted' = deleted \cup ({j} \cap Deleting)
    /\ UNCHANGED <<loop, job, status, listVars, outside>>

\* It is rolled back, or the answer to its COMMIT is lost.
PersistFails(j) ==
    /\ loop = "job" /\ job = j /\ j \notin Stuck /\ step = "claimed"
    /\ step' = "failed" /\ deleted' \in {deleted, deleted \cup ({j} \cap Deleting)}
    /\ UNCHANGED <<loop, job, status, listVars, outside>>

\* Go, and the worker before #47, when no other torrent of the job is classified.
SkipDelete(j) ==
    /\ SkipsDeletes /\ Answers
    /\ loop = "job" /\ job = j /\ step = "claimed" /\ MustDelete(j)
    /\ step' = "persisted"
    /\ UNCHANGED <<loop, job, status, deleted, listVars, outside>>

EndJob(j, next) ==
    /\ job' = None /\ step' = "none"
    /\ status' = [status EXCEPT ![j] = next]
    /\ UNCHANGED outside

Settle(j) ==
    /\ Answers /\ loop = "job" /\ job = j /\ step = "persisted"
    /\ loop' = "top" /\ EndJob(j, "processed") /\ UNCHANGED <<deleted, listVars>>

\* An error in the handler, a panic or the job timeout, at any step. One retry here.
FailJob(j) ==
    /\ Answers /\ loop = "job" /\ job = j /\ j \notin Stuck
    /\ loop' = "top" /\ EndJob(j, IF status[j] = "pending" THEN "waiting" ELSE "failed")
    /\ UNCHANGED <<deleted, listVars>>

\* The worker can't do the job, or not while someone else has the filter.
IsRefused(j) == j \in Stuck \/ (step = "claimed" /\ MustDelete(j) /\ filter = "locked")

Abstain(j) ==
    /\ loop = "job" /\ job = j /\ IsRefused(j)
    /\ EndJob(j, status[j]) /\ UNCHANGED deleted
    /\ IF Len(excluded) < MaxExcluded
       THEN /\ excluded' = Append(excluded, j) /\ refused' = refused \cup {j}
            /\ loop' = "top"
       ELSE IF ForgetsOldest
       THEN /\ excluded' = Append(Tail(excluded), j) /\ refused' = refused \cup {j}
            /\ loop' = "top"
       ELSE /\ excluded' = excluded /\ refused' = {}
            /\ loop' = "idle"

\* Nobody waits for the job's transactions any more. They roll back, but for a COMMIT
\* that was on its way: that one may still get through.
DropJob(j) ==
    \/ /\ EndJob(j, status[j])
       /\ deleted' \in {deleted, IF step = "claimed" THEN deleted \cup ({j} \cap Deleting) ELSE deleted}
    \/ step = "persisted" /\ EndJob(j, "processed") /\ UNCHANGED deleted

\* The job outlived the shutdown grace.
Abandon(j) ==
    /\ ~WaitsForItsJob
    /\ loop = "job" /\ job = j /\ stop
    /\ loop' = "top" /\ DropJob(j) /\ UNCHANGED listVars

\* The claim's connection breaks. This counts as no retry, so the loop has to sleep.
LoseJob(j) ==
    /\ ~Answers /\ loop = "job" /\ job = j
    /\ DropJob(j) /\ UNCHANGED excluded
    /\ IF RetriesAtOnce
       THEN loop' = "top" /\ refused' = refused \cup {j}
       ELSE loop' = "idle" /\ refused' = {}

---------------------------------------------------------------------------
LoopStep ==
    \/ StartPoll \/ IdleEnds \/ Exit
    \/ \E j \in Jobs : Claim(j) \/ Persist(j) \/ SkipDelete(j) \/ Settle(j) \/ Abstain(j)

Next ==
    \/ LoopStep \/ PollWithoutJob
    \/ \E j \in Jobs : PersistFails(j) \/ FailJob(j) \/ Abandon(j) \/ LoseJob(j)
                       \/ RetryFallsDue(j) \/ ExclusionEnds(j)
    \/ Terminate \/ Stall \/ Recover \/ LockFilter \/ FreeFilter \/ Kill \/ Restart

\* The loop keeps running, and a job whose transaction failed ends. A grace ends
\* whether or not the database answers. Nothing says that it ever does.
OutageSpec ==
    /\ Init /\ [][Next]_vars
    /\ WF_vars(LoopStep)
    /\ WF_vars(PollWithoutJob /\ Claimable = {})
    /\ \A j \in Jobs : SF_vars(Claim(j)) /\ WF_vars(RetryFallsDue(j))
                       /\ WF_vars(FailJob(j) /\ step = "failed")
                       /\ WF_vars(Abandon(j) /\ ~Answers)
    \* Whoever has the filter gives it back, and then the cool-off ends. The other
    \* exclusions may last until the restart.
    /\ WF_vars(FreeFilter)
    /\ \A j \in Deleting : SF_vars(ExclusionEnds(j))

\* An outage ends.
Spec == OutageSpec /\ WF_vars(Recover)

---------------------------------------------------------------------------
\* Rules

TypeOK ==
    /\ loop \in {"top", "polling", "job", "idle"} \cup Off
    /\ step \in {"none", "claimed", "failed", "persisted"}
    /\ status \in [Jobs -> {"pending", "waiting", "retry"} \cup Settled]
    /\ deleted \subseteq Deleting
    /\ Len(excluded) <= MaxExcluded
    /\ (loop = "job") <=> (job # None)
    /\ filter \in {"free", "locked", "back"} /\ database \in {"up", "stalled", "back"}

\* A job that is reported as processed has deleted its torrent.
ProcessedMeansDeleted == \A j \in Deleting : status[j] = "processed" => j \in deleted

\* The loop sleeps before it takes a job that it has just refused or lost.
NoSpin == loop = "job" => job \notin refused

NoPollAfterStop == [][loop # "polling" /\ loop' = "polling" => ~stop]_vars

\* So a stop waits at most for what the loop is doing.
NothingStartsAfterStop ==
    [][loop' # loop /\ loop' \in {"polling", "job"} => ~stop]_vars

StopsWhenTold == stop ~> loop \in Off
GoodJobsSettle ==
    \A j \in Jobs \ Stuck : status[j] = "pending" ~> (status[j] \in Settled \/ stop \/ loop \in Off)
=============================================================================
