----------------------------- MODULE CleanupRestart -----------------------------
\* The test controller asks for one startup at a time. The previous cleaner stays
\* up until the replacement has removed an overdue job. See queue_cleanup.spock
\* for the inside of a sweep. This chart sees completed startup probes, process
\* exits and a kill between probes. A probe that never completes fails the test
\* separately. No third writer, independent scheduled sweep or second kill.
\*
\* Writers of active, request, tried, changed, lost and back are the controller's
\* starts and exits in worker_pg/cleanup_restart. Queue server Start in Go runs
\* runGarbageCollection even without handlers. In Rust, start_worker passes
\* Cleanup to work_until only if configured, and the first sweep precedes the
\* first poll. Each deletes counter here counts an observed committed deletion,
\* not a process or a successful job. Batches counts processed probe jobs.
EXTENDS Naturals
CONSTANTS CreditPoll, NeverRestart

VARIABLES active, request, tried, changed, lost, back, deletes, batches
vars == <<active, request, tried, changed, lost, back, deletes, batches>>

Init ==
    /\ active = {} /\ request = "Go"
    /\ tried = FALSE /\ changed = FALSE /\ lost = FALSE /\ back = FALSE
    /\ deletes = 0 /\ batches = 0

\* registry.Start then a successful sweep. The parent checks its writer.
GoSweeps ==
    /\ request = "Go"
    /\ active' = active \cup {"Go"} /\ request' = "None"
    /\ deletes' = deletes + 1 /\ back' = changed
    /\ UNCHANGED <<tried, changed, lost, batches>>

\* probe is optional. Only while Go is still the cleaner.
AskProbe ==
    /\ request = "None" /\ active = {"Go"} /\ ~tried /\ ~back /\ ~lost
    /\ request' = "Probe"
    /\ UNCHANGED <<active, tried, changed, lost, back, deletes, batches>>

\* The batch executable without cleanup can finish a job. CreditPoll models
\* counting its work as a sweep and then releasing the previous cleaner.
PollOnly ==
    /\ request = "Probe" /\ request' = "None" /\ tried' = TRUE
    /\ batches' = batches + 1
    /\ active' = IF CreditPoll THEN {} ELSE active
    /\ UNCHANGED <<changed, lost, back, deletes>>

\* With the default settings or a prior good poll alone, Go is still needed.
\* A single kill is allowed either side of the stop. After a kill restart the
\* actual worker, including when there is currently nobody to sweep.
AskRust ==
    /\ request = "None" /\ "Rust" \notin active /\ ~back
    /\ (~lost \/ ~NeverRestart)
    /\ request' = "Rust"
    /\ UNCHANGED <<active, tried, changed, lost, back, deletes, batches>>

RustSweeps ==
    /\ request = "Rust" /\ request' = "None"
    /\ active' = active \cup {"Rust"}
    /\ deletes' = deletes + 1 /\ batches' = batches + 1
    /\ UNCHANGED <<tried, changed, lost, back>>

StopGo ==
    /\ request = "None" /\ ~changed /\ active = {"Go","Rust"}
    /\ active' = {"Rust"} /\ changed' = TRUE
    /\ UNCHANGED <<request, tried, lost, back, deletes, batches>>

KillRust ==
    /\ request = "None" /\ "Rust" \in active /\ ~lost
    /\ active' = active \ {"Rust"} /\ lost' = TRUE
    /\ UNCHANGED <<request, tried, changed, back, deletes, batches>>

AskGo ==
    /\ request = "None" /\ changed /\ lost /\ active = {"Rust"}
    /\ request' = "Go"
    /\ UNCHANGED <<active, tried, changed, lost, back, deletes, batches>>

StopRust ==
    /\ request = "None" /\ back /\ active = {"Go","Rust"}
    /\ active' = {"Go"}
    /\ UNCHANGED <<request, tried, changed, lost, back, deletes, batches>>

Restored == back /\ active = {"Go"}
Done == (Restored \/ (NeverRestart /\ lost)) /\ UNCHANGED vars
Next ==
    \/ GoSweeps \/ AskProbe \/ PollOnly \/ AskRust \/ RustSweeps
    \/ StopGo \/ KillRust \/ AskGo \/ StopRust \/ Done
\* One finite scenario. Fair scheduling of a remaining action suffices, as
\* every non-stuttering step consumes a new part of the one round trip.
Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

\* The first startup and the one explicit loss may interrupt service.
NoEarlyRelease == active # {} \/ deletes = 0 \/ (changed /\ lost /\ deletes = 2)
Progress == <>Restored
================================================================================
