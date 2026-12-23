----------------------------- MODULE ImportClose -----------------------------
\* One import stream (Go: internal/importer): who holds the lock, how an item gets
\* into a group, and how a cancel, a pause and Close end the stream.
\* import_stream.spock covers what a group writes, and why it may fail.
\*
\* Owner = TRUE is the design: whoever holds the lock appends, saves and closes.
\* Owner = FALSE is the code before it: the sender holds the lock and hands each item
\* to a receive loop, which starts a goroutine that appends it under the same lock.
\*
\* Variable    Written in the code by
\* sender      the caller of Import, Drain and Close (httpserver.go: one goroutine)
\* left        Import: the items of this call that are not handed over yet
\* watcher     run's receive loop; in the design, context.AfterFunc's callback
\* handed      run, for each item it receives (only Owner = FALSE)
\* holder      mutex.Lock and Unlock
\* buffer      Import, or buffer(); flushLocked empties it
\* saving      flushLocked, around persistItems
\* saved       persistItems, by its commit
\* reported    flushLocked, when persistItems fails
\* stopped     Close
\* answer      what the caller's Close returned
\* cancelled   the context that New was given
EXTENDS Integers, FiniteSets

CONSTANTS
    Items,              \* 1..N, in the order they are sent
    Group,              \* items in a full group
    MaxCall,            \* most items in one call of Import
    Owner,
    MayCancel, MayFail,
    \* Each of these, when TRUE, breaks a design on purpose.
    LeavesUnclosed,     \* the caller can give up without calling Close
    SkipsDrain,         \* the caller calls Close without Drain (only Owner = FALSE)
    CancelFreesSender,  \* the smaller patch: a cancel ends a blocked hand-over
    CloseDropsGroup,    \* Close does not save the last group
    AdmitsAfterClose,   \* Import does not look at stopped
    NoPauseSave         \* a pause does not save a partly filled group

VARIABLES sender, left, next, watcher, handed, holder, buffer, saving,
          saved, reported, stopped, answer, cancelled

vars == <<sender, left, next, watcher, handed, holder, buffer, saving,
          saved, reported, stopped, answer, cancelled>>
callVars == <<sender, left, next, answer>>
outcomes == <<saved, reported>>

Accepted == handed \cup buffer \cup saved \cup reported

Init ==
    /\ sender = "outside" /\ left = 0 /\ next = 1 /\ watcher = "watching"
    /\ handed = {} /\ holder = "nobody" /\ buffer = {} /\ saving = FALSE
    /\ saved = {} /\ reported = {}
    /\ stopped = FALSE /\ answer = "none" /\ cancelled = FALSE

---------------------------------------------------------------------------
\* The outside world

Cancel ==
    /\ MayCancel /\ ~cancelled
    /\ cancelled' = TRUE
    /\ UNCHANGED <<callVars, watcher, handed, holder, buffer, saving, outcomes, stopped>>

\* The caller is free to pause for ever between two calls.
CallImport(n) ==
    /\ sender = "outside" /\ next + n - 1 \in Items
    /\ sender' = "wants to send" /\ left' = n
    /\ UNCHANGED <<next, answer, watcher, handed, holder, buffer, saving, outcomes, stopped, cancelled>>

CallClose ==
    /\ sender = "outside"
    /\ sender' = IF Owner \/ SkipsDrain THEN "wants to close" ELSE "draining"
    /\ UNCHANGED <<left, next, answer, watcher, handed, holder, buffer, saving, outcomes, stopped, cancelled>>

\* A handler that returns on a bad line, and does not close its import.
Leave ==
    /\ LeavesUnclosed /\ sender = "outside"
    /\ sender' = "gone"
    /\ UNCHANGED <<left, next, answer, watcher, handed, holder, buffer, saving, outcomes, stopped, cancelled>>

---------------------------------------------------------------------------
\* Import

Refuses == stopped /\ ~AdmitsAfterClose

SenderLocks ==
    /\ sender = "wants to send" /\ holder = "nobody"
    /\ IF Refuses
       THEN sender' = "outside" /\ left' = 0 /\ next' = next + left /\ holder' = "nobody"
       ELSE sender' = "sending" /\ holder' = "sender" /\ UNCHANGED <<left, next>>
    /\ UNCHANGED <<answer, watcher, handed, buffer, saving, outcomes, stopped, cancelled>>

SenderUnlocks ==
    /\ sender = "sending" /\ left = 0 /\ ~saving
    /\ sender' = "outside" /\ holder' = "nobody"
    /\ UNCHANGED <<left, next, answer, watcher, handed, buffer, saving, outcomes, stopped, cancelled>>

Append(i) ==
    /\ buffer' = buffer \cup {i}
    /\ saving' = (Cardinality(buffer') >= Group)

\* The design.
SenderAppends ==
    /\ Owner /\ sender = "sending" /\ left > 0 /\ ~saving
    /\ Append(next) /\ next' = next + 1 /\ left' = left - 1
    /\ UNCHANGED <<sender, answer, watcher, handed, holder, outcomes, stopped, cancelled>>

\* An unbuffered channel: both sides must be there.
HandOver ==
    /\ ~Owner /\ sender = "sending" /\ left > 0 /\ watcher = "watching"
    /\ handed' = handed \cup {next} /\ next' = next + 1 /\ left' = left - 1
    /\ UNCHANGED <<sender, answer, watcher, holder, buffer, saving, outcomes, stopped, cancelled>>

GiveUpHandOver ==
    /\ ~Owner /\ CancelFreesSender /\ cancelled /\ sender = "sending" /\ left > 0
    /\ next' = next + left /\ left' = 0
    /\ UNCHANGED <<sender, answer, watcher, handed, holder, buffer, saving, outcomes, stopped, cancelled>>

\* The goroutine that the loop starts for each item.
BufferItem(i) ==
    /\ i \in handed /\ holder = "nobody"
    /\ handed' = handed \ {i} /\ Append(i)
    /\ holder' = IF saving' THEN "helper" ELSE "nobody"
    /\ UNCHANGED <<callVars, watcher, outcomes, stopped, cancelled>>

---------------------------------------------------------------------------
\* A group's transaction. Once cancelled it can still commit: the cancel may come late.

Commit ==
    /\ saving /\ saving' = FALSE /\ buffer' = {}
    /\ saved' = saved \cup buffer
    /\ UNCHANGED <<callVars, watcher, handed, holder, reported, stopped, cancelled>>

Fail ==
    /\ saving /\ (MayFail \/ cancelled) /\ saving' = FALSE /\ buffer' = {}
    /\ reported' = reported \cup buffer
    /\ UNCHANGED <<callVars, watcher, handed, holder, saved, stopped, cancelled>>

\* The timer. Close stops it. Before, it was the receive loop's, and ended with it.
PauseSaves ==
    /\ ~NoPauseSave /\ holder = "nobody" /\ buffer # {}
    /\ IF Owner THEN ~stopped ELSE watcher = "watching"
    /\ holder' = "helper" /\ saving' = TRUE
    /\ UNCHANGED <<callVars, watcher, handed, buffer, outcomes, stopped, cancelled>>

HelperUnlocks ==
    /\ holder = "helper" /\ ~saving
    /\ holder' = "nobody"
    /\ UNCHANGED <<callVars, watcher, handed, buffer, saving, outcomes, stopped, cancelled>>

---------------------------------------------------------------------------
\* Close, by the caller or by the watcher

WatcherNotices ==
    /\ watcher = "watching" /\ (cancelled \/ stopped)
    /\ watcher' = IF Owner /\ stopped THEN "ended" ELSE "wants to close"
    /\ UNCHANGED <<callVars, handed, holder, buffer, saving, outcomes, stopped, cancelled>>

StartClose ==
    /\ holder = "nobody" /\ stopped' = TRUE
    /\ saving' = (buffer # {} /\ ~CloseDropsGroup)
    /\ UNCHANGED <<left, next, handed, buffer, outcomes, cancelled>>

WatcherCloses ==
    /\ watcher = "wants to close" /\ StartClose
    /\ watcher' = "closing" /\ holder' = "watcher"
    /\ UNCHANGED <<sender, answer>>

WatcherEnds ==
    /\ watcher = "closing" /\ ~saving
    /\ watcher' = "ended" /\ holder' = "nobody"
    /\ UNCHANGED <<callVars, handed, buffer, saving, outcomes, stopped, cancelled>>

Drained ==
    /\ sender = "draining" /\ handed = {} /\ holder # "helper"
    /\ sender' = "wants to close"
    /\ UNCHANGED <<left, next, answer, watcher, handed, holder, buffer, saving, outcomes, stopped, cancelled>>

SenderCloses ==
    /\ sender = "wants to close" /\ StartClose
    /\ sender' = "closing" /\ holder' = "sender"
    /\ UNCHANGED <<answer, watcher>>

SenderClosed ==
    /\ sender = "closing" /\ ~saving
    /\ sender' = "outside" /\ holder' = "nobody"
    /\ answer' = IF reported = {} THEN "ok" ELSE "failed"
    /\ UNCHANGED <<left, next, watcher, handed, buffer, saving, outcomes, stopped, cancelled>>

---------------------------------------------------------------------------
Next ==
    \/ Cancel \/ CallClose \/ Leave \/ \E n \in 1..MaxCall : CallImport(n)
    \/ SenderLocks \/ SenderUnlocks \/ SenderAppends \/ HandOver \/ GiveUpHandOver
    \/ \E i \in Items : BufferItem(i)
    \/ Commit \/ Fail \/ PauseSaves \/ HelperUnlocks
    \/ WatcherNotices \/ WatcherCloses \/ WatcherEnds
    \/ Drained \/ SenderCloses \/ SenderClosed

\* A transaction ends, a call that has begun goes on, and whoever waits for the lock
\* gets it in the end, as a sync.Mutex promises. Nothing makes the caller call again.
Spec ==
    /\ Init /\ [][Next]_vars
    /\ WF_vars(Commit \/ Fail)
    /\ WF_vars(SenderUnlocks) /\ WF_vars(SenderAppends) /\ WF_vars(HandOver) /\ WF_vars(GiveUpHandOver)
    /\ WF_vars(HelperUnlocks) /\ WF_vars(WatcherEnds) /\ WF_vars(SenderClosed)
    /\ SF_vars(SenderLocks) /\ SF_vars(WatcherNotices) /\ SF_vars(WatcherCloses)
    /\ SF_vars(Drained) /\ SF_vars(SenderCloses) /\ SF_vars(PauseSaves)
    /\ \A i \in Items : SF_vars(BufferItem(i))

---------------------------------------------------------------------------
\* Rules

TypeOK ==
    /\ sender \in {"outside", "wants to send", "sending", "draining", "wants to close", "closing", "gone"}
    /\ watcher \in {"watching", "wants to close", "closing", "ended"}
    /\ holder \in {"nobody", "sender", "watcher", "helper"}
    /\ Accepted \subseteq Items /\ next \in 1..(Cardinality(Items) + 1) /\ left \in 0..MaxCall
    /\ Cardinality(buffer) <= Group
    /\ saving => holder # "nobody"

\* When Close answers, every accepted item is saved or reported ..
CloseAccountsForAll == answer # "none" /\ sender = "outside" => Accepted = saved \cup reported
\* .. and a good answer means saved.
SuccessMeansSaved == answer = "ok" /\ sender = "outside" => Accepted = saved
\* An item has one outcome.
OneOutcome == saved \cap reported = {}
\* Without a cancel or a fault nothing fails, a partly filled last group included.
NothingFailsByItself == ~cancelled /\ ~MayFail => reported = {}

\* Every call returns, whoever cancels or closes meanwhile.
CallsReturn == sender \notin {"outside", "gone"} ~> sender = "outside"
\* A cancel closes the import, with no help from the caller.
CancelCloses == cancelled ~> stopped /\ holder = "nobody"
\* An item does not wait in memory for the caller's next call.
ItemsGetAnOutcome == \A i \in Items : i \in Accepted ~> i \in saved \cup reported
\* Once the caller is through, nothing of the import keeps running.
NothingKeepsRunning == (answer # "none" \/ sender = "gone") ~> watcher = "ended"
=============================================================================
