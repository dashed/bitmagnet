---------------------------- MODULE NodeHandover ----------------------------
\* Bounded, non-blocking handover of discovered DHT nodes back to maintenance.
\*
\* Authoritative code: bitmagnet-rs/crates/bitmagnet-dht/src/node_handover.rs
\* Callers:
\*   - DhtSampleInfoHashesWorker (dht_sample_infohashes_worker.rs)
\*   - NodeQuery::send_collected (node_query.rs -> get_peers.rs, scrape.rs)
\*
\* Variable writers:
\*   - queue: Offer/Deliver (via discovery channel), Drain (maintenance receiver)
\*   - receiverClosed: CloseReceiver (maintenance shutdown / receiver drop)
\*   - stopped: Stop (NodeHandover::stop / stop_and_drain)
\*   - active: Offer (spawns bounded handover task), Deliver (progresses batch),
\*             Timeout (1 s deadline), CloseReceiver (wakes waiting tasks), Stop (cancels tasks)
\*   - activeHandovers: Offer (+1), Deliver/Timeout/CloseReceiver/Stop (releases finished tasks)
\*   - permitsHeld: Offer (+1), task completion (-1 unless Fault = "LeaksPermit")
\*   - inFlight: Offer (+batch), Deliver (-1), Timeout/CloseReceiver/Stop (-remaining)
\*   - workerBlocked: stays FALSE in NodeHandover; becomes TRUE in baseline Fault = "BlocksWorker"
\*   - offered, queued, droppedFull, droppedTimedOut, droppedClosed, droppedStopped:
\*       updated synchronously on Offer and in HandoverBatchGuard transitions.

EXTENDS Naturals, Sequences

CONSTANTS
    MaxHandovers,
    QueueCap,
    MaxBatch,
    MaxOffered,
    Fault

VARIABLES
    queue,
    receiverClosed,
    stopped,
    stopRetained,
    active,
    activeHandovers,
    permitsHeld,
    inFlight,
    workerBlocked,
    offered,
    queued,
    droppedFull,
    droppedTimedOut,
    droppedClosed,
    droppedStopped

vars == <<
    queue, receiverClosed, stopped, stopRetained, active, activeHandovers, permitsHeld,
    inFlight, workerBlocked, offered, queued, droppedFull, droppedTimedOut,
    droppedClosed, droppedStopped
>>

RECURSIVE SeqSum(_)
SeqSum(s) == IF Len(s) = 0 THEN 0 ELSE Head(s) + SeqSum(Tail(s))

RemoveAt(s, i) == SubSeq(s, 1, i - 1) \o SubSeq(s, i + 1, Len(s))

SetAt(s, i, v) == SubSeq(s, 1, i - 1) \o <<v>> \o SubSeq(s, i + 1, Len(s))

Init ==
    /\ queue = 0
    /\ receiverClosed = FALSE
    /\ stopped = FALSE
    /\ stopRetained = FALSE
    /\ active = <<>>
    /\ activeHandovers = 0
    /\ permitsHeld = 0
    /\ inFlight = 0
    /\ workerBlocked = FALSE
    /\ offered = 0
    /\ queued = 0
    /\ droppedFull = 0
    /\ droppedTimedOut = 0
    /\ droppedClosed = 0
    /\ droppedStopped = 0

\* Guard provenance: NodeHandover::offer_observed checks nodes.is_empty(),
\* stopped, try_acquire_owned (MaxHandovers), then spawns a bounded task.
Offer(n) ==
    /\ n \in 0..MaxBatch
    /\ offered + n <= MaxOffered
    /\ IF n = 0 THEN
           UNCHANGED vars
       ELSE IF stopped /\ stopRetained THEN
           /\ offered' = offered + n
           /\ droppedStopped' = droppedStopped + n
           /\ UNCHANGED <<queue, receiverClosed, stopped, stopRetained, active, activeHandovers,
                          permitsHeld, inFlight, workerBlocked, queued,
                          droppedFull, droppedTimedOut, droppedClosed>>
       ELSE IF Fault = "BlocksWorker" /\ queue = QueueCap /\ ~receiverClosed THEN
           \* Baseline (pre-NodeHandover): worker slot blocks synchronously on full discovery queue.
           /\ workerBlocked' = TRUE
           /\ offered' = offered + n
           /\ active' = Append(active, n)
           /\ activeHandovers' = activeHandovers + 1
           /\ permitsHeld' = permitsHeld + 1
           /\ inFlight' = inFlight + n
           /\ UNCHANGED <<queue, receiverClosed, stopped, stopRetained, queued,
                          droppedFull, droppedTimedOut, droppedClosed, droppedStopped>>
       ELSE IF permitsHeld >= MaxHandovers /\ Fault # "UnboundedTasks" THEN
           /\ offered' = offered + n
           /\ droppedFull' = droppedFull + (IF Fault = "DropsSilently" THEN 0 ELSE n)
           /\ UNCHANGED <<queue, receiverClosed, stopped, stopRetained, active, activeHandovers,
                          permitsHeld, inFlight, workerBlocked, queued,
                          droppedTimedOut, droppedClosed, droppedStopped>>
       ELSE IF receiverClosed THEN
           /\ offered' = offered + n
           /\ droppedClosed' = droppedClosed + n
           /\ UNCHANGED <<queue, receiverClosed, stopped, stopRetained, active, activeHandovers,
                          permitsHeld, inFlight, workerBlocked, queued,
                          droppedFull, droppedTimedOut, droppedStopped>>
       ELSE
           \* Accepted handover: synchronously deliver as many as immediately fit in queue,
           \* keeping any remainder in an active bounded handover task.
           LET canQueue == IF QueueCap > queue THEN QueueCap - queue ELSE 0
               nowQueued == IF n <= canQueue THEN n ELSE canQueue
               rem == n - nowQueued
           IN
           /\ offered' = offered + n
           /\ queue' = queue + nowQueued
           /\ queued' = queued + nowQueued
           /\ IF rem = 0 THEN
                  /\ permitsHeld' = permitsHeld + (IF Fault = "LeaksPermit" THEN 1 ELSE 0)
                  /\ UNCHANGED <<active, activeHandovers, inFlight>>
              ELSE
                  /\ active' = Append(active, rem)
                  /\ activeHandovers' = activeHandovers + 1
                  /\ permitsHeld' = permitsHeld + 1
                  /\ inFlight' = inFlight + rem
           /\ UNCHANGED <<receiverClosed, stopped, stopRetained, workerBlocked,
                          droppedFull, droppedTimedOut, droppedClosed, droppedStopped>>

\* Maintenance receiver consumes one node from the discovery channel; if a handover
\* task is waiting, it delivers one node into the freed slot.
Drain ==
    /\ queue > 0
    /\ IF Len(active) = 0 \/ (stopped /\ stopRetained) \/ receiverClosed THEN
           /\ queue' = queue - 1
           /\ UNCHANGED <<receiverClosed, stopped, stopRetained, active, activeHandovers,
                          permitsHeld, inFlight, workerBlocked, offered, queued,
                          droppedFull, droppedTimedOut, droppedClosed, droppedStopped>>
       ELSE
           \* Any waiting handover task can win the slot freed by Drain.
           \E i \in 1..Len(active) :
               LET rem == active[i]
                   nextActive == IF rem = 1 THEN RemoveAt(active, i) ELSE SetAt(active, i, rem - 1)
                   finished == (rem = 1)
               IN
               /\ active' = nextActive
               /\ activeHandovers' = IF finished THEN activeHandovers - 1 ELSE activeHandovers
               /\ permitsHeld' = IF finished /\ Fault # "LeaksPermit" THEN permitsHeld - 1 ELSE permitsHeld
               /\ inFlight' = inFlight - 1
               /\ queued' = queued + 1
               /\ workerBlocked' = IF Len(nextActive) = 0 THEN FALSE ELSE workerBlocked
               /\ UNCHANGED <<queue, receiverClosed, stopped, stopRetained, offered,
                              droppedFull, droppedTimedOut, droppedClosed, droppedStopped>>

\* Guard provenance: run_handover_batch biased select! on sleep_until(deadline).
Timeout(i) ==
    /\ i \in 1..Len(active)
    /\ ~(stopped /\ stopRetained)
    /\ LET rem == active[i]
           nextActive == RemoveAt(active, i)
       IN
       /\ active' = nextActive
       /\ activeHandovers' = activeHandovers - 1
       /\ permitsHeld' = IF Fault = "LeaksPermit" THEN permitsHeld ELSE permitsHeld - 1
       /\ inFlight' = inFlight - rem
       /\ droppedTimedOut' = droppedTimedOut + (IF Fault = "DropsSilently" THEN 0 ELSE rem)
       /\ workerBlocked' = IF Len(nextActive) = 0 THEN FALSE ELSE workerBlocked
       /\ UNCHANGED <<queue, receiverClosed, stopped, stopRetained, offered, queued,
                      droppedFull, droppedClosed, droppedStopped>>

\* Guard provenance: DhtDiscoveryReceiver::close wakes every waiting reserve() with ReceiverClosed.
CloseReceiver ==
    /\ ~receiverClosed
    /\ receiverClosed' = TRUE
    /\ droppedClosed' = droppedClosed + SeqSum(active)
    /\ active' = <<>>
    /\ activeHandovers' = 0
    /\ permitsHeld' = IF Fault = "LeaksPermit" THEN permitsHeld ELSE 0
    /\ inFlight' = 0
    /\ workerBlocked' = FALSE
    /\ UNCHANGED <<queue, stopped, stopRetained, offered, queued, droppedFull, droppedTimedOut, droppedStopped>>

\* Guard provenance: NodeHandover::stop_and_drain sets stop_tx via send_replace(true) and drains all waiting tasks.
Stop ==
    /\ ~stopped
    /\ stopped' = TRUE
    /\ IF Fault = "HangsOnStop" THEN
           \* Faulty shutdown does not cancel active handover tasks.
           /\ stopRetained' = TRUE
           /\ UNCHANGED <<queue, receiverClosed, active, activeHandovers, permitsHeld,
                          inFlight, workerBlocked, offered, queued, droppedFull,
                          droppedTimedOut, droppedClosed, droppedStopped>>
       ELSE IF Fault = "LosesStopWithZeroReceivers" /\ Len(active) = 0 THEN
           \* Faulty shutdown uses watch::Sender::send(true) with zero active receivers,
           \* leaving the stored watch value false for subscribing/late offers.
           /\ stopRetained' = FALSE
           /\ UNCHANGED <<queue, receiverClosed, active, activeHandovers, permitsHeld,
                          inFlight, workerBlocked, offered, queued, droppedFull,
                          droppedTimedOut, droppedClosed, droppedStopped>>
       ELSE
           /\ stopRetained' = TRUE
           /\ droppedStopped' = droppedStopped + SeqSum(active)
           /\ active' = <<>>
           /\ activeHandovers' = 0
           /\ permitsHeld' = IF Fault = "LeaksPermit" THEN permitsHeld ELSE 0
           /\ inFlight' = 0
           /\ workerBlocked' = FALSE
           /\ UNCHANGED <<queue, receiverClosed, offered, queued,
                          droppedFull, droppedTimedOut, droppedClosed>>

\* Stuttering step in valid terminal states (for deadlock-free statechart rendering).
Done ==
    /\ (stopped \/ receiverClosed)
    /\ activeHandovers = 0
    /\ queue = 0
    /\ offered = MaxOffered
    /\ UNCHANGED vars

TimeoutOne == \E i \in 1..Len(active) : Timeout(i)

Next ==
    \/ \E n \in 0..MaxBatch : Offer(n)
    \/ Drain
    \/ TimeoutOne
    \/ CloseReceiver
    \/ Stop
    \/ Done

\* Fairness: every active handover's 1 s timeout eventually fires (even if Drain never runs).
Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(TimeoutOne)

\* ---- Safety invariants ----

BoundedHandovers ==
    /\ activeHandovers <= MaxHandovers
    /\ permitsHeld <= MaxHandovers

ExactConservation ==
    offered = queued + droppedFull + droppedTimedOut + droppedClosed + droppedStopped + inFlight

PermitsMatchActive ==
    /\ permitsHeld = activeHandovers
    /\ activeHandovers = Len(active)
    /\ inFlight = SeqSum(active)

WorkerNeverBlocked ==
    ~workerBlocked

QueueBounded ==
    queue <= QueueCap

StoppedLeavesNoActive ==
    stopped => (activeHandovers = 0 /\ inFlight = 0)

Safety ==
    /\ BoundedHandovers
    /\ ExactConservation
    /\ PermitsMatchActive
    /\ WorkerNeverBlocked
    /\ QueueBounded
    /\ StoppedLeavesNoActive

\* ---- Liveness properties ----

HandoversFinish ==
    (activeHandovers > 0) ~> (activeHandovers = 0 /\ permitsHeld = 0)

StopDrains ==
    stopped ~> (activeHandovers = 0 /\ inFlight = 0 /\ permitsHeld = 0)

Progress ==
    /\ HandoversFinish
    /\ StopDrains

=============================================================================
