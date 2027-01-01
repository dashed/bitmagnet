--------------------------- MODULE OneQuestion ---------------------------
(*
One question at a time per IP address across the DHT crawler maintenance lanes
(`ping`, `find_node`, `sample_infohashes`).

Authoritative Rust owners:
  - `bitmagnet-rs/crates/bitmagnet-dht/src/one_each.rs` (`OneEach`, `Lane`, `Place`, `Held`, `Permits`, `Permit`)
  - `bitmagnet-rs/crates/bitmagnet-dht/src/node_lanes.rs` (`NodeLanes`, `HeldNode::dispatch_addr`, `DhtDiscoveredNodeRouteInput`)
  - `bitmagnet-rs/crates/bitmagnet-dht/src/ktable.rs` (`get_oldest_nodes`, `get_nodes_for_sample_infohashes` `leave_out`)

Variable writers:
  - `permits`: `Permits::take` (OfferAccepted, OfferToAny), `Permit::keep_only` (EnterFromWaiting),
               `Permit::drop` -> `Permits::give_back` (GiveUp, DropGone, FinishWork, Stop).
  - `queued`: `Place::fill` / `room.send` (OfferAccepted, OfferToAny, EnterFromWaiting),
              `Receiver::recv_held` (StartWork, DropGone), `Receiver::drain` (Stop).
  - `asking`: worker task spawn (StartWork), worker task end/abort/panic dropping `HeldNode` (FinishWork).
  - `waiting`: `Lane::reserve` / `OneEach::offer_to_any` awaiting channel permit (OfferAccepted, OfferToAny),
               channel permit granted (EnterFromWaiting), caller future cancelled (GiveUp), receiver closed (Stop).
  - `stopped`: `DhtDiscoveredNodeRouteReceiver::close` + `drain` (Stop).
  - `gone`: `KTableCommand::DropNode` or `PutNode` moving address (MarkGone), worker discard (DropGone).
  - `badRefusal`: ghost flag set if an offer is refused when no target lane holds a permit for that address.
  - `askedGone`: ghost flag set if a worker starts a network query for a gone retained node.
  - `askedEver`: ghost set of addresses that have had at least one query started (for liveness).
*)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Lanes,       \* Set of lane names, e.g. {"samples"} or {"samples", "pings"}
    Addrs,       \* Set of canonical IP address keys, e.g. {"a", "b"}
    Room,        \* Per-lane bounded mpsc queue capacity (Nat)
    Workers,     \* Per-lane worker concurrency limit (Nat)
    AllowStop,   \* BOOLEAN: whether Stop may fire (FALSE for progress liveness check)
    AllowGone,   \* BOOLEAN: whether MarkGone may fire
    AllowGiveUp, \* BOOLEAN: whether GiveUp may fire (FALSE for progress liveness check)
    Fault        \* "None" | "NoPermits" | "KeepPermit" | "KeepOtherStages" | "KeepOnStop" | "RefuseAll" | "AskGone"

VARIABLES
    permits,     \* [Lanes -> SUBSET Addrs]
    queued,      \* [Lanes -> Seq(Addrs)]
    asking,      \* [Lanes -> Seq(Addrs)]
    waiting,     \* SUBSET [addr : Addrs, lanes : SUBSET Lanes]
    stopped,     \* [Lanes -> BOOLEAN]
    gone,        \* SUBSET Addrs
    badRefusal,  \* BOOLEAN
    askedGone,   \* BOOLEAN
    askedEver    \* SUBSET Addrs

vars == <<permits, queued, asking, waiting, stopped, gone, badRefusal, askedGone, askedEver>>

\* ---- Helpers ----

CountSeq(seq, x) ==
    Cardinality({i \in 1..Len(seq) : seq[i] = x})

RemoveAt(seq, idx) ==
    [i \in 1..(Len(seq) - 1) |-> IF i < idx THEN seq[i] ELSE seq[i + 1]]

SeqToSet(seq) ==
    {seq[i] : i \in 1..Len(seq)}

WaitingFor(wset, l) ==
    {w \in wset : l \in w.lanes}

WaitingAddrs(wset, l) ==
    {w.addr : w \in WaitingFor(wset, l)}

CountWaiting(wset, l, a) ==
    Cardinality({w \in wset : w.addr = a /\ l \in w.lanes})

CountInLane(l, a) ==
    CountSeq(queued[l], a) + CountSeq(asking[l], a) + CountWaiting(waiting, l, a)

OccupiedInLane(l) ==
    SeqToSet(queued[l]) \cup SeqToSet(asking[l]) \cup WaitingAddrs(waiting, l)

OpenLanes ==
    {l \in Lanes : ~stopped[l]}

\* ---- Initial state ----

Init ==
    /\ permits = [l \in Lanes |-> {}]
    /\ queued = [l \in Lanes |-> <<>>]
    /\ asking = [l \in Lanes |-> <<>>]
    /\ waiting = {}
    /\ stopped = [l \in Lanes |-> FALSE]
    /\ gone = {}
    /\ badRefusal = FALSE
    /\ askedGone = FALSE
    /\ askedEver = {}

\* ---- Actions ----

\* Producer offers address `a` directly to lane `l` (`Lane::reserve` + `Place::fill`).
\* Guard: `Lane::reserve` checks `!self.queue.is_closed()` and `Permits::take` checks `has & self.bit == 0`.
Offer(l, a) ==
    /\ l \in Lanes
    /\ a \in Addrs
    /\ ~stopped[l]
    /\ Fault # "RefuseAll"
    /\ (Fault = "NoPermits" \/ a \notin permits[l])
    /\ IF Len(queued[l]) < Room /\ WaitingFor(waiting, l) = {}
       THEN /\ queued' = [queued EXCEPT ![l] = Append(@, a)]
            /\ permits' = IF Fault = "NoPermits"
                          THEN permits
                          ELSE [permits EXCEPT ![l] = @ \cup {a}]
            /\ UNCHANGED waiting
       ELSE /\ ~(\E w \in waiting : w.addr = a /\ l \in w.lanes)
            /\ waiting' = waiting \cup {[addr |-> a, lanes |-> {l}]}
            /\ permits' = IF Fault = "NoPermits"
                          THEN permits
                          ELSE [permits EXCEPT ![l] = @ \cup {a}]
            /\ UNCHANGED queued
    /\ UNCHANGED <<asking, stopped, gone, badRefusal, askedGone, askedEver>>

\* An offer to `l` is refused (`NotQueued::AlreadyThere`).
\* Under `Fault = "RefuseAll"`, an address without a permit is wrongfully refused.
OfferRefused(l, a) ==
    /\ l \in Lanes
    /\ a \in Addrs
    /\ ~stopped[l]
    /\ (a \in permits[l] \/ Fault = "RefuseAll")
    /\ badRefusal' = (badRefusal \/ (a \notin permits[l]))
    /\ UNCHANGED <<permits, queued, asking, waiting, stopped, gone, askedGone, askedEver>>

\* Discovered-node scheduler offers address `a` to any open lane (`OneEach::offer_to_any`).
\* Guard: `OneEach::offer_to_any` takes permits for all open lanes, then `select!`s for room
\* and calls `permit.keep_only(self.lanes[number].bit)`.
OfferToAny(a) ==
    /\ a \in Addrs
    /\ OpenLanes # {}
    /\ Fault # "RefuseAll"
    /\ (Fault = "NoPermits" \/ \A l \in OpenLanes : a \notin permits[l])
    /\ IF \E l \in OpenLanes : Len(queued[l]) < Room /\ WaitingFor(waiting, l) = {}
       THEN \E l \in OpenLanes :
            /\ Len(queued[l]) < Room /\ WaitingFor(waiting, l) = {}
            /\ queued' = [queued EXCEPT ![l] = Append(@, a)]
            /\ permits' = IF Fault = "NoPermits"
                          THEN permits
                          ELSE IF Fault = "KeepOtherStages"
                          THEN [k \in Lanes |-> IF k \in OpenLanes THEN permits[k] \cup {a} ELSE permits[k]]
                          ELSE [permits EXCEPT ![l] = @ \cup {a}]
            /\ UNCHANGED waiting
       ELSE /\ ~(\E w \in waiting : w.addr = a)
            /\ waiting' = waiting \cup {[addr |-> a, lanes |-> OpenLanes]}
            /\ permits' = IF Fault = "NoPermits"
                          THEN permits
                          ELSE [k \in Lanes |-> IF k \in OpenLanes THEN permits[k] \cup {a} ELSE permits[k]]
            /\ UNCHANGED queued
    /\ UNCHANGED <<asking, stopped, gone, badRefusal, askedGone, askedEver>>

\* A waiting offer enters an open lane in its target set that now has room (`permit.keep_only`).
EnterFromWaiting(w, l) ==
    /\ w \in waiting
    /\ l \in w.lanes
    /\ ~stopped[l]
    /\ Len(queued[l]) < Room
    /\ waiting' = waiting \ {w}
    /\ queued' = [queued EXCEPT ![l] = Append(@, w.addr)]
    /\ permits' = IF Fault = "KeepOtherStages"
                  THEN permits
                  ELSE [k \in Lanes |-> IF k \in (w.lanes \ {l}) THEN permits[k] \ {w.addr} ELSE permits[k]]
    /\ UNCHANGED <<asking, stopped, gone, badRefusal, askedGone, askedEver>>

\* A waiting offer cancels before getting room (future dropped -> `Permit::drop`).
GiveUp(w) ==
    /\ AllowGiveUp
    /\ w \in waiting
    /\ waiting' = waiting \ {w}
    /\ permits' = [k \in Lanes |-> IF k \in w.lanes THEN permits[k] \ {w.addr} ELSE permits[k]]
    /\ UNCHANGED <<queued, asking, stopped, gone, badRefusal, askedGone, askedEver>>

\* A worker dequeues the next item (`recv_held`) and starts a network query.
\* Guard: worker only calls `recv_held` when `tasks.len() < max_inflight`, and checks `!input.is_gone()`.
StartWork(l) ==
    /\ l \in Lanes
    /\ Len(queued[l]) > 0
    /\ Len(asking[l]) < Workers
    /\ LET a == Head(queued[l])
       IN /\ (a \notin gone \/ Fault = "AskGone")
          /\ queued' = [queued EXCEPT ![l] = Tail(@)]
          /\ asking' = [asking EXCEPT ![l] = Append(@, a)]
          /\ askedEver' = askedEver \cup {a}
          /\ askedGone' = (askedGone \/ (a \in gone))
          /\ UNCHANGED <<permits, waiting, stopped, gone, badRefusal>>

\* A worker dequeues a gone item (`input.is_gone() == true`), skips the query, and drops `HeldNode`.
DropGone(l) ==
    /\ l \in Lanes
    /\ Len(queued[l]) > 0
    /\ Len(asking[l]) < Workers
    /\ Fault # "AskGone"
    /\ LET a == Head(queued[l])
       IN /\ a \in gone
          /\ queued' = [queued EXCEPT ![l] = Tail(@)]
          /\ permits' = [permits EXCEPT ![l] = @ \ {a}]
          /\ gone' = IF \E k \in Lanes : a \in SeqToSet(queued'[k]) THEN gone ELSE gone \ {a}
          /\ UNCHANGED <<asking, waiting, stopped, badRefusal, askedGone, askedEver>>

\* An in-flight worker query finishes (response, silence, panic, or abort), dropping `HeldNode`.
FinishWork(l, idx) ==
    /\ l \in Lanes
    /\ idx \in 1..Len(asking[l])
    /\ LET a == asking[l][idx]
       IN /\ asking' = [asking EXCEPT ![l] = RemoveAt(@, idx)]
          /\ permits' = IF Fault = "KeepPermit"
                        THEN permits
                        ELSE [permits EXCEPT ![l] = @ \ {a}]
          /\ UNCHANGED <<queued, waiting, stopped, gone, badRefusal, askedGone, askedEver>>

\* A retained node queued in some lane is dropped or moves to another IP in KTable.
MarkGone(a) ==
    /\ AllowGone
    /\ a \in Addrs
    /\ a \notin gone
    /\ \E l \in Lanes : CountSeq(queued[l], a) > 0
    /\ gone' = gone \cup {a}
    /\ UNCHANGED <<permits, queued, asking, waiting, stopped, badRefusal, askedGone, askedEver>>

\* A lane's worker closes and drains its receiver (`Receiver::close` + `drain`).
\* Waiting offers targeting only `l` fail with `NotQueued::Closed` and drop their permits;
\* multi-lane offers stop waiting on `l` (and drop `l`'s permit upon completion or closure).
Stop(l) ==
    /\ AllowStop
    /\ l \in Lanes
    /\ ~stopped[l]
    /\ stopped' = [stopped EXCEPT ![l] = TRUE]
    /\ queued' = [queued EXCEPT ![l] = <<>>]
    /\ LET remaining ==
               {[addr |-> w.addr, lanes |-> w.lanes \ {l}] :
                    w \in {u \in waiting : u.lanes \ {l} # {}}}
           released == SeqToSet(queued[l]) \cup WaitingAddrs(waiting, l)
       IN /\ waiting' = remaining
          /\ permits' = IF Fault = "KeepOnStop"
                        THEN permits
                        ELSE [permits EXCEPT ![l] = @ \ released]
          /\ gone' = {a \in gone : \E k \in Lanes : a \in SeqToSet(queued'[k])}
    /\ UNCHANGED <<asking, badRefusal, askedGone, askedEver>>

\* Terminal stutter when all lanes are stopped and idle (for deadlock-free charts).
Idle ==
    /\ \A l \in Lanes : stopped[l] /\ Len(asking[l]) = 0
    /\ UNCHANGED vars

\* Named wrappers for actions quantified over state-dependent sets (so statechart and conform see exact names).
EnterWaitingAny ==
    \E w \in waiting, l \in Lanes : EnterFromWaiting(w, l)

GiveUpAny ==
    \E w \in waiting : GiveUp(w)

FinishAny ==
    \E l \in Lanes : \E idx \in 1..Len(asking[l]) : FinishWork(l, idx)

Next ==
    \/ \E l \in Lanes, a \in Addrs : Offer(l, a)
    \/ \E l \in Lanes, a \in Addrs : OfferRefused(l, a)
    \/ \E a \in Addrs : OfferToAny(a)
    \/ EnterWaitingAny
    \/ GiveUpAny
    \/ \E l \in Lanes : StartWork(l)
    \/ \E l \in Lanes : DropGone(l)
    \/ FinishAny
    \/ \E a \in Addrs : MarkGone(a)
    \/ \E l \in Lanes : Stop(l)
    \/ Idle

\* ---- Fairness & Specification ----

Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ \A l \in Lanes, a \in Addrs : SF_vars(Offer(l, a))
    /\ \A l \in Lanes, a \in Addrs : SF_vars(\E w \in waiting : w.addr = a /\ EnterFromWaiting(w, l))
    /\ \A l \in Lanes : WF_vars(StartWork(l))
    /\ \A l \in Lanes : WF_vars(DropGone(l))
    /\ \A l \in Lanes : WF_vars(\E idx \in 1..Len(asking[l]) : FinishWork(l, idx))

\* ---- Safety Invariants ----

\* At most one occurrence of any address across queued, asking, and waiting in each lane.
PerLaneMutex ==
    \A l \in Lanes : \A a \in Addrs : CountInLane(l, a) <= 1

\* Exact bijection between held permits and lane occupancy (queued U asking U waiting).
PermitBijection ==
    \A l \in Lanes : permits[l] = OccupiedInLane(l)

\* A stopped lane has an empty queue, no waiting offers, and permits only for in-flight asking work.
CleanStop ==
    \A l \in Lanes : stopped[l] =>
        /\ Len(queued[l]) = 0
        /\ WaitingFor(waiting, l) = {}
        /\ permits[l] \subseteq SeqToSet(asking[l])

\* Queue and worker concurrency bounds hold in every lane.
LimitsHold ==
    \A l \in Lanes : Len(queued[l]) <= Room /\ Len(asking[l]) <= Workers

\* Workers never query a retained node that was dropped or moved.
OnlyPresentAsked ==
    ~askedGone

\* No offer is refused unless a target lane already holds a permit for that address.
ValidRefusal ==
    ~badRefusal

Safety ==
    /\ PerLaneMutex
    /\ PermitBijection
    /\ CleanStop
    /\ LimitsHold
    /\ OnlyPresentAsked
    /\ ValidRefusal

\* ---- Liveness Property ----

\* When lanes stay open and work eventually finishes, every address gets asked.
Progress ==
    \A a \in Addrs : <>(a \in askedEver)

\* ---- Witness Predicate (for reachability checks) ----

AllAsked ==
    askedEver = Addrs
=========================================================================
