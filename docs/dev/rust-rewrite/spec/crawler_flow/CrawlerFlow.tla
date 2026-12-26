---------------------------- MODULE CrawlerFlow ----------------------------
\* The way of the hashes through the crawler, by numbers only: how many wait in each queue, and
\* what the places of each stage do. ../crawler_stages.spock follows each hash by itself, and says
\* what becomes of it.
\*
\* Variable   Written in the code by
\* queue      the route before a stage (bitmagnet-dht-crawler), and discovery (bitmagnet-dht)
\* working    Ledger::start and only_hands_on (bitmagnet-stage-ledger): the gauges `working` and
\*            `held_back` together
\* handing    Ledger::only_hands_on and end: the gauge `handing_on`, here with who has to have room
\* found      DhtSampleInfoHashesWorker: a hash that it has and that triage has no room for
\* left       the world: how many hashes there still are to find
EXTENDS Integers, FiniteSets

CONSTANTS
    Places,             \* of each stage
    Room,               \* in each queue
    Hashes,             \* that there are to find
    \* Each of these breaks the design on purpose.
    WaitsForTheWayBack, \* a stage waits for ever until the maintenance takes its nodes
    FreesItsPlaceEarly  \* a place is free when its work is done, and not when its result has gone on

Stages == {"triage", "get_peers", "meta_info", "torrents", "scrape", "sources"}
\* Where the results go. Get-peers and scrape also give back the nodes that they have heard of.
To == [triage |-> {"get_peers", "scrape"}, get_peers |-> {"meta_info"}, meta_info |-> {"torrents"},
       torrents |-> {"scrape"}, scrape |-> {"sources"}, sources |-> {}]
Back == "discovery"
GiveBack == {"get_peers", "scrape"}
Queues == Stages \cup {Back}

\* All stages that a result of this one can still get to.
After == [triage |-> Stages \ {"triage"}, get_peers |-> Stages \ {"triage", "get_peers"},
          meta_info |-> {"torrents", "scrape", "sources"}, torrents |-> {"scrape", "sources"},
          scrape |-> {"sources"}, sources |-> {}]

VARIABLES queue, working, handing, found, left
vars == <<queue, working, handing, found, left>>

Init ==
    /\ queue = [q \in Queues |-> 0]
    /\ working = [s \in Stages |-> 0]
    /\ handing = [s \in Stages |-> [q \in Queues |-> 0]]
    /\ found = 0 /\ left = Hashes

HandingOn(s) ==
    handing[s]["get_peers"] + handing[s]["meta_info"] + handing[s]["torrents"]
        + handing[s]["scrape"] + handing[s]["sources"] + handing[s][Back]
Free(s) ==
    Places - working[s] - IF FreesItsPlaceEarly THEN 0 ELSE HandingOn(s)

---------------------------------------------------------------------------
\* The maintenance. It takes the next node only when it is rid of the hash from the last one.

Find ==
    /\ left > 0 /\ found = 0
    /\ found' = 1 /\ left' = left - 1
    /\ \/ UNCHANGED queue
       \/ queue[Back] > 0 /\ queue' = [queue EXCEPT ![Back] = @ - 1]
    /\ UNCHANGED <<working, handing>>

FindNothing ==
    /\ queue[Back] > 0 /\ found = 0
    /\ queue' = [queue EXCEPT ![Back] = @ - 1]
    /\ UNCHANGED <<working, handing, found, left>>

Offer ==
    /\ found = 1 /\ queue["triage"] < Room
    /\ found' = 0 /\ queue' = [queue EXCEPT !["triage"] = @ + 1]
    /\ UNCHANGED <<working, handing, left>>

---------------------------------------------------------------------------
\* A stage. Its batches are single hashes here.

Take(s) ==
    /\ queue[s] > 0 /\ Free(s) > 0
    /\ queue' = [queue EXCEPT ![s] = @ - 1]
    /\ working' = [working EXCEPT ![s] = @ + 1]
    /\ UNCHANGED <<handing, found, left>>

\* An answer, a timeout or an error: with a result for this queue, or with none.
WorkEnds(s) ==
    /\ working[s] > 0
    /\ working' = [working EXCEPT ![s] = @ - 1]
    /\ \/ UNCHANGED handing
       \/ \E q \in To[s] \cup (IF s \in GiveBack THEN {Back} ELSE {}) :
              handing' = [handing EXCEPT ![s][q] = @ + 1]
    /\ UNCHANGED <<queue, found, left>>

HandOn(s, q) ==
    /\ handing[s][q] > 0 /\ queue[q] < Room
    /\ queue' = [queue EXCEPT ![q] = @ + 1]
    /\ UNCHANGED <<working, found, left>>
    \* After the nodes comes the result, or there is none.
    /\ \/ handing' = [handing EXCEPT ![s][q] = @ - 1]
       \/ /\ q = Back
          /\ \E next \in To[s] :
                 handing' = [handing EXCEPT ![s] = [@ EXCEPT ![q] = @ - 1, ![next] = @ + 1]]

\* A second is all that a stage waits for the maintenance.
GiveUpTheWayBack(s) ==
    /\ ~WaitsForTheWayBack /\ handing[s][Back] > 0 /\ queue[Back] = Room
    /\ \/ handing' = [handing EXCEPT ![s][Back] = @ - 1]
       \/ \E next \in To[s] :
              handing' = [handing EXCEPT ![s] = [@ EXCEPT ![Back] = @ - 1, ![next] = @ + 1]]
    /\ UNCHANGED <<queue, working, found, left>>

Moves(s) == Take(s) \/ \E q \in Queues : HandOn(s, q)
Next ==
    \/ Find \/ FindNothing \/ Offer
    \/ \E s \in Stages : Moves(s) \/ WorkEnds(s) \/ GiveUpTheWayBack(s)

\* Nodes, peers and the database answer, or their time is up.
Spec ==
    /\ Init /\ [][Next]_vars
    /\ WF_vars(Find) /\ WF_vars(FindNothing) /\ WF_vars(Offer)
    /\ \A s \in Stages :
           WF_vars(Take(s)) /\ WF_vars(WorkEnds(s)) /\ WF_vars(GiveUpTheWayBack(s))
    /\ \A s \in Stages, q \in Queues : WF_vars(HandOn(s, q))

---------------------------------------------------------------------------
\* What holds

TypeOK ==
    /\ queue \in [Queues -> 0..Room]
    /\ working \in [Stages -> 0..Places]
    /\ handing \in [Stages -> [Queues -> 0..(Places + Hashes)]]
    /\ found \in 0..1 /\ left \in 0..Hashes

\* A result that waits has a place. So no more of them can pile up than a stage has places.
EachPlaceIsOneOfThree == \A s \in Stages : working[s] + HandingOn(s) <= Places

\* Nobody can move without an answer or a timeout.
Settled ==
    /\ ~(found = 1 /\ queue["triage"] < Room)
    /\ \A s \in Stages :
           /\ ~(queue[s] > 0 /\ Free(s) > 0)
           /\ \A q \in Queues : ~(handing[s][q] > 0 /\ queue[q] < Room)

\* How to read the two gauges: if a stage only hands on, some stage after it is the brake. There
\* all places work. More places for the first one would not help. While a stage waits for the
\* maintenance, for a second at most, the brake can be there.
NobodyWaitsForTheWayBack == \A s \in Stages : handing[s][Back] = 0
ABrakeWorks ==
    Settled /\ NobodyWaitsForTheWayBack =>
        \A s \in Stages : HandingOn(s) = Places => \E t \in After[s] : working[t] = Places

\* Also around the circle: hashes make nodes, and nodes make hashes.
EachHashGetsThrough ==
    <>[](left = 0 /\ found = 0 /\ \A s \in Stages : queue[s] + working[s] + HandingOn(s) = 0)
=============================================================================
