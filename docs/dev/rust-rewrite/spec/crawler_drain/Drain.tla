----------------------------- MODULE Drain -----------------------------
\* Eight hashes in pairs. Two writers have a pair each and a recursive
\* node waits for a slot when a save goes unheard.
EXTENDS Naturals
CONSTANT Fault
VARIABLES offered, routes, forward, nodes, returned, expired, closed, held,
          split, trigger, saved, unheard, sources, cut,
          torrentAsk, sourceAsk, over, timeRuns, exit,
          torrentsLost, torrentsUnsure, scrapesLost, scrapesUnsure
work == <<split, trigger, saved, unheard, sources, cut>>
report == <<torrentsLost, torrentsUnsure, scrapesLost, scrapesUnsure>>
front == <<offered, routes, forward, nodes, returned, expired, closed, held>>
vars == <<front, work, torrentAsk, sourceAsk, over, timeRuns, exit, report>>

Settled == saved + unheard
Complete == Settled = 5 /\ sources = 3
Stopped == trigger # "None"
End == cut \/ Complete

\* After the split only one part is asked about at a time. Both are in
\* doubt until their individual replies. The queued single is separate.
TorrentAsk == IF cut \/ Settled = 5 THEN 0 ELSE IF split THEN 1 ELSE 2
\* A single source waits for the scrape queue to close. That requires
\* the torrent writer as well as triage to have ended.
SourceAsk == IF cut THEN 0 ELSE IF sources = 0 THEN 2
             ELSE IF sources = 2 /\ Settled = 5 THEN 1 ELSE 0

Observe ==
    /\ torrentAsk' = TorrentAsk' /\ sourceAsk' = SourceAsk'
    /\ over' = IF End' THEN 6 ELSE IF Settled' = 5 THEN 5 ELSE IF Stopped' THEN 3 ELSE 0
    /\ timeRuns' = Stopped'
    /\ exit' = IF ~End' THEN "Running"
              ELSE IF ~cut' /\ trigger' = "Signal" THEN "Clean" ELSE "Failed"

Init ==
    /\ split = FALSE /\ trigger = "None" /\ saved = 0 /\ unheard = 0 /\ sources = 0
    /\ cut = FALSE /\ torrentsLost = 0 /\ torrentsUnsure = 0
    /\ scrapesLost = 0 /\ scrapesUnsure = 0
    /\ torrentAsk = 0 /\ sourceAsk = 0 /\ over = 0
    /\ timeRuns = FALSE /\ exit = "Running"
    /\ offered = 0 /\ routes = <<0,0,0,0>> /\ forward = <<0,0,0,0>>
    /\ nodes = 0 /\ returned = 0 /\ expired = 0 /\ closed = 0 /\ held = 0

\* Spock follows the individual steps between checkpoints. Triage sends new
\* hashes to get-peers, sends 5 to scrape and ends 6 (known) and 7 (blocked).
\* Forward counts metadata requests, torrent saves offered, scrape replies
\* and source saves offered. The first pair is saved and scraped. Its two
\* sources and the second torrent pair are at the writers. Torrent 4 queues.
Pair ==
    /\ offered < 8 /\ offered' = offered + 2
    /\ LET fresh == IF offered' <= 4 THEN offered' ELSE 5
           due == IF offered' >= 6 THEN 1 ELSE 0
           known == IF offered' = 8 THEN 1 ELSE 0
       IN /\ routes' = <<fresh,due,known,IF Fault = "Skip" THEN 0 ELSE known>>
          /\ forward' = <<fresh,fresh,2 + due,2>>
          /\ nodes' = 1 + due /\ held' = due
    /\ returned' = 1 /\ saved' = 2 /\ sourceAsk' = 2
    /\ torrentAsk' = IF offered' = 2 THEN 0 ELSE 2
    /\ UNCHANGED <<trigger,split,unheard,sources,cut,report,timeRuns,over,exit,expired,closed>>

\* Get-peers filled the way back. Scrape 5 holds its result until it
\* returns a node, reaches its deadline or sees the receiver close.
Resume(how) ==
    /\ held = 1 /\ (how = "room" \/ Fault # "Stuck")
    /\ held' = 0 /\ forward' = <<5,5,3,3>>
    /\ returned' = IF how = "room" THEN 2 ELSE 1
    /\ expired' = IF how = "expiry" THEN 1 ELSE 0
    /\ closed' = IF how = "close" THEN 1 ELSE 0
    /\ UNCHANGED <<offered,routes,nodes>>

Release(room) ==
    /\ split /\ Resume(IF room THEN "room" ELSE "expiry")
    /\ UNCHANGED <<work,torrentAsk,sourceAsk,over,timeRuns,exit,report>>

LoseReply ==
    /\ offered = 8 /\ ~split /\ split' = TRUE
    /\ UNCHANGED <<trigger, saved, unheard, sources, cut, report>>
    /\ UNCHANGED front /\ Observe

Stop(why) ==
    /\ split /\ ~Stopped /\ trigger' = why
    /\ IF held = 1 THEN Resume("close") ELSE UNCHANGED front
    /\ UNCHANGED <<split, saved, unheard, sources, cut, report>>
    /\ Observe

Torrent(ok) ==
    /\ Stopped /\ torrentAsk = 1 /\ (~ok => Settled < 4)
    /\ saved' = saved + (IF ok THEN 1 ELSE 0)
    /\ unheard' = unheard + (IF ok THEN 0 ELSE 1)
    /\ UNCHANGED <<split, trigger, sources, cut, report>>
    /\ UNCHANGED front /\ Observe

Source ==
    /\ Stopped /\ sourceAsk > 0 /\ sources' = sources + sourceAsk
    /\ UNCHANGED <<split, trigger, saved, unheard, cut, report>>
    /\ UNCHANGED front /\ Observe

Cut ==
    /\ Stopped /\ ~End /\ Fault # "Wait"
    /\ cut' = TRUE /\ UNCHANGED <<split, trigger, saved, unheard, sources>>
    /\ torrentsLost' = IF Settled < 4 THEN 1 ELSE 0
    /\ torrentsUnsure' = IF Settled < 4 /\ Fault # "One" THEN 4 - Settled ELSE torrentAsk
    /\ scrapesUnsure' = sourceAsk
    /\ scrapesLost' = IF Fault = "Forget" THEN 0 ELSE 3 - sources - sourceAsk
    /\ UNCHANGED front /\ Observe

Next ==
    \/ Pair \/ (\E room \in BOOLEAN : Release(room))
    \/ LoseReply
    \/ \E why \in {"Signal", "Network", "Maintenance"} : Stop(why)
    \/ \E ok \in BOOLEAN : Torrent(ok)
    \/ Source \/ Cut

\* Supply the scripted pairs, lost reply and stop. Run both deadlines
\* if needed. No fairness for taking a node or replying after the stop.
Spec ==
    /\ Init /\ [][Next]_vars
    /\ WF_vars(Pair) /\ WF_vars(Release(FALSE))
    /\ WF_vars(LoseReply) /\ WF_vars(\E w \in {"Signal", "Network", "Maintenance"} : Stop(w))
    /\ WF_vars(Cut)
Accounted ==
    /\ offered = routes[1] + routes[2] + routes[3] + routes[4]
    /\ routes[1] = forward[1] /\ forward[1] = forward[2]
    /\ forward[3] = forward[4] + held
    /\ nodes = returned + expired + closed + held
    /\ End => /\ Settled + torrentsLost + torrentsUnsure = forward[2]
              /\ sources + scrapesLost + scrapesUnsure = forward[4]
Progress == <> End
=========================================================================
