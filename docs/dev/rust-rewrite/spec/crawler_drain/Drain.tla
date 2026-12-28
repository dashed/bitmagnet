----------------------------- MODULE Drain -----------------------------
\* The first pair was saved. Both sources are at their writer. A second
\* torrent pair is at its writer. Both queues hold one more result each.
EXTENDS Naturals
CONSTANT Fault
VARIABLES split, trigger, saved, unheard, sources, cut,
          torrentAsk, sourceAsk, over, timeRuns, exit,
          torrentsLost, torrentsUnsure, scrapesLost, scrapesUnsure
work == <<split, trigger, saved, unheard, sources, cut>>
report == <<torrentsLost, torrentsUnsure, scrapesLost, scrapesUnsure>>
vars == <<work, torrentAsk, sourceAsk, over, timeRuns, exit, report>>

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
    /\ split = FALSE /\ trigger = "None" /\ saved = 2 /\ unheard = 0 /\ sources = 0
    /\ cut = FALSE /\ torrentsLost = 0 /\ torrentsUnsure = 0
    /\ scrapesLost = 0 /\ scrapesUnsure = 0
    /\ torrentAsk = 2 /\ sourceAsk = 2 /\ over = 0
    /\ timeRuns = FALSE /\ exit = "Running"

LoseReply ==
    /\ ~split /\ split' = TRUE
    /\ UNCHANGED <<trigger, saved, unheard, sources, cut, report>>
    /\ Observe

Stop(why) ==
    /\ split /\ ~Stopped /\ trigger' = why
    /\ UNCHANGED <<split, saved, unheard, sources, cut, report>>
    /\ Observe

Torrent(ok) ==
    /\ Stopped /\ torrentAsk = 1 /\ (~ok => Settled < 4)
    /\ saved' = saved + (IF ok THEN 1 ELSE 0)
    /\ unheard' = unheard + (IF ok THEN 0 ELSE 1)
    /\ UNCHANGED <<split, trigger, sources, cut, report>>
    /\ Observe

Source ==
    /\ Stopped /\ sourceAsk > 0 /\ sources' = sources + sourceAsk
    /\ UNCHANGED <<split, trigger, saved, unheard, cut, report>>
    /\ Observe

Cut ==
    /\ Stopped /\ ~End /\ Fault # "Wait"
    /\ cut' = TRUE /\ UNCHANGED <<split, trigger, saved, unheard, sources>>
    /\ torrentsLost' = IF Settled < 4 THEN 1 ELSE 0
    /\ torrentsUnsure' = IF Settled < 4 /\ Fault # "One" THEN 4 - Settled ELSE torrentAsk
    /\ scrapesUnsure' = sourceAsk
    /\ scrapesLost' = IF Fault = "Forget" THEN 0 ELSE 3 - sources - sourceAsk
    /\ Observe

Next ==
    \/ LoseReply
    \/ \E why \in {"Signal", "Network", "Maintenance"} : Stop(why)
    \/ \E ok \in BOOLEAN : Torrent(ok)
    \/ Source \/ Cut

\* This history supplies a lost reply and then a stop. A deadline must
\* eventually run if the writers remain silent. No fairness for replies.
Spec ==
    /\ Init /\ [][Next]_vars
    /\ WF_vars(LoseReply) /\ WF_vars(\E w \in {"Signal", "Network", "Maintenance"} : Stop(w))
    /\ WF_vars(Cut)
Accounted ==
    End => /\ Settled + torrentsLost + torrentsUnsure = 5
           /\ sources + scrapesLost + scrapesUnsure = 3
Progress == <> End
=========================================================================
