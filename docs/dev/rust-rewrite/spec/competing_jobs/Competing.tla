----------------------------- MODULE Competing -----------------------------
\* From the first observation with two due jobs to the two empty polls.
\* The low job ranks below the cap. The high job ranks at it or above it.
EXTENDS Integers

CONSTANTS Guarded, BoundWhenSole
VARIABLES low, high, rank, mode, admission, moves, go, rust, written, parity
vars == <<low, high, rank, mode, admission, moves, go, rust, written, parity>>
rows == <<low, high, rank, written>>
settings == <<mode, admission, moves>>
Quiet == go = 0 /\ rust = 0
\* An empty poll is observable too.
Observe == parity' = 1 - parity
Safe ==
    /\ (mode = "Off" => admission = "Sole")
    /\ (go = 0 \/ rust = 0)
    /\ (go # 0 => mode = "Active")
    /\ (rust = 2 /\ rank = 2 => admission = "Sole")
    /\ written = (IF low = "Processed" THEN 1 ELSE 0) + (IF high = "Processed" THEN 1 ELSE 0)

Init ==
    /\ low \in {"Pending", "Retry"} /\ high = "Pending" /\ rank \in {1, 2}
    /\ mode = "Active" /\ admission = "BesideGo" /\ moves = 0
    /\ Quiet /\ written = 0 /\ parity = 0

ChangeGo(to) ==
    /\ Observe /\ Quiet /\ moves < 4 /\ to \in {"Active", "Off"} /\ to # mode
    /\ (Guarded /\ to = "Off" => admission = "Sole")
    /\ mode' = to /\ moves' = moves + 1
    /\ UNCHANGED <<admission, rows, rust, go>>

ChangeRust(to) ==
    /\ Observe /\ Quiet /\ moves < 4 /\ to \in {"BesideGo", "Sole"} /\ to # admission
    /\ (Guarded /\ to # "Sole" => mode # "Off")
    /\ admission' = to /\ moves' = moves + 1
    /\ UNCHANGED <<mode, rows, rust, go>>

\* First enumerate pending jobs in priority order, then the possible retry.
First(allowHigh) ==
    IF low = "Pending" THEN 1
    ELSE IF high = "Pending" /\ allowHigh THEN 2
    ELSE IF low = "Retry" THEN 1 ELSE 0

RustPoll ==
    /\ Observe /\ Quiet /\ rust' = First((admission = "Sole" /\ ~BoundWhenSole) \/ rank = 1)
    /\ UNCHANGED <<settings, rows, go>>
GoPoll ==
    /\ Observe /\ Quiet /\ go' = IF mode = "Active" THEN First(TRUE) ELSE 0
    /\ UNCHANGED <<settings, rows, rust>>

Finish(job) ==
    /\ job # 0 /\ rust' = 0 /\ go' = 0
    /\ low' = IF job = 1 THEN "Processed" ELSE low
    /\ high' = IF job = 2 THEN "Processed" ELSE high
    /\ written' = written + 1 /\ UNCHANGED <<settings, rank>>
RustFinish == Observe /\ Finish(rust)
GoFinish == Observe /\ Finish(go)

Next ==
    \/ RustPoll \/ GoPoll \/ RustFinish \/ GoFinish
    \/ \E to \in {"Active", "Off"} : ChangeGo(to)
    \/ \E to \in {"BesideGo", "Sole"} : ChangeRust(to)

\* Only four switches. Whenever a poll or finish stays enabled it eventually
\* runs. No new arrivals, outages, abandoned claims or ties in this model.
Spec ==
    /\ Init /\ [][Next]_vars
    /\ WF_vars(RustPoll) /\ WF_vars(GoPoll)
    /\ WF_vars(RustFinish) /\ WF_vars(GoFinish)
BothFinish == <> (written = 2)
============================================================================
