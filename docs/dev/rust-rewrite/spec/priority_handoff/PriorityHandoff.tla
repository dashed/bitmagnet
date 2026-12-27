------------------------- MODULE PriorityHandoff -------------------------
\* A trace-only observer for two serial, distinct, one-torrent jobs.
\* Starts, retries, claims, finishes, clock moves and switches are all visible.
EXTENDS Integers

VARIABLES seen, mode, admission, moves, job, rank, phase, age, holder,
          retries, by, finishes, files

settings == <<mode, admission, moves>>
row == <<job, rank, phase, age, holder, retries, by>>
totals == <<finishes, files>>
Quiet == holder = "None"
Waiting == phase \in {"Pending", "Retry"}
Due == Waiting /\ age >= 0
Observed == seen < 40 /\ seen' = seen + 1

Init ==
    /\ seen = 0 /\ mode = "Active" /\ admission = "BesideGo" /\ moves = 0
    /\ job = 0 /\ rank = 0 /\ phase = "Absent" /\ age = 0 /\ Quiet
    /\ retries = 0 /\ by = "None" /\ finishes = 0 /\ files = 0

Submit(n, p, ready) ==
    /\ Observed /\ Quiet /\ phase \in {"Absent", "Processed"}
    /\ n = job + 1 /\ n \in {1, 2} /\ p \in {0, 1, 2}
    /\ job' = n /\ rank' = p /\ phase' = "Pending"
    /\ age' = IF ready THEN 0 ELSE -1
    /\ retries' = 0 /\ by' = "None"
    /\ UNCHANGED <<settings, holder, totals>>

Tick ==
    /\ Observed /\ Quiet
    /\ age' = IF Waiting /\ age < 3 THEN age + 1 ELSE age
    /\ UNCHANGED <<settings, job, rank, phase, holder, retries, by, totals>>

ChangeGo(to) ==
    /\ Observed /\ Quiet /\ moves < 6
    /\ to \in {"Active", "Standby", "Off"} /\ to # mode
    /\ (to = "Off" => admission = "Sole")
    /\ moves' = moves + 1 /\ mode' = to
    /\ UNCHANGED <<admission, row, totals>>

ChangeRust(to) ==
    /\ Observed /\ Quiet /\ moves < 6
    /\ to \in {"BesideGo", "Sole"} /\ to # admission
    /\ (to # "Sole" => mode # "Off")
    /\ moves' = moves + 1 /\ admission' = to
    /\ UNCHANGED <<mode, row, totals>>

Poll(who, takes) ==
    /\ Quiet
    /\ holder' = IF takes THEN who ELSE "None"
    /\ UNCHANGED <<settings, job, rank, phase, age, retries, by, totals>>
GoPoll == Observed /\ Poll("Go", Due /\ (mode = "Active" \/ (mode = "Standby" /\ age = 3)))
RustPoll == Observed /\ Poll("Rust", Due /\ (admission = "Sole" \/ rank <= 1))

\* Both failures in these histories are the first failure of a job.
Finish(who, ok) ==
    /\ holder = who /\ Due
    /\ (ok \/ (phase = "Pending" /\ (who = "Go" \/ admission = "Sole")))
    /\ holder' = "None"
    /\ phase' = IF ok THEN "Processed" ELSE "Retry"
    /\ age' = IF ok THEN 0 ELSE -1
    /\ retries' = IF phase = "Retry" THEN 1 ELSE 0
    /\ by' = IF ok THEN who ELSE "None"
    /\ finishes' = IF ok THEN finishes + 1 ELSE finishes
    /\ files' = IF ok THEN files + 1 ELSE files
    /\ UNCHANGED <<settings, job, rank>>
GoFinish(ok) == Observed /\ Finish("Go", ok)
RustFinish(ok) == Observed /\ Finish("Rust", ok)

Next ==
    \/ \E n \in {1, 2}, p \in {0, 1, 2}, ready \in BOOLEAN : Submit(n, p, ready)
    \/ Tick \/ GoPoll \/ RustPoll
    \/ \E to \in {"Active", "Standby", "Off"} : ChangeGo(to)
    \/ \E to \in {"BesideGo", "Sole"} : ChangeRust(to)
    \/ \E ok \in BOOLEAN : GoFinish(ok) \/ RustFinish(ok)
=========================================================================
