--------------------------- MODULE ChangedReply ---------------------------
\* One mixed job. A rename invalidates its delete while a movie stays current.
\* The first worker's two commits can lose one reply. The replacement gets
\* stable inputs, the test makes the remaining job due and both commits work.
EXTENDS Integers

VARIABLES seen, parent, retries, child, shape, version, kind, other, blocked,
          audited, notes, persist, report

jobs == <<parent, retries, child, shape>>
domain == <<version, kind, other, blocked, audited>>
ends == {"Acknowledged", "RolledBack", "ReplyLost"}
Step(n) == seen = n /\ seen' = n + 1

Init ==
    /\ seen = 0 /\ parent = "pending" /\ retries = 0
    /\ child = "absent" /\ shape = "absent"
    /\ version = 0 /\ kind = "ebook" /\ other = "absent"
    /\ blocked = FALSE /\ audited = FALSE /\ notes = 0
    /\ persist = "None" /\ report = "None"

\* The rename has committed. The worker's persist is still held by the proxy.
Compared ==
    /\ Step(0)
    /\ version' = 1 /\ notes' = 1
    /\ UNCHANGED <<jobs, kind, other, blocked, audited, persist, report>>

\* Only the movie may be written. The settlement is now held. The proxy
\* records the chosen fate, independent of both the rows and the poll result.
Persist(fate) ==
    /\ Step(1) /\ fate \in ends
    /\ persist' = fate
    /\ other' = IF fate = "RolledBack" THEN "absent" ELSE "movie"
    /\ UNCHANGED <<jobs, version, kind, blocked, audited, notes, report>>

\* A failed or unheard persist makes the whole job retry. Only a committed split
\* creates a child. Losing the settlement reply still gives the caller an error.
Settle(fate) ==
    LET split == persist = "Acknowledged" /\ fate # "RolledBack"
    IN  /\ Step(2) /\ fate \in ends
        /\ (persist = "Acknowledged" \/ fate = "Acknowledged")
        /\ parent' = IF fate = "RolledBack" THEN "pending"
                     ELSE IF split THEN "processed" ELSE "retry"
        /\ child' = IF split THEN "pending" ELSE "absent"
        /\ shape' = IF split THEN "changed" ELSE "absent"
        /\ report' = IF fate # "Acknowledged" THEN "Error"
                     ELSE IF split THEN "Split" ELSE "Retry"
        /\ notes' = 0
        /\ UNCHANGED <<retries, domain, persist>>

Restart ==
    /\ Step(3) /\ report' = "None"
    /\ UNCHANGED <<jobs, domain, notes, persist>>

Ready ==
    /\ Step(4)
    /\ UNCHANGED <<jobs, domain, notes, persist, report>>

Reclaim ==
    /\ Step(5)
    /\ IF parent = "processed" THEN child = "pending"
       ELSE parent \in {"pending", "retry"} /\ child = "absent"
    /\ notes' = 1
    /\ UNCHANGED <<jobs, domain, persist, report>>

\* After the replacement persists, both associations must be current.
Rewrite ==
    /\ Step(6)
    /\ kind' = "audiobook" /\ other' = "movie"
    /\ UNCHANGED <<jobs, version, blocked, audited, notes, persist, report>>

\* Only a retry of the parent costs one try. PostgreSQL first shows it here.
Finish ==
    /\ Step(7) /\ parent' = "processed"
    /\ retries' = IF parent = "retry" THEN 1 ELSE 0
    /\ child' = IF child = "pending" THEN "processed" ELSE "absent"
    /\ notes' = 0 /\ report' = "Processed"
    /\ UNCHANGED <<shape, domain, persist>>

Empty ==
    /\ Step(8) /\ report' = "Empty"
    /\ UNCHANGED <<jobs, domain, notes, persist>>

Next ==
    \/ Compared
    \/ \E fate \in ends : Persist(fate) \/ Settle(fate)
    \/ Restart \/ Ready \/ Reclaim \/ Rewrite \/ Finish \/ Empty

\* A different replacement. Go starts after a committed split and has no
\* start note. Its handler and settlement are observed after the poll returns.
Future ==
    /\ Step(3) /\ parent = "processed" /\ child = "pending"
    /\ report' = "Empty"
    /\ UNCHANGED <<jobs, domain, notes, persist>>

StandbyWait ==
    /\ Step(4)
    /\ UNCHANGED <<jobs, domain, notes, persist, report>>

GoTakes ==
    /\ Step(5) /\ child' = "processed"
    /\ kind' = "audiobook" /\ report' = "Claimed"
    /\ UNCHANGED <<parent, retries, shape, version, other, blocked, audited, notes, persist>>

Drained ==
    /\ Step(6) /\ report' = "Empty"
    /\ UNCHANGED <<jobs, domain, notes, persist>>

GoNext ==
    \/ Compared
    \/ \E fate \in ends : Persist(fate) \/ Settle(fate)
    \/ Future \/ StandbyWait \/ GoTakes \/ Drained
=========================================================================
