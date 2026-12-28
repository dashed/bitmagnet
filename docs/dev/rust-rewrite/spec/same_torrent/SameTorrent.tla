--------------------------- MODULE SameTorrent ---------------------------
\* One held job, its old Movie answer and no rows. The hint is rewritten
\* after that read. As in same_torrent.spock the new job has its own
\* fingerprint. The other worker publishes before the stable revisit.
\* DeferredReply and ChangedReply cover interrupted settlements separately.
EXTENDS Integers

CONSTANTS Policy
VARIABLES first, hint, phase, published, rows, parent, child, next, answer

workers == {"Go", "Rust"}
job == <<parent, child>>
vars == <<first, hint, phase, published, rows, parent, child, next, answer>>

Init ==
    /\ first \in workers /\ hint = "Movie" /\ phase = "held"
    /\ published = FALSE /\ rows = {}
    /\ parent = "held" /\ child = "none"
    /\ next = "none" /\ answer = "Movie"

Import ==
    /\ phase = "held" /\ phase' = "changed"
    /\ hint' \in {"Movie", "Show"}
    /\ UNCHANGED <<first, published, rows, job, next, answer>>

\* The second worker reads and saves in one step. A stale writer can
\* append its old answer only if it never compared the versions.
Publish ==
    /\ phase # "held" /\ ~published /\ published' = TRUE
    /\ rows' = {hint}
    /\ UNCHANGED <<first, hint, phase, job, next, answer>>

Compare ==
    LET staleSave == (Policy = "oldGo" /\ first = "Go") \/
                     (Policy = "valueOnly" /\ hint = "Movie")
    IN  /\ phase = "changed"
        /\ phase' = IF staleSave THEN "saved" ELSE "refused"
        /\ rows' = IF staleSave THEN rows \cup {answer} ELSE rows
        /\ UNCHANGED <<first, hint, published, job, next, answer>>

Settle ==
    LET split == first = "Rust" \/ Policy = "splitBoth"
    IN  /\ phase = "refused" /\ phase' = "waiting"
        /\ parent' = IF split THEN "done" ELSE "delayed"
        /\ child' = IF split THEN "pending" ELSE "none"
        /\ UNCHANGED <<first, hint, published, rows, next, answer>>

\* The driver makes the waiting job due, retaining its logical name.
Due ==
    /\ phase = "waiting" /\ phase' = "due"
    /\ parent' = IF parent = "delayed" THEN "pending" ELSE parent
    /\ UNCHANGED <<first, hint, published, rows, child, next, answer>>

Reread(worker) ==
    /\ phase = "due" /\ published /\ phase' = "heldAgain"
    /\ next' = worker
    /\ answer' = IF Policy = "reuse" THEN answer ELSE hint
    /\ parent' = IF child = "none" THEN "held" ELSE parent
    /\ child' = IF child = "pending" THEN "held" ELSE child
    /\ UNCHANGED <<first, hint, published, rows>>

Finish ==
    /\ phase = "heldAgain" /\ Policy # "never" /\ phase' = "done"
    /\ rows' = {answer} /\ parent' = "done"
    /\ child' = IF child = "held" THEN "done" ELSE child
    /\ UNCHANGED <<first, hint, published, next, answer>>

Next ==
    \/ Import \/ Publish \/ Compare \/ Settle \/ Due \/ Finish
    \/ \E worker \in workers : Reread(worker)

Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

OneRow == rows # {"Movie", "Show"}
NoStaleSave == phase # "saved"
Settlement == phase = "waiting" =>
    IF first = "Go" THEN parent = "delayed" /\ child = "none"
    ELSE parent = "done" /\ child = "pending"
Current == phase = "done" => rows = {hint}
BothFinish == <> (published /\ phase = "done" /\ parent = "done" /\ child # "held")
==========================================================================
