------------------------- MODULE DeferredReply -------------------------
\* The queue server holds one due process_torrent row. Two inputs have
\* been classified. At comparison either or both have changed. No write
\* has happened. Unlike the Rust split in ChangedReply, Go must leave the
\* whole request to another run. Only the parent settlement can commit.
\*
\* Time is in seconds from the defer decision. A slow commit may use up
\* the whole delay. The replacement has stable inputs and a live deadline.
\* deferred_jobs.spock also covers expiry and genuine handler failures.
EXTENDS Integers

CONSTANTS Policy

VARIABLES step, seed, changed, held, wrote, child, status, retries, ran,
          problem, after, elapsed, fate, report

job == <<status, retries, ran, problem, child, after>>
batch == <<seed, changed, wrote>>
receipt == <<fate, report>>
vars == <<step, seed, changed, held, wrote, child, status, retries, ran,
          problem, after, elapsed, fate, report>>

Initial == IF seed = "pending" THEN "Pending" ELSE "Retry"
Count == IF seed = "last" THEN 1 ELSE 0
Prior == IF seed = "pending" THEN "Clear" ELSE "Prior"
Charged == IF Initial = "Retry" THEN Count + 1 ELSE Count
Ends == {"Accepted", "RolledBack", "LostAfter", "LostBefore"}
Applied(result) == result \in {"Accepted", "LostAfter"}

Init ==
    /\ step = "claimed" /\ held = TRUE
    /\ seed \in {"pending", "retry", "last"}
    /\ changed = "none" /\ wrote = FALSE /\ child = FALSE
    /\ status = Initial /\ retries = Count /\ problem = Prior
    /\ ran = 0 /\ after = 0 /\ elapsed = 0
    /\ fate = "none" /\ report = "none"

Compare ==
    /\ step = "claimed" /\ step' = "compared"
    /\ changed' \in {"first", "second", "both"}
    /\ UNCHANGED <<seed, held, wrote, job, elapsed, receipt>>

\* A partial writer persists the unchanged neighbour before settling.
Decide ==
    /\ step = "compared" /\ step' = "decided"
    /\ wrote' = (Policy = "partial" /\ changed # "both")
    /\ UNCHANGED <<seed, changed, held, job, elapsed, receipt>>

Settle(result, lag) ==
    LET commit == Applied(result)
        fails == commit /\ Policy = "ordinary"
    IN  /\ step = "decided" /\ step' = "released"
        /\ fate' = result /\ report' = IF result = "Accepted" THEN "ack" ELSE "error"
        /\ held' = FALSE /\ elapsed' = lag
        /\ after' = IF ~commit THEN 0
                    ELSE IF fails THEN (IF Charged = 2 THEN 0 ELSE 16)
                    ELSE IF Policy = "restartTimer" THEN lag + 5 ELSE 5
        /\ status' = IF fails THEN (IF Charged = 2 THEN "Failed" ELSE "Retry") ELSE status
        /\ retries' = IF fails \/ (commit /\ Policy = "charge") THEN Charged ELSE retries
        /\ problem' = IF fails THEN "Ordinary" ELSE problem
        /\ ran' = IF fails THEN 1 ELSE 0
        /\ child' = (commit /\ Policy = "split")
        /\ UNCHANGED batch

\* A missed poll changes no row. The next observation advances to the due
\* instant. No producer makes the request due in between.
Poll ==
    /\ step = "released" /\ status \in {"Pending", "Retry"}
    /\ IF elapsed >= after \/ Policy = "early"
       THEN /\ step' = "reclaimed" /\ held' = TRUE
       ELSE /\ step' = "waiting" /\ held' = FALSE
    /\ UNCHANGED <<job, batch, receipt, elapsed>>

Due ==
    /\ step = "waiting" /\ step' = "released"
    /\ elapsed' = after
    /\ UNCHANGED <<held, job, batch, receipt>>

Finish ==
    /\ step = "reclaimed" /\ Policy # "never"
    /\ step' = "done" /\ held' = FALSE /\ status' = "Processed"
    /\ retries' = IF status = "Retry" THEN retries + 1 ELSE retries
    /\ ran' = ran + 1
    /\ UNCHANGED <<problem, after, child, elapsed, batch, receipt>>

Next ==
    \/ Compare \/ Decide
    \/ \E result \in Ends, lag \in {0, 4, 5, 6} : Settle(result, lag)
    \/ Poll \/ Due \/ Finish

\* Released attempts and time eventually advance. There is one disruption
\* at most and no other claimer. The next attempt succeeds.
Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

HoldsOneParent ==
    /\ held = (step \in {"claimed", "compared", "decided", "reclaimed"})
    /\ ~child

NoPartialWrite == ~wrote
NoRetry == step # "done" => (status = Initial /\ problem = Prior /\ retries = Count /\ ran = 0)
OnlyCommittedWaits == after = (IF Applied(fate) THEN 5 ELSE 0)
NoEarlyRun == step \in {"reclaimed", "done"} => elapsed >= after
ReplyIsSeparate == fate \in Ends => report = (IF fate = "Accepted" THEN "ack" ELSE "error")
StableOnce == step = "done" => (status = "Processed" /\ retries = Charged /\ ran = 1 /\ problem = Prior)
Progress == <> (step = "done")
=========================================================================
