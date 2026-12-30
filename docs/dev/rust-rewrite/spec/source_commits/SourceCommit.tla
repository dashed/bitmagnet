----------------------------- MODULE SourceCommit -----------------------------
\* One batch per round, two known sources and one missing torrent.
\* Read each batch when the proxy holds COMMIT,
\* when it knows the fate of the connection, and when it reads the result.
\* It does not impose an order on the server and worker between those cuts.
EXTENDS Naturals
CONSTANT Fault
VARIABLES phase, rounds, previous, committed, outcome, sightings, peers, held,
          saved, missing, unknown, rejected, slow, written, uncertain, sameJobs
vars == <<phase, rounds, previous, committed, outcome, sightings, peers, held,
          saved, missing, unknown, rejected, slow, written, uncertain, sameJobs>>
reply == <<saved, missing, unknown, rejected, slow, written, uncertain>>
Init ==
    /\ phase = 0 /\ rounds = 0 /\ previous = 1 /\ committed = 0 /\ outcome = ""
    /\ sightings = 1 /\ peers = FALSE /\ held = FALSE /\ sameJobs = TRUE
    /\ saved = 0 /\ missing = 0 /\ unknown = 0
    /\ rejected = 0 /\ slow = 0 /\ written = 0 /\ uncertain = 0

Hold ==
    /\ phase = 0 /\ rounds < 4 /\ phase' = 1 /\ previous' = sightings
    /\ held' = TRUE /\ outcome' = "" /\ saved' = 0 /\ missing' = 0 /\ unknown' = 0
    /\ rejected' = 0 /\ slow' = 0 /\ written' = 0 /\ uncertain' = 0
    /\ UNCHANGED <<rounds, committed, sightings, peers, sameJobs>>

\* An independent read after releasing the proxy. At timeout the caller has
\* stopped but its unanswered COMMIT is still in the proxy, not at PostgreSQL.
Release(kind) ==
    LET wrote == kind \in {"acknowledged", "lost"}
    IN /\ phase = 1 /\ phase' = 2 /\ outcome' = kind /\ held' = (kind = "expired")
       /\ committed' = IF wrote THEN committed + 1 ELSE committed
       /\ sightings' = IF wrote THEN sightings + 1 ELSE sightings
       /\ peers' = (peers \/ wrote)
       /\ UNCHANGED <<rounds, previous, sameJobs, saved, missing, unknown, rejected, slow, written, uncertain>>
Acknowledged == Release("acknowledged")
Lost == Release("lost")
Disconnected == Release("disconnected")
Expired == Release("expired")

Report ==
    LET heard == (outcome = "acknowledged" /\ Fault # "refuseAll") \/ (outcome = "lost" /\ Fault = "guess")
        denied == outcome = "expired" /\ Fault = "deny"
    IN /\ phase = 2 /\ Fault # "spin" /\ phase' = 0 /\ rounds' = rounds + 1
       /\ held' = FALSE
       /\ saved' = IF heard THEN 2 ELSE 0
       /\ missing' = IF heard THEN 1 ELSE 0
       /\ unknown' = IF heard \/ denied THEN 0 ELSE 3
       /\ rejected' = IF denied THEN 3 ELSE 0
       /\ slow' = 0
       /\ written' = IF heard THEN 1 ELSE 0
       /\ uncertain' = IF heard \/ denied THEN 0 ELSE 1
       /\ sightings' = IF Fault = "repeat" /\ outcome = "lost" THEN sightings + 1 ELSE sightings
       /\ sameJobs' = ~(Fault = "job" /\ outcome = "acknowledged")
       /\ UNCHANGED <<previous, outcome, committed, peers>>

Done == phase = 0 /\ rounds = 4
Advance == Hold \/ Acknowledged \/ Lost \/ Disconnected \/ Expired \/ Report
Next == Advance \/ ((Done \/ (phase = 2 /\ Fault = "spin")) /\ UNCHANGED vars)
Spec == Init /\ [][Next]_vars /\ WF_vars(Advance)
Effects ==
    /\ sameJobs /\ sightings = committed + 1 /\ peers = (committed > 0)
    /\ held = (phase = 1 \/ (phase = 2 /\ outcome = "expired"))
    /\ sightings = IF outcome \in {"acknowledged", "lost"} THEN previous + 1 ELSE previous
Reports ==
    IF phase # 0 \/ rounds = 0 THEN reply = <<0,0,0,0,0,0,0>>
    ELSE IF outcome = "acknowledged" THEN reply = <<2,1,0,0,0,1,0>> ELSE reply = <<0,0,3,0,0,0,1>>
Finishes == TRUE ~> Done
=============================================================================
