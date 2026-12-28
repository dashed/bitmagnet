----------------------------- MODULE Lifecycle -----------------------------
\* Serial offers at capacity one. The maintenance notification is held at
\* first. 7 is blocked, 6 known, 5 due for a scrape, 0 new. Desk numbers
\* follow the six stages, 1 triage through 6 source. 0 means no such desk.
EXTENDS Naturals
CONSTANT Fault
VARIABLES phase, cause, later, clock, budget, producer, closed, result, report,
          offered, desk, item, visits, finished, lost, unsure, saved, sources
work == <<offered, desk, item, visits, finished, lost, unsure, saved, sources>>
control == <<phase, cause, later, clock, budget, producer, closed, result, report>>
vars == <<control, work>>
Order == <<7,6,5,0>>
NoItem == 8
NoLoss == <<0,0,0,0>>
Search == {2,3,5}
Database == {1,4,6}
Triggers == {"Signal","Network","Maintenance"}
Bit(b) == IF b THEN 1 ELSE 0

Init ==
    /\ phase = "Starting" /\ cause = "None" /\ later = FALSE
    /\ clock = FALSE /\ budget = TRUE /\ producer = TRUE
    /\ closed = 0 /\ result = "Running" /\ report = NoLoss
    /\ offered = 0 /\ desk = 0 /\ item = NoItem /\ visits = <<0,0,0,0,0,0>>
    /\ finished = 0 /\ lost = 0 /\ unsure = 0 /\ saved = 0 /\ sources = 0

Ready ==
    /\ phase = "Starting" /\ phase' = "Ready"
    /\ UNCHANGED <<cause,later,clock,budget,producer,closed,result,report,work>>

Visit(n) == IF n = 0 THEN visits ELSE [visits EXCEPT ![n] = @ + 1]
Offer(i) ==
    /\ phase = "Ready" /\ desk = 0 /\ offered < 4 /\ i = Order[offered + 1]
    /\ offered' = offered + 1 /\ visits' = Visit(1)
    /\ desk' = IF i = 7 THEN 0 ELSE 1
    /\ item' = IF i = 7 THEN NoItem ELSE i
    /\ finished' = finished + Bit(i = 7)
    /\ UNCHANGED <<lost,unsure,saved,sources,control>>

\* Successful answers. A late database reply may still save a result.
\* If it produces a new search request, that request is dropped at its stage.
Destination ==
    IF desk = 1 THEN IF item = 6 THEN 0 ELSE IF item = 5 THEN 5 ELSE 2
    ELSE IF desk = 6 THEN 0 ELSE desk + 1
Done(why, cut) ==
    /\ phase' = "Stopped" /\ closed' = 6 /\ budget' = FALSE
    /\ result' = IF why = "Signal" /\ ~cut THEN "Clean" ELSE "Failed"
    /\ report' = <<0,Bit(unsure' = 4),0,Bit(unsure' = 6)>>

Reply ==
    /\ desk # 0 /\ (phase = "Ready" \/ (phase = "Stopping" /\ later))
    /\ visits' = Visit(Destination)
    /\ desk' = IF phase = "Ready" THEN Destination ELSE 0
    /\ item' = IF desk' = 0 THEN NoItem ELSE item
    /\ saved' = saved + Bit(desk = 4) /\ sources' = sources + Bit(desk = 6)
    /\ finished' = finished + Bit(Destination = 0)
    /\ lost' = IF phase = "Stopping" THEN Destination ELSE 0
    /\ UNCHANGED <<offered,unsure>>
    /\ IF phase = "Ready" THEN UNCHANGED control
       ELSE Done(cause,FALSE) /\ UNCHANGED <<cause,later,clock,producer>>

Stop(why) ==
    /\ phase \in {"Starting","Ready"} /\ cause' = why
    /\ clock' = TRUE /\ producer' = FALSE
    /\ desk' = IF desk \in Database THEN desk ELSE 0
    /\ item' = IF desk' = 0 THEN NoItem ELSE item
    /\ lost' = IF desk \in Search THEN desk ELSE 0
    /\ UNCHANGED <<offered,visits,finished,unsure,saved,sources,later>>
    /\ IF desk' = 0 THEN Done(why,FALSE) ELSE
          /\ phase' = "Stopping"
          /\ closed' = IF Fault = "Early" THEN desk ELSE desk - 1
          /\ UNCHANGED <<budget,result,report>>

\* A second input arrives while the database is silent. The *original*
\* deadline must still work. No assumption that the database replies.
Again ==
    /\ phase = "Stopping" /\ ~later /\ later' = TRUE
    /\ budget' = (Fault # "Reset")
    /\ UNCHANGED <<phase,cause,clock,producer,closed,result,report,work>>
Cut ==
    /\ phase = "Stopping" /\ later /\ budget /\ Fault # "Wait"
    /\ lost' = IF desk = 1 THEN 1 ELSE 0
    /\ unsure' = IF desk = 1 \/ Fault = "Lost" THEN 0 ELSE desk
    /\ desk' = 0 /\ item' = NoItem /\ Done(cause,TRUE)
    /\ UNCHANGED <<offered,visits,finished,saved,sources,cause,later,clock,producer>>

Halt == \E why \in Triggers : Stop(why)
Next == Ready \/ (\E i \in {0,5,6,7} : Offer(i)) \/ Reply \/ Halt \/ Again \/ Cut
Spec == Init /\ [][Next]_vars /\ WF_vars(Halt) /\ WF_vars(Again) /\ WF_vars(Cut)
Accounted == offered = finished + Bit(desk # 0) + Bit(lost # 0) + Bit(unsure # 0)
Ordered ==
    /\ (phase = "Stopping" => budget /\ desk \in Database /\ closed < desk)
    /\ (phase = "Stopped" => desk = 0 /\ closed = 6 /\ ~budget)
    /\ (clock = ~producer)
    /\ (result = "Clean" => cause = "Signal" /\ report = NoLoss)
Progress == <> (phase = "Stopped")
==============================================================================
