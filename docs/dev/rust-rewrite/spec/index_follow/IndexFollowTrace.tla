--------------------------- MODULE IndexFollowTrace ---------------------------
\* IndexFollow as a recorder around the real follower sees it
\* (bitmagnet-search tests/follow_pg/loop_model.rs). A step that the recorder reports
\* counts one more in `seen`, so a run in which the model needs a page or a save that
\* was not recorded does not match.
EXTENDS IndexFollow

VARIABLE seen

Report == seen' = seen + 1

TraceInit == Init /\ seen = 0

SawPage(w, p) == Commit /\ window = w /\ page' = p /\ Report
SawPageFail == CommitFails /\ Report
SawPageUnanswered(w, p) == CommitUnanswered /\ window = w /\ page + 1 = p /\ Report
SawSave(w) == Save /\ window = w /\ Report
SawSaveFail == SaveFails /\ Report
SawKill == Kill /\ Report
SawStart(w) == Start /\ known' = w /\ Report
SawRewind(w) == Rewind(w) /\ Report

Unseen == (Open \/ ReadPage \/ ReadNoMore \/ ReadFails \/ Break \/ Repair) /\ UNCHANGED seen

TraceNext ==
    \/ Unseen
    \/ \E w \in Windows, p \in 1..MostPages : SawPage(w, p) \/ SawPageUnanswered(w, p)
    \/ \E w \in 0..Len(Pages) : SawSave(w) \/ SawStart(w) \/ SawRewind(w)
    \/ SawPageFail \/ SawSaveFail \/ SawKill
=============================================================================
