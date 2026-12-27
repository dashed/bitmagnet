/-!
# A pending job against a lower priority

The two due jobs of `job_parity::handoff::competition` are unlocked, supported and
not refused. The higher one is pending. The lower is pending or a retry.
Both claims order pending before retry, then smaller signed priorities first.
Distinct priorities leave no tie for the due time to break.
-/

namespace Bitmagnet.Queue.Competing

/-- 0 is an empty poll, 1 the lower priority and 2 the higher. -/
def first (bound low high : Int) (retry sole : Bool) : Nat :=
  if sole = true ∨ low ≤ bound then
    if (sole = true ∨ high ≤ bound) ∧ (retry = true ∨ high < low) then 2 else 1
  else if sole = true ∨ high ≤ bound then 2 else 0

/-- The ranks in the Spock and Everystate observations. -/
def rank (bound p : Int) : Int :=
  if p < bound then 0 else if p = bound then 1 else 2

/-- There is always a claim. Only a retry can lose to the higher job, and
above the bound it loses only when Rust is the sole consumer. -/
theorem first_claim (bound low high : Int) (retry sole : Bool)
    (below : low < bound) (above : bound ≤ high) :
    first bound low high retry sole =
      if (sole = true ∨ high = bound) ∧ retry = true then 2 else 1 := by
  have allowed : low ≤ bound := by omega
  have order : ¬ high < low := by omega
  have edge : high ≤ bound ↔ high = bound := by omega
  simp [first, allowed, order, edge]

/-- Ranking these competitors preserves which job is claimed. This does
not apply to two different priorities on the same side of the bound. -/
theorem rank_preserves_claim (bound low high : Int) (retry sole : Bool)
    (below : low < bound) (above : bound ≤ high) :
    first bound low high retry sole =
      first 1 (rank bound low) (rank bound high) retry sole := by
  rw [first_claim bound low high retry sole below above]
  have ge : ¬ high < bound := by omega
  simp only [rank, ite_eq_left below, ite_eq_right ge]
  by_cases eq : high = bound <;> simp [eq, first]

end Bitmagnet.Queue.Competing
