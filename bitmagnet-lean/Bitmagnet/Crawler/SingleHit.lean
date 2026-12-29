/-!
# One observation filter between external changes

Each observation supplies the actual timed-rest decision. In this interval,
nothing else adds entries, creates a retry or replaces the process-local filter.
A positive membership test may be a false positive. We never infer prior work
from it. An addition sets membership and spends any pending retry.
-/

namespace Bitmagnet.Crawler.SingleHit

structure Filter where
  hit : Bool
  retry : Bool
  deriving BEq, Repr

inductive Outcome where
  | goesOn
  | rests
  | ignored
  deriving DecidableEq, Repr

def observe (f : Filter) (rest : Bool) : Outcome × Filter :=
  if rest then (.rests, f)
  else if f.hit && !f.retry then (.ignored, f)
  else (.goesOn, ⟨true, false⟩)

def observations (f : Filter) : List Bool → List Outcome
  | [] => []
  | r :: rs =>
    let (answer, later) := observe f r
    answer :: observations later rs

/-- A stable hit without a retry stays suppressed. Expiry of a rest can
change the recorded reason without admitting the item. -/
theorem retained (rests : List Bool) :
    observations ⟨true, false⟩ rests =
      rests.map (fun r => if r then Outcome.rests else Outcome.ignored) := by
  induction rests with
  | nil => rfl
  | cons r rs ih => cases r <;> simp [observations, observe, ih]

/-- A rest postpones a turn without spending a pending retry. On the first
eligible observation a miss or retry goes on. Afterwards a hit remains. -/
theorem first_eligible (f : Filter) (n : Nat) (later : List Bool) :
    observations f (List.replicate n true ++ (false :: later)) =
      List.replicate n .rests ++
        ((if !f.hit || f.retry then .goesOn else .ignored) :: observations ⟨true, false⟩ later) := by
  induction n with
  | zero =>
    cases f with
    | mk hit retry => cases hit <;> cases retry <;> rfl
  | succ n ih => simp [List.replicate_succ, observations, observe, ih]

/-- At most one turn, with an exact condition for it to exist. -/
theorem one_turn (f : Filter) (rests : List Bool) :
    (observations f rests).count .goesOn =
      if (!f.hit || f.retry) && rests.contains false then 1 else 0 := by
  induction rests with
  | nil => simp [observations]
  | cons r rs ih =>
    cases r
    · have none : Outcome.goesOn ∉ observations ⟨true, false⟩ rs := by
        rw [retained]
        simp only [List.mem_map, not_exists]
        intro b
        cases b <;> simp
      have zero := List.count_eq_zero_of_not_mem none
      cases f with
      | mk hit retry =>
        cases hit <;> cases retry <;> simp [observations, observe, zero]
    · simpa [observations, observe, List.count_cons] using ih

/-- The same nine reasons as the Rust test. NoRoom makes one retry available
before the second interval. Its failed lookup explains the timed rest.
The final two observations use a fresh filter. -/
private theorem fixed_example :
    let first := observations ⟨false, false⟩ [false, false]
    let retry := observations ⟨true, true⟩ [false, false, true, false, false]
    let names := (first ++ retry ++ first).map fun
      | .goesOn => "goes_on"
      | .rests => "rests"
      | .ignored => "ignored"
    String.intercalate "\n" names ++ "\n" =
      (include_str "../../../bitmagnet-rs/crates/bitmagnet-dht/tests/fixtures/single_hit.txt") := by
  decide

end Bitmagnet.Crawler.SingleHit
