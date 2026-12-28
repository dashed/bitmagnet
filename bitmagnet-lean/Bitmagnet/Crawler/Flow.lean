/-!
# Accounting for occurrences across crawler stages

Each observation is a settled prefix. An outstanding request belongs to an item
the stage has taken but has neither handed on nor counted as an exit. More items
can still be held, for example in a batch waiting for its last row.
-/

namespace Bitmagnet.Crawler.Flow

structure Stage where
  received : Nat
  taken : Nat
  passed : Nat
  ended : Nat
  dropped : Nat
  unsure : Nat
  asked : Nat

def Stage.left (s : Stage) : Nat := s.ended + s.dropped + s.unsure

def Stage.inside (s : Stage) : Nat :=
  (s.received - s.taken) + (s.taken - (s.passed + s.left))

def Stage.fits (drained : Bool) (s : Stage) : Bool :=
  decide (s.taken ≤ s.received ∧ s.passed + s.left + s.asked ≤ s.taken ∧
    (drained = true → s.received = s.passed + s.left))

/-- Each handoff counts once at each end. Only a new input adds to the total. -/
def accepts (drained : Bool) (offered : Nat) (stages : List Stage) : Bool :=
  stages.all (Stage.fits drained) &&
    (stages.map Stage.received).sum == offered + (stages.map Stage.passed).sum

private theorem combine (drained : Bool) (stages : List Stage)
    (fits : stages.all (Stage.fits drained) = true) :
    (stages.map Stage.received).sum = (stages.map Stage.passed).sum +
      (stages.map Stage.left).sum + (stages.map Stage.inside).sum ∧
    (drained = true → (stages.map Stage.inside).sum = 0) := by
  induction stages with
  | nil => simp
  | cons s rest ih =>
    simp only [List.all_cons, Bool.and_eq_true, Stage.fits, decide_eq_true_eq] at fits
    have tail := ih fits.2
    have localFits := fits.1
    simp only [List.map_cons, List.sum_cons]
    rw [Stage.inside]
    constructor
    · omega
    · intro done
      have empty := localFits.2.2 done
      have allEmpty := tail.2 done
      omega

/-- At every accepted prefix, every input is still inside or counted at an exit.
At drain, the exit counts alone account for all inputs. This counts occurrences while leaving
identity to the caller. -/
theorem counted (drained : Bool) (offered : Nat) (stages : List Stage)
    (checked : accepts drained offered stages = true) :
    offered = (stages.map Stage.inside).sum + (stages.map Stage.left).sum ∧
    (drained = true → offered = (stages.map Stage.left).sum) := by
  simp only [accepts, Bool.and_eq_true, beq_iff_eq] at checked
  have total := combine drained stages checked.1
  constructor
  · omega
  · intro done
    have empty := total.2 done
    omega

end Bitmagnet.Crawler.Flow
