module
public import StagePlaces.Spec
import Mathlib.Tactic.Ring
/-! Sums over the first stages, as a loop makes them. -/

@[expose] public section

namespace StagePlaces

variable {n : Nat}

/-- The sum over the first `k` stages. -/
def upTo (f : Fin n → Nat) (k : Nat) : Nat := ∑ i ∈ Finset.univ.filter (·.val < k), f i

theorem upTo_zero (f : Fin n → Nat) : upTo f 0 = 0 := by simp [upTo]

theorem upTo_succ (f : Fin n → Nat) {k : Nat} (lt : k < n) : upTo f (k + 1) = upTo f k + f ⟨k, lt⟩ := by
  unfold upTo
  rw [Nat.add_comm (Finset.sum _ _), ← Finset.sum_insert (by simp)]
  refine Finset.sum_congr ?_ fun _ _ => rfl
  ext i
  simp only [Finset.mem_filter, Finset.mem_univ, true_and, Finset.mem_insert, Fin.ext_iff]
  omega

theorem upTo_all (f : Fin n → Nat) : upTo f n = ∑ i, f i := by
  unfold upTo
  exact Finset.sum_congr (Finset.filter_true_of_mem fun i _ => i.isLt) fun _ _ => rfl

theorem upTo_le_all (f : Fin n → Nat) (k : Nat) : upTo f k ≤ ∑ i, f i :=
  Finset.sum_le_sum_of_subset (Finset.subset_univ _)

end StagePlaces
