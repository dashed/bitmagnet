module
public import StagePlaces.Spec
import Mathlib.Tactic.Ring
/-! Sums over the first stages, as a loop makes them, and that they fit into the numbers of the code. -/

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

theorem upTo_le (f : Fin n → Nat) {most : Nat} (le : ∀ i, f i ≤ most) (k : Nat) : upTo f k ≤ n * most := by
  calc upTo f k ≤ ∑ i, f i := Finset.sum_le_sum_of_subset (Finset.subset_univ _)
    _ ≤ ∑ _i : Fin n, most := Finset.sum_le_sum fun i _ => le i
    _ = n * most := by simp

/-- What each stage gets fits into the type of the budget. -/
theorem Stages.split_le (c : Stages n) {budget : Nat} (enough : c.oneEach ≤ budget) (i : Fin n)
    (cost : 0 < c.cost i) : c.split budget i ≤ budget := by
  have one : c.cost i ≤ c.oneEach := Finset.single_le_sum (fun _ _ => Nat.zero_le _) (Finset.mem_univ i)
  have all : c.cost i * c.held i ≤ c.perTorrent :=
    Finset.single_le_sum (f := fun i => c.cost i * c.held i) (fun _ _ => Nat.zero_le _) (Finset.mem_univ i)
  have more : c.held i ≤ c.perTorrent := (Nat.le_mul_of_pos_left _ cost).trans all
  have : (budget - c.oneEach) * c.held i / c.perTorrent ≤ budget - c.oneEach :=
    Nat.div_le_of_le_mul (by rw [Nat.mul_comm c.perTorrent]; exact Nat.mul_le_mul_left _ more)
  unfold Stages.split
  omega

end StagePlaces
