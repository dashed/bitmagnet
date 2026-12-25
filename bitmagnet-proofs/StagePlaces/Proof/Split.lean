module
public import StagePlaces.Spec
import Mathlib.Tactic.Ring
/-! What more places in one stage change. -/

@[expose] public section

namespace StagePlaces

variable {n : Nat}

theorem carries_update_iff {held places : Fin n → Nat} {j : Fin n} {more saved ticks : Nat} :
    Carries held (Function.update places j more) saved ticks ↔
      saved * held j ≤ more * ticks ∧ ∀ i, i ≠ j → saved * held i ≤ places i * ticks := by
  constructor
  · intro all
    refine ⟨by simpa using all j, fun i ne => by simpa [ne] using all i⟩
  · rintro ⟨here, others⟩ i
    by_cases eq : i = j
    · subst eq; simpa using here
    · simpa [eq] using others i eq

/-- What stage `i` lets through, a stage that is no tighter does too. -/
theorem IsAsTight.lets_through {held places : Fin n → Nat} {i j : Fin n} (tight : IsAsTight held places i j)
    (pos : 0 < held i) {saved ticks : Nat} (here : saved * held i ≤ places i * ticks) :
    saved * held j ≤ places j * ticks := by
  refine Nat.le_of_mul_le_mul_right ?_ pos
  calc saved * held j * held i = saved * held i * held j := by ring
    _ ≤ places i * ticks * held j := Nat.mul_le_mul_right _ here
    _ = places i * held j * ticks := by ring
    _ ≤ places j * held i * ticks := Nat.mul_le_mul_right _ tight
    _ = places j * ticks * held i := by ring

theorem more_changes_nothing_iff {held places : Fin n → Nat} (pos : ∀ i, 0 < held i) {j : Fin n} {more : Nat}
    (lt : places j < more) :
    (∀ saved ticks, Carries held (Function.update places j more) saved ticks ↔ Carries held places saved ticks) ↔
      ∃ i, i ≠ j ∧ IsAsTight held places i j := by
  constructor
  · intro same
    by_contra none
    push Not at none
    -- One torrent more than stage `j` lets through in this time, which all others still can.
    have loose : ∀ i, i ≠ j → places j * held i < places i * held j := fun i ne => Nat.lt_of_not_le (none i ne)
    let big := ∑ i, held i
    have le : ∀ i, held i ≤ big := fun i => Finset.single_le_sum (fun _ _ => Nat.zero_le _) (Finset.mem_univ i)
    have carries := (same (places j * big + 1) (held j * big)).1 (carries_update_iff.2 ⟨?_, fun i ne => ?_⟩) j
    · have : (places j * big + 1) * held j = places j * (held j * big) + held j := by ring
      have := pos j
      omega
    · calc (places j * big + 1) * held j = places j * (held j * big) + held j := by ring
        _ ≤ places j * (held j * big) + held j * big := by
          have := Nat.le_mul_of_pos_right (held j) ((pos j).trans_le (le j)); omega
        _ = (places j + 1) * (held j * big) := by ring
        _ ≤ more * (held j * big) := Nat.mul_le_mul_right _ lt
    · calc (places j * big + 1) * held i = places j * held i * big + held i := by ring
        _ ≤ places j * held i * big + big := Nat.add_le_add_left (le i) _
        _ = (places j * held i + 1) * big := by ring
        _ ≤ places i * held j * big := Nat.mul_le_mul_right _ (loose i ne)
        _ = places i * (held j * big) := by ring
  · rintro ⟨i, ne, tight⟩ saved ticks
    rw [carries_update_iff]
    constructor
    · rintro ⟨_, others⟩ k
      by_cases eq : k = j
      · subst eq; exact tight.lets_through (pos i) (others i ne)
      · exact others k eq
    · intro all
      exact ⟨(all j).trans (Nat.mul_le_mul_right _ lt.le), fun k _ => all k⟩

end StagePlaces
