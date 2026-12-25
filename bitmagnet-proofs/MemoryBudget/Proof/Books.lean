module
public import MemoryBudget.Proof.Room
import Mathlib.Tactic.ByContra
import Mathlib.Tactic.Tauto
/-!
# What the code keeps, and what the specification says

The code has the sum, the number of parts, and two numbers of parts that wait, where 0 stands for nobody. These are
the steps of the proof that this is enough. Nothing in here refers to the code.
-/

public section

namespace Bitmagnet.Memory

open Finset

namespace State

/-- These four numbers say all that has to be known of these parts. -/
structure Keeps (l : Limits) (has parts small large : Nat) (s : State) : Prop where
  has_eq : has = s.sum
  parts_eq : parts = s.parts
  small_waits : ∀ n ≠ 0, small = n ↔ ∃ size, s.waitsFor n = some size ∧ size ≤ l.small
  large_waits : ∀ n ≠ 0, large = n ↔ ∃ size, s.waitsFor n = some size ∧ ¬ size ≤ l.small

variable {l : Limits} {s : State} {has parts small large : Nat}

theorem Keeps.empty : Keeps l 0 0 0 0 {} where
  has_eq := by simp [sum]
  parts_eq := rfl
  small_waits := by simp; omega
  large_waits := by simp; omega

theorem Keeps.part (sound : Sound l s) (keeps : Keeps l has parts small large s) (r : Reply) :
    Keeps l has (parts + 1) small large (s.after .part r) := by
  refine ⟨?_, by simp [State.after, keeps.parts_eq], keeps.small_waits, keeps.large_waits⟩
  have new : s.has (s.parts + 1) = 0 := by
    by_contra h; have := sound.made _ h; omega
  have := keeps.has_eq
  simp only [State.after, sum] at this ⊢
  rw [sum_range_succ, new]; omega

/-- Lets the part `number` wait no more. -/
private theorem stops {waits number : Nat} (known : number ≠ 0) {is : Nat → Prop}
    (h : ∀ n ≠ 0, waits = n ↔ ∃ size, s.waitsFor n = some size ∧ is size) :
    ∀ n ≠ 0, (if waits = number then 0 else waits) = n ↔
      ∃ size, Function.update s.waitsFor number none n = some size ∧ is size := by
  intro n pos
  by_cases e : n = number
  · subst e
    simp only [Function.update_self]
    split <;> simp_all; omega
  · rw [Function.update_of_ne e, ← h n pos]
    split <;> omega

theorem Keeps.stopsWaiting {number : Nat} (known : number ≠ 0) (keeps : Keeps l has parts small large s)
    (r : Reply) :
    Keeps l has parts (if small = number then 0 else small) (if large = number then 0 else large)
      (s.after (.stopsWaiting number) r) :=
  ⟨keeps.has_eq, keeps.parts_eq, stops known keeps.small_waits, stops known keeps.large_waits⟩

theorem Keeps.taken {number size : Nat} (known : s.knows (.take number size))
    (keeps : Keeps l has parts small large s) :
    Keeps l (has - s.has number + size) parts (if small = number then 0 else small)
      (if large = number then 0 else large) (s.after (.take number size) .taken) := by
  have pos : number ≠ 0 := by have := known.1; omega
  refine ⟨?_, keeps.parts_eq, stops pos keeps.small_waits, stops pos keeps.large_waits⟩
  rw [sum_taken known.2, keeps.has_eq, sum_eq known.2]; omega

/-- Whether another part waits already is the one number for this kind of size. -/
theorem Keeps.anotherWaits_iff {number size : Nat} (sound : Sound l s) (keeps : Keeps l has parts small large s) :
    s.anotherWaits l number size ↔
      (if size ≤ l.small then small else large) ≠ 0 ∧ (if size ≤ l.small then small else large) ≠ number := by
  have pos {n other : Nat} (h : s.waitsFor n = some other) : n ≠ 0 := by
    have := sound.waits _ _ h
    have := sound.made n (by omega)
    omega
  constructor
  · rintro ⟨n, ne, other, h, same⟩
    split
    case isTrue is => rw [(keeps.small_waits n (pos h)).mpr ⟨other, h, same.mpr is⟩]; exact ⟨pos h, ne⟩
    case isFalse is => rw [(keeps.large_waits n (pos h)).mpr ⟨other, h, fun h => is (same.mp h)⟩]; exact ⟨pos h, ne⟩
  · split
    case isTrue is =>
      rintro ⟨pos, ne⟩
      obtain ⟨other, h, le⟩ := (keeps.small_waits small pos).mp rfl
      exact ⟨small, ne, other, h, by tauto⟩
    case isFalse is =>
      rintro ⟨pos, ne⟩
      obtain ⟨other, h, le⟩ := (keeps.large_waits large pos).mp rfl
      exact ⟨large, ne, other, h, by tauto⟩

/-- If no other part waits, this part can take the place, and nothing changes for the others. -/
private theorem unchanged {waits number n : Nat} (alone : ¬ (waits ≠ 0 ∧ waits ≠ number)) (ne : ¬ n = number)
    (pos : n ≠ 0) : number = n ↔ (if waits = number then 0 else waits) = n := by
  split <;> omega

theorem Keeps.waits {number size : Nat} (sound : Sound l s) (known : s.knows (.take number size))
    (some_ : s.has number ≠ 0) (alone : ¬ s.anotherWaits l number size) (keeps : Keeps l has parts small large s) :
    Keeps l has parts (if size ≤ l.small then number else if small = number then 0 else small)
      (if size ≤ l.small then if large = number then 0 else large else number)
      (s.after (.take number size) .waits) := by
  have pos : number ≠ 0 := by have := known.1; omega
  rw [keeps.anotherWaits_iff sound] at alone
  have stop := keeps.stopsWaiting pos .done
  have after_eq : s.after (.take number size) .waits =
      { s with waitsFor := Function.update s.waitsFor number (some size) } := by simp [State.after, some_]
  rw [after_eq]
  refine ⟨keeps.has_eq, keeps.parts_eq, fun n hn => ?_, fun n hn => ?_⟩
  · by_cases e : n = number
    · subst e; simp only [Function.update_self]; split <;> simp_all; split <;> omega
    · have := stop.small_waits n hn
      simp only [State.after, Function.update_of_ne e] at this ⊢
      rw [← this]
      split <;> rename_i is
      · simp only [is, ite_true] at alone; exact unchanged alone e hn
      · rfl
  · by_cases e : n = number
    · subst e; simp only [Function.update_self]; split <;> simp_all; split <;> omega
    · have := stop.large_waits n hn
      simp only [State.after, Function.update_of_ne e] at this ⊢
      rw [← this]
      split <;> rename_i is
      · rfl
      · simp only [is, ite_false] at alone; exact unchanged alone e hn

end State

end Bitmagnet.Memory
