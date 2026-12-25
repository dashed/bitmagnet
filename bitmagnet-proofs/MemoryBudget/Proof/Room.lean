module
public import MemoryBudget.Spec
import Mathlib.Tactic.ByContra
import Mathlib.Tactic.Tauto
/-!
# What follows from the right answers

This is only about the specification: whoever answers as it says never gives out too much, and never lets all wait.
-/

public section

namespace Bitmagnet.Memory

open Finset

/-- What the limits need for that. -/
structure Limits.Good (l : Limits) : Prop where
  growing_le : l.growing ≤ l.all
  /-- A small part and any other one fit into what the large ones may have. -/
  both_fit : l.small + l.part ≤ l.growing

namespace State

variable {l : Limits} {s : State}

/-- What is true after any number of right answers. -/
structure Sound (l : Limits) (s : State) : Prop where
  made : ∀ n, s.has n ≠ 0 → 1 ≤ n ∧ n ≤ s.parts
  sum_le : s.sum ≤ l.all
  each_le : ∀ n, s.has n ≤ l.part
  waits : ∀ n size, s.waitsFor n = some size → 0 < s.has n ∧ s.has n < size ∧ size ≤ l.part
  one_waits : ∀ m n a b, s.waitsFor m = some a → s.waitsFor n = some b → (a ≤ l.small ↔ b ≤ l.small) → m = n

theorem sum_eq {n : Nat} (h : n ≤ s.parts) : s.sum = s.has n + s.others n := by
  have : n ∈ range (s.parts + 1) := by simp; omega
  exact (add_sum_erase _ _ this).symm

theorem Sound.empty : Sound l {} where
  made := by simp
  sum_le := by simp [sum]
  each_le := by simp
  waits := by simp
  one_waits := by simp

theorem sum_taken {n size : Nat} (h : n ≤ s.parts) :
    (s.after (.take n size) .taken).sum = size + s.others n := by
  have mem : n ∈ range (s.parts + 1) := by simp; omega
  simp only [sum, after, others]
  rw [← add_sum_erase _ _ mem, Function.update_self]
  congr 1
  exact sum_congr rfl fun m hm => Function.update_of_ne (ne_of_mem_erase hm) _ _

theorem limitFor_le (good : l.Good) (size : Nat) : limitFor l size ≤ l.all := by
  have := good.growing_le
  unfold limitFor; split <;> omega

theorem Sound.after (good : l.Good) (sound : Sound l s) {c : Call} {r : Reply} (known : s.knows c)
    (right : s.allows l c r) : Sound l (s.after c r) := by
  have stops (number : Nat) :
      Sound l { s with waitsFor := Function.update s.waitsFor number none } := by
    refine ⟨sound.made, sound.sum_le, sound.each_le, fun n size h => ?_, fun m n a b hm hn => ?_⟩
    · by_cases e : n = number
      · simp [e] at h
      · exact sound.waits n size (by simpa [e] using h)
    · by_cases e : m = number
      · simp [e] at hm
      · by_cases e' : n = number
        · simp [e'] at hn
        · exact sound.one_waits m n a b (by simpa [e] using hm) (by simpa [e'] using hn)
  match c, r with
  | .part, _ =>
    refine ⟨fun n h => ?_, ?_, sound.each_le, sound.waits, sound.one_waits⟩
    · have := sound.made n h; simp only [State.after]; omega
    · have new : s.has (s.parts + 1) = 0 := by
        by_contra h; have := sound.made _ h; omega
      have := sound.sum_le
      simp only [State.after, sum] at this ⊢
      rw [sum_range_succ, new]; omega
  | .stopsWaiting number, _ => exact stops number
  | .take number size, .noRoom => exact sound
  | .take number size, .neverFits => exact sound
  | .take number size, .made _ => exact right.elim
  | .take number size, .done => exact right.elim
  | .take number size, .waits =>
    obtain ⟨no, small, hw⟩ := right
    simp only [State.after]
    split
    · exact sound
    case isFalse some_ =>
    have alone := hw.resolve_left some_
    have less : s.has number < size := by
      by_contra h; exact no (.inl (by omega))
    refine ⟨sound.made, sound.sum_le, sound.each_le, fun n a h => ?_, fun m n a b hm hn same => ?_⟩
    · by_cases e : n = number
      · subst e; simp at h; subst h; exact ⟨by simpa using Nat.pos_of_ne_zero some_, less, small⟩
      · exact sound.waits n a (by simpa [e] using h)
    · by_cases e : m = number <;> by_cases e' : n = number
      · omega
      · subst e; simp at hm; subst hm
        exact (alone ⟨n, e', b, by simpa [e'] using hn, same.symm⟩).elim
      · subst e'; simp at hn; subst hn
        exact (alone ⟨m, e, a, by simpa [e] using hm, same⟩).elim
      · exact sound.one_waits m n a b (by simpa [e] using hm) (by simpa [e'] using hn) same
  | .take number size, .taken =>
    have w := stops number
    refine ⟨fun n h => ?_, ?_, fun n => ?_, fun n a h => ?_, w.one_waits⟩
    · by_cases e : n = number
      · subst e; exact known
      · exact sound.made n (by simpa [State.after, e] using h)
    · rw [sum_taken known.2]
      have total := sum_eq (s := s) known.2
      have := sound.sum_le
      have := limitFor_le good size
      rcases right with h | ⟨_, h⟩ <;> omega
    · by_cases e : n = number
      · subst e
        have := sound.each_le n
        simp only [State.after, Function.update_self]
        rcases right with h | ⟨h, _⟩ <;> omega
      · simpa [State.after, e] using sound.each_le n
    · by_cases e : n = number
      · simp [State.after, e] at h
      · have := sound.waits n a (by simpa [State.after, e] using h)
        simpa [State.after, e] using this

theorem Sound.afterAll (good : l.Good) (cs : List Call) (rs : List Reply) (sound : Sound l s)
    (right : s.allowsAll l cs rs) : Sound l (s.afterAll cs rs) := by
  induction cs generalizing s rs with
  | nil => cases rs <;> simpa [State.afterAll] using sound
  | cons c cs ih =>
    cases rs with
    | nil => simpa [State.afterAll] using sound
    | cons r rs => exact ih rs (sound.after good right.1 right.2.1) right.2.2

/-- A part only gets much if all have no more than half together after that. -/
theorem taken_le {number size : Nat} (known : number ≤ s.parts) (more : s.has number < size)
    (right : s.allows l (.take number size) .taken) :
    (s.after (.take number size) .taken).sum ≤ limitFor l size := by
  rw [sum_taken known]
  rcases right with h | ⟨_, h⟩ <;> omega

/-- If each part that has something waits, then all of them can have what they wait for. So there is always one that
can go on. -/
theorem Sound.waiting_fits (good : l.Good) (sound : Sound l s)
    (all : ∀ n, s.has n ≠ 0 → s.waitsFor n ≠ none) {number size : Nat} (h : s.waitsFor number = some size) :
    s.fits l number size := by
  obtain ⟨some_, less, le⟩ := sound.waits _ _ h
  have made := sound.made number (by omega)
  right
  refine ⟨le, ?_⟩
  have both := good.both_fit
  have growing := good.growing_le
  -- The only other part that has something waits for the other kind of size.
  by_cases other : ∃ n ≠ number, s.has n ≠ 0
  · obtain ⟨n, ne, has⟩ := other
    obtain ⟨b, hb⟩ := Option.ne_none_iff_exists'.mp (all n has)
    obtain ⟨_, less', le'⟩ := sound.waits _ _ hb
    have differ : ¬ (size ≤ l.small ↔ b ≤ l.small) := fun same => ne (sound.one_waits _ _ _ _ hb h same.symm)
    have only : s.others number = s.has n := by
      refine sum_eq_single n (fun m hm ne' => ?_) (fun h' => ?_)
      · by_contra has'
        obtain ⟨a, ha⟩ := Option.ne_none_iff_exists'.mp (all m has')
        have d : ¬ (size ≤ l.small ↔ a ≤ l.small) :=
          fun same => ne_of_mem_erase hm (sound.one_waits _ _ _ _ ha h same.symm)
        exact ne' (sound.one_waits _ _ _ _ ha hb (by tauto))
      · have := sound.made n has
        exact absurd (mem_erase.mpr ⟨ne, by simp; omega⟩) h'
    rw [only]
    unfold limitFor
    split <;> omega
  · have none_ : s.others number = 0 :=
      sum_eq_zero fun m hm => by_contra fun has => other ⟨m, ne_of_mem_erase hm, has⟩
    rw [none_]
    unfold limitFor
    split <;> omega

end State

end Bitmagnet.Memory
