module
public import MemoryBudget.Proof.Office
/-!
# All parts together stay within the budget, and never all of them wait

`bitmagnet_memory_budget` is the Rust crate, translated by Aeneas. `f x ⦃ r => P r ⦄` says that the call `f x`
ends, without a panic and without an overflow, and that its result has the property `P`.

The limits have to be `Good`: a small part and any other one fit into what the large ones may have, and that is not more
than all may have.
-/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet Bitmagnet.Memory

namespace bitmagnet_memory_budget

open Office

/-- **Every history.** New books, and any calls after that about parts that were made: none panics or overflows, each
gets an answer that the specification allows, and the books are those of all parts. -/
theorem every_history (l : Limits) (good : l.shown.Good) (cs : List Call) (known : Call.Known 0 cs)
    (room : cs.length ≤ U64.max) :
    (do let books ← Books.new l; Office.calls { books } cs) ⦃ x =>
      State.allowsAll l.shown {} (cs.map Call.shown) x.1 ∧
      Stands l x.2 (State.afterAll {} (cs.map Call.shown) x.1) ⦄ := by
  apply spec_bind (new_spec good)
  intro books h
  exact calls_spec ⟨h, rfl, fun number first last => absurd (Nat.le_trans first last) (by decide)⟩ cs known (by simpa using room)

/-! ## What that means -/

variable {l : Limits} {t : Books} {s : State} {number : Nat} {p : Part}

/-- 1. What the books say is what all parts have together, and that is never more than the budget. -/
theorem the_budget_holds (h : Shows l t s) :
    Books.impl.has t ⦃ n => n.val = s.sum ∧ n.val ≤ l.all.val ⦄ := by
  unfold Books.impl.has
  simp only [spec_ok]
  exact ⟨h.keeps.has_eq, h.keeps.has_eq ▸ h.sound.sum_le⟩

/-- 1. No part has more than one may have, and each knows how much it has. -/
theorem a_part_has_its_limit (h : Shows l t s) (hp : IsPart s number p) :
    Part.impl.has p ⦃ n => n.val = s.has number ∧ n.val ≤ l.part.val ⦄ := by
  unfold Part.impl.has
  simp only [spec_ok]
  exact ⟨hp.has_eq, hp.has_eq ▸ h.sound.each_le number⟩

/-- 2. A part gets what it asks for exactly if there is room. So books that refuse everything could not have these
theorems. -/
theorem a_part_gets_it_if_there_is_room (h : Shows l t s) (hp : IsPart s number p) (size : Std.U64) :
    t.take p size ⦃ x => x.1 = .Taken ↔ s.fits l.shown number size.val ⦄ := by
  apply spec_mono (take_spec h hp size)
  rintro ⟨answer, t', p'⟩ ⟨h1, -, -⟩
  cases answer <;> simp only [Answer.shown, State.allows] at h1 <;> simp only [reduceCtorEq, true_iff, false_iff]
  · exact h1
  · exact h1.1
  · exact h1.1
  · rintro (h2 | h2)
    · exact absurd h1.1 (by omega)
    · exact absurd h1.2 (by omega)

/-- 3. After a large part has grown, all have no more than the large ones may have. So there is room for small ones. -/
theorem a_large_part_leaves_room (h : Shows l t s) (hp : IsPart s number p) (size : Std.U64)
    (large : l.small.val < size.val) (more : p.has.val < size.val) :
    t.take p size ⦃ x => x.1 = .Taken → x.2.1.has.val ≤ l.growing.val ⦄ := by
  apply spec_mono (take_spec h hp size)
  rintro ⟨answer, t', p'⟩ ⟨h1, h2, -⟩ rfl
  have sum : _ ≤ State.limitFor l.shown size.val := State.taken_le (l := l.shown) hp.last (hp.has_eq ▸ more) h1
  have held : t'.has.val = _ := h2.keeps.has_eq
  have limit : State.limitFor l.shown size.val = l.growing.val := by
    unfold State.limitFor
    exact ite_eq_right_of_eq_false _ _ (eq_false (Nat.not_le.2 large))
  rw [limit] at sum
  exact held.trans_le sum

/-- 4. If every part that has something waits, there is room for each of them. So they never all wait for each other. -/
theorem never_do_all_wait (h : Shows l t s) (all : ∀ n, s.has n ≠ 0 → s.waitsFor n ≠ none) {size : Nat}
    (waits : s.waitsFor number = some size) : s.fits l.shown number size :=
  h.sound.waiting_fits h.good all waits

end bitmagnet_memory_budget
