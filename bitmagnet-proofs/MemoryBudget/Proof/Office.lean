module
public import MemoryBudget.Proof.Code
/-! The books together with all parts that were made, beside the parts of `Spec.lean`. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet Bitmagnet.Memory

namespace bitmagnet_memory_budget

/-- In the program each part belongs to one request. -/
structure Office where
  books : Books
  /-- The parts have the numbers from 1 on. -/
  parts : Nat → Part := fun _ => ⟨0#u64, 0#u64⟩
  made : Nat := 0

/-- A call of the crate. -/
inductive Call where
  | part
  | take (number : Nat) (size : Std.U64)
  | stopsWaiting (number : Nat)

def Call.shown : Call → Memory.Call
  | .part => .part
  | .take number size => .take number size.val
  | .stopsWaiting number => .stopsWaiting number

/-- Whether each call is about a part that was made before it. So many were made already. -/
def Call.Known (made : Nat) : List Call → Prop
  | [] => True
  | .part :: cs => Known (made + 1) cs
  | .take number _ :: cs => (1 ≤ number ∧ number ≤ made) ∧ Known made cs
  | .stopsWaiting number :: cs => (1 ≤ number ∧ number ≤ made) ∧ Known made cs

namespace Office

/-- Calls the Rust code. -/
def call (o : Office) : Call → Result (Memory.Reply × Office)
  | .part => do
    let (p, books) ← o.books.part
    ok (.made (o.made + 1), ⟨books, Function.update o.parts (o.made + 1) p, o.made + 1⟩)
  | .take number size => do
    let (answer, books, p) ← o.books.take (o.parts number) size
    ok (answer.shown, { o with books, parts := Function.update o.parts number p })
  | .stopsWaiting number => do
    let books ← o.books.stops_waiting (o.parts number)
    ok (.done, { o with books })

def calls (o : Office) : List Call → Result (List Memory.Reply × Office)
  | [] => ok ([], o)
  | c :: rest => do
    let (r, o) ← o.call c
    let (rs, o) ← o.calls rest
    ok (r :: rs, o)

structure Stands (l : Limits) (o : Office) (s : State) : Prop where
  shows : Shows l o.books s
  made : o.made = s.parts
  parts : ∀ number, 1 ≤ number → number ≤ s.parts → IsPart s number (o.parts number)

variable {l : Limits} {o : Office} {s : State}

theorem call_spec (h : Stands l o s) (c : Call) (known : s.knows c.shown) (room : s.parts < U64.max) :
    o.call c ⦃ x => s.allows l.shown c.shown x.1 ∧ Stands l x.2 (s.after c.shown x.1) ⦄ := by
  cases c with
  | part =>
    simp only [call, Call.shown]
    apply spec_bind (part_spec h.shows room)
    rintro ⟨p, books⟩ ⟨h1, h2⟩
    simp only [uncurry_apply_pair, h.made]
    refine (spec_ok _).2 ⟨rfl, h1, rfl, fun number first last => ?_⟩
    by_cases e : number = s.parts + 1
    · subst e; simpa using h2
    · have last : number ≤ s.parts := by simp only [State.after] at last; omega
      have old := h.parts number first last
      simp only [Function.update_of_ne e]
      exact ⟨first, by simp only [State.after]; omega, old.number_eq, old.has_eq⟩
  | take number size =>
    simp only [call, Call.shown]
    apply spec_bind (take_spec h.shows (h.parts number known.1 known.2) size)
    rintro ⟨answer, books, p⟩ ⟨h1, h2, h3⟩
    simp only [uncurry_apply_pair]
    have same : (s.after (.take number size.val) answer.shown).parts = s.parts := by
      cases answer <;> simp only [Answer.shown, State.after]
      split <;> rfl
    refine (spec_ok _).2 ⟨h1, h2, h.made.trans same.symm, fun other first last => ?_⟩
    by_cases e : other = number
    · subst e; simpa using h3
    · have old := h.parts other first (same ▸ last)
      simp only [Function.update_of_ne e]
      refine ⟨first, last, old.number_eq, old.has_eq.trans ?_⟩
      cases answer <;> simp only [Answer.shown, State.after]
      · rw [Function.update_of_ne e]
      · split <;> rfl
  | stopsWaiting number =>
    simp only [call, Call.shown]
    apply spec_bind (stopsWaiting_spec h.shows (h.parts number known.1 known.2))
    rintro books ⟨h1, -⟩
    refine (spec_ok _).2 ⟨rfl, h1, h.made, fun other first last => ?_⟩
    have old := h.parts other first last
    exact ⟨first, last, old.number_eq, old.has_eq⟩

theorem calls_spec (h : Stands l o s) (cs : List Call) (known : Call.Known s.parts cs)
    (room : s.parts + cs.length ≤ U64.max) :
    o.calls cs ⦃ x => s.allowsAll l.shown (cs.map Call.shown) x.1 ∧
      Stands l x.2 (s.afterAll (cs.map Call.shown) x.1) ⦄ := by
  induction cs generalizing o s with
  | nil => exact (spec_ok _).2 ⟨trivial, h⟩
  | cons c cs ih =>
    have room' : s.parts + cs.length + 1 ≤ U64.max := by simpa [Nat.add_assoc] using room
    have now : s.knows c.shown := by cases c <;> first | trivial | exact known.1
    unfold calls
    apply spec_bind (call_spec h c now (by omega))
    rintro ⟨r, o1⟩ ⟨h1, h2⟩
    simp only [uncurry_apply_pair]
    -- Only the first kind of call makes a part.
    have next : Call.Known (s.after c.shown r).parts cs ∧ (s.after c.shown r).parts + cs.length ≤ U64.max := by
      cases c with
      | part => exact ⟨known, by simp only [Call.shown, State.after]; omega⟩
      | take number size =>
        have same : (s.after (.take number size.val) r).parts = s.parts := by
          cases r <;> simp only [State.after]
          split <;> rfl
        rw [Call.shown, same]; exact ⟨known.2, by omega⟩
      | stopsWaiting number => exact ⟨known.2, by simp only [Call.shown, State.after]; omega⟩
    apply spec_bind (ih h2 next.1 next.2)
    rintro ⟨rs, o2⟩ ⟨h3, h4⟩
    exact (spec_ok _).2 ⟨⟨now, h1, h3⟩, h4⟩

end Office

end bitmagnet_memory_budget
