module
public import StageLedger.Proof.Books
/-!
# The books of a crawler stage show what became of each item

`bitmagnet_stage_ledger` is the Rust crate, translated by Aeneas. `f x ⦃ r => P r ⦄` says that the call `f x`
ends, without a panic and without an overflow, and that its result has the property `P`.
-/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet.Stage

namespace bitmagnet_stage_ledger

/-- Books, and the entries of the batches at work. A batch is named by its number: the first is 0. In the
program each entry belongs to the task that works on the batch. -/
structure Office where
  ledger : Ledger
  entries : List (Nat × Entry) := []
  started : Nat := 0

/-- A call of the crate. `done` is the only one that brings a number along. -/
inductive Call where
  | take
  | start
  | find (batch : Nat)
  | handOn (batch : Nat) (how : HandedOn)
  | done (batch : Nat) (items : U64)
  | act (batch : Nat)
  | hasActed (batch : Nat)
  | finish (batch : Nat) (how : Ending)
  | close

/-- What happens to the stage of the specification at a call. -/
def Call.step : Call → Step
  | .take => .take
  | .start => .start
  | .find b => .find b
  | .handOn b how => .handOn b how.isTaken
  | .done b n => .done b n.val
  | .act b => .act b
  | .hasActed b => .hasActed b
  | .finish b how => .finish b how.meant
  | .close => .close

namespace Office

def put (o : Office) (b : Nat) (t : Ledger) (e : Entry) : Office :=
  { o with ledger := t, entries := o.entries.map fun x => if x.1 = b then (b, e) else x }

/-- Calls the Rust code. Nobody has an entry of a batch that never was or that has ended, since `end` takes
it: then there is nothing to call, and the answer is `false`. -/
def call (o : Office) : Call → Result (Bool × Office)
  | .take => do
    let (answer, t) ← o.ledger.take
    ok (answer, { o with ledger := t })
  | .start => do
    let (entry, t) ← o.ledger.start
    match entry with
    | none => ok (false, { o with ledger := t })
    | some e => ok (true, ⟨t, (o.started, e) :: o.entries, o.started + 1⟩)
  | .find b => match o.entries.lookup b with
    | none => ok (false, o)
    | some e => do
      let (t, e) ← o.ledger.find e
      ok (true, o.put b t e)
  | .handOn b how => match o.entries.lookup b with
    | none => ok (false, o)
    | some e => do
      let (answer, t, e) ← o.ledger.hand_on e how
      ok (answer, o.put b t e)
  | .done b n => match o.entries.lookup b with
    | none => ok (false, o)
    | some e => do
      let (answer, t, e) ← o.ledger.done e n
      ok (answer, o.put b t e)
  | .act b => match o.entries.lookup b with
    | none => ok (false, o)
    | some e => do
      let e ← e.act
      ok (true, o.put b o.ledger e)
  | .hasActed b => match o.entries.lookup b with
    | none => ok (false, o)
    | some e => do
      let e ← e.has_acted
      ok (true, o.put b o.ledger e)
  | .finish b how => match o.entries.lookup b with
    | none => ok (false, o)
    | some e => do
      let t ← o.ledger.end e how
      ok (true, { o with ledger := t, entries := o.entries.filter fun x => x.1 ≠ b })
  | .close => do
    let t ← o.ledger.close
    ok (true, { o with ledger := t })

def calls (o : Office) : List Call → Result (List Bool × Office)
  | [] => ok ([], o)
  | c :: rest => do
    let (x, o) ← o.call c
    let (xs, o) ← o.calls rest
    ok (x :: xs, o)

/-- The books and the entries are those of the stage `s`. -/
structure Stands (limit : Nat) (o : Office) (s : Stage) : Prop where
  shows : Shows limit o.ledger s
  started : o.started = s.started
  /-- Whoever has an entry has that of a batch at work, and each batch at work has one. -/
  entries : ∀ b, match o.entries.lookup b, s.acts b with
    | none, none => True
    | some e, some a => Of e s b a
    | _, _ => False

variable {limit : Nat} {o : Office} {s : Stage}

theorem Stands.at (h : Stands limit o s) (b : Nat) :
    (o.entries.lookup b = none ∧ s.acts b = none) ∨
      ∃ e a, o.entries.lookup b = some e ∧ s.acts b = some a ∧ Of e s b a := by
  have := h.entries b
  cases h1 : o.entries.lookup b <;> cases h2 : s.acts b <;> simp_all

end Office

open Office

theorem call_spec {limit : Nat} {o : Office} {s : Stage} (h : Stands limit o s) (c : Call)
    (room : s.size < U64.max) (room' : s.started < U64.max) :
    o.call c ⦃ x => x.1 = (s.step limit c.step).1 ∧ Stands limit x.2 (s.step limit c.step).2 ⦄ := by
  sorry

theorem calls_spec {limit : Nat} : ∀ (cs : List Call) {o : Office} {s : Stage}, Stands limit o s →
    s.size + cs.length ≤ U64.max →
    o.calls cs ⦃ x => x.1 = (Stage.run limit s (cs.map Call.step)).1 ∧
      Stands limit x.2 (Stage.run limit s (cs.map Call.step)).2 ⦄
  | [], o, s, h, _ => by simp only [Office.calls, spec_ok]; exact ⟨rfl, h⟩
  | c :: cs, o, s, h, hc => by
    rw [List.length_cons] at hc
    simp only [Office.calls]
    apply spec_bind (call_spec h c (by omega))
    rintro ⟨x, o'⟩ ⟨h1, h2⟩
    have := Stage.size_step (limit := limit) s c.step
    apply spec_bind (calls_spec cs h2 (by omega))
    rintro ⟨xs, o''⟩ ⟨h3, h4⟩
    refine (spec_ok _).2 ?_
    exact ⟨by simp only [List.map_cons, Stage.run]; rw [← h1, ← h3], h4⟩

/-- **Every history.** New books for a stage with any limit, and any calls after that, at most as many as a
`u64` can count: none panics or overflows, each answers like the stage of the specification, and each number
of the books is the true one (`Shows.counts`): how many items or results that stage has with that fate. -/
theorem every_history (limit : U64) (cs : List Call) (h : cs.length ≤ U64.max) :
    (do let t ← Ledger.new limit; Office.calls { ledger := t } cs) ⦃ x =>
      let r := Stage.run limit.val {} (cs.map Call.step)
      x.1 = r.1 ∧ x.2.ledger.counts.shown = r.2.numbers ∧ Stands limit.val x.2 r.2 ⦄ := by
  apply spec_bind (new_spec limit)
  intro t ht
  apply spec_mono (calls_spec cs (o := { ledger := t }) ⟨ht, rfl, fun b => by simp [Stage.acts]⟩ (by simpa [Stage.size] using h))
  rintro x ⟨h1, h2⟩
  exact ⟨h1, h2.shows.counts, h2⟩

/-! ## What that means for books that are those of a stage -/

variable {limit : Nat} {t : Ledger} {s : Stage}

/-- 1. No item is lost, and none is counted twice. -/
theorem no_item_is_lost (h : Shows limit t s) : t.counts.taken.val = t.counts.filling.val
    + t.counts.at_work.val + t.counts.worked.val + t.counts.gave_up.val + t.counts.dropped.val
    + t.counts.unsure.val + t.counts.failed.val := by
  have := h.each; have := (Stage.numbers_sum s).1; omega

/-- 1. No result is lost, and none is counted twice. -/
theorem no_result_is_lost (h : Shows limit t s) : t.counts.found.val = t.counts.waiting.val
    + t.counts.handed_on.val + t.counts.refused.val + t.counts.results_dropped.val := by
  have := h.each; have := (Stage.numbers_sum s).2.1; omega

/-- 2. No more batches than the limit are at work. -/
theorem the_limit_holds (h : Shows limit t s) : s.batches.length ≤ limit := h.sound.room

/-- 2. A batch gets to work exactly if the stage is open and there is room. So books that refuse everything
could not have these theorems. -/
theorem starts_while_there_is_room (h : Shows limit t s) :
    t.start ⦃ x => x.1.isSome = true ↔ s.isClosed = false ∧ s.batches.length < limit ⦄ := by
  apply spec_mono (start_spec h)
  rintro ⟨x, t'⟩ ⟨_, h2⟩
  by_cases hr : s.isClosed = true ∨ limit ≤ s.batches.length <;> cases x <;> simp_all [Stage.step]

/-- 3. When the last batch has ended after the end of the stage, all that it took is worked, given up,
dropped, unsure or failed, and no result waits. -/
theorem nothing_is_left (h : Shows limit t s) (hc : s.isClosed = true) (hb : s.batches = []) :
    t.counts.taken.val = t.counts.worked.val + t.counts.gave_up.val + t.counts.dropped.val
      + t.counts.unsure.val + t.counts.failed.val ∧
    t.counts.found.val = t.counts.handed_on.val + t.counts.refused.val + t.counts.results_dropped.val := by
  have c := h.each
  have h1 := no_item_is_lost h
  have h2 := no_result_is_lost h
  have ⟨i1, i2⟩ := Stage.idle h.sound hb
  have i3 := h.sound.closed hc
  have : s.numbers.atWork = 0 := i1
  have : s.numbers.waiting = 0 := i2
  have : s.numbers.filling = 0 := i3
  omega

end bitmagnet_stage_ledger
