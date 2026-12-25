module
public import StageLedger.Proof.Office
/-!
# The books of a crawler stage show what became of each item

`bitmagnet_stage_ledger` is the Rust crate, translated by Aeneas. `f x ⦃ r => P r ⦄` says that the call `f x`
ends, without a panic and without an overflow, and that its result has the property `P`.
-/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet.Stage Bitmagnet.Stage.Stage

namespace bitmagnet_stage_ledger

open Office

/-- **Every history.** New books for a stage with any limit and any size of a batch, and any calls after that,
at most as many as a `u64` can count: none panics or overflows, each answers like the stage of the
specification, and each number of the books is the true one (`Shows.counts`): how many items or results that
stage has with that fate, and how many items left for which reason. -/
theorem every_history (limit size : U64) (cs : List Call) (h : cs.length ≤ U64.max) :
    (do let t ← Ledger.with_limit limit size; Office.calls { ledger := t } cs) ⦃ x =>
      let r := Stage.run limit.val size.val {} (cs.map Call.step)
      x.1 = r.1 ∧ x.2.ledger.counts.shown = r.2.numbers ∧ Stands limit.val size.val x.2 r.2 ⦄ := by
  apply spec_bind (with_limit_spec limit size)
  intro t ht
  have h0 : Stands limit.val size.val { ledger := t } {} := ⟨ht, rfl, fun b => by simp [Stage.batch]⟩
  apply spec_mono (calls_spec cs h0 (by simpa [Stage.size] using h))
  rintro x ⟨h1, h2⟩
  exact ⟨h1, h2.shows.counts, h2⟩

/-! ## What that means for books that are those of a stage -/

variable {limit full : Nat} {t : Ledger} {s : Stage}

/-- 1. No item is lost, and none is counted twice. -/
theorem no_item_is_lost (h : Shows limit full t s) : t.counts.taken.val = t.counts.filling.val
    + t.counts.at_work.val + t.counts.worked.val + t.counts.gave_up.val + t.counts.dropped.val
    + t.counts.unsure.val + t.counts.failed.val := by
  have := h.each; have := (Stage.numbers_sum s).1; omega

/-- 1. Each item that was worked on to the end went on to the next stage, or it left for one reason. Those
whose reason does not exist are counted by themselves. -/
theorem each_item_has_one_reason (h : Shows limit full t s) : t.counts.worked.val = t.counts.went_on.val
    + ((List.range 8).map fun r => (t.counts.left.val[r]!).val).sum + t.counts.unexplained.val := by
  have c := h.each; have := Stage.reasons_sum s
  have e : (fun r => (t.counts.left.val[r]!).val) = s.numbers.left := funext h.reason
  rw [e, show (8 : Nat) = reasons from rfl]; omega

/-- 1. And the books know how many left for which reason. -/
theorem each_reason_is_true (h : Shows limit full t s) (r : Nat) (hr : r < 8) :
    (t.counts.left.val[r]!).val = s.items.count (.left r) := by
  rw [h.reason]; simp [numbers, reasons, hr]

/-- 1. No result is lost, and none is counted twice. -/
theorem no_result_is_lost (h : Shows limit full t s) : t.counts.found.val = t.counts.waiting.val
    + t.counts.handed_on.val + t.counts.refused.val + t.counts.results_dropped.val := by
  have := h.each; have := (Stage.numbers_sum s).2.1; omega

/-- 2. Each place is free, works, is held back or hands on, and never two of these. So no more batches than the
limit are at work. It holds after every call, also after the end of the stage and after the end of a batch that
was dropped or panicked. -/
theorem each_place_does_one_thing (h : Shows limit full t s) :
    t.counts.free.val + t.counts.working.val + t.counts.held_back.val + t.counts.handing_on.val = limit ∧
    t.counts.working.val + t.counts.held_back.val + t.counts.handing_on.val = s.batches.length := by
  have := h.each; have := (Stage.places_sum h.sound).1; have := h.places; omega

/-- 2. The work on each batch that started goes on or is held back, or it has ended once. -/
theorem no_work_is_lost (h : Shows limit full t s) :
    t.counts.working.val + t.counts.held_back.val + t.counts.works_ended.val = s.started := by
  have := h.each; have := (Stage.places_sum h.sound).2; omega

/-- 2. When no batch is at work any more, every place is free. -/
theorem every_place_is_free (h : Shows limit full t s) (hb : s.batches = []) : t.counts.free.val = limit := by
  have := h.places; simpa [hb] using this

/-- 2. A batch gets to work exactly if nothing has told the stage to end, there is room, and the batch is
ready: it is full, it has waited long enough, or nobody sends any more. So books that refuse everything could
not have these theorems. -/
theorem starts_while_there_is_room (h : Shows limit full t s) (room : s.size < U64.max) :
    t.start ⦃ x => x.1.isSome = true ↔ s.GoesOn ∧ s.batches.length < limit ∧ s.IsReady full ⦄ := by
  apply spec_mono (start_spec h room)
  rintro ⟨x, t'⟩ ⟨_, h2⟩
  change _ ↔ s.Starts limit full
  by_cases hr : s.Starts limit full <;> cases x <;> simp_all [step]

/-- 2. And `next` says so before. -/
theorem next_is_true (h : Shows limit full t s) :
    t.next ⦃ r => r = Next.Start ↔ s.GoesOn ∧ s.batches.length < limit ∧ s.IsReady full ⦄ := next_spec h

/-- 2. Whoever works on a batch can ask how many of its items are not done yet, and gets the true number. -/
theorem items_is_what_is_left {o : Office} (h : Stands limit full o s) {b : Nat} {e : Entry}
    (he : o.entries.lookup b = some e) :
    Entry.impl.items e ⦃ n => n.val = s.items.count (.atWork b) ⦄ := by
  have hb := h.entries b
  rw [he] at hb
  cases ha : s.batch b with
  | none => simp [ha] at hb
  | some a => rw [ha] at hb; simpa [Entry.impl.items] using hb.items

/-- 3. After the end of the stage, whatever is called: no item is taken any more, and no batch gets to work. -/
theorem nothing_starts_after_the_end {o : Office} (h : Stands limit full o s) (hc : s.isClosed = true)
    (cs : List Call) (room : s.size + cs.length ≤ U64.max) :
    o.calls cs ⦃ x => x.2.started = o.started ∧
      x.2.ledger.counts.taken.val = o.ledger.counts.taken.val ⦄ := by
  apply spec_mono (calls_spec cs h room)
  rintro x ⟨_, h2⟩
  have h3 := closed_run (limit := limit) (full := full) (cs.map Call.step) hc
  refine ⟨by rw [h2.started, h.started, h3.2.1], ?_⟩
  rw [h2.shows.each.2.2.2.2.1, h.shows.each.2.2.2.2.1]
  exact h3.2.2

/-- 3. When the last batch has ended after the end of the stage, all that it took is worked, given up,
dropped, unsure or failed, and no result waits. -/
theorem nothing_is_left (h : Shows limit full t s) (hc : s.isClosed = true) (hb : s.batches = []) :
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
