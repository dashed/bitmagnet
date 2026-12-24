module
public import StageLedger.Translated
public import StageLedger.Proof.Histories
/-! What each function of the translated code does, beside the stage of `Spec.lean`. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet.Stage

namespace bitmagnet_stage_ledger

/-- What the counters show, as plain numbers. -/
def Counts.shown (c : Counts) : Numbers where
  taken := c.taken.val
  filling := c.filling.val
  atWork := c.at_work.val
  worked := c.worked.val
  gaveUp := c.gave_up.val
  dropped := c.dropped.val
  unsure := c.unsure.val
  failed := c.failed.val
  queueDropped := c.queue_dropped.val
  found := c.found.val
  waiting := c.waiting.val
  handedOn := c.handed_on.val
  refused := c.refused.val
  resultsDropped := c.results_dropped.val
  actsDropped := c.acts_dropped.val

/-- The books `t` are those of the stage `s`. -/
structure Shows (limit : Nat) (t : Ledger) (s : Stage) : Prop where
  sound : s.Sound limit
  counts : t.counts.shown = s.numbers
  batches : t.batches.val = s.batches.length
  limit : t.limit.val = limit
  closed : t.is_closed = s.isClosed

/-- `e` is the entry of the batch `b`, about whose items a side effect runs if `acts`. -/
structure Of (e : Entry) (s : Stage) (b : Nat) (acts : Bool) : Prop where
  acts : e.acts = acts
  items : e.items.val = s.items.count (.atWork b)
  waiting : e.waiting.val = s.results.count (.waiting b)

variable {limit : Nat} {t : Ledger} {s : Stage} {e : Entry} {b : Nat} {a : Bool}

/-- Each counter by itself, for `omega`. -/
theorem Shows.each (h : Shows limit t s) :
    t.counts.taken.val = s.numbers.taken ∧ t.counts.filling.val = s.numbers.filling ∧
    t.counts.at_work.val = s.numbers.atWork ∧ t.counts.worked.val = s.numbers.worked ∧
    t.counts.gave_up.val = s.numbers.gaveUp ∧ t.counts.dropped.val = s.numbers.dropped ∧
    t.counts.unsure.val = s.numbers.unsure ∧ t.counts.failed.val = s.numbers.failed ∧
    t.counts.queue_dropped.val = s.numbers.queueDropped ∧ t.counts.found.val = s.numbers.found ∧
    t.counts.waiting.val = s.numbers.waiting ∧ t.counts.handed_on.val = s.numbers.handedOn ∧
    t.counts.refused.val = s.numbers.refused ∧
    t.counts.results_dropped.val = s.numbers.resultsDropped ∧
    t.counts.acts_dropped.val = s.numbers.actsDropped := by
  have := h.counts
  rw [← this]; exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

theorem take_spec (h : Shows limit t s) (room : s.size < U64.max) :
    t.take ⦃ x => x.1 = (s.step limit .take).1 ∧ Shows limit x.2 (s.step limit .take).2 ⦄ := by
  sorry

end bitmagnet_stage_ledger
