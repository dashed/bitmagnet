module
public import StageLedger.Translated
public import StageLedger.Proof.Histories
/-! What each function of the translated code does, beside the stage of `Spec.lean`. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet.Stage Bitmagnet.Stage.Stage

namespace bitmagnet_stage_ledger

/-- What the counters show, as plain numbers. -/
def Counts.shown (c : Counts) : Numbers where
  working := c.working.val
  heldBack := c.held_back.val
  handingOn := c.handing_on.val
  worksEnded := c.works_ended.val
  taken := c.taken.val
  filling := c.filling.val
  atWork := c.at_work.val
  worked := c.worked.val
  wentOn := c.went_on.val
  left := fun reason => (c.left.val[reason]!).val
  unexplained := c.unexplained.val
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

/-- What the loop of the stage `s` has told the books `t`, and how many items are a full batch. -/
structure Told (full : Nat) (t : Ledger) (s : Stage) : Prop where
  size : t.size.val = full
  tasks : t.tasks.val = s.tasks
  nobodySends : t.nobody_sends = s.nobodySends
  isDue : t.is_due = s.isDue
  isTimeUp : t.is_time_up = s.isTimeUp
  hasPanicked : t.has_panicked = s.hasPanicked

/-- The books `t` are those of the stage `s`. -/
structure Shows (limit full : Nat) (t : Ledger) (s : Stage) : Prop where
  sound : s.Sound limit
  counts : t.counts.shown = s.numbers
  /-- Each batch at work has a place, and the others are free. -/
  places : t.counts.free.val + s.batches.length = limit
  limit : t.limit.val = limit
  closed : t.is_closed = s.isClosed
  told : Told full t s

/-- The code's name for what a place does, in the words of the specification. -/
def Place.meant : Place → Bitmagnet.Stage.Place
  | .Works => .works
  | .HeldBack => .heldBack
  | .HandsOn => .handsOn

/-- `e` is the entry of the batch `b`, and `x` is what goes on with it. -/
structure Of (e : Entry) (s : Stage) (b : Nat) (x : Batch) : Prop where
  acts : e.acts = x.acts
  place : e.place.meant = x.place
  items : e.items.val = s.items.count (.atWork b)
  waiting : e.waiting.val = s.results.count (.waiting b)

variable {limit full : Nat} {t : Ledger} {s : Stage} {e : Entry} {b : Nat} {a : Batch}

/-- Each counter by itself, for `omega`. -/
theorem Shows.each (h : Shows limit full t s) :
    t.counts.working.val = s.numbers.working ∧ t.counts.held_back.val = s.numbers.heldBack ∧
    t.counts.handing_on.val = s.numbers.handingOn ∧
    t.counts.works_ended.val = s.numbers.worksEnded ∧
    t.counts.taken.val = s.numbers.taken ∧ t.counts.filling.val = s.numbers.filling ∧
    t.counts.at_work.val = s.numbers.atWork ∧ t.counts.worked.val = s.numbers.worked ∧
    t.counts.went_on.val = s.numbers.wentOn ∧ t.counts.unexplained.val = s.numbers.unexplained ∧
    t.counts.gave_up.val = s.numbers.gaveUp ∧ t.counts.dropped.val = s.numbers.dropped ∧
    t.counts.unsure.val = s.numbers.unsure ∧ t.counts.failed.val = s.numbers.failed ∧
    t.counts.queue_dropped.val = s.numbers.queueDropped ∧ t.counts.found.val = s.numbers.found ∧
    t.counts.waiting.val = s.numbers.waiting ∧ t.counts.handed_on.val = s.numbers.handedOn ∧
    t.counts.refused.val = s.numbers.refused ∧
    t.counts.results_dropped.val = s.numbers.resultsDropped ∧
    t.counts.acts_dropped.val = s.numbers.actsDropped := by
  have := h.counts
  rw [← this]; exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

/-- And those by their reason. -/
theorem Shows.reason (h : Shows limit full t s) (r : Nat) : (t.counts.left.val[r]!).val = s.numbers.left r :=
  congrFun (congrArg Numbers.left h.counts) r

/-- The code's name for the end of a batch, in the words of the specification. -/
def Ending.meant : Ending → Bitmagnet.Stage.Ending
  | .Left reason => .left reason.val
  | .WentOn => .wentOn
  | .GaveUp => .gaveUp
  | .Dropped => .dropped
  | .Panicked => .panicked

def HandedOn.isTaken : HandedOn → Bool
  | .Taken => true
  | .Refused => false

/-- New books know no reason yet. -/
theorem no_reasons (r : Nat) : ((Array.repeat 8#usize 0#u64).val[r]!).val = 0 := by
  match r with
  | 0 | 1 | 2 | 3 | 4 | 5 | 6 | 7 => first | rfl | simp [Array.repeat]
  | n + 8 => first | rfl | simp [Array.repeat, List.getElem!_eq_getElem?_getD]

theorem with_limit_spec (n m : U64) : Ledger.with_limit n m ⦃ t => Shows n.val m.val t {} ⦄ := by
  unfold Ledger.with_limit
  refine (spec_ok _).2 ?_
  refine ⟨sound_new _, ?_, rfl, rfl, rfl, ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩⟩
  simp only [Counts.shown, numbers, Numbers.mk.injEq]
  refine ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, funext fun r => ?_, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl,
    rfl, rfl, rfl, rfl⟩
  rw [no_reasons]; simp

/-- The loop has told the books nothing new. -/
theorem Told.keep {t' : Ledger} {s' : Stage} (h : Told full t s) (h1 : t'.size = t.size ∧ t'.tasks = t.tasks ∧
    t'.nobody_sends = t.nobody_sends ∧ t'.is_due = t.is_due ∧ t'.is_time_up = t.is_time_up ∧
    t'.has_panicked = t.has_panicked) (h2 : s'.tasks = s.tasks ∧ s'.nobodySends = s.nobodySends ∧
    s'.isDue = s.isDue ∧ s'.isTimeUp = s.isTimeUp ∧ s'.hasPanicked = s.hasPanicked) : Told full t' s' := by
  obtain ⟨a1, a2, a3, a4, a5, a6⟩ := h1
  obtain ⟨b1, b2, b3, b4, b5⟩ := h2
  exact ⟨by rw [a1]; exact h.size, by rw [a2, b1]; exact h.tasks, by rw [a3, b2]; exact h.nobodySends,
    by rw [a4, b3]; exact h.isDue, by rw [a5, b4]; exact h.isTimeUp, by rw [a6, b5]; exact h.hasPanicked⟩

/-- A batch does something else, and the books of the stage show that. -/
theorem Shows.put {t' : Ledger} {y : Batch} (h : Shows limit full t s)
    (hc : t'.counts.shown = (s.put b y).numbers) (hf : t'.counts.free = t.counts.free)
    (hl : t'.limit = t.limit) (hd : t'.is_closed = t.is_closed)
    (hk : t'.size = t.size ∧ t'.tasks = t.tasks ∧ t'.nobody_sends = t.nobody_sends ∧ t'.is_due = t.is_due ∧
      t'.is_time_up = t.is_time_up ∧ t'.has_panicked = t.has_panicked) : Shows limit full t' (s.put b y) :=
  ⟨sound_put h.sound _ _, hc, by rw [hf]; simpa [Stage.put] using h.places, by rw [hl]; exact h.limit,
    by rw [hd]; exact h.closed, h.told.keep hk ⟨rfl, rfl, rfl, rfl, rfl⟩⟩

end bitmagnet_stage_ledger
