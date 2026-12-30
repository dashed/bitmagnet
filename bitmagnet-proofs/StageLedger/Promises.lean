module
public import StageLedger.Proof.Way
public import StageLedger.Proof.Interval
public import StageLedger.Proof.Capacity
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

section Readings

open bitmagnet_stage_ledger.Interval

private theorem reading (w : Window) :
    Interval.measure w ⦃ r => r = expected w ∧ Checked r.1 r.2 ⦄ := by
  have fits := w.fits
  unfold Interval.measure
  apply spec_bind (every_history _ _ w.prefixCalls (by omega))
  rintro ⟨_, o⟩ ⟨_, _, h⟩
  have length := sizeGrowth w.limit.val w.width.val {} (w.prefixCalls.map Call.step)
  rw [List.length_map, show ({} : Stage).size = 0 from rfl, Nat.zero_add] at length
  apply spec_bind (calls_spec w.more h (by omega))
  rintro ⟨_, o'⟩ ⟨_, h'⟩
  apply (spec_ok _).2
  rw [h.shows.counts, h'.shows.counts]
  exact ⟨rfl, checked _ _ _ _⟩

/-- Two readings per stage, in the given order, agree with the item-by-item specification.
Each stage keeps its earlier ends, reason by reason. Across these readings, earlier unfinished
work plus arrivals equals later unfinished work plus new ends. Items count once for each stage they visit. -/
theorem items_between_readings (ws : List Window) :
    readAll ws ⦃ rows =>
      rows = ws.map expected ∧ (∀ r ∈ rows, Checked r.1 r.2) ∧
      earlier rows + arrived rows = later rows + finished rows ⦄ := by
  induction ws with
  | nil => simp [readAll, spec_ok, earlier, arrived, later, finished]
  | cons w ws ih =>
    rw [readAll]
    apply spec_bind (reading w)
    rintro r ⟨row, paid⟩
    apply spec_bind ih
    rintro rows ⟨matched, kept, total⟩
    refine (spec_ok _).2 ⟨by rw [List.map_cons, row, matched], ?_, ?_⟩
    · intro p present
      rcases List.mem_cons.mp present with eq | inside
      · subst p; exact paid
      · exact kept p inside
    · have h := paid.equal
      simp only [earlier, arrived, later, finished, List.map_cons, List.sum_cons] at total ⊢
      omega

end Readings

/-! ## What that means for books that are those of a stage -/

section Books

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

/-- 1. When a batch has items left and no effect in doubt, the change in the failed and dropped
counts identifies how it was interrupted. The reasons already charged stay put. -/
theorem an_interrupted_remainder {e : Entry} {b : Nat} {a : Batch}
    (h : Shows limit full t s) (he : Of e s b a) (hb : s.batch b = some a)
    (room : s.size < U64.max) (quiet : e.acts = false) (pos : 0 < e.items.val) (how : Ending) :
    t.end e how ⦃ x =>
      let before := t.counts.shown
      let after := x.counts.shown
      ((after.failed = before.failed + e.items.val ∧ after.dropped = before.dropped) ↔ how = .Panicked) ∧
      ((after.dropped = before.dropped + e.items.val ∧ after.failed = before.failed) ↔ how = .Dropped) ∧
      (how = .Panicked ∨ how = .Dropped →
        after.atWork + e.items.val = before.atWork ∧ after.worked = before.worked ∧ after.left = before.left) ⦄ := by
  apply spec_mono (end_spec h he hb how room)
  intro x hx
  have ha := he.acts.symm.trans quiet
  have enough : s.items.count (.atWork b) ≤ s.numbers.atWork := count_le_atWork s.items b
  rw [he.items] at pos
  simp only [hx.counts, h.counts, he.items, step, hb, numbers_finish h.sound hb]
  cases how <;> simp [Ending.meant, ha, fate, Item.isWorked, Nat.sub_add_cancel enough, Nat.ne_of_gt pos]

/-- 1. Ending a batch with a possible side effect clears its remaining work and waiting results.
Only a panic charges the failures. Every other ending counts one abandoned action and marks just
the remaining items unsure, even when none remain. Reasons already counted do not change. -/
theorem an_outstanding_action {e : Entry} {b : Nat} {a : Batch}
    (h : Shows limit full t s) (he : Of e s b a) (hb : s.batch b = some a)
    (room : s.size < U64.max) (active : e.acts = true) (how : Ending) :
    t.end e how ⦃ x =>
      let before := t.counts.shown
      let after := x.counts.shown
      after.atWork + e.items.val = before.atWork ∧ after.worked = before.worked ∧
      after.left = before.left ∧ after.gaveUp = before.gaveUp ∧ after.dropped = before.dropped ∧
      after.waiting + e.waiting.val = before.waiting ∧
      after.resultsDropped = before.resultsDropped + e.waiting.val ∧
      ((after.actsDropped = before.actsDropped ∧ after.failed = before.failed + e.items.val ∧
        after.unsure = before.unsure) ↔ how = .Panicked) ∧
      ((after.actsDropped = before.actsDropped + 1 ∧ after.unsure = before.unsure + e.items.val ∧
        after.failed = before.failed) ↔ how ≠ .Panicked) ⦄ := by
  apply spec_mono (end_spec h he hb how room)
  intro x hx
  have ha := he.acts.symm.trans active
  have enough : s.items.count (.atWork b) ≤ s.numbers.atWork := count_le_atWork s.items b
  have results : s.results.count (.waiting b) ≤ s.numbers.waiting := count_le_waiting s.results b
  simp only [hx.counts, h.counts, he.items, he.waiting, step, hb, numbers_finish h.sound hb]
  cases how <;> simp [Ending.meant, ha, fate, Item.isWorked, Nat.sub_add_cancel enough,
    Nat.sub_add_cancel results, show s.numbers.actsDropped = s.actsDropped from rfl]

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

end Books

/-! ## The loop of a stage ends, and nobody waits for ever

Each theorem is about every history `calls` of new books in which the loop does what `next` says. `Office.Goes` in
`Loop.lean` has these histories, and says what that assumes of the loop. The limit and the size of a batch are
anything but 0, which `Ledger::new` refuses, and there are fewer than 2^64 calls. -/

section Loop

variable {limit size : U64} {t : Ledger} {o o' : Office} {calls : List Call}

private theorem known (hl : 0 < limit.val) (hz : 0 < size.val) (new : Ledger.with_limit limit size = ok t)
    (h : Goes { ledger := t } calls o) (room : calls.length < U64.max) :
    ∃ s, Same limit.val size.val o s ∧ Kept limit.val size.val calls s ∧ s.size ≤ calls.length := by
  obtain ⟨s, h1, h2, h3⟩ := goes_path hl hz (same_new new) h (by simp [Stage.size]; omega)
  exact ⟨s, h1, kept h2, by simpa [Stage.size] using h3⟩

/-- **Nothing panics.** `next` always has an answer. Every call that the loop may make then, and every call of a
task, comes back. The books agree that a batch starts when `next` has said so, and that a task has ended. The code
that calls them panics if they don't. -/
theorem nothing_panics (hl : 0 < limit.val) (hz : 0 < size.val) (new : Ledger.with_limit limit size = ok t)
    (h : Goes { ledger := t } calls o) (room : calls.length < U64.max) :
    ∃ n, o.ledger.next = ok n ∧ ∀ c, c.batch.isSome = true ∨ o.Allows n c →
      ∃ answer o', o.call c = ok (answer, o') ∧ (c.isStart = true ∨ c.isJoin = true → answer = true) := by
  obtain ⟨s, h1, _, h3⟩ := known hl hz new h room
  refine ⟨_, next_eq h1.stands.shows, fun c hc => ?_⟩
  obtain ⟨o', e, _⟩ := call_same h1 c (by omega)
  refine ⟨_, o', e, fun hs => ?_⟩
  have m : c.isStart = true ∨ c.isJoin = true → May limit.val size.val s c := fun hs => by
    refine may h1 hl hz (next_eq h1.stands.shows) (hc.resolve_left ?_)
    cases c <;> simp_all [Call.isStart, Call.isJoin, Call.batch]
  have m := m hs
  cases c <;> simp [Call.isStart, Call.isJoin] at hs
  · simp [Call.step, step, show s.Starts limit.val size.val from m]
  · have m : s.batches.length < s.tasks := m
    have : ¬ s.tasks ≤ s.batches.length := by omega
    simp [Call.step, step, this]

/-- **It is never stuck.** Until the stage ends, the loop can go on at once, or it waits for something that is still
to come: an item or the end of the queue, a task that has ended, or a batch that is still at work. So a stage only
stands still if a batch never ends, or if somebody who can send neither sends nor goes. -/
theorem it_is_never_stuck (hl : 0 < limit.val) (hz : 0 < size.val) (new : Ledger.with_limit limit size = ok t)
    (h : Goes { ledger := t } calls o) (room : calls.length < U64.max) {n : Next} (e : o.ledger.next = ok n) :
    (∃ how, n = .End how) ∨ n = .Start ∨ n = .Close ∨ ∃ w, n = .Wait w ∧
      ((w.is_for_an_item = ok true ∧ Call.nobodySends ∉ calls) ∨
       (w.is_for_a_task = ok true ∧ (o.entries.length < o.ledger.tasks.val ∨ o.entries ≠ []))) := by
  obtain ⟨s, h1, h2, _⟩ := known hl hz new h room
  rw [next_eq h1.stands.shows] at e
  have e : nextOf limit.val size.val s = n := by simpa using e
  cases n with
  | End how => exact .inl ⟨how, rfl⟩
  | Start => exact .inr (.inl rfl)
  | Close => exact .inr (.inr (.inl rfl))
  | Wait w =>
    have f := at_wait h1.stands.shows.sound hl e
    refine .inr (.inr (.inr ⟨w, rfl, ?_⟩))
    rcases f.something with ht | hi
    · refine .inr ⟨by rw [f.task]; simp [ht], ?_⟩
      by_cases hb : o.entries.length < o.ledger.tasks.val
      · exact .inl hb
      · refine .inr fun he => hb ?_
        rw [he, h1.stands.shows.told.tasks]; exact ht
    · refine .inl ⟨by rw [f.item]; simpa using hi, fun hm => ?_⟩
      have := h2.nobody.2 hm; simp [hi.1] at this

/-- Every turn returns the next step and a guard. On a wait the deadline is enabled until first heard,
including while joining tasks. No history admits a second notification. -/
theorem it_hears_its_deadline_at_most_once (hl : 0 < limit.val) (hz : 0 < size.val)
    (new : Ledger.with_limit limit size = ok t) (h : Goes { ledger := t } calls o)
    (room : calls.length < U64.max) :
    (∃ n enabled, o.ledger.next = ok n ∧ o.ledger.turn = ok (n, enabled) ∧
      (enabled = true ↔ Call.timeIsUp ∉ calls)) ∧
    calls.Pairwise (fun later earlier => later = Call.timeIsUp → earlier ≠ Call.timeIsUp) := by
  obtain ⟨s, hs, path, _⟩ := goes_path hl hz (same_new new) h (by simp [Stage.size]; omega)
  have hn := next_eq hs.stands.shows
  refine ⟨⟨_, _, hn, turn_eq hn, ?_⟩, time_once path⟩
  rw [hs.stands.shows.told.isTimeUp, ← (kept path).time]
  simp

/-- **It waits for all that can happen**, so it hears of it. It takes items from the queue whenever a place is free,
and never while all are taken. After `close` it takes them too, to count them. -/
theorem it_waits_for_all_that_can_happen (hl : 0 < limit.val) (hz : 0 < size.val)
    (new : Ledger.with_limit limit size = ok t) (h : Goes { ledger := t } calls o)
    (room : calls.length < U64.max) {w : Wait} (e : o.ledger.next = ok (.Wait w)) :
    (w.is_for_a_task = ok true ↔ joins calls < starts calls) ∧
    (w.is_for_an_item = ok true ↔
      Call.nobodySends ∉ calls ∧ (Call.close ∈ calls ∨ 0 < o.ledger.counts.free.val)) ∧
    (w.is_until_due = ok true ↔
      Call.nobodySends ∉ calls ∧ 0 < o.ledger.counts.filling.val ∧ 0 < o.ledger.counts.free.val) := by
  obtain ⟨s, h1, h2, _⟩ := known hl hz new h room
  rw [next_eq h1.stands.shows] at e
  have f := at_wait h1.stands.shows.sound hl (by simpa using e)
  have hp := h1.stands.shows.places
  have hf : o.ledger.counts.filling.val = s.items.count .filling := h1.stands.shows.each.2.2.2.2.2.1
  have free : s.batches.length < limit.val ↔ 0 < o.ledger.counts.free.val := by omega
  have nobody : s.nobodySends = false ↔ Call.nobodySends ∉ calls := by
    rw [← h2.nobody]; simp
  have := h2.tasks
  refine ⟨?_, ?_, ?_⟩
  · rw [f.task]; simp; omega
  · rw [f.item, ← nobody, ← h2.closed, ← free]; simp
  · rw [f.due, ← nobody, hf, ← free]; simp

/-- **There is always a way to the end**, in which nothing new comes: each batch ends, its task is joined, and
nobody sends any more. So the other theorems speak of histories that there are, and no history leads to a state
that a stage can't leave. -/
theorem there_is_a_way_to_the_end (hl : 0 < limit.val) (hz : 0 < size.val)
    (new : Ledger.with_limit limit size = ok t) (h : Goes { ledger := t } calls o)
    (room : 6 * calls.length + 2 ≤ U64.max) :
    ∃ later o' how, Goes o later o' ∧ o'.ledger.next = ok (.End how) ∧ items later = 0 := by
  obtain ⟨s, h1, _, h3⟩ := known hl hz new h (by omega)
  have := distance_le h1.stands.shows.sound
  exact way hl (5 * s.size + 2) h1 this (by omega)

/-- **It ends.** For the items that came out of its queue, the loop never needs more turns than this, whatever the
tasks do meanwhile. -/
theorem it_ends (hl : 0 < limit.val) (hz : 0 < size.val) (new : Ledger.with_limit limit size = ok t)
    (h : Goes { ledger := t } calls o) (room : calls.length < U64.max) :
    turns calls ≤ 4 * items calls + 3 := by
  obtain ⟨s, h1, h2, _⟩ := known hl hz new h room
  have := h2.few
  have hd : s.isDue.toNat ≤ s.items.count .filling := by
    cases hd : s.isDue with
    | false => exact Nat.zero_le _
    | true => exact h1.stands.shows.sound.due hd
  have := Bool.toNat_le s.isDue
  omega

/-- **It stops soon.** Once the loop has heard that its time is up or that a task has panicked, no batch goes to work
any more. It has one turn for each task and for each item that is still in the queue, and at most three others. -/
theorem it_stops_soon (hl : 0 < limit.val) (hz : 0 < size.val) (new : Ledger.with_limit limit size = ok t)
    (h : Goes { ledger := t } calls o) (told : Call.timeIsUp ∈ calls ∨ Call.taskEnded true ∈ calls)
    {later : List Call} (h' : Goes o later o') (room : calls.length + later.length < U64.max) :
    starts later = 0 ∧ turns later ≤ items later + o.ledger.tasks.val + 3 := by
  obtain ⟨s, h1, h2, h3⟩ := known hl hz new h (by omega)
  obtain ⟨s', _, h4, _⟩ := goes_path hl hz h1 h' (by omega)
  have := few_more h1.stands.shows.sound (told.imp h2.time.2 h2.panicked.2) h4
  rw [h1.stands.shows.told.tasks]
  exact ⟨this.2.2.1, by omega⟩

/-- **At the end nothing is left.** Every batch has ended and every task was joined, so all places are free. Each item
that came out of the queue is in exactly one counter, and so is each result. -/
theorem nothing_is_left_at_the_end (hl : 0 < limit.val) (hz : 0 < size.val)
    (new : Ledger.with_limit limit size = ok t) (h : Goes { ledger := t } calls o)
    (room : calls.length < U64.max) {how : Ended} (e : o.ledger.next = ok (.End how)) :
    let c := o.ledger.counts
    o.entries = [] ∧ joins calls = starts calls ∧ Call.nobodySends ∈ calls ∧
    c.free = limit ∧ c.filling.val = 0 ∧ c.at_work.val = 0 ∧ c.waiting.val = 0 ∧
    items calls = c.worked.val + c.gave_up.val + c.dropped.val + c.unsure.val + c.failed.val + c.queue_dropped.val ∧
    c.found.val = c.handed_on.val + c.refused.val + c.results_dropped.val := by
  obtain ⟨s, h1, h2, _⟩ := known hl hz new h room
  rw [next_eq h1.stands.shows] at e
  have ⟨⟨e1, e2, e3⟩, _⟩ := at_end (by simpa using e : nextOf limit.val size.val s = .End how)
  have hs := h1.stands.shows.sound
  have hb : s.batches = [] := List.length_eq_zero_iff.1 (by have := hs.tasks; omega)
  have he : o.entries = [] := List.length_eq_zero_iff.1 (by rw [h1.length, hb]; rfl)
  have hp := h1.stands.shows.places
  have each := h1.stands.shows.each
  have ⟨i1, i2⟩ := Stage.idle hs hb
  have ⟨n1, n2, _⟩ := numbers_sum s
  have i1 : s.numbers.atWork = 0 := i1
  have i2 : s.numbers.waiting = 0 := i2
  have i3 : s.numbers.filling = 0 := e2
  have i4 : s.numbers.taken + s.numbers.queueDropped = items calls := h2.all
  have := h2.tasks
  refine ⟨he, by omega, h2.nobody.1 e1, ?_, by omega, by omega, by omega, by omega, by omega⟩
  rw [hb] at hp
  exact UScalar.eq_of_val_eq (by simpa using hp)

/-- **It says truly how it ended.** `Panicked` exactly if a task has panicked, `TimeIsUp` exactly if none has and the
time was up before the end, and `Done` exactly if neither has happened. Then the queue was never closed by the loop,
and no item was dropped from it. -/
theorem it_says_how_it_ended (hl : 0 < limit.val) (hz : 0 < size.val)
    (new : Ledger.with_limit limit size = ok t) (h : Goes { ledger := t } calls o)
    (room : calls.length < U64.max) {how : Ended} (e : o.ledger.next = ok (.End how)) :
    (how = .Panicked ↔ Call.taskEnded true ∈ calls) ∧
    (how = .TimeIsUp ↔ Call.taskEnded true ∉ calls ∧ Call.timeIsUp ∈ calls) ∧
    (how = .Done ↔ Call.taskEnded true ∉ calls ∧ Call.timeIsUp ∉ calls) ∧
    (how = .Done → Call.close ∉ calls ∧ o.ledger.counts.queue_dropped.val = 0) := by
  obtain ⟨s, h1, h2, _⟩ := known hl hz new h room
  rw [next_eq h1.stands.shows] at e
  have ⟨_, e1⟩ := at_end (by simpa using e : nextOf limit.val size.val s = .End how)
  have hq : o.ledger.counts.queue_dropped.val = s.queueDropped := h1.stands.shows.each.2.2.2.2.2.2.2.2.2.2.2.2.2.2.1
  have why := h2.why; have dropped := h2.dropped
  rw [← h2.panicked, ← h2.time, ← h2.closed, hq, e1]
  unfold howEnded
  cases h3 : s.hasPanicked <;> cases h4 : s.isTimeUp <;> cases h5 : s.isClosed <;> simp_all

/-- **No batch is larger than it may be.** With the limit on batches, that bounds what a stage holds, however full its
queue is. -/
theorem no_batch_is_too_large (hl : 0 < limit.val) (hz : 0 < size.val) (new : Ledger.with_limit limit size = ok t)
    (h : Goes { ledger := t } calls o) (room : calls.length < U64.max) :
    o.entries.length ≤ limit.val ∧ o.ledger.counts.filling.val ≤ size.val ∧
      ∀ b e, o.entries.lookup b = some e → e.items.val ≤ size.val := by
  obtain ⟨s, h1, h2, _⟩ := known hl hz new h room
  refine ⟨by rw [h1.length]; exact h1.stands.shows.sound.room, ?_, fun b e he => ?_⟩
  · have hf : o.ledger.counts.filling.val = s.items.count .filling := h1.stands.shows.each.2.2.2.2.2.1
    rw [hf]; exact h2.filling
  · rcases h1.stands.at b with ⟨e1, _⟩ | ⟨e', a, e1, _, this⟩
    · rw [e1] at he; cases he
    · rw [e1] at he; cases he; rw [this.items]; exact h2.batch b

/-- **All unfinished items fit.** At every prefix, each item taken is still filling, at work or in one exit
counter. The two unfinished counts together fit the stage's places, even while the next batch fills.
The product is in natural numbers, so it need not fit in a machine word. -/
theorem unfinished_items_fit (hl : 0 < limit.val) (hz : 0 < size.val)
    (new : Ledger.with_limit limit size = ok t) (h : Goes { ledger := t } calls o)
    (room : calls.length < U64.max) :
    let c := o.ledger.counts
    items calls = c.filling.val + c.at_work.val + c.worked.val + c.gave_up.val + c.dropped.val +
      c.unsure.val + c.failed.val + c.queue_dropped.val ∧
    c.filling.val + c.at_work.val ≤ limit.val * size.val := by
  obtain ⟨s, same, path, _⟩ := goes_path hl hz (same_new new) h (by simp [Stage.size]; omega)
  have shown := same.stands.shows
  have bound := held_in_places path
  have taken : s.numbers.taken + s.numbers.queueDropped = items calls := (kept path).all
  have each := shown.each
  have hf : s.numbers.filling = s.items.count .filling := rfl
  have hw : s.numbers.atWork = s.items.countP Item.isAtWork := rfl
  have sum := (numbers_sum s).1
  exact ⟨by omega, by omega⟩

end Loop

end bitmagnet_stage_ledger
