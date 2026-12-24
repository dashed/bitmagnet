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

/-- The code's name for the end of a batch, in the words of the specification. -/
def Ending.meant : Ending → Bitmagnet.Stage.Ending
  | .Worked => .worked
  | .GaveUp => .gaveUp
  | .Dropped => .dropped
  | .Panicked => .panicked

def HandedOn.isTaken : HandedOn → Bool
  | .Taken => true
  | .Refused => false

theorem with_limit_spec (n : U64) : Ledger.with_limit n ⦃ t => Shows n.val t {} ⦄ := by
  have zero : Counts.Insts.CoreDefaultDefault.default ⦃ c => c.shown = numbers {} ⦄ := by
    unfold Counts.Insts.CoreDefaultDefault.default
    refine (spec_ok _).2 ?_
    rfl
  unfold Ledger.with_limit
  apply spec_bind zero
  intro c hc
  refine (spec_ok _).2 ?_
  exact ⟨sound_new _, hc, rfl, rfl, rfl⟩

theorem has_room_spec (h : Shows limit t s) :
    t.has_room ⦃ r => r = decide (¬(s.isClosed = true ∨ limit ≤ s.batches.length)) ⦄ := by
  unfold Ledger.has_room
  have h1 := h.batches; have h2 := h.limit; have h3 := h.closed
  cases hc : t.is_closed <;> simp [← h3, hc, ← h1, ← h2]

theorem take_spec (h : Shows limit t s) (room : s.size < U64.max) :
    t.take ⦃ x => x.1 = (s.step limit .take).1 ∧ Shows limit x.2 (s.step limit .take).2 ⦄ := by
  have ⟨n1, n2, n3⟩ := numbers_sum s
  have c := h.each
  have hs := sound_step h.sound .take
  unfold Ledger.take
  cases hc : t.is_closed
  · have hc' : s.isClosed = false := by rw [← h.closed, hc]
    simp only [Bool.false_eq_true, ite_false]
    step as ⟨i, hi⟩
    step as ⟨j, hj⟩
    refine ⟨by simp [step, hc'], hs, ?_, by simpa [step, hc'] using h.batches, h.limit,
      by simp [step, hc']⟩
    rw [numbers_take hc', ← h.counts]
    simp [Counts.shown, hi, hj]
  · have hc' : s.isClosed = true := by rw [← h.closed, hc]
    simp only [ite_true]
    step as ⟨i, hi⟩
    refine ⟨by simp [step, hc'], hs, ?_, by simpa [step, hc'] using h.batches, h.limit,
      by simp [step, hc']⟩
    rw [numbers_take_closed hc', ← h.counts]
    simp [Counts.shown, hi]

/-- `start` gives the entry of a new batch if there is room, and nothing otherwise. -/
theorem start_spec (h : Shows limit t s) :
    t.start ⦃ x => Shows limit x.2 (s.step limit .start).2 ∧
      match x.1 with
      | none => (s.step limit .start).1 = false ∧ x.2 = t
      | some e => (s.step limit .start).1 = true ∧ Of e (s.step limit .start).2 s.started false ⦄ := by
  have ⟨n1, n2, n3⟩ := numbers_sum s
  have c := h.each
  have hs := sound_step h.sound .start
  unfold Ledger.start
  apply spec_bind (has_room_spec h)
  rintro r rfl
  by_cases hr : s.isClosed = true ∨ limit ≤ s.batches.length
  · simp only [hr, not_true_eq_false, decide_false, Bool.false_eq_true, ite_false, spec_ok, step, ite_true]
    exact ⟨h, trivial, trivial⟩
  · have hb := h.batches; have hl := h.limit
    simp only [hr, not_false_eq_true, decide_true, ite_true]
    step as ⟨i, hi⟩
    step as ⟨j, hj⟩
    refine ⟨⟨hs, ?_, by simp [step, hr, hj, hb], h.limit, by simp [step, hr, h.closed]⟩,
      by simp [step, hr], rfl, ?_, ?_⟩
    · rw [numbers_start hr, ← h.counts]
      simp [Counts.shown, hi]
    · have := h.sound.noItems _ (acts_new h.sound)
      simp only [step, hr, ite_false, items_of_new, this, ite_true, Nat.zero_add]
      exact c.2.1
    · have := h.sound.noResults _ (acts_new h.sound)
      simp [step, hr, this]

theorem find_spec (h : Shows limit t s) (he : Of e s b a) (hb : s.acts b = some a)
    (room : s.size < U64.max) :
    t.find e ⦃ x => Shows limit x.1 (s.step limit (.find b)).2 ∧
      Of x.2 (s.step limit (.find b)).2 b a ⦄ := by
  have ⟨n1, n2, n3⟩ := numbers_sum s
  have c := h.each
  have hw := he.waiting
  have hle := count_le_waiting s.results b
  have hn : s.numbers.waiting = s.results.countP Found.isWaiting := rfl
  have hs := sound_step h.sound (.find b)
  unfold Ledger.find
  step as ⟨i, hi⟩
  step as ⟨j, hj⟩
  step as ⟨k, hk⟩
  refine ⟨⟨hs, ?_, by simpa [step, hb] using h.batches, h.limit, by simpa [step, hb] using h.closed⟩,
    he.acts, by simpa [step, hb] using he.items, ?_⟩
  · simp only [step, hb]
    rw [numbers_find, ← h.counts]
    simp [Counts.shown, hj, hk]
  · simp [step, hb, hi, hw]

theorem act_spec (h : Shows limit t s) (he : Of e s b a) (hb : s.acts b = some a) :
    e.act ⦃ x => Shows limit t (s.step limit (.act b)).2 ∧ Of x (s.step limit (.act b)).2 b true ⦄ := by
  have hs := sound_step h.sound (.act b)
  unfold Entry.act
  refine (spec_ok _).2 ?_
  simp only [step, hb] at hs ⊢
  exact ⟨⟨hs, h.counts, by simpa using h.batches, h.limit, h.closed⟩, rfl, he.items, he.waiting⟩

theorem has_acted_spec (h : Shows limit t s) (he : Of e s b a) (hb : s.acts b = some a) :
    e.has_acted ⦃ x => Shows limit t (s.step limit (.hasActed b)).2 ∧
      Of x (s.step limit (.hasActed b)).2 b false ⦄ := by
  have hs := sound_step h.sound (.hasActed b)
  unfold Entry.has_acted
  refine (spec_ok _).2 ?_
  simp only [step, hb] at hs ⊢
  exact ⟨⟨hs, h.counts, by simpa using h.batches, h.limit, h.closed⟩, rfl, he.items, he.waiting⟩

theorem hand_on_spec (h : Shows limit t s) (he : Of e s b a) (hb : s.acts b = some a) (how : HandedOn) :
    t.hand_on e how ⦃ x => x.1 = (s.step limit (.handOn b how.isTaken)).1 ∧
      Shows limit x.2.1 (s.step limit (.handOn b how.isTaken)).2 ∧
      Of x.2.2 (s.step limit (.handOn b how.isTaken)).2 b a ⦄ := by
  have ⟨n1, n2, n3⟩ := numbers_sum s
  have c := h.each
  have hw := he.waiting
  have hle := count_le_waiting s.results b
  have hn : s.numbers.waiting = s.results.countP Found.isWaiting := rfl
  have hs := sound_step h.sound (.handOn b how.isTaken)
  unfold Ledger.hand_on
  by_cases h0 : e.waiting = 0#u64
  · have hz : s.results.count (.waiting b) = 0 := by rw [← hw, h0]; rfl
    simp only [h0, ite_true, spec_ok, step, hb, hz]
    exact ⟨trivial, h, he⟩
  · have hz : ¬ s.results.count (.waiting b) = 0 := by rw [← hw]; intro h'; exact h0 (by scalar_tac)
    have hx (x : Found) (hx : x.isWaiting = false) := results_of_same (n := 1) hx (Nat.pos_of_ne_zero hz)
    simp only [h0, ite_false]
    step as ⟨i, hi⟩
    step as ⟨j, hj⟩
    cases how <;> simp only [HandedOn.isTaken] at hs ⊢ <;> step as ⟨k, hk⟩ <;>
      refine ⟨by simp [step, hb, hz], ⟨hs, ?_, by simpa [step, hb, hz] using h.batches, h.limit,
        by simpa [step, hb, hz] using h.closed⟩, he.acts, by simpa [step, hb, hz] using he.items, ?_⟩
    · rw [step_handOn hb hz, numbers_handOn true (Nat.pos_of_ne_zero hz), ← h.counts]
      simp [Counts.shown]; omega
    · simp only [step, hb, hz, ite_false, ite_true]
      rw [hx _ rfl]; omega
    · rw [step_handOn hb hz, numbers_handOn false (Nat.pos_of_ne_zero hz), ← h.counts]
      simp [Counts.shown]; omega
    · simp only [step, hb, hz, ite_false]
      rw [hx _ rfl]; omega

theorem done_spec (h : Shows limit t s) (he : Of e s b a) (hb : s.acts b = some a) (n : U64) :
    t.done e n ⦃ x => x.1 = (s.step limit (.done b n.val)).1 ∧
      Shows limit x.2.1 (s.step limit (.done b n.val)).2 ∧
      Of x.2.2 (s.step limit (.done b n.val)).2 b a ⦄ := by
  have ⟨n1, n2, n3⟩ := numbers_sum s
  have c := h.each
  have hi := he.items
  have hle := count_le_atWork s.items b
  have hn : s.numbers.atWork = s.items.countP Item.isAtWork := rfl
  have hs := sound_step h.sound (.done b n.val)
  have ht : t.counts.taken.val ≤ U64.max := by scalar_tac
  unfold Ledger.done
  by_cases h0 : s.items.count (.atWork b) < n.val
  · have : n > e.items := by scalar_tac
    simp only [this, ite_true, spec_ok, step, hb, h0]
    exact ⟨trivial, h, he⟩
  · have : ¬ n > e.items := by scalar_tac
    simp only [this, ite_false]
    step as ⟨i, hi⟩
    step as ⟨j, hj⟩
    step as ⟨k, hk⟩
    refine ⟨by simp [step, hb, h0], ⟨hs, ?_, by simpa [step, hb, h0] using h.batches, h.limit,
      by simpa [step, hb, h0] using h.closed⟩, he.acts, ?_, by simpa [step, hb, h0] using he.waiting⟩
    · simp only [step, hb, h0, ite_false]
      rw [numbers_done (by omega), ← h.counts]
      simp [Counts.shown]; omega
    · simp only [step, hb, h0, ite_false]
      rw [items_of_same rfl (by omega)]; omega

theorem end_spec (h : Shows limit t s) (he : Of e s b a) (hb : s.acts b = some a) (how : Ending)
    (room : s.size < U64.max) :
    t.end e how ⦃ x => Shows limit x (s.step limit (.finish b how.meant)).2 ⦄ := by
  have ⟨n1, n2, n3⟩ := numbers_sum s
  have c := h.each
  have hi := he.items
  have hw := he.waiting
  have ha := he.acts
  have hle := count_le_atWork s.items b
  have hle' := count_le_waiting s.results b
  have hn : s.numbers.atWork = s.items.countP Item.isAtWork := rfl
  have hn' : s.numbers.waiting = s.results.countP Found.isWaiting := rfl
  have hd : s.numbers.actsDropped = s.actsDropped := rfl
  have hs := sound_step h.sound (.finish b how.meant)
  have hl := length_filter_batch h.sound hb
  have hp := h.batches
  unfold Ledger.end
  step as ⟨i, hi⟩
  step as ⟨j, hj⟩
  step as ⟨k, hk⟩
  step as ⟨l, hl⟩
  cases how <;> cases a <;> simp only [ha, Ending.meant, Bool.false_eq_true, ite_false, ite_true] at hs ⊢ <;>
    (repeat (step as ⟨m, hm⟩)) <;>
    refine ⟨hs, ?_, by simp only [step, hb]; omega, h.limit, by simpa [step, hb] using h.closed⟩ <;>
    simp only [step, hb] <;> rw [numbers_finish, ← h.counts] <;> simp [Counts.shown, fate] <;> omega

theorem close_spec (h : Shows limit t s) :
    t.close ⦃ x => Shows limit x (s.step limit .close).2 ⦄ := by
  have ⟨n1, n2, n3⟩ := numbers_sum s
  have c := h.each
  have hs := sound_step h.sound .close
  unfold Ledger.close
  step as ⟨i, hi⟩
  refine ⟨hs, ?_, by simpa [step] using h.batches, h.limit, by simp [step]⟩
  rw [numbers_close, ← h.counts]
  simp [Counts.shown, hi]

end bitmagnet_stage_ledger
