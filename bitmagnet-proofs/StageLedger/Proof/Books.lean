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
  /-- Each batch at work has a place, and the others are free. -/
  places : t.counts.free.val + s.batches.length = limit
  limit : t.limit.val = limit
  closed : t.is_closed = s.isClosed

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

variable {limit : Nat} {t : Ledger} {s : Stage} {e : Entry} {b : Nat} {a : Batch}

/-- Each counter by itself, for `omega`. -/
theorem Shows.each (h : Shows limit t s) :
    t.counts.working.val = s.numbers.working ∧ t.counts.held_back.val = s.numbers.heldBack ∧
    t.counts.handing_on.val = s.numbers.handingOn ∧
    t.counts.works_ended.val = s.numbers.worksEnded ∧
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
  rw [← this]; exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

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
  exact ⟨sound_new _, by rw [← hc]; rfl, rfl, rfl, rfl⟩

theorem has_room_spec (h : Shows limit t s) :
    t.has_room ⦃ r => r = decide (¬(s.isClosed = true ∨ limit ≤ s.batches.length)) ⦄ := by
  unfold Ledger.has_room
  have h1 := h.places; have h2 := h.closed
  cases hc : t.is_closed
  · have : (0#u64 < t.counts.free) ↔ ¬ limit ≤ s.batches.length := by
      constructor
      · intro h3; scalar_tac
      · intro h3; scalar_tac
    simp [← h2, hc, this]
  · simp [← h2, hc]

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
    refine ⟨by simp [step, hc'], hs, ?_, by simpa [step, hc'] using h.places, h.limit,
      by simp [step, hc']⟩
    rw [numbers_take hc', ← h.counts]
    simp [Counts.shown, hi, hj]
  · have hc' : s.isClosed = true := by rw [← h.closed, hc]
    simp only [ite_true]
    step as ⟨i, hi⟩
    refine ⟨by simp [step, hc'], hs, ?_, by simpa [step, hc'] using h.places, h.limit,
      by simp [step, hc']⟩
    rw [numbers_take_closed hc', ← h.counts]
    simp [Counts.shown, hi]

/-- `start` gives the entry of a new batch if there is room, and nothing otherwise. -/
theorem start_spec (h : Shows limit t s) :
    t.start ⦃ x => Shows limit x.2 (s.step limit .start).2 ∧
      match x.1 with
      | none => (s.step limit .start).1 = false ∧ x.2 = t
      | some e => (s.step limit .start).1 = true ∧ Of e (s.step limit .start).2 s.started {} ⦄ := by
  have ⟨n1, n2, n3⟩ := numbers_sum s
  have c := h.each
  have hs := sound_step h.sound .start
  unfold Ledger.start
  apply spec_bind (has_room_spec h)
  rintro r rfl
  by_cases hr : s.isClosed = true ∨ limit ≤ s.batches.length
  · simp only [hr, not_true_eq_false, decide_false, Bool.false_eq_true, ite_false, spec_ok, step, ite_true]
    exact ⟨h, trivial, trivial⟩
  · have hb := h.places; have hl := h.limit
    simp only [hr, not_false_eq_true, decide_true, ite_true]
    have hp := places_sum h.sound
    have hg := h.sound.begun
    step as ⟨i, hi⟩
    step as ⟨j, hj⟩
    step as ⟨k, hk⟩
    refine ⟨⟨hs, ?_, by simp only [step, hr, ite_false, List.length_cons]; omega, h.limit,
      by simp [step, hr, h.closed]⟩, by simp [step, hr], rfl, rfl, ?_, ?_⟩
    · rw [numbers_start hr, ← h.counts]
      simp [Counts.shown, hi, hk]
    · have := h.sound.noItems _ (batch_new h.sound)
      simp only [step, hr, ite_false, items_of_new, this, ite_true, Nat.zero_add]
      exact c.2.2.2.2.2.1
    · have := h.sound.noResults _ (batch_new h.sound)
      simp [step, hr, this]

theorem find_spec (h : Shows limit t s) (he : Of e s b a) (hb : s.batch b = some a)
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
  refine ⟨⟨hs, ?_, by simpa [step, hb] using h.places, h.limit, by simpa [step, hb] using h.closed⟩,
    he.acts, he.place, by simpa [step, hb] using he.items, ?_⟩
  · simp only [step, hb]
    rw [numbers_find, ← h.counts]
    simp [Counts.shown, hj, hk]
  · simp [step, hb, hi, hw]

/-- A batch does something else, and the books of the stage show that. -/
theorem Shows.put {t' : Ledger} {y : Batch} (h : Shows limit t s)
    (hc : t'.counts.shown = (s.put b y).numbers) (hf : t'.counts.free = t.counts.free)
    (hl : t'.limit = t.limit) (hd : t'.is_closed = t.is_closed) : Shows limit t' (s.put b y) :=
  ⟨sound_put h.sound _ _, hc, by rw [hf]; simpa [Stage.put] using h.places, by rw [hl]; exact h.limit,
    by rw [hd]; exact h.closed⟩

theorem act_spec (h : Shows limit t s) (he : Of e s b a) (hb : s.batch b = some a) :
    e.act ⦃ x => Shows limit t (s.step limit (.act b)).2 ∧
      Of x (s.step limit (.act b)).2 b { a with acts := true } ⦄ := by
  unfold Entry.act
  refine (spec_ok _).2 ?_
  simp only [step, hb]
  refine ⟨h.put ?_ rfl rfl rfl, rfl, he.place, he.items, he.waiting⟩
  rw [numbers_put h.sound hb, h.counts]
  cases a.place <;> simp

theorem has_acted_spec (h : Shows limit t s) (he : Of e s b a) (hb : s.batch b = some a) :
    e.has_acted ⦃ x => Shows limit t (s.step limit (.hasActed b)).2 ∧
      Of x (s.step limit (.hasActed b)).2 b { a with acts := false } ⦄ := by
  unfold Entry.has_acted
  refine (spec_ok _).2 ?_
  simp only [step, hb]
  refine ⟨h.put ?_ rfl rfl rfl, rfl, he.place, he.items, he.waiting⟩
  rw [numbers_put h.sound hb, h.counts]
  cases a.place <;> simp

theorem hold_back_spec (h : Shows limit t s) (he : Of e s b a) (hb : s.batch b = some a)
    (room : s.size < U64.max) :
    t.hold_back e ⦃ x => Shows limit x.1 (s.step limit (.holdBack b)).2 ∧
      Of x.2 (s.step limit (.holdBack b)).2 b
        { a with place := if a.place = .works then .heldBack else a.place } ⦄ := by
  have ⟨n1, n2, n3⟩ := numbers_sum s
  have hp := places_sum h.sound
  have c := h.each
  have hx := he.place
  have hw := countP_put (y := { a with place := .heldBack }) (fun x => x.place = .works) h.sound hb
  have hn : s.numbers.working = s.batches.countP fun x => x.2.place = .works := rfl
  have hr := h.places; have hl := h.limit; have hg := h.sound.begun
  unfold Ledger.hold_back
  simp only [step, hb]
  cases hq : e.place <;> simp only [hq, Place.meant] at hx <;> simp only [← hx, reduceCtorEq, ite_true, ite_false]
  · simp [← hx] at hw
    step as ⟨i, hi⟩
    step as ⟨j, hj⟩
    refine ⟨h.put ?_ rfl rfl rfl, he.acts, rfl, he.items, he.waiting⟩
    rw [numbers_put h.sound hb, ← h.counts]
    simp [Counts.shown, ← hx]
    omega
  all_goals
    refine (spec_ok _).2 ⟨h.put ?_ rfl rfl rfl, he.acts, by simp [hq, Place.meant], he.items, he.waiting⟩
    rw [numbers_put h.sound hb, h.counts]
    simp [← hx]

theorem go_on_spec (h : Shows limit t s) (he : Of e s b a) (hb : s.batch b = some a)
    (room : s.size < U64.max) :
    t.go_on e ⦃ x => Shows limit x.1 (s.step limit (.goOn b)).2 ∧
      Of x.2 (s.step limit (.goOn b)).2 b
        { a with place := if a.place = .heldBack then .works else a.place } ⦄ := by
  have ⟨n1, n2, n3⟩ := numbers_sum s
  have hp := places_sum h.sound
  have c := h.each
  have hx := he.place
  have hw := countP_put (y := { a with place := .works }) (fun x => x.place = .heldBack) h.sound hb
  have hn : s.numbers.heldBack = s.batches.countP fun x => x.2.place = .heldBack := rfl
  have hr := h.places; have hl := h.limit; have hg := h.sound.begun
  unfold Ledger.go_on
  simp only [step, hb]
  cases hq : e.place <;> simp only [hq, Place.meant] at hx <;> simp only [← hx, reduceCtorEq, ite_true, ite_false]
  case HeldBack =>
    simp [← hx] at hw
    step as ⟨i, hi⟩
    step as ⟨j, hj⟩
    refine ⟨h.put ?_ rfl rfl rfl, he.acts, rfl, he.items, he.waiting⟩
    rw [numbers_put h.sound hb, ← h.counts]
    simp [Counts.shown, ← hx]
    omega
  all_goals
    refine (spec_ok _).2 ⟨h.put ?_ rfl rfl rfl, he.acts, by simp [hq, Place.meant], he.items, he.waiting⟩
    rw [numbers_put h.sound hb, h.counts]
    simp [← hx]

/-- What a batch did before makes no difference. -/
theorem put_put (x y : Batch) : (s.put b x).put b y = s.put b y := by
  simp only [Stage.put, List.map_map]
  congr 1
  apply List.map_congr_left
  intro z _
  by_cases hz : z.1 = b <;> simp [Function.comp, hz]

theorem only_hands_on_spec (h : Shows limit t s) (he : Of e s b a) (hb : s.batch b = some a)
    (room : s.size < U64.max) :
    t.only_hands_on e ⦃ x => Shows limit x.1 (s.step limit (.onlyHandsOn b)).2 ∧
      Of x.2 (s.step limit (.onlyHandsOn b)).2 b { a with place := .handsOn } ⦄ := by
  unfold Ledger.only_hands_on
  apply spec_bind (go_on_spec h he hb room)
  rintro ⟨t', e'⟩ ⟨h', he'⟩
  simp only [step, hb] at h' he' ⊢
  -- From here on, the batch does not wait for a limit.
  have hb' := batch_put (y := { a with place := if a.place = .heldBack then .works else a.place }) hb b
  simp only [ite_true] at hb'
  have hx' : ({ a with place := if a.place = .heldBack then .works else a.place } : Batch).place ≠ .heldBack := by
    cases ha : a.place <;> simp
  have hy : ({ a with place := .handsOn } : Batch)
      = { ({ a with place := if a.place = .heldBack then .works else a.place } : Batch) with place := .handsOn } := rfl
  have room' : (s.put b { a with place := if a.place = .heldBack then .works else a.place }).size < U64.max := by
    simpa [Stage.put, size] using room
  rw [← put_put (s := s) { a with place := if a.place = .heldBack then .works else a.place }, hy]
  generalize ({ a with place := if a.place = .heldBack then .works else a.place } : Batch) = y at *
  generalize s.put b y = s' at *
  clear h he hb room hy
  have ⟨n1, n2, n3⟩ := numbers_sum s'
  have hp := places_sum h'.sound
  have c := h'.each
  have hx := he'.place
  have hw := countP_put (y := { y with place := .handsOn }) (fun x => x.place = .works) h'.sound hb'
  have hn : s'.numbers.working = s'.batches.countP fun x => x.2.place = .works := rfl
  have hr := h'.places; have hl := h'.limit; have hg := h'.sound.begun
  change (match e'.place with | .Works => _ | .HeldBack => _ | .HandsOn => _) ⦃ _ ⦄
  cases hq : e'.place <;> simp only [hq, Place.meant] at hx <;> simp only
  · simp [← hx] at hw
    step as ⟨i, hi⟩
    step as ⟨j, hj⟩
    step as ⟨k, hk⟩
    refine ⟨h'.put ?_ rfl rfl rfl, he'.acts, rfl, he'.items, he'.waiting⟩
    rw [numbers_put h'.sound hb', ← h'.counts]
    simp [Counts.shown, ← hx]
    omega
  · exact absurd hx.symm hx'
  · refine (spec_ok _).2 ⟨h'.put ?_ rfl rfl rfl, he'.acts, by simp [hq, Place.meant], he'.items, he'.waiting⟩
    rw [numbers_put h'.sound hb', h'.counts]
    simp [← hx]

theorem hand_on_spec (h : Shows limit t s) (he : Of e s b a) (hb : s.batch b = some a) (how : HandedOn) :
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
      refine ⟨by simp [step, hb, hz], ⟨hs, ?_, by simpa [step, hb, hz] using h.places, h.limit,
        by simpa [step, hb, hz] using h.closed⟩, he.acts, he.place, by simpa [step, hb, hz] using he.items, ?_⟩
    · rw [step_handOn hb hz, numbers_handOn true (Nat.pos_of_ne_zero hz), ← h.counts]
      simp [Counts.shown]; omega
    · simp only [step, hb, hz, ite_false, ite_true]
      rw [hx _ rfl]; omega
    · rw [step_handOn hb hz, numbers_handOn false (Nat.pos_of_ne_zero hz), ← h.counts]
      simp [Counts.shown]; omega
    · simp only [step, hb, hz, ite_false]
      rw [hx _ rfl]; omega

theorem done_spec (h : Shows limit t s) (he : Of e s b a) (hb : s.batch b = some a) (n : U64) :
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
    refine ⟨by simp [step, hb, h0], ⟨hs, ?_, by simpa [step, hb, h0] using h.places, h.limit,
      by simpa [step, hb, h0] using h.closed⟩, he.acts, he.place, ?_, by simpa [step, hb, h0] using he.waiting⟩
    · simp only [step, hb, h0, ite_false]
      rw [numbers_done (by omega), ← h.counts]
      simp [Counts.shown]; omega
    · simp only [step, hb, h0, ite_false]
      rw [items_of_same rfl (by omega)]; omega

/-- What the place of a batch did last makes no difference after its end. -/
theorem finish_put {how : Bitmagnet.Stage.Ending} (hb : s.batch b = some a) :
    ((s.put b { a with place := .handsOn }).step limit (.finish b how)).2 = (s.step limit (.finish b how)).2 := by
  have same (l : List (Nat × Batch)) (y : Batch) :
      ((l.map fun x => if x.1 = b then (b, y) else x).filter fun x => x.1 ≠ b) = l.filter fun x => x.1 ≠ b := by
    induction l with
    | nil => rfl
    | cons x l ih => by_cases h : x.1 = b <;> simp [h] <;> simpa using ih
  simp only [step, batch_put hb, hb, ite_true]
  simp only [Stage.put, same]

theorem end_spec (h : Shows limit t s) (he : Of e s b a) (hb : s.batch b = some a) (how : Ending)
    (room : s.size < U64.max) :
    t.end e how ⦃ x => Shows limit x (s.step limit (.finish b how.meant)).2 ⦄ := by
  unfold Ledger.end
  apply spec_bind (only_hands_on_spec h he hb room)
  rintro ⟨t', e'⟩ ⟨h', he'⟩
  rw [← finish_put hb]
  have hb' := batch_put (y := { a with place := .handsOn }) hb b
  have room' : (s.put b { a with place := .handsOn }).size < U64.max := by simpa [Stage.put, size] using room
  simp only [step, hb] at h' he'
  simp only [ite_true] at hb'
  -- From here on, only the batch that hands on matters.
  have hx : ({ a with place := .handsOn } : Batch).place = .handsOn := rfl
  generalize ({ a with place := .handsOn } : Batch) = y at *
  generalize s.put b y = s' at *
  clear h he hb room
  have ⟨n1, n2, n3⟩ := numbers_sum s'
  have hp := places_sum h'.sound
  have c := h'.each
  have hi := he'.items
  have hw := he'.waiting
  have ha := he'.acts
  have hle := count_le_atWork s'.items b
  have hle' := count_le_waiting s'.results b
  have hn : s'.numbers.atWork = s'.items.countP Item.isAtWork := rfl
  have hn' : s'.numbers.waiting = s'.results.countP Found.isWaiting := rfl
  have hd : s'.numbers.actsDropped = s'.actsDropped := rfl
  have hs := sound_step h'.sound (.finish b how.meant)
  have hl := length_filter_batch h'.sound hb'
  have ho := countP_end (fun x => x.place = .handsOn) h'.sound hb'
  have hn'' : s'.numbers.handingOn = s'.batches.countP fun x => x.2.place = .handsOn := rfl
  have hr := h'.places
  have hm := h'.limit
  simp only [hx, decide_true, ite_true] at ho
  step as ⟨i, hi⟩
  step as ⟨j, hj⟩
  step as ⟨k, hk⟩
  step as ⟨l, hl⟩
  step as ⟨m, hm⟩
  cases how <;> cases hy : y.acts <;>
    simp only [ha, hy, Ending.meant, Bool.false_eq_true, ite_false, ite_true] at hs ⊢ <;>
    (repeat (step as ⟨m, hm⟩)) <;>
    refine ⟨hs, ?_, by simp only [step, hb']; omega, h'.limit, by simpa [step, hb'] using h'.closed⟩ <;>
    simp only [step, hb'] <;> rw [numbers_finish h'.sound hb', ← h'.counts] <;>
    simp [Counts.shown, fate, hx, hy] <;> omega

theorem close_spec (h : Shows limit t s) :
    t.close ⦃ x => Shows limit x (s.step limit .close).2 ⦄ := by
  have ⟨n1, n2, n3⟩ := numbers_sum s
  have c := h.each
  have hs := sound_step h.sound .close
  unfold Ledger.close
  step as ⟨i, hi⟩
  refine ⟨hs, ?_, by simpa [step] using h.places, h.limit, by simp [step]⟩
  rw [numbers_close, ← h.counts]
  simp [Counts.shown, hi]

end bitmagnet_stage_ledger
