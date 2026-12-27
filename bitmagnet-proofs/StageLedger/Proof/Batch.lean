module
public import StageLedger.Proof.Books
/-! What the functions of the translated code do that are about one batch and leave its items at work. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet.Stage Bitmagnet.Stage.Stage

namespace bitmagnet_stage_ledger

variable {limit full : Nat} {t : Ledger} {s : Stage} {e : Entry} {b : Nat} {a : Batch}

theorem find_spec (h : Shows limit full t s) (he : Of e s b a) (hb : s.batch b = some a)
    (room : s.size < U64.max) :
    t.find e ⦃ x => Shows limit full x.1 (s.step limit full (.find b)).2 ∧
      Of x.2 (s.step limit full (.find b)).2 b a ⦄ := by
  have ⟨n1, n2, n3⟩ := numbers_sum s
  have c := h.each
  have hw := he.waiting
  have hle := count_le_waiting s.results b
  have hn : s.numbers.waiting = s.results.countP Found.isWaiting := rfl
  have hs := sound_step (full := full) h.sound (.find b)
  unfold Ledger.find
  step as ⟨i, hi⟩
  step as ⟨j, hj⟩
  step as ⟨k, hk⟩
  refine ⟨⟨hs, ?_, by simpa [step, hb] using h.places, h.limit, by simpa [step, hb] using h.closed,
    h.told.keep ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩ (by simp [step, hb])⟩,
    he.acts, he.place, by simpa [step, hb] using he.items, ?_⟩
  · simp only [step, hb]
    rw [numbers_find, ← h.counts]
    simp [Counts.shown, hj, hk]
  · simp [step, hb, hi, hw]

theorem act_spec (h : Shows limit full t s) (he : Of e s b a) (hb : s.batch b = some a) :
    e.act ⦃ x => Shows limit full t (s.step limit full (.act b)).2 ∧
      Of x (s.step limit full (.act b)).2 b { a with acts := true } ⦄ := by
  unfold Entry.act
  refine (spec_ok _).2 ?_
  simp only [step, hb]
  refine ⟨h.put ?_ rfl rfl rfl ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩, rfl, he.place, he.items, he.waiting⟩
  rw [numbers_put h.sound hb, h.counts]
  cases a.place <;> simp

theorem has_acted_spec (h : Shows limit full t s) (he : Of e s b a) (hb : s.batch b = some a) :
    e.has_acted ⦃ x => Shows limit full t (s.step limit full (.hasActed b)).2 ∧
      Of x (s.step limit full (.hasActed b)).2 b { a with acts := false } ⦄ := by
  unfold Entry.has_acted
  refine (spec_ok _).2 ?_
  simp only [step, hb]
  refine ⟨h.put ?_ rfl rfl rfl ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩, rfl, he.place, he.items, he.waiting⟩
  rw [numbers_put h.sound hb, h.counts]
  cases a.place <;> simp

theorem hold_back_spec (h : Shows limit full t s) (he : Of e s b a) (hb : s.batch b = some a)
    (room : s.size < U64.max) :
    t.hold_back e ⦃ x => Shows limit full x.1 (s.step limit full (.holdBack b)).2 ∧
      Of x.2 (s.step limit full (.holdBack b)).2 b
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
    refine ⟨h.put ?_ rfl rfl rfl ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩, he.acts, rfl, he.items, he.waiting⟩
    rw [numbers_put h.sound hb, ← h.counts]
    simp [Counts.shown, ← hx]
    omega
  all_goals
    refine (spec_ok _).2 ⟨h.put ?_ rfl rfl rfl ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩, he.acts, by simp [hq, Place.meant], he.items, he.waiting⟩
    rw [numbers_put h.sound hb, h.counts]
    simp [← hx]

theorem go_on_spec (h : Shows limit full t s) (he : Of e s b a) (hb : s.batch b = some a)
    (room : s.size < U64.max) :
    t.go_on e ⦃ x => Shows limit full x.1 (s.step limit full (.goOn b)).2 ∧
      Of x.2 (s.step limit full (.goOn b)).2 b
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
    refine ⟨h.put ?_ rfl rfl rfl ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩, he.acts, rfl, he.items, he.waiting⟩
    rw [numbers_put h.sound hb, ← h.counts]
    simp [Counts.shown, ← hx]
    omega
  all_goals
    refine (spec_ok _).2 ⟨h.put ?_ rfl rfl rfl ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩, he.acts, by simp [hq, Place.meant], he.items, he.waiting⟩
    rw [numbers_put h.sound hb, h.counts]
    simp [← hx]

/-- What a batch did before makes no difference. -/
theorem put_put (x y : Batch) : (s.put b x).put b y = s.put b y := by
  simp only [Stage.put, List.map_map]
  congr 1
  apply List.map_congr_left
  intro z _
  by_cases hz : z.1 = b <;> simp [Function.comp, hz]

theorem only_hands_on_spec (h : Shows limit full t s) (he : Of e s b a) (hb : s.batch b = some a)
    (room : s.size < U64.max) :
    t.only_hands_on e ⦃ x => Shows limit full x.1 (s.step limit full (.onlyHandsOn b)).2 ∧
      Of x.2 (s.step limit full (.onlyHandsOn b)).2 b { a with place := .handsOn } ⦄ := by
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
    refine ⟨h'.put ?_ rfl rfl rfl ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩, he'.acts, rfl, he'.items, he'.waiting⟩
    rw [numbers_put h'.sound hb', ← h'.counts]
    simp [Counts.shown, ← hx]
    omega
  · exact absurd hx.symm hx'
  · refine (spec_ok _).2 ⟨h'.put ?_ rfl rfl rfl ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩, he'.acts, by simp [hq, Place.meant], he'.items, he'.waiting⟩
    rw [numbers_put h'.sound hb', h'.counts]
    simp [← hx]

theorem hand_on_spec (h : Shows limit full t s) (he : Of e s b a) (hb : s.batch b = some a) (how : HandedOn) :
    t.hand_on e how ⦃ x => x.1 = (s.step limit full (.handOn b how.isTaken)).1 ∧
      Shows limit full x.2.1 (s.step limit full (.handOn b how.isTaken)).2 ∧
      Of x.2.2 (s.step limit full (.handOn b how.isTaken)).2 b a ⦄ := by
  have ⟨n1, n2, n3⟩ := numbers_sum s
  have c := h.each
  have hw := he.waiting
  have hle := count_le_waiting s.results b
  have hn : s.numbers.waiting = s.results.countP Found.isWaiting := rfl
  have hs := sound_step (full := full) h.sound (.handOn b how.isTaken)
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
        by simpa [step, hb, hz] using h.closed, h.told.keep ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩ (by simp [step, hb, hz])⟩, he.acts, he.place, by simpa [step, hb, hz] using he.items, ?_⟩
    · rw [step_handOn hb hz, numbers_handOn true (Nat.pos_of_ne_zero hz), ← h.counts]
      simp [Counts.shown]; omega
    · simp only [step, hb, hz, ite_false, ite_true]
      rw [hx _ rfl]; omega
    · rw [step_handOn hb hz, numbers_handOn false (Nat.pos_of_ne_zero hz), ← h.counts]
      simp [Counts.shown]; omega
    · simp only [step, hb, hz, ite_false]
      rw [hx _ rfl]; omega

end bitmagnet_stage_ledger
