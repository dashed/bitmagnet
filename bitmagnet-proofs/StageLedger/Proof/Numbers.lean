module
public import StageLedger.Proof.Stage
/-! What each step does to the numbers. This is about `Spec.lean` alone. -/

@[expose] public section

namespace Bitmagnet.Stage.Stage

theorem items_sum (l : List Item) : l.length = l.count .filling + l.countP Item.isAtWork + l.count .worked
    + l.count .gaveUp + l.count .dropped + l.count .unsure + l.count .failed := by
  induction l with
  | nil => rfl
  | cons x l ih => cases x <;> simp [List.countP_cons, Item.isAtWork, ih] <;> omega

theorem results_sum (l : List Found) : l.length = l.countP Found.isWaiting + l.count .handedOn
    + l.count .refused + l.count .dropped := by
  induction l with
  | nil => rfl
  | cons x l ih => cases x <;> simp [List.countP_cons, Found.isWaiting, ih] <;> omega

theorem count_le_atWork (l : List Item) (b : Nat) : l.count (.atWork b) ≤ l.countP Item.isAtWork :=
  List.countP_mono_left fun x _ h => by simp only [beq_iff_eq] at h; subst h; rfl

theorem count_le_waiting (l : List Found) (b : Nat) : l.count (.waiting b) ≤ l.countP Found.isWaiting :=
  List.countP_mono_left fun x _ h => by simp only [beq_iff_eq] at h; subst h; rfl

/-- Each number is a part of `size`, which grows by at most one with each step. So none overflows before
`size` does. -/
def size (s : Stage) : Nat :=
  s.items.length + s.results.length + s.queueDropped + s.actsDropped + s.started

theorem numbers_sum (s : Stage) :
    s.numbers.taken = s.numbers.filling + s.numbers.atWork + s.numbers.worked + s.numbers.gaveUp
      + s.numbers.dropped + s.numbers.unsure + s.numbers.failed ∧
    s.numbers.found = s.numbers.waiting + s.numbers.handedOn + s.numbers.refused
      + s.numbers.resultsDropped ∧
    s.size = s.numbers.taken + s.numbers.found + s.numbers.queueDropped + s.numbers.actsDropped + s.started :=
  ⟨items_sum _, results_sum _, rfl⟩

/-- The place of each batch at work does one thing, and the work on each one that ever started goes on, waits
or is through. -/
theorem places_sum {limit : Nat} {s : Stage} (h : Sound limit s) :
    s.numbers.working + s.numbers.heldBack + s.numbers.handingOn = s.batches.length ∧
    s.numbers.working + s.numbers.heldBack + s.numbers.worksEnded = s.started := by
  have h1 := one_of_three s.batches
  have h2 := h.begun
  simp only [numbers]
  omega

/-! What moving the items or the results of the batch `b` does to those of a batch. -/

theorem items_of_same {b n : Nat} {x : Item} {l : List Item} (hx : x.isAtWork = false)
    (hn : n ≤ l.count (.atWork b)) :
    (move (.atWork b) x n l).count (.atWork b) = l.count (.atWork b) - n := by
  have := count_move (b := x) (.atWork b) l n hn
  have h : ¬ x = .atWork b := by rintro rfl; cases hx
  simp [h] at this; omega

theorem items_of_other {b c n : Nat} {x : Item} {l : List Item} (hx : x.isAtWork = false)
    (hn : n ≤ l.count (.atWork b)) (hc : c ≠ b) :
    (move (.atWork b) x n l).count (.atWork c) = l.count (.atWork c) := by
  have := count_move (b := x) (.atWork c) l n hn
  have h : ¬ x = .atWork c := by rintro rfl; cases hx
  have h' : ¬ b = c := fun e => hc e.symm
  simpa [h, h'] using this

theorem results_of_same {b n : Nat} {x : Found} {l : List Found} (hx : x.isWaiting = false)
    (hn : n ≤ l.count (.waiting b)) :
    (move (.waiting b) x n l).count (.waiting b) = l.count (.waiting b) - n := by
  have := count_move (b := x) (.waiting b) l n hn
  have h : ¬ x = .waiting b := by rintro rfl; cases hx
  simp [h] at this; omega

theorem results_of_other {b c n : Nat} {x : Found} {l : List Found} (hx : x.isWaiting = false)
    (hn : n ≤ l.count (.waiting b)) (hc : c ≠ b) :
    (move (.waiting b) x n l).count (.waiting c) = l.count (.waiting c) := by
  have := count_move (b := x) (.waiting c) l n hn
  have h : ¬ x = .waiting c := by rintro rfl; cases hx
  have h' : ¬ b = c := fun e => hc e.symm
  simpa [h, h'] using this

/-- A batch that goes to work has what was filling up. The others keep what they have. -/
theorem items_of_new {b c : Nat} {l : List Item} : (moveAll .filling (.atWork b) l).count (.atWork c)
    = l.count (.atWork c) + if c = b then l.count .filling else 0 := by
  have := count_moveAll (a := Item.filling) (b := .atWork b) (.atWork c) l
  by_cases h : c = b
  · subst h; simpa using this
  · have h' : ¬ b = c := fun e => h e.symm
    simpa [h, h'] using this

/-- The end of the stage changes nothing about the batches at work. -/
theorem items_of_closed {c : Nat} {l : List Item} :
    (moveAll .filling .dropped l).count (.atWork c) = l.count (.atWork c) := by
  simpa using count_moveAll (a := Item.filling) (b := .dropped) (.atWork c) l

variable {limit : Nat} {s : Stage}

theorem numbers_take (h : s.isClosed = false) : (s.step limit .take).2.numbers = { s.numbers with
    taken := s.numbers.taken + 1, filling := s.numbers.filling + 1 } := by
  simp [step, h, numbers, Item.isAtWork]

theorem numbers_take_closed (h : s.isClosed = true) : (s.step limit .take).2.numbers = { s.numbers with
    queueDropped := s.numbers.queueDropped + 1 } := by
  simp [step, h, numbers]

theorem numbers_find {b : Nat} : ({ s with results := s.results ++ [.waiting b] } : Stage).numbers =
    { s.numbers with found := s.numbers.found + 1, waiting := s.numbers.waiting + 1 } := by
  simp [numbers, List.countP_cons, Found.isWaiting]

theorem numbers_start (h : ¬(s.isClosed = true ∨ limit ≤ s.batches.length)) :
    (s.step limit .start).2.numbers = { s.numbers with
      working := s.numbers.working + 1
      filling := 0, atWork := s.numbers.atWork + s.numbers.filling } := by
  have m (c : Item) := count_moveAll (a := Item.filling) (b := .atWork s.started) c s.items
  have p := countP_moveAll (a := Item.filling) (b := .atWork s.started) Item.isAtWork s.items
  have m0 := m .filling; have m1 := m .worked; have m2 := m .gaveUp; have m3 := m .dropped
  have m4 := m .unsure; have m5 := m .failed
  simp [Item.isAtWork] at p m0 m1 m2 m3 m4 m5
  simp only [step, h, ite_false, numbers, length_moveAll, m0, m1, m2, m3, m4, m5, p]
  simp

/-- What the numbers become if one batch does something else. -/
theorem numbers_put {b : Nat} {x y : Batch} (h : Sound limit s) (hb : s.batch b = some x) :
    (s.put b y).numbers = { s.numbers with
      working := s.numbers.working + (if y.place = .works then 1 else 0) - (if x.place = .works then 1 else 0)
      heldBack := s.numbers.heldBack + (if y.place = .heldBack then 1 else 0)
        - (if x.place = .heldBack then 1 else 0)
      handingOn := s.numbers.handingOn + (if y.place = .handsOn then 1 else 0)
        - (if x.place = .handsOn then 1 else 0)
      worksEnded := s.numbers.worksEnded + (if x.place = .handsOn then 0 else 1)
        - (if y.place = .handsOn then 0 else 1) } := by
  have h1 := countP_put (y := y) (fun x => x.place = .works) h hb
  have h2 := countP_put (y := y) (fun x => x.place = .heldBack) h hb
  have h2' := countP_put (y := y) (fun x => x.place = .handsOn) h hb
  have h3 := h.begun
  have h4 := one_of_three s.batches
  have h5 := one_of_three (s.put b y).batches
  have h6 : (s.put b y).batches.length = s.batches.length := by simp [put]
  simp only [numbers, show (s.put b y).items = s.items from rfl, show (s.put b y).results = s.results from rfl,
    show (s.put b y).started = s.started from rfl, show (s.put b y).queueDropped = s.queueDropped from rfl,
    show (s.put b y).actsDropped = s.actsDropped from rfl, Numbers.mk.injEq, and_true]
  cases hx : x.place <;> cases hy : y.place <;> simp [hx, hy] at h1 h2 h2' h4 h5 ⊢ <;> omega

theorem numbers_done {b n : Nat} (hn : n ≤ s.items.count (.atWork b)) :
    ({ s with items := move (.atWork b) .worked n s.items } : Stage).numbers = { s.numbers with
      atWork := s.numbers.atWork - n, worked := s.numbers.worked + n } := by
  have m (c : Item) := count_move (a := Item.atWork b) (b := .worked) c s.items n hn
  have p := countP_move (a := Item.atWork b) (b := .worked) Item.isAtWork s.items n hn
  have m0 := m .filling; have m1 := m .worked; have m2 := m .gaveUp; have m3 := m .dropped
  have m4 := m .unsure; have m5 := m .failed
  simp [Item.isAtWork] at p m0 m1 m2 m3 m4 m5
  simp only [numbers, length_move, m0, m1, m2, m3, m4, m5, ← p, Nat.add_sub_cancel]

theorem step_handOn {b : Nat} {a : Batch} {t : Bool} (hb : s.batch b = some a) (hz : ¬ s.results.count (.waiting b) = 0) :
    s.step limit (.handOn b t) = (true, { s with
      results := move (.waiting b) (if t then .handedOn else .refused) 1 s.results }) := by
  simp only [step, hb, hz, ite_false]

theorem numbers_handOn {b : Nat} (t : Bool) (hn : 1 ≤ s.results.count (.waiting b)) :
    ({ s with results := move (.waiting b) (if t then .handedOn else .refused) 1 s.results } : Stage).numbers
      = { s.numbers with
          waiting := s.numbers.waiting - 1
          handedOn := s.numbers.handedOn + if t then 1 else 0
          refused := s.numbers.refused + if t then 0 else 1 } := by
  have m (c : Found) := count_move (a := Found.waiting b) (b := if t then .handedOn else .refused) c
    s.results 1 hn
  have p := countP_move (a := Found.waiting b) (b := if t then .handedOn else .refused) Found.isWaiting
    s.results 1 hn
  have m0 := m .handedOn; have m1 := m .refused; have m2 := m .dropped
  cases t <;> simp [Found.isWaiting] at p m0 m1 m2 ⊢ <;>
    simp only [numbers, length_move, m0, m1, m2, ← p, Nat.add_sub_cancel]

theorem numbers_finish {b : Nat} {x : Batch} (h : Sound limit s) (hb : s.batch b = some x) (a : Bool)
    (how : Ending) (d : Nat) :
    ({ s with
      items := moveAll (.atWork b) (fate a how) s.items
      results := moveAll (.waiting b) .dropped s.results
      batches := s.batches.filter fun x => x.1 ≠ b
      actsDropped := d } : Stage).numbers = { s.numbers with
      working := s.numbers.working - if x.place = .works then 1 else 0
      heldBack := s.numbers.heldBack - if x.place = .heldBack then 1 else 0
      handingOn := s.numbers.handingOn - if x.place = .handsOn then 1 else 0
      worksEnded := s.numbers.worksEnded + if x.place = .handsOn then 0 else 1
      atWork := s.numbers.atWork - s.items.count (.atWork b)
      worked := s.numbers.worked + if fate a how = .worked then s.items.count (.atWork b) else 0
      gaveUp := s.numbers.gaveUp + if fate a how = .gaveUp then s.items.count (.atWork b) else 0
      dropped := s.numbers.dropped + if fate a how = .dropped then s.items.count (.atWork b) else 0
      unsure := s.numbers.unsure + if fate a how = .unsure then s.items.count (.atWork b) else 0
      failed := s.numbers.failed + if fate a how = .failed then s.items.count (.atWork b) else 0
      waiting := s.numbers.waiting - s.results.count (.waiting b)
      resultsDropped := s.numbers.resultsDropped + s.results.count (.waiting b)
      actsDropped := d } := by
  have m (c : Item) := count_moveAll (a := Item.atWork b) (b := fate a how) c s.items
  have p := countP_moveAll (a := Item.atWork b) (b := fate a how) Item.isAtWork s.items
  have r (c : Found) := count_moveAll (a := Found.waiting b) (b := .dropped) c s.results
  have q := countP_moveAll (a := Found.waiting b) (b := .dropped) Found.isWaiting s.results
  have m0 := m .filling; have m1 := m .worked; have m2 := m .gaveUp; have m3 := m .dropped
  have m4 := m .unsure; have m5 := m .failed
  have r0 := r .handedOn; have r1 := r .refused; have r2 := r .dropped
  have hf := fate_cases a how
  have hw : Item.isAtWork (.atWork b) = true := rfl
  have w := countP_end (fun x => x.place = .works) h hb
  have k := countP_end (fun x => x.place = .heldBack) h hb
  have o := countP_end (fun x => x.place = .handsOn) h hb
  have hl := h.begun
  have ho := one_of_three s.batches
  have hg := one_of_three (s.batches.filter fun x => x.1 ≠ b)
  simp [hf.1, hf.2, hw, Found.isWaiting] at p q m0 m1 m2 m3 m4 m5 r0 r1 r2
  simp only [numbers, length_moveAll, m0, m1, m2, m3, m4, m5, r0, r1, r2, ← p, ← q, Nat.add_sub_cancel,
    Numbers.mk.injEq, and_true]
  cases hx : x.place <;> simp [hx] at w k o ho hg ⊢ <;> omega

theorem numbers_close : (s.step limit .close).2.numbers = { s.numbers with
    filling := 0, dropped := s.numbers.dropped + s.numbers.filling } := by
  have m (c : Item) := count_moveAll (a := Item.filling) (b := .dropped) c s.items
  have p := countP_moveAll (a := Item.filling) (b := .dropped) Item.isAtWork s.items
  have m0 := m .filling; have m1 := m .worked; have m2 := m .gaveUp; have m3 := m .dropped
  have m4 := m .unsure; have m5 := m .failed
  simp [Item.isAtWork] at p m0 m1 m2 m3 m4 m5
  simp only [step, numbers, length_moveAll, m0, m1, m2, m3, m4, m5, p]

end Bitmagnet.Stage.Stage
