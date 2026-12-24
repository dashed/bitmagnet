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

variable {limit : Nat} {s : Stage}

theorem numbers_start (h : ¬(s.isClosed = true ∨ limit ≤ s.batches.length)) :
    (s.step limit .start).2.numbers = { s.numbers with
      filling := 0, atWork := s.numbers.atWork + s.numbers.filling } := by
  have m (c : Item) := count_moveAll (a := Item.filling) (b := .atWork s.started) c s.items
  have p := countP_moveAll (a := Item.filling) (b := .atWork s.started) Item.isAtWork s.items
  have m0 := m .filling; have m1 := m .worked; have m2 := m .gaveUp; have m3 := m .dropped
  have m4 := m .unsure; have m5 := m .failed
  simp [Item.isAtWork] at p m0 m1 m2 m3 m4 m5
  simp only [step, h, ite_false, numbers, length_moveAll, m0, m1, m2, m3, m4, m5, p]

theorem numbers_done {b n : Nat} (hn : n ≤ s.items.count (.atWork b)) :
    ({ s with items := move (.atWork b) .worked n s.items } : Stage).numbers = { s.numbers with
      atWork := s.numbers.atWork - n, worked := s.numbers.worked + n } := by
  have m (c : Item) := count_move (a := Item.atWork b) (b := .worked) c s.items n hn
  have p := countP_move (a := Item.atWork b) (b := .worked) Item.isAtWork s.items n hn
  have m0 := m .filling; have m1 := m .worked; have m2 := m .gaveUp; have m3 := m .dropped
  have m4 := m .unsure; have m5 := m .failed
  simp [Item.isAtWork] at p m0 m1 m2 m3 m4 m5
  simp only [numbers, length_move, m0, m1, m2, m3, m4, m5, ← p, Nat.add_sub_cancel]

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

theorem numbers_finish {b : Nat} (a : Bool) (how : Ending) (l : List (Nat × Bool)) (d : Nat) :
    ({ s with
      items := moveAll (.atWork b) (fate a how) s.items
      results := moveAll (.waiting b) .dropped s.results
      batches := l
      actsDropped := d } : Stage).numbers = { s.numbers with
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
  have hb : Item.isAtWork (.atWork b) = true := rfl
  simp [hf.1, hf.2, hb, Found.isWaiting] at p q m0 m1 m2 m3 m4 m5 r0 r1 r2
  simp only [numbers, length_moveAll, m0, m1, m2, m3, m4, m5, r0, r1, r2, ← p, ← q, Nat.add_sub_cancel]

theorem numbers_close : (s.step limit .close).2.numbers = { s.numbers with
    filling := 0, dropped := s.numbers.dropped + s.numbers.filling } := by
  have m (c : Item) := count_moveAll (a := Item.filling) (b := .dropped) c s.items
  have p := countP_moveAll (a := Item.filling) (b := .dropped) Item.isAtWork s.items
  have m0 := m .filling; have m1 := m .worked; have m2 := m .gaveUp; have m3 := m .dropped
  have m4 := m .unsure; have m5 := m .failed
  simp [Item.isAtWork] at p m0 m1 m2 m3 m4 m5
  simp only [step, numbers, length_moveAll, m0, m1, m2, m3, m4, m5, p]

end Bitmagnet.Stage.Stage
