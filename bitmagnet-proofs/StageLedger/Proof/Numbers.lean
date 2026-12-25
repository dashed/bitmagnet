module
public import StageLedger.Proof.Stage
/-! What each step does to the numbers. This is about `Spec.lean` alone. -/

@[expose] public section

namespace Bitmagnet.Stage.Stage

theorem items_sum (l : List Item) : l.length = l.count .filling + l.countP Item.isAtWork + l.countP Item.isWorked
    + l.count .gaveUp + l.count .dropped + l.count .unsure + l.count .failed := by
  induction l with
  | nil => rfl
  | cons x l ih => cases x <;> simp [List.countP_cons, Item.isAtWork, Item.isWorked, ih] <;> omega

/-- It left, and not for one of the first `n` reasons. -/
def leftLater (n : Nat) : Item → Bool
  | .left reason => n ≤ reason
  | _ => false

/-- Those that were worked on went on, or they left for one of the first `n` reasons or for a later one. -/
theorem worked_sum (l : List Item) (n : Nat) : l.countP Item.isWorked = l.count .wentOn
    + ((List.range n).map fun r => l.count (.left r)).sum
    + l.countP (leftLater n) := by
  induction n with
  | zero =>
    induction l with
    | nil => rfl
    | cons x l ih => cases x <;> simp [List.countP_cons, Item.isWorked, leftLater] at ih ⊢ <;> omega
  | succ n ih =>
    rw [ih, List.range_succ, List.map_append, List.sum_append]
    have : l.countP (leftLater n) = l.count (.left n) + l.countP (leftLater (n + 1)) := by
      clear ih
      induction l with
      | nil => rfl
      | cons x l ih =>
        cases x with
        | left r =>
          simp only [List.countP_cons, List.count_cons, ih, beq_iff_eq, Item.left.injEq, leftLater, decide_eq_true_eq]
          by_cases h : r = n
          · subst h; simp [Nat.not_succ_le_self]; omega
          · by_cases h' : n ≤ r
            · have : n + 1 ≤ r := by omega
              simp [h, h', this]; omega
            · have : ¬ n + 1 ≤ r := by omega
              simp [h, h', this]
        | _ => simp [leftLater, ih]
    simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil]
    omega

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

/-- Each one that was worked on has its reason, or it went on. -/
theorem reasons_sum (s : Stage) : s.numbers.worked = s.numbers.wentOn
    + ((List.range reasons).map s.numbers.left).sum + s.numbers.unexplained := by
  have h := worked_sum s.items reasons
  have e : ((List.range reasons).map s.numbers.left)
      = (List.range reasons).map fun r => s.items.count (.left r) :=
    List.map_congr_left fun r hr => by simp [numbers, List.mem_range.1 hr]
  have u : s.items.countP (leftLater reasons) = s.numbers.unexplained := by
    simp only [numbers]; congr 1
  rw [e, ← u]; exact h

/-- Each of them is a part of those that were worked on, so none overflows before that one does. -/
theorem reasons_le (s : Stage) : s.numbers.wentOn ≤ s.numbers.worked ∧
    s.numbers.unexplained ≤ s.numbers.worked ∧ ∀ r, s.numbers.left r ≤ s.numbers.worked := by
  refine ⟨?_, ?_, fun r => ?_⟩
  · exact List.countP_mono_left fun x _ h => by simp only [beq_iff_eq] at h; subst h; rfl
  · exact List.countP_mono_left fun x _ h => by cases x <;> first | rfl | cases h
  · simp only [numbers]
    split
    · exact List.countP_mono_left fun x _ h => by simp only [beq_iff_eq] at h; subst h; rfl
    · exact Nat.zero_le _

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

variable {limit full : Nat} {s : Stage}

theorem numbers_take (h : s.isClosed = false) : (s.step limit full .take).2.numbers = { s.numbers with
    taken := s.numbers.taken + 1, filling := s.numbers.filling + 1 } := by
  simp [step, h, numbers, Item.isAtWork, Item.isWorked, Item.isUnexplained]

theorem numbers_take_closed (h : s.isClosed = true) : (s.step limit full .take).2.numbers = { s.numbers with
    queueDropped := s.numbers.queueDropped + 1 } := by
  simp [step, h, numbers]

theorem numbers_find {b : Nat} : ({ s with results := s.results ++ [.waiting b] } : Stage).numbers =
    { s.numbers with found := s.numbers.found + 1, waiting := s.numbers.waiting + 1 } := by
  simp [numbers, List.countP_cons, Found.isWaiting]

/-- What becomes of the numbers if `n` items leave where `a` counts and arrive where `b` counts. Those of a
batch at work, or of the one that fills up, are where nobody has a reason yet. -/
theorem numbers_items {a b : Item} {n : Nat} (hn : n ≤ s.items.count a) (ha : a.isWorked = false) (s' : Stage)
    (h1 : s'.items = move a b n s.items) (h2 : s'.batches = s.batches) (h3 : s'.started = s.started)
    (h4 : s'.results = s.results) (h5 : s'.queueDropped = s.queueDropped) (h6 : s'.actsDropped = s.actsDropped) :
    s'.numbers = { s.numbers with
      filling := s.numbers.filling + (if b = .filling then n else 0) - (if a = .filling then n else 0)
      atWork := s.numbers.atWork + (if b.isAtWork then n else 0) - (if a.isAtWork then n else 0)
      worked := s.numbers.worked + (if b.isWorked then n else 0)
      wentOn := s.numbers.wentOn + (if b = .wentOn then n else 0)
      left := fun r => s.numbers.left r + (if b = .left r ∧ r < reasons then n else 0)
      unexplained := s.numbers.unexplained + (if b.isUnexplained then n else 0)
      gaveUp := s.numbers.gaveUp + (if b = .gaveUp then n else 0) - (if a = .gaveUp then n else 0)
      dropped := s.numbers.dropped + (if b = .dropped then n else 0) - (if a = .dropped then n else 0)
      unsure := s.numbers.unsure + (if b = .unsure then n else 0) - (if a = .unsure then n else 0)
      failed := s.numbers.failed + (if b = .failed then n else 0) - (if a = .failed then n else 0) } := by
  have m (c : Item) := count_move (a := a) (b := b) c s.items n hn
  have p (q : Item → Bool) := countP_move (a := a) (b := b) q s.items n hn
  have hw : a ≠ .wentOn := by rintro rfl; cases ha
  have hl (r : Nat) : a ≠ .left r := by rintro rfl; cases ha
  have hu : a.isUnexplained = false := by cases a <;> first | rfl | cases ha
  have m0 := m .filling; have m1 := m .wentOn; have m2 := m .gaveUp; have m3 := m .dropped
  have m4 := m .unsure; have m5 := m .failed
  have p0 := p Item.isAtWork; have p1 := p Item.isWorked; have p2 := p Item.isUnexplained
  simp only [hw, ha, hu, ite_false, Nat.add_zero, Bool.false_eq_true] at m1 p1 p2
  simp only [numbers, h1, h2, h3, h4, h5, h6, length_move, Numbers.mk.injEq, true_and, and_true]
  refine ⟨by omega, by omega, p1, m1, ?_, p2, by omega, by omega, by omega, by omega⟩
  funext r
  have := m (.left r)
  simp only [hl r, ite_false, Nat.add_zero] at this
  by_cases h : r < reasons
  · simp [h, this]
  · simp [h]

theorem numbers_start (h : s.Starts limit full) :
    (s.step limit full .start).2.numbers = { s.numbers with
      working := s.numbers.working + 1
      filling := 0, atWork := s.numbers.atWork + s.numbers.filling } := by
  have := numbers_items (s := s) (b := .atWork s.started) (Nat.le_refl (s.items.count .filling)) rfl
    { s with items := moveAll .filling (.atWork s.started) s.items } rfl rfl rfl rfl rfl rfl
  have h0 : s.numbers.filling = s.items.count .filling := rfl
  simp only [step, h, ite_true]
  simp only [numbers, Numbers.mk.injEq] at this h0 ⊢
  simp [Item.isAtWork, Item.isWorked, Item.isUnexplained] at this ⊢
  simp_all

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

theorem numbers_leave {b n r : Nat} (hn : n ≤ s.items.count (.atWork b)) (hr : r < reasons) :
    ({ s with items := move (.atWork b) (.left r) n s.items } : Stage).numbers = { s.numbers with
      atWork := s.numbers.atWork - n, worked := s.numbers.worked + n
      left := fun c => s.numbers.left c + if r = c then n else 0 } := by
  rw [numbers_items hn rfl { s with items := move (.atWork b) (.left r) n s.items } rfl rfl rfl rfl rfl rfl]
  have hr' : ¬ reasons ≤ r := by omega
  simp [Item.isAtWork, Item.isWorked, Item.isUnexplained, hr']
  funext c
  by_cases h : r = c
  · subst h; simp [hr]
  · simp [h]

theorem numbers_pass {b : Nat} (hn : 1 ≤ s.items.count (.atWork b)) :
    ({ s with items := move (.atWork b) .wentOn 1 s.items } : Stage).numbers = { s.numbers with
      atWork := s.numbers.atWork - 1, worked := s.numbers.worked + 1, wentOn := s.numbers.wentOn + 1 } := by
  rw [numbers_items hn rfl { s with items := move (.atWork b) .wentOn 1 s.items } rfl rfl rfl rfl rfl rfl]
  simp [Item.isAtWork, Item.isWorked, Item.isUnexplained]

theorem step_handOn {b : Nat} {a : Batch} {t : Bool} (hb : s.batch b = some a) (hz : ¬ s.results.count (.waiting b) = 0) :
    s.step limit full (.handOn b t) = (true, { s with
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
      worked := s.numbers.worked + if (fate a how).isWorked then s.items.count (.atWork b) else 0
      wentOn := s.numbers.wentOn + if fate a how = .wentOn then s.items.count (.atWork b) else 0
      left := fun r => s.numbers.left r + if fate a how = .left r ∧ r < reasons then s.items.count (.atWork b) else 0
      unexplained := s.numbers.unexplained + if (fate a how).isUnexplained then s.items.count (.atWork b) else 0
      gaveUp := s.numbers.gaveUp + if fate a how = .gaveUp then s.items.count (.atWork b) else 0
      dropped := s.numbers.dropped + if fate a how = .dropped then s.items.count (.atWork b) else 0
      unsure := s.numbers.unsure + if fate a how = .unsure then s.items.count (.atWork b) else 0
      failed := s.numbers.failed + if fate a how = .failed then s.items.count (.atWork b) else 0
      waiting := s.numbers.waiting - s.results.count (.waiting b)
      resultsDropped := s.numbers.resultsDropped + s.results.count (.waiting b)
      actsDropped := d } := by
  have hi := numbers_items (s := s) (a := .atWork b) (b := fate a how) (Nat.le_refl _) rfl
    { s with items := moveAll (.atWork b) (fate a how) s.items } rfl rfl rfl rfl rfl rfl
  have r (c : Found) := count_moveAll (a := Found.waiting b) (b := .dropped) c s.results
  have q := countP_moveAll (a := Found.waiting b) (b := .dropped) Found.isWaiting s.results
  have r0 := r .handedOn; have r1 := r .refused; have r2 := r .dropped
  have hf := fate_cases a how
  have hw : Item.isAtWork (.atWork b) = true := rfl
  have w := countP_end (fun x => x.place = .works) h hb
  have k := countP_end (fun x => x.place = .heldBack) h hb
  have o := countP_end (fun x => x.place = .handsOn) h hb
  have hl := h.begun
  have ho := one_of_three s.batches
  have hg := one_of_three (s.batches.filter fun x => x.1 ≠ b)
  simp [Found.isWaiting] at q r0 r1 r2
  simp only [numbers, Numbers.mk.injEq] at hi ⊢
  simp only [hf.1, hf.2, hw, ite_true, ite_false, Bool.false_eq_true, reduceCtorEq, Nat.add_zero, Nat.sub_zero] at hi
  obtain ⟨-, -, -, -, i1, i2, i3, i4, i5, i6, i7, i8, i9, i10, i11, -⟩ := hi
  simp only [i1, i2, i3, i4, i5, i6, i7, i8, i9, i10, i11, length_moveAll, r0, r1, r2, ← q, Nat.add_sub_cancel,
    and_true]
  cases hx : x.place <;> simp [hx] at w k o ho hg ⊢ <;> omega

theorem numbers_close : (s.step limit full .close).2.numbers = { s.numbers with
    filling := 0, dropped := s.numbers.dropped + s.numbers.filling } := by
  have h0 : s.numbers.filling = s.items.count .filling := rfl
  simp only [step]
  rw [numbers_items (Nat.le_refl (s.items.count .filling)) rfl
    { s with items := moveAll .filling .dropped s.items, isDue := false, isClosed := true } rfl rfl rfl rfl rfl rfl]
  simp [Item.isAtWork, Item.isWorked, Item.isUnexplained, h0]

end Bitmagnet.Stage.Stage
