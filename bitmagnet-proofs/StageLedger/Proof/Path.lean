module
public import StageLedger.Proof.Answers
public import StageLedger.Loop
/-! The same histories beside the stage of `Spec.lean`, and what each of them keeps. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet.Stage Bitmagnet.Stage.Stage

namespace bitmagnet_stage_ledger

variable {limit full : Nat} {s : Stage} {c : Call} {calls : List Call}

/-- Whether the loop can make the call, in plain numbers. -/
def May (limit full : Nat) (s : Stage) : Call → Prop
  | .start => s.Starts limit full
  | .close => s.isClosed = false ∧ (s.isTimeUp = true ∨ s.hasPanicked = true)
  | .take => s.nobodySends = false ∧ (s.isClosed = true ∨ s.GoesOn ∧ s.batches.length < limit ∧ s.items.count .filling < full)
  | .nobodySends => s.nobodySends = false
  | .isDue => s.GoesOn ∧ s.isDue = false ∧ 0 < s.items.count .filling
  | .taskEnded _ => s.batches.length < s.tasks
  | .timeIsUp => s.isTimeUp = false
  | _ => False

inductive Path (limit full : Nat) (first : Stage) : List Call → Stage → Prop where
  | new : Path limit full first [] first
  | loop {xs : List Call} {t : Stage} {x : Call} : Path limit full first xs t → May limit full t x →
      Path limit full first (x :: xs) (t.step limit full x.step).2
  | task {xs : List Call} {t : Stage} {b : Nat} {x : Call} : Path limit full first xs t → x.batch = some b →
      Path limit full first (x :: xs) (t.step limit full x.step).2

theorem moved {b n : Nat} {x : Item} {l : List Item} (hw : x.isAtWork = false) (hf : x ≠ .filling)
    (hn : n ≤ l.count (.atWork b)) :
    (move (.atWork b) x n l).count .filling = l.count .filling ∧
      (∀ d, (move (.atWork b) x n l).count (.atWork d) ≤ l.count (.atWork d)) ∧
      (move (.atWork b) x n l).length = l.length := by
  refine ⟨?_, ?_, length_move _ _⟩
  · have := count_move (a := Item.atWork b) (b := x) .filling l n hn
    simpa [hf] using this
  · intro d
    by_cases hd : d = b
    · subst hd; rw [items_of_same hw hn]; omega
    · rw [items_of_other hw hn hd]

/-- What a task calls changes nothing that the loop has told, and no batch gets more items by it. -/
theorem task_step {b : Nat} (hc : c.batch = some b) (s : Stage) :
    let s' := (s.step limit full c.step).2
    s'.items.count .filling = s.items.count .filling ∧ s'.tasks = s.tasks ∧ s'.nobodySends = s.nobodySends ∧
    s'.isDue = s.isDue ∧ s'.isTimeUp = s.isTimeUp ∧ s'.hasPanicked = s.hasPanicked ∧
    s'.isClosed = s.isClosed ∧ s'.queueDropped = s.queueDropped ∧
    (∀ d, s'.items.count (.atWork d) ≤ s.items.count (.atWork d)) ∧ s'.items.length = s.items.length := by
  have same : ∀ d, s.items.count (.atWork d) ≤ s.items.count (.atWork d) := fun _ => Nat.le_refl _
  cases c with
  | take | start | taskEnded | nobodySends | isDue | timeIsUp | close => cases hc
  | find d =>
    simp only [Call.step, step]; split <;> exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, same, rfl⟩
  | handOn d how =>
    simp only [Call.step, step]; split
    · exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, same, rfl⟩
    · split <;> exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, same, rfl⟩
  | leave d n reason =>
    simp only [Call.step, step]; split
    · exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, same, rfl⟩
    · split
      · exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, same, rfl⟩
      · rename_i h
        have := moved (b := d) (n := n.val) (x := .left reason.val) (l := s.items) rfl (by simp) (by omega)
        exact ⟨this.1, rfl, rfl, rfl, rfl, rfl, rfl, rfl, this.2.1, this.2.2⟩
  | pass d =>
    simp only [Call.step, step]; split
    · exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, same, rfl⟩
    · split
      · exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, same, rfl⟩
      · rename_i h
        have := moved (b := d) (n := 1) (x := .wentOn) (l := s.items) rfl (by simp) (by omega)
        exact ⟨this.1, rfl, rfl, rfl, rfl, rfl, rfl, rfl, this.2.1, this.2.2⟩
  | act d | hasActed d | holdBack d | goOn d | onlyHandsOn d =>
    simp only [Call.step, step]; split <;> exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, same, rfl⟩
  | finish d how =>
    simp only [Call.step, step]; split
    · exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, same, rfl⟩
    · rename_i a _
      have := moved (b := d) (l := s.items) (fate_cases a.acts how.meant).1 (fate_cases a.acts how.meant).2
        (Nat.le_refl _)
      exact ⟨this.1, rfl, rfl, rfl, rfl, rfl, rfl, rfl, this.2.1, this.2.2⟩

theorem not_told {b : Nat} (hc : c.batch = some b) : Call.nobodySends ≠ c ∧ Call.timeIsUp ≠ c ∧
    Call.taskEnded true ≠ c ∧ Call.close ≠ c ∧ c.isOfLoop = false ∧ c.isTake = false ∧ c.isStart = false ∧
    c.isJoin = false := by
  cases c <;> cases hc <;> exact ⟨by simp, by simp, by simp, by simp, rfl, rfl, rfl, rfl⟩

theorem filling_new (b : Nat) (l : List Item) : (moveAll .filling (.atWork b) l).count .filling = 0 := by
  simpa using count_moveAll (a := Item.filling) (b := .atWork b) .filling l

theorem filling_closed (l : List Item) : (moveAll .filling .dropped l).count .filling = 0 := by
  simpa using count_moveAll (a := Item.filling) (b := .dropped) .filling l

/-- What the history `calls` of a new stage has led to. -/
structure Kept (limit full : Nat) (calls : List Call) (s : Stage) : Prop where
  sound : s.Sound limit
  tasks : s.tasks + joins calls = starts calls
  nobody : s.nobodySends = true ↔ Call.nobodySends ∈ calls
  time : s.isTimeUp = true ↔ Call.timeIsUp ∈ calls
  panicked : s.hasPanicked = true ↔ Call.taskEnded true ∈ calls
  closed : s.isClosed = true ↔ Call.close ∈ calls
  why : s.isClosed = true → s.isTimeUp = true ∨ s.hasPanicked = true
  dropped : s.isClosed = false → s.queueDropped = 0
  /-- Each item that came out of the queue is there. -/
  all : s.items.length + s.queueDropped = items calls
  filling : s.items.count .filling ≤ full
  batch : ∀ b, s.items.count (.atWork b) ≤ full
  few : turns calls + 3 * s.items.count .filling + s.tasks + (!s.nobodySends).toNat + (!s.isTimeUp).toNat
    + (!s.isClosed).toNat ≤ 4 * items calls + 3 + s.isDue.toNat

theorem kept_new : Kept limit full [] {} := by
  constructor <;> first | exact sound_new limit | simp [turns, items, starts, joins]

theorem kept_loop (h : Kept limit full calls s) (m : May limit full s c) :
    Kept limit full (c :: calls) (s.step limit full c.step).2 := by
  have hs := sound_step (full := full) h.sound c.step
  obtain ⟨h1, h2, h3, h4, h5, h6, h7, h8, ha, h9, h10, h11⟩ := h
  cases c with
  | find | handOn | leave | pass | act | hasActed | holdBack | goOn | onlyHandsOn | finish => exact m.elim
  | take =>
    obtain ⟨m1, m2⟩ := m
    cases hc : s.isClosed with
    | true =>
      have e : (s.step limit full Call.take.step).2 = { s with queueDropped := s.queueDropped + 1 } := by
        simp [Call.step, step, hc]
      rw [e] at hs ⊢
      refine ⟨hs, by simpa [starts, joins, Call.isStart, Call.isJoin] using h2, by simpa using h3, by simpa using h4,
        by simpa using h5, by simpa using h6, h7, fun hc' => ?_, ?_, h9, h10, ?_⟩
      · rw [show s.isClosed = false from hc'] at hc; cases hc
      · simp only [items, List.countP_cons, Call.isTake] at ha ⊢; simp; omega
      · simp only [turns, items, List.countP_cons, Call.isOfLoop, Call.batch, Call.isTake] at h11 ⊢
        simp at h11 ⊢; omega
    | false =>
      have m2 : s.items.count .filling < full := by simpa [hc] using m2.elim (by simp [hc]) (·.2.2)
      have e : (s.step limit full Call.take.step).2 = { s with items := s.items ++ [.filling] } := by
        simp [Call.step, step, hc]
      rw [e] at hs ⊢
      have f : (s.items ++ [Item.filling]).count .filling = s.items.count .filling + 1 := by
        simp [List.count_append]
      refine ⟨hs, by simpa [starts, joins, Call.isStart, Call.isJoin] using h2, by simpa using h3, by simpa using h4,
        by simpa using h5, by simpa using h6, h7, h8,
        by simp only [items, List.countP_cons, Call.isTake] at ha ⊢; simp; omega, by rw [f]; omega,
        fun b => by simpa [List.count_append, List.count_cons] using h10 b, ?_⟩
      simp only [f]
      simp only [turns, items, List.countP_cons, Call.isOfLoop, Call.batch, Call.isTake] at h11 ⊢
      simp at h11 ⊢; omega
  | start =>
    have e : (s.step limit full Call.start.step).2 = { s with
        items := moveAll .filling (.atWork s.started) s.items
        batches := (s.started, {}) :: s.batches
        started := s.started + 1
        tasks := s.tasks + 1
        isDue := false } := by simp [Call.step, step, show s.Starts limit full from m]
    rw [e] at hs ⊢
    have hn := h1.noItems _ (batch_new h1)
    have hf : 0 < s.items.count .filling := m.2.2.1
    refine ⟨hs, ?_, by simpa using h3, by simpa using h4, by simpa using h5, by simpa using h6, h7, h8,
      by simpa [items, Call.isTake] using ha, by simp only [filling_new]; exact Nat.zero_le _, fun b => ?_, ?_⟩
    · simp only [starts, joins, List.countP_cons, Call.isStart, Call.isJoin] at h2 ⊢; simp; omega
    · simp only [items_of_new]
      split
      · rename_i hb; subst hb; omega
      · exact h10 b
    · simp only [filling_new]
      simp only [turns, items, List.countP_cons, Call.isOfLoop, Call.batch, Call.isTake] at h11 ⊢
      cases hd : s.isDue <;> simp [hd] at h11 ⊢ <;> omega
  | taskEnded p =>
    have m : s.batches.length < s.tasks := m
    have e : (s.step limit full (Call.taskEnded p).step).2 =
        { s with tasks := s.tasks - 1, hasPanicked := s.hasPanicked || p } := by
      have : ¬ s.tasks ≤ s.batches.length := by omega
      simp [Call.step, step, this]
    rw [e] at hs ⊢
    refine ⟨hs, ?_, by simpa using h3, by simpa using h4, ?_, by simpa using h6, fun hc => ?_, h8,
      by simpa [items, Call.isTake] using ha, h9, h10, ?_⟩
    · simp only [starts, joins, List.countP_cons, Call.isStart, Call.isJoin] at h2 ⊢; simp; omega
    · cases p <;> simp [h5]
    · have := h7 hc
      cases p <;> simp_all
    · simp only [turns, items, List.countP_cons, Call.isOfLoop, Call.batch, Call.isTake] at h11 ⊢
      simp at h11 ⊢; omega
  | nobodySends =>
    have m : s.nobodySends = false := m
    have e : (s.step limit full Call.nobodySends.step).2 = { s with nobodySends := true } := rfl
    rw [e] at hs ⊢
    refine ⟨hs, by simpa [starts, joins, Call.isStart, Call.isJoin] using h2, by simp,
      by simpa using h4, by simpa using h5, by simpa using h6, h7, h8,
      by simpa [items, Call.isTake] using ha, h9, h10, ?_⟩
    simp only [turns, items, List.countP_cons, Call.isOfLoop, Call.batch, Call.isTake, m] at h11 ⊢
    simp at h11 ⊢; omega
  | isDue =>
    obtain ⟨m1, m2, m3⟩ := m
    have e : (s.step limit full Call.isDue.step).2 = { s with isDue := true } := by
      simp [Call.step, step, m3]
    rw [e] at hs ⊢
    refine ⟨hs, by simpa [starts, joins, Call.isStart, Call.isJoin] using h2, by simpa using h3,
      by simpa using h4, by simpa using h5, by simpa using h6, h7, h8,
      by simpa [items, Call.isTake] using ha, h9, h10, ?_⟩
    simp only [turns, items, List.countP_cons, Call.isOfLoop, Call.batch, Call.isTake, m2] at h11 ⊢
    simp at h11 ⊢; omega
  | timeIsUp =>
    have m : s.isTimeUp = false := m
    have e : (s.step limit full Call.timeIsUp.step).2 = { s with isTimeUp := true } := rfl
    rw [e] at hs ⊢
    refine ⟨hs, by simpa [starts, joins, Call.isStart, Call.isJoin] using h2, by simpa using h3,
      by simp, by simpa using h5, by simpa using h6, fun _ => .inl rfl, h8,
      by simpa [items, Call.isTake] using ha, h9, h10, ?_⟩
    simp only [turns, items, List.countP_cons, Call.isOfLoop, Call.batch, Call.isTake, m] at h11 ⊢
    simp at h11 ⊢; omega
  | close =>
    obtain ⟨m1, m2⟩ := m
    have hd := h1.due
    have e : (s.step limit full Call.close.step).2 =
        { s with items := moveAll .filling .dropped s.items, isDue := false, isClosed := true } := rfl
    rw [e] at hs ⊢
    refine ⟨hs, by simpa [starts, joins, Call.isStart, Call.isJoin] using h2, by simpa using h3,
      by simpa using h4, by simpa using h5, by simp, fun _ => m2, fun hc => (by cases hc),
      by simpa [items, Call.isTake] using ha,
      by simp only [filling_closed]; exact Nat.zero_le _,
      fun b => by simp only [items_of_closed]; exact h10 b, ?_⟩
    simp only [filling_closed]
    simp only [turns, items, List.countP_cons, Call.isOfLoop, Call.batch, Call.isTake, m1] at h11 ⊢
    cases hd' : s.isDue with
    | false => simp [hd'] at h11 ⊢; omega
    | true => have := hd hd'; simp [hd'] at h11 ⊢; omega

theorem kept_task {b : Nat} (h : Kept limit full calls s) (hc : c.batch = some b) :
    Kept limit full (c :: calls) (s.step limit full c.step).2 := by
  have hs := sound_step (full := full) h.sound c.step
  obtain ⟨h1, h2, h3, h4, h5, h6, h7, h8, ha, h9, h10, h11⟩ := h
  obtain ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9, e10⟩ := task_step (limit := limit) (full := full) hc s
  obtain ⟨n1, n2, n3, n4, n5, n6, n7, n8⟩ := not_told hc
  refine ⟨hs, ?_, by rw [e3]; simpa [n1] using h3, by rw [e5]; simpa [n2] using h4,
    by rw [e6]; simpa [n3] using h5, by rw [e7]; simpa [n4] using h6, by rw [e5, e6, e7]; exact h7,
    by rw [e7, e8]; exact h8, by rw [e10, e8]; simpa [items, List.countP_cons, n6] using ha, by rw [e1]; exact h9, fun d => Nat.le_trans (e9 d) (h10 d), ?_⟩
  · rw [e2]; simpa [starts, joins, List.countP_cons, n7, n8] using h2
  · rw [e1, e2, e3, e4, e5, e7]; simpa [turns, items, List.countP_cons, n5, n6] using h11

theorem kept (h : Path limit full {} calls s) : Kept limit full calls s := by
  induction h with
  | new => exact kept_new
  | loop _ m ih => exact kept_loop ih m
  | task _ hc ih => exact kept_task ih hc

theorem time_once (h : Path limit full {} calls s) :
    calls.Pairwise (fun later earlier => later = Call.timeIsUp → earlier ≠ Call.timeIsUp) := by
  induction h with
  | new => exact .nil
  | task _ hc ih => exact .cons (fun _ _ he => ((not_told hc).2.1 he.symm).elim) ih
  | @loop xs t x hr m ih =>
    refine .cons (fun b hb hx hs => ?_) ih
    subst x
    subst b
    have off : t.isTimeUp = false := m
    have on := (kept hr).time.2 hb
    simp [off] at on

/-! ## Once the stage has to end -/

theorem few_more {first : Stage} (hs : first.Sound limit) (told : first.isTimeUp = true ∨ first.hasPanicked = true)
    (h : Path limit full first calls s) :
    s.Sound limit ∧ (s.isTimeUp = true ∨ s.hasPanicked = true) ∧ starts calls = 0 ∧
      turns calls + s.tasks + (!s.nobodySends).toNat + (!s.isTimeUp).toNat + (!s.isClosed).toNat
        ≤ items calls + first.tasks + 3 := by
  induction h with
  | new =>
    refine ⟨hs, told, rfl, ?_⟩
    have := Bool.toNat_le (!first.nobodySends)
    have := Bool.toNat_le (!first.isTimeUp)
    have := Bool.toNat_le (!first.isClosed)
    simp only [turns, items, List.countP_nil]; omega
  | @task calls s b c _ hc ih =>
    obtain ⟨i1, i2, i3, i4⟩ := ih
    obtain ⟨e1, e2, e3, e4, e5, e6, e7, e8, e9, e10⟩ := task_step (limit := limit) (full := full) hc s
    obtain ⟨n1, n2, n3, n4, n5, n6, n7, n8⟩ := not_told hc
    refine ⟨sound_step i1 _, by rw [e5, e6]; exact i2, by simpa [starts, List.countP_cons, n7] using i3, ?_⟩
    rw [e2, e3, e5, e7]; simpa [turns, items, List.countP_cons, n5, n6] using i4
  | @loop calls s c _ m ih =>
    obtain ⟨i1, i2, i3, i4⟩ := ih
    have ends : ¬ s.GoesOn := fun g => by have := g.2.1; have := g.2.2; simp_all
    have hs' := sound_step (full := full) i1 c.step
    cases c with
    | find | handOn | leave | pass | act | hasActed | holdBack | goOn | onlyHandsOn | finish => exact m.elim
    | start => exact absurd m.1 ends
    | isDue => exact absurd m.1 ends
    | take =>
      have hc : s.isClosed = true := m.2.elim id fun g => absurd g.1 ends
      have e : (s.step limit full Call.take.step).2 = { s with queueDropped := s.queueDropped + 1 } := by
        simp [Call.step, step, hc]
      rw [e] at hs' ⊢
      refine ⟨hs', i2, by simpa [starts, Call.isStart] using i3, ?_⟩
      simp only [turns, items, List.countP_cons, Call.isOfLoop, Call.batch, Call.isTake] at i4 ⊢
      simp at i4 ⊢; omega
    | taskEnded p =>
      have m : s.batches.length < s.tasks := m
      have e : (s.step limit full (Call.taskEnded p).step).2 =
          { s with tasks := s.tasks - 1, hasPanicked := s.hasPanicked || p } := by
        have : ¬ s.tasks ≤ s.batches.length := by omega
        simp [Call.step, step, this]
      rw [e] at hs' ⊢
      refine ⟨hs', i2.imp id fun e => by simp [e], by simpa [starts, Call.isStart] using i3, ?_⟩
      simp only [turns, items, List.countP_cons, Call.isOfLoop, Call.batch, Call.isTake] at i4 ⊢
      simp at i4 ⊢; omega
    | nobodySends =>
      have m : s.nobodySends = false := m
      refine ⟨hs', i2, by simpa [starts, Call.isStart] using i3, ?_⟩
      simp only [turns, items, List.countP_cons, Call.isOfLoop, Call.batch, Call.isTake, Call.step, step, m] at i4 ⊢
      simp at i4 ⊢; omega
    | timeIsUp =>
      have m : s.isTimeUp = false := m
      refine ⟨hs', .inl rfl, by simpa [starts, Call.isStart] using i3, ?_⟩
      simp only [turns, items, List.countP_cons, Call.isOfLoop, Call.batch, Call.isTake, Call.step, step, m] at i4 ⊢
      simp at i4 ⊢; omega
    | close =>
      have m1 : s.isClosed = false := m.1
      refine ⟨hs', i2, by simpa [starts, Call.isStart] using i3, ?_⟩
      simp only [turns, items, List.countP_cons, Call.isOfLoop, Call.batch, Call.isTake, Call.step, step, m1] at i4 ⊢
      simp at i4 ⊢; omega

end bitmagnet_stage_ledger
