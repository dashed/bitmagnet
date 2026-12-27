module
public import StageLedger.Proof.Numbers
/-! What holds after every history of a stage. This is about `Spec.lean` alone. -/

@[expose] public section

namespace Bitmagnet.Stage.Stage

variable {limit full : Nat}

theorem size_step (s : Stage) (x : Step) : (s.step limit full x).2.size ≤ s.size + 1 := by
  cases x with
  | take => simp only [step]; split <;> simp [size] <;> omega
  | start => simp only [step]; split <;> simp [size] <;> omega
  | find b => simp only [step]; split <;> simp [size]; omega
  | handOn b t => simp only [step]; split; · simp [size]
                  split <;> simp [size]
  | leave b n r => simp only [step]; split; · simp [size]
                   split <;> simp [size]
  | pass b => simp only [step]; split; · simp [size]
              split <;> simp [size]
  | taskEnded p => simp only [step]; split <;> simp [size]
  | nobodySends | isDue | timeIsUp => simp [step, size]
  | act b => simp only [step]; split <;> simp [size, put]
  | hasActed b => simp only [step]; split <;> simp [size, put]
  | holdBack b => simp only [step]; split <;> simp [size, put]
  | goOn b => simp only [step]; split <;> simp [size, put]
  | onlyHandsOn b => simp only [step]; split <;> simp [size, put]
  | finish b how =>
    simp only [step]; split
    · simp [size]
    · simp only [size, length_moveAll]; split <;> omega
  | close => simp [step, size]

theorem sound_run : ∀ (xs : List Step) {s : Stage}, Sound limit s → Sound limit (run limit full s xs).2
  | [], _, h => h
  | x :: xs, _, h => sound_run xs (sound_step h x)

theorem closed_step {s : Stage} (h : s.isClosed = true) (x : Step) : (s.step limit full x).2.isClosed = true := by
  cases x <;> simp only [step] <;> (repeat' split) <;> first | exact h | rfl

/-- Once a stage is closed, nothing goes to work any more, and no batch gets a new item. -/
theorem started_step {s : Stage} (h : s.isClosed = true) (x : Step) :
    (s.step limit full x).2.started = s.started ∧ (s.step limit full x).2.items.length = s.items.length := by
  have hs : ¬ s.Starts limit full := fun hs => by have := hs.1.1; simp_all
  cases x <;> simp only [step] <;> (repeat' split) <;> simp_all [put]

theorem closed_run : ∀ (xs : List Step) {s : Stage}, s.isClosed = true →
    (run limit full s xs).2.isClosed = true ∧ (run limit full s xs).2.started = s.started ∧
      (run limit full s xs).2.items.length = s.items.length
  | [], _, h => ⟨h, rfl, rfl⟩
  | x :: xs, s, h => by
    have h1 := started_step (limit := limit) (full := full) h x
    have h2 := closed_run xs (closed_step (limit := limit) (full := full) h x)
    simp only [run]
    exact ⟨h2.1, h2.2.1.trans h1.1, h2.2.2.trans h1.2⟩

theorem countP_zero {α : Type} {p : α → Bool} {l : List α} (h : ∀ x ∈ l, p x = false) : l.countP p = 0 :=
  List.countP_eq_zero.2 fun x hx => by simp [h x hx]

/-- Without a batch at work, no item is at work and no result waits. -/
theorem idle {s : Stage} (h : Sound limit s) (hb : s.batches = []) :
    s.items.countP Item.isAtWork = 0 ∧ s.results.countP Found.isWaiting = 0 := by
  have hn (b : Nat) : s.batch b = none := by simp [batch, hb]
  constructor
  · refine countP_zero fun x hx => ?_
    cases x with
    | atWork b => exact absurd (h.noItems b (hn b)) (Nat.ne_of_gt (List.count_pos_iff.2 hx))
    | _ => rfl
  · refine countP_zero fun x hx => ?_
    cases x with
    | waiting b => exact absurd (h.noResults b (hn b)) (Nat.ne_of_gt (List.count_pos_iff.2 hx))
    | _ => rfl

end Bitmagnet.Stage.Stage
