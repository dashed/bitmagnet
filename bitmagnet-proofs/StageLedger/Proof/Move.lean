module
public import StageLedger.Spec
/-! What moving items from one fate to another does to the numbers. -/

@[expose] public section

namespace Bitmagnet.Stage

variable {α : Type} [DecidableEq α] {a b : α}

@[simp] theorem move_nil (n : Nat) : move a b n [] = [] := by cases n <;> rfl

@[simp] theorem move_zero (l : List α) : move a b 0 l = l := by cases l <;> rfl

@[simp] theorem length_move : ∀ (l : List α) (n : Nat), (move a b n l).length = l.length
  | [], n => by simp
  | x :: l, 0 => by simp
  | x :: l, n + 1 => by
    simp only [move]
    split <;> simp [length_move l]

/-- The one lemma about `move`: those that are moved leave where `a` counts, and arrive where `b` counts. -/
theorem countP_move (p : α → Bool) (l : List α) (n : Nat) (h : n ≤ l.count a) :
    (move a b n l).countP p + (if p a then n else 0) = l.countP p + (if p b then n else 0) := by
  induction l generalizing n with
  | nil =>
    have : n = 0 := by simpa using h
    subst this; simp
  | cons x l ih =>
    cases n with
    | zero => simp
    | succ n =>
      simp only [move]
      by_cases hx : x = a
      · subst hx
        have := ih n (by simpa [List.count_cons] using h)
        simp only [ite_true, List.countP_cons]
        cases h1 : p x <;> cases h2 : p b <;> simp [h1, h2] at this ⊢ <;> omega
      · have := ih (n + 1) (by simpa [List.count_cons, hx] using h)
        simp only [hx, ite_false, List.countP_cons]
        omega

theorem count_move (c : α) (l : List α) (n : Nat) (h : n ≤ l.count a) :
    (move a b n l).count c + (if a = c then n else 0) = l.count c + (if b = c then n else 0) := by
  simpa [List.count, beq_iff_eq] using countP_move (a := a) (b := b) (· == c) l n (by simpa [List.count] using h)

theorem countP_moveAll (p : α → Bool) (l : List α) :
    (moveAll a b l).countP p + (if p a then l.count a else 0)
      = l.countP p + (if p b then l.count a else 0) :=
  countP_move p l _ (Nat.le_refl _)

theorem count_moveAll (c : α) (l : List α) :
    (moveAll a b l).count c + (if a = c then l.count a else 0)
      = l.count c + (if b = c then l.count a else 0) :=
  count_move c l _ (Nat.le_refl _)

@[simp] theorem length_moveAll (l : List α) : (moveAll a b l).length = l.length := length_move l _

end Bitmagnet.Stage
