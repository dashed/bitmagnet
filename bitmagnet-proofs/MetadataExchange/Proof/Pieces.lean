module
public import MetadataExchange.Spec
/-! Pieces and the whole. This is about `Spec.lean` alone. -/

@[expose] public section

namespace MetadataExchange

variable {α : Type}

theorem count_mul (size : Nat) : size ≤ count size * pieceSize := by
  unfold count pieceSize; omega

theorem lt_count {size i : Nat} : i < count size ↔ i * pieceSize < size := by
  unfold count pieceSize; omega

theorem lengthOf_pos {size i : Nat} (h : i < count size) : 0 < lengthOf size i := by
  have := lt_count.1 h
  unfold lengthOf pieceSize at *; omega

/-- All pieces but the last are full. -/
theorem lengthOf_full {size i : Nat} (h : i + 1 < count size) : lengthOf size i = pieceSize := by
  have := lt_count.1 h
  unfold lengthOf pieceSize at *; omega

theorem cut_length (whole : List α) (i : Nat) : (cut whole i).length = lengthOf whole.length i := by
  simp [cut, lengthOf]

/-- The first `n` pieces are the first `n` times 16 KiB. -/
theorem cuts_take (whole : List α) (n : Nat) :
    (List.range n).flatMap (cut whole) = whole.take (n * pieceSize) := by
  induction n with
  | zero => simp
  | succ n ih => rw [List.range_succ, List.flatMap_append, ih, Nat.add_mul, Nat.one_mul, List.take_add]; simp [cut]

/-- The pieces of some metadata are the metadata. -/
theorem cuts_join (whole : List α) : (List.range (count whole.length)).flatMap (cut whole) = whole := by
  rw [cuts_take, List.take_of_length_le (count_mul _)]

/-- The first `n` pieces, if each has its length. -/
theorem flatMap_length {size : Nat} {f : Nat → List α} :
    ∀ {n : Nat}, (∀ i < n, (f i).length = lengthOf size i) → n ≤ count size →
      ((List.range n).flatMap f).length = min size (n * pieceSize)
  | 0, _, _ => by simp
  | n + 1, len, le => by
    have ih := flatMap_length (n := n) (fun i h => len i (by omega)) (by omega)
    have := len n (by omega)
    have := lt_count.1 (show n < count size by omega)
    rw [List.range_succ, List.flatMap_append, List.length_append, ih]
    simp only [List.flatMap_cons, List.flatMap_nil, List.append_nil, *]
    unfold lengthOf pieceSize at *; omega

theorem join_length {size : Nat} {f : Nat → List α} (len : ∀ i < count size, (f i).length = lengthOf size i) :
    ((List.range (count size)).flatMap f).length = size := by
  rw [flatMap_length len (Nat.le_refl _), Nat.min_eq_left (count_mul size)]

/-- Each piece is where it belongs: cut again, the whole gives back the pieces. -/
theorem cut_join {size : Nat} {f : Nat → List α} (len : ∀ i < count size, (f i).length = lengthOf size i)
    {i : Nat} (h : i < count size) : cut ((List.range (count size)).flatMap f) i = f i := by
  have start := lt_count.1 h
  -- what comes before the piece, the piece, and what comes after it
  have parts : (List.range (count size)).flatMap f
      = (List.range i).flatMap f ++ (f i ++ (List.range' (i + 1) (count size - (i + 1))).flatMap f) := by
    rw [← List.flatMap_cons, ← List.range'_succ, ← List.flatMap_append, List.range_eq_range', List.range_eq_range']
    rw [show count size - (i + 1) + 1 = count size - i by omega]
    have := List.range'_append (s := 0) (m := i) (n := count size - i) (step := 1)
    simp only [Nat.zero_add, Nat.one_mul] at this
    rw [this, show i + (count size - i) = count size by omega]
  have before := flatMap_length (size := size) (f := f) (n := i) (fun j hj => len j (by omega)) (by omega)
  rw [Nat.min_eq_right (Nat.le_of_lt start)] at before
  rw [cut, parts, ← before, List.drop_left]
  by_cases last : i + 1 = count size
  · rw [show count size - (i + 1) = 0 by omega]
    simp only [List.range'_zero, List.flatMap_nil, List.append_nil]
    exact List.take_of_length_le (by rw [len i h]; exact Nat.min_le_left _ _)
  · have full : (f i).length = pieceSize := by rw [len i h]; exact lengthOf_full (by omega)
    rw [← full, List.take_left]

/-! ## Numbers in a row -/

/-- Ascending numbers from `k` on that leave no room for a gap are all numbers. -/
theorem ascending_eq_range' : ∀ {l : List Nat} {k : Nat}, l.Pairwise (· < ·) → (∀ x ∈ l, k ≤ x) →
    (∀ x ∈ l, x < k + l.length) → l = List.range' k l.length
  | [], _, _, _, _ => rfl
  | x :: l, k, up, low, high => by
    rw [List.pairwise_cons] at up
    have here := low x List.mem_cons_self
    have rest := ascending_eq_range' (l := l) (k := k + 1) up.2
      (fun y hy => by have := up.1 y hy; omega)
      (fun y hy => by have := high y (List.mem_cons_of_mem _ hy); simp only [List.length_cons] at this; omega)
    have first : x = k := by
      cases l with
      | nil => have := high x List.mem_cons_self; simp at this; omega
      | cons y l =>
        have := up.1 y List.mem_cons_self
        rw [List.length_cons, List.range'_succ, List.cons.injEq] at rest
        omega
    rw [List.length_cons, List.range'_succ, ← rest, first]

theorem ascending_eq_range {l : List Nat} (up : l.Pairwise (· < ·)) (high : ∀ x ∈ l, x < l.length) :
    l = List.range l.length := by
  rw [List.range_eq_range']
  exact ascending_eq_range' up (fun _ _ => Nat.zero_le _) (by simpa using high)

theorem ascending_length : ∀ {l : List Nat} {k n : Nat}, l.Pairwise (· < ·) → (∀ x ∈ l, k ≤ x) →
    (∀ x ∈ l, x < n) → l.length ≤ n - k
  | [], _, _, _, _, _ => Nat.zero_le _
  | x :: l, k, n, up, low, high => by
    rw [List.pairwise_cons] at up
    have here := low x List.mem_cons_self
    have top := high x List.mem_cons_self
    have rest := ascending_length (l := l) (k := x + 1) (n := n) up.2 (fun y hy => up.1 y hy)
      (fun y hy => high y (List.mem_cons_of_mem _ hy))
    simp only [List.length_cons]; omega

end MetadataExchange
