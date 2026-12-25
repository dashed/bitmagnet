module
public import MetadataExchange.Proof.Pieces
public import Batteries.Data.List.Perm
/-! Pieces in a list, each with its number, in the order of the numbers. That is how the code keeps them. -/

@[expose] public section

namespace MetadataExchange

variable {α : Type}

/-- Pieces that belong to metadata of this size, in their order, and none of them twice. -/
structure Good (size : Nat) (rows : List (Nat × List α)) : Prop where
  up : (rows.map (·.1)).Pairwise (· < ·)
  exists_ : ∀ r ∈ rows, r.1 < count size
  whole : ∀ r ∈ rows, r.2.length = lengthOf size r.1

/-- What such a list says has arrived. -/
def arrivedIn (rows : List (Nat × List α)) : Arrived α := fun i => rows.lookup i

theorem good_nil (size : Nat) : Good size ([] : List (Nat × List α)) := ⟨by simp, by simp, by simp⟩

theorem arrivedIn_nil : arrivedIn ([] : List (Nat × List α)) = Arrived.nothing := rfl

theorem lookup_none {rows : List (Nat × List α)} {i : Nat} : rows.lookup i = none ↔ ∀ r ∈ rows, r.1 ≠ i := by
  rw [List.lookup_eq_none_iff]
  constructor <;> intro h r hr <;> have := h r hr <;> simp only [bne_iff_ne] at * <;> omega

/-- The bytes at a number are those of the row with that number. -/
theorem lookup_mem : ∀ {rows : List (Nat × List α)}, (rows.map (·.1)).Pairwise (· < ·) → ∀ {r}, r ∈ rows →
    rows.lookup r.1 = some r.2
  | [], _, _, h => by simp at h
  | (n, b) :: rows, up, r, h => by
    rw [List.map_cons, List.pairwise_cons] at up
    rcases List.mem_cons.1 h with rfl | h
    · simp
    · have : n < r.1 := up.1 r.1 (List.mem_map_of_mem h)
      rw [List.lookup_cons, show (r.1 == n) = false by simp; omega]
      exact lookup_mem up.2 h

/-- A piece put in between those before it and those after it. -/
theorem good_insert {size n : Nat} {b : List α} {before after : List (Nat × List α)}
    (good : Good size (before ++ after)) (hb : ∀ r ∈ before, r.1 < n) (ha : ∀ r ∈ after, n < r.1)
    (some : n < count size) (whole : b.length = lengthOf size n) : Good size (before ++ (n, b) :: after) := by
  obtain ⟨up, ex, len⟩ := good
  rw [List.map_append, List.pairwise_append] at up
  refine ⟨?_, ?_, ?_⟩
  · rw [List.map_append, List.map_cons, List.pairwise_append, List.pairwise_cons]
    refine ⟨up.1, ⟨?_, up.2.1⟩, ?_⟩
    · intro x hx
      obtain ⟨r, hr, rfl⟩ := List.mem_map.1 hx
      exact ha r hr
    · intro x hx y hy
      rcases List.mem_cons.1 hy with rfl | hy
      · obtain ⟨r, hr, rfl⟩ := List.mem_map.1 hx
        exact hb r hr
      · exact up.2.2 x hx y hy
  · intro r hr
    rcases List.mem_append.1 hr with hr | hr
    · exact ex r (List.mem_append_left _ hr)
    · rcases List.mem_cons.1 hr with rfl | hr
      · exact some
      · exact ex r (List.mem_append_right _ hr)
  · intro r hr
    rcases List.mem_append.1 hr with hr | hr
    · exact len r (List.mem_append_left _ hr)
    · rcases List.mem_cons.1 hr with rfl | hr
      · exact whole
      · exact len r (List.mem_append_right _ hr)

theorem arrivedIn_insert {n : Nat} {b : List α} {before after : List (Nat × List α)}
    (hb : ∀ r ∈ before, r.1 < n) :
    arrivedIn (before ++ (n, b) :: after) = (arrivedIn (before ++ after)).add n b := by
  funext i
  unfold arrivedIn Arrived.add
  induction before with
  | nil =>
    simp only [List.nil_append, List.lookup_cons]
    by_cases h : i = n
    · simp [h]
    · simp [h, show (i == n) = false by simpa using h]
  | cons r before ih =>
    obtain ⟨m, c⟩ := r
    have here : m < n := hb (m, c) List.mem_cons_self
    simp only [List.cons_append, List.lookup_cons, ih (fun r hr => hb r (List.mem_cons_of_mem _ hr))]
    by_cases h : i = m
    · simp [h, show m ≠ n by omega]
    · simp [show (i == m) = false by simpa using h]

/-- As many pieces as there are means all of them, in the order of the metadata. -/
theorem good_all {size : Nat} {rows : List (Nat × List α)} (good : Good size rows) (all : count size ≤ rows.length) :
    (arrivedIn rows).All size ∧ rows.flatMap (·.2) = (arrivedIn rows).join size := by
  have most := ascending_length good.up (fun _ _ => Nat.zero_le _) (n := count size)
    (fun x hx => by obtain ⟨r, hr, rfl⟩ := List.mem_map.1 hx; exact good.exists_ r hr)
  rw [List.length_map] at most
  have len : rows.length = count size := by omega
  have numbers : rows.map (·.1) = List.range (count size) := by
    have := ascending_eq_range good.up (fun x hx => by
      obtain ⟨r, hr, rfl⟩ := List.mem_map.1 hx
      rw [List.length_map, len]; exact good.exists_ r hr)
    rwa [List.length_map, len] at this
  constructor
  · intro i hi
    obtain ⟨r, hr, rfl⟩ := List.mem_map.1 (numbers ▸ List.mem_range.2 hi)
    unfold arrivedIn
    rw [lookup_mem good.up hr]; rfl
  · unfold Arrived.join
    rw [← numbers, List.flatMap_map]
    have same : ∀ l : List (Nat × List α), (∀ r ∈ l, r ∈ rows) →
        l.flatMap (·.2) = l.flatMap fun r => (arrivedIn rows r.1).getD [] := by
      intro l
      induction l with
      | nil => intro _; rfl
      | cons r l ih =>
        intro sub
        rw [List.flatMap_cons, List.flatMap_cons, ih fun r hr => sub r (List.mem_cons_of_mem _ hr)]
        unfold arrivedIn
        rw [lookup_mem good.up (sub r List.mem_cons_self)]; rfl
    exact same rows fun _ hr => hr

/-- With fewer pieces, one is missing. -/
theorem good_some {size : Nat} {rows : List (Nat × List α)} (few : rows.length < count size) :
    ¬ (arrivedIn rows).All size := by
  intro all
  have sub : List.range (count size) ⊆ rows.map (·.1) := by
    intro i hi
    have here := all i (List.mem_range.1 hi)
    refine Classical.byContradiction fun absent => ?_
    have : rows.lookup i = none := lookup_none.2 fun r hr eq => absent (eq ▸ List.mem_map_of_mem hr)
    unfold arrivedIn at here
    rw [this] at here; simp at here
  have := (List.subperm_of_subset List.nodup_range sub).length_le
  rw [List.length_range, List.length_map] at this
  omega

theorem lengths_le {size : Nat} : ∀ {l : List Nat} {k : Nat}, l.Pairwise (· < ·) → (∀ x ∈ l, k ≤ x) →
    (∀ x ∈ l, x < count size) → (l.map (lengthOf size)).sum + min size (k * pieceSize) ≤ size
  | [], k, _, _, _ => by simp; omega
  | x :: l, k, up, low, high => by
    rw [List.pairwise_cons] at up
    have here := low x List.mem_cons_self
    have start := lt_count.1 (high x List.mem_cons_self)
    have rest := lengths_le (l := l) (k := x + 1) up.2 (fun y hy => up.1 y hy)
      (fun y hy => high y (List.mem_cons_of_mem _ hy))
    have mono := Nat.mul_le_mul_right pieceSize here
    rw [List.map_cons, List.sum_cons]
    unfold lengthOf pieceSize at *; omega

/-- All pieces together are never longer than the metadata. -/
theorem good_held {size : Nat} {rows : List (Nat × List α)} (good : Good size rows) :
    (rows.map (·.2.length)).sum ≤ size := by
  have := lengths_le (k := 0) good.up (fun _ _ => Nat.zero_le _)
    (fun x hx => by obtain ⟨r, hr, rfl⟩ := List.mem_map.1 hx; exact good.exists_ r hr)
  have eq : rows.map (·.2.length) = (rows.map (·.1)).map (lengthOf size) := by
    rw [List.map_map]
    apply List.map_congr_left
    intro r hr
    exact good.whole r hr
  rw [eq]
  exact Nat.le_trans (Nat.le_add_right _ _) this

theorem good_length {size : Nat} {rows : List (Nat × List α)} (good : Good size rows) : rows.length ≤ count size := by
  have := ascending_length good.up (fun _ _ => Nat.zero_le _) (n := count size)
    (fun x hx => by obtain ⟨r, hr, rfl⟩ := List.mem_map.1 hx; exact good.exists_ r hr)
  rwa [List.length_map, Nat.sub_zero] at this

end MetadataExchange
