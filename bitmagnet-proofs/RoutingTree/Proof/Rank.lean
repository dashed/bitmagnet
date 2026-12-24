module
public import RoutingTree.Proof.Bits
/-! The admission rule and the order of `closest`, on lists of distances. -/

@[expose] public section

namespace Bitmagnet.Bits

variable {w : Nat}

/-- `x` shares more first bits with `p` than each other member of `l`. -/
def Nearest (l : List (BitVec w)) (p x : BitVec w) : Prop :=
  ∀ y ∈ l, y ≠ x → shared y p < shared x p

instance (l : List (BitVec w)) (p x : BitVec w) : Decidable (Nearest l p x) := by
  unfold Nearest; infer_instance

/-- Whether the rule counts the member `x` as closer than `p`. -/
def countsAs (l : List (BitVec w)) (p x : BitVec w) : Bool :=
  if Nearest l p x then decide (p &&& x = p) else decide (x < p)

def rank (l : List (BitVec w)) (p : BitVec w) : Nat := l.countP (countsAs l p)

theorem not_nearest_of {l : List (BitVec w)} {p x y : BitVec w} (hy : y ∈ l) (hne : y ≠ x)
    (h : shared x p ≤ shared y p) : ¬ Nearest l p x := fun hn => by
  have := hn y hy hne; omega

/-- The candidate has a 1 where the members of `z` have a 0. -/
theorem rank_append_one {z o : List (BitVec w)} {p : BitVec w} {d : Nat}
    (hz : ∀ x ∈ z, shared x p = d ∧ x < p) (ho : ∀ x ∈ o, d < shared x p)
    (h2 : 2 ≤ z.length + o.length) (hn : z.Nodup) :
    rank (z ++ o) p = z.length + rank o p := by
  unfold rank
  rw [List.countP_append]
  congr 1
  · rw [List.countP_eq_length]
    intro x hx
    have hnn : ¬ Nearest (z ++ o) p x := by
      cases o with
      | cons y o =>
        refine not_nearest_of (y := y) (by simp) ?_ ?_
        · rintro rfl
          have := ho y (by simp); have := hz y hx; omega
        · have := ho y (by simp); have := hz x hx; omega
      | nil =>
        match z, hx, hn, h2, hz with
        | a :: b :: z, hx, hn, _, hz =>
          have hab : a ≠ b := by rintro rfl; simp at hn
          have ha := hz a (by simp); have hb := hz b (by simp); have hx' := hz x hx
          by_cases hxa : x = a
          · subst hxa
            exact not_nearest_of (y := b) (by simp) (fun h => hab h.symm) (by omega)
          · exact not_nearest_of (y := a) (by simp) (fun h => hxa h.symm) (by omega)
    simp [countsAs, hnn, (hz x hx).2]
  · apply List.countP_congr
    intro x hx
    have : Nearest (z ++ o) p x ↔ Nearest o p x := by
      constructor
      · intro h y hy; exact h y (by simp [hy])
      · intro h y hy hne
        rcases List.mem_append.1 hy with hy | hy
        · have := hz y hy; have := ho x hx; omega
        · exact h y hy hne
    simp [countsAs, this]

/-- The candidate has a 0 where the members of `o` have a 1. -/
theorem rank_append_zero {z o : List (BitVec w)} {p : BitVec w} {d : Nat}
    (ho : ∀ x ∈ o, shared x p = d ∧ ¬ x < p) (hz : ∀ x ∈ z, d < shared x p)
    (h2 : 2 ≤ z.length + o.length) (hn : o.Nodup) :
    rank (z ++ o) p = rank z p := by
  unfold rank
  rw [List.countP_append]
  have h0 : o.countP (countsAs (z ++ o) p) = 0 := by
    rw [List.countP_eq_zero]
    intro x hx
    have hnn : ¬ Nearest (z ++ o) p x := by
      cases z with
      | cons y z =>
        refine not_nearest_of (y := y) (by simp) ?_ ?_
        · rintro rfl
          have := hz y (by simp); have := ho y hx; omega
        · have := hz y (by simp); have := ho x hx; omega
      | nil =>
        match o, hx, hn, h2, ho with
        | a :: b :: o, hx, hn, _, ho =>
          have hab : a ≠ b := by rintro rfl; simp at hn
          have ha := ho a (by simp); have hb := ho b (by simp); have hx' := ho x hx
          by_cases hxa : x = a
          · subst hxa
            exact not_nearest_of (y := b) (by simp) (fun h => hab h.symm) (by omega)
          · exact not_nearest_of (y := a) (by simp) (fun h => hxa h.symm) (by omega)
    simp [countsAs, hnn, (ho x hx).2]
  rw [h0, Nat.add_zero]
  apply List.countP_congr
  intro x hx
  have : Nearest (z ++ o) p x ↔ Nearest z p x := by
    constructor
    · intro h y hy; exact h y (by simp [hy])
    · intro h y hy hne
      rcases List.mem_append.1 hy with hy | hy
      · exact h y hy hne
      · have := ho y hy; have := hz x hx; omega
  simp [countsAs, this]

theorem rank_single (x p : BitVec w) : rank [x] p = if p &&& x = p then 1 else 0 := by
  have : Nearest [x] p x := by intro y hy hne; simp at hy; contradiction
  by_cases h : p &&& x = p <;> simp [rank, countsAs, this, h]

theorem subset_iff {p x : BitVec w} :
    p &&& x = p ↔ ∀ j < w, p.getMsbD j = true → x.getMsbD j = true := by
  constructor
  · intro h j hj hp
    have : (p &&& x).getMsbD j = p.getMsbD j := by rw [h]
    simpa [hp] using this
  · intro h
    apply eq_of_agree
    intro j hj
    have := h j hj
    cases hp : p.getMsbD j <;> simp_all

/-- `r` is what the order `R` puts first in `l`, at most `n` of them. -/
def Top (R : BitVec w → BitVec w → Prop) (l : List (BitVec w)) (n : Nat) (r : List (BitVec w)) :
    Prop :=
  ∃ rest, (r ++ rest).Perm l ∧ r.Pairwise R ∧ (∀ x ∈ r, ∀ y ∈ rest, R x y) ∧
    r.length = min n l.length

theorem Top.length {R : BitVec w → BitVec w → Prop} {l r : List (BitVec w)} {n : Nat}
    (h : Top R l n r) : r.length = min n l.length := by obtain ⟨_, _, _, _, e⟩ := h; exact e

theorem Top.append {R : BitVec w → BitVec w → Prop} {a b : List (BitVec w)} {n : Nat}
    {r s : List (BitVec w)} (ha : Top R a n r) (hb : Top R b (n - r.length) s)
    (h : ∀ x ∈ a, ∀ y ∈ b, R x y) : Top R (a ++ b) n (r ++ s) := by
  obtain ⟨ra, pa, oa, ca, la⟩ := ha
  obtain ⟨rb, pb, ob, cb, lb⟩ := hb
  have hla := pa.length_eq
  have hlb := pb.length_eq
  simp only [List.length_append] at hla hlb
  have ina : ∀ x, x ∈ r ∨ x ∈ ra → x ∈ a := fun x hx => pa.mem_iff.1 (List.mem_append.2 hx)
  have inb : ∀ x, x ∈ s ∨ x ∈ rb → x ∈ b := fun x hx => pb.mem_iff.1 (List.mem_append.2 hx)
  have hs : ∀ x ∈ s, ra = [] := fun x hx => by
    have := List.length_pos_of_mem hx
    exact List.eq_nil_of_length_eq_zero (by omega)
  refine ⟨ra ++ rb, ?_, ?_, ?_, by simp; omega⟩
  · have p1 : (r ++ s ++ (ra ++ rb)).Perm (r ++ ra ++ (s ++ rb)) := by
      simp only [List.append_assoc]
      apply List.Perm.append_left
      simp only [← List.append_assoc]
      exact List.Perm.append_right _ List.perm_append_comm
    exact p1.trans (pa.append pb)
  · rw [List.pairwise_append]
    exact ⟨oa, ob, fun x hx y hy => h x (ina x (.inl hx)) y (inb y (.inl hy))⟩
  · intro x hx y hy
    rcases List.mem_append.1 hx with hx | hx <;> rcases List.mem_append.1 hy with hy | hy
    · exact ca x hx y hy
    · exact h x (ina x (.inl hx)) y (inb y (.inr hy))
    · rw [hs x hx] at hy; simp at hy
    · exact cb x hx y hy

theorem Top.mono {R Q : BitVec w → BitVec w → Prop} {l r : List (BitVec w)} {n : Nat}
    (h : Top R l n r) (hq : ∀ x ∈ l, ∀ y ∈ l, R x y → Q x y) : Top Q l n r := by
  obtain ⟨rest, p, o, c, e⟩ := h
  have mem : ∀ x, x ∈ r ∨ x ∈ rest → x ∈ l := fun x hx => p.mem_iff.1 (List.mem_append.2 hx)
  exact ⟨rest, p, o.imp_of_mem fun hx hy hr => hq _ (mem _ (.inl hx)) _ (mem _ (.inl hy)) hr,
    fun x hx y hy => hq x (mem x (.inl hx)) y (mem y (.inr hy)) (c x hx y hy), e⟩

theorem Top.swap {R : BitVec w → BitVec w → Prop} {a b r : List (BitVec w)} {n : Nat}
    (h : Top R (a ++ b) n r) : Top R (b ++ a) n r := by
  obtain ⟨rest, p, o, c, e⟩ := h
  exact ⟨rest, p.trans List.perm_append_comm, o, c, by simpa [Nat.add_comm] using e⟩

theorem Top.nil {R : BitVec w → BitVec w → Prop} (n : Nat) : Top R [] n [] := ⟨[], by simp⟩

theorem Top.zero {R : BitVec w → BitVec w → Prop} (l : List (BitVec w)) : Top R l 0 [] :=
  ⟨l, by simp⟩

theorem Top.single {R : BitVec w → BitVec w → Prop} (x : BitVec w) {n : Nat} (h : 0 < n) :
    Top R [x] n [x] := ⟨[], by simp; omega⟩

/-- If the first part is long enough, the second has nothing to add. -/
theorem Top.enough {R : BitVec w → BitVec w → Prop} {a b r : List (BitVec w)} {n : Nat}
    (ha : Top R a n r) (hn : n ≤ r.length) (h : ∀ x ∈ a, ∀ y ∈ b, R x y) : Top R (a ++ b) n r := by
  have := Top.append (s := []) ha (by rw [Nat.sub_eq_zero_of_le hn]; exact Top.zero b) h
  simpa using this

/-- Longer common prefix with `p` first, and among equals the smaller number. -/
def Before (p x y : BitVec w) : Prop :=
  shared y p < shared x p ∨ (shared y p = shared x p ∧ x < y)

/-! Two strings that share their first `d` bits, and differ in the next one or not. -/

theorem one_apart {x p : BitVec w} {d : Nat} (hd : d < w) (h : ∀ j < d, x.getMsbD j = p.getMsbD j)
    (hx : x.getMsbD d = false) (hp : p.getMsbD d = true) : shared x p = d ∧ x < p :=
  ⟨shared_eq hd h (by simp [hx, hp]), lt_of_first hd h hx hp⟩

theorem zero_apart {x p : BitVec w} {d : Nat} (hd : d < w) (h : ∀ j < d, x.getMsbD j = p.getMsbD j)
    (hx : x.getMsbD d = true) (hp : p.getMsbD d = false) : shared x p = d ∧ ¬ x < p := by
  refine ⟨shared_eq hd h (by simp [hx, hp]), ?_⟩
  have := lt_of_first hd (fun j hj => (h j hj).symm) hp hx
  rw [BitVec.lt_def] at *; omega

end Bitmagnet.Bits
