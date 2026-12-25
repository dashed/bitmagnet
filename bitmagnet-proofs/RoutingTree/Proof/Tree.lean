module
public import RoutingTree.Proof.Scalars
public import RoutingTree.Proof.Pairs
public import RoutingTree.Proof.Rank
/-! What each function of the tree does, for a node that holds exactly the IDs of a list, each with its value. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet

namespace bitmagnet_routing_tree.TrieNode

variable {V : Type}

/-- The IDs of a list of members. -/
abbrev ids (l : List (Dht.Id × V)) : List Dht.Id := l.map Prod.fst

/-- The node that is reached after `d` bits holds exactly the members in the list, in the rising order of their
IDs, and it is in order: each ID is on its side, a branch has at least two, and its two counts are true. -/
inductive Holds : TrieNode V → Nat → List (Dht.Id × V) → Prop
  | empty (d : Nat) : Holds .Empty d []
  | leaf (a : RawId) (v : V) (d : Nat) : Holds (.Leaf a v) d [(idOf a, v)]
  | branch {z o : TrieNode V} {kz ko : Usize} {d : Nat} {zs os : List (Dht.Id × V)}
      (room : d < 160) (left : Holds z (d + 1) zs) (right : Holds o (d + 1) os)
      (zeros : ∀ x ∈ zs, x.1.getMsbD d = false) (ones : ∀ x ∈ os, x.1.getMsbD d = true)
      (two : 2 ≤ zs.length + os.length)
      (countLeft : kz.val = zs.length) (countRight : ko.val = os.length) :
      Holds (.Branch (pair z o) (pair kz ko)) d (zs ++ os)

/-- All members have the first `d` bits of `p`. -/
def Agree (p : Dht.Id) (d : Nat) (l : List (Dht.Id × V)) : Prop :=
  ∀ x ∈ l, ∀ j < d, x.1.getMsbD j = p.getMsbD j

theorem Agree.zero (p : Dht.Id) (l : List (Dht.Id × V)) : Agree p 0 l :=
  fun _ _ j hj => absurd hj (Nat.not_lt_zero j)

theorem Agree.left {p d} {zs os : List (Dht.Id × V)} (h : Agree p d (zs ++ os)) : Agree p d zs :=
  fun x hx => h x (List.mem_append_left _ hx)

theorem Agree.right {p d} {zs os : List (Dht.Id × V)} (h : Agree p d (zs ++ os)) : Agree p d os :=
  fun x hx => h x (List.mem_append_right _ hx)

theorem Agree.deeper {p d} {l : List (Dht.Id × V)} (h : Agree p d l)
    (hb : ∀ x ∈ l, x.1.getMsbD d = p.getMsbD d) : Agree p (d + 1) l := fun x hx j hj => by
  rcases Nat.lt_succ_iff_lt_or_eq.1 hj with h' | rfl
  · exact h x hx j h'
  · exact hb x hx

/-- Members of one node have their first `d` bits in common, whatever these are. -/
theorem Agree.self {p d} {l : List (Dht.Id × V)} (h : Agree p d l) {q} (hq : q ∈ l) : Agree q.1 d l :=
  fun x hx j hj => (h x hx j hj).trans (h q hq j hj).symm

theorem Holds.sorted {t : TrieNode V} {d l} (h : Holds t d l) :
    ∀ p, Agree p d l → l.Pairwise (fun x y => x.1 < y.1) := by
  induction h with
  | empty => simp
  | leaf => simp
  | branch room left right zeros ones two cl cr ihl ihr =>
    rename_i d zs os
    intro p hp
    rw [List.pairwise_append]
    have deep : ∀ {l' : List (Dht.Id × V)}, Agree p d l' → ∀ v, (∀ x ∈ l', x.1.getMsbD d = v) →
        ∃ q, Agree q (d + 1) l' := by
      intro l' ha v hv
      cases l' with
      | nil => exact ⟨0, by simp [Agree]⟩
      | cons q l' =>
        exact ⟨q.1, (ha.self (by simp)).deeper fun x hx => (hv x hx).trans (hv q (by simp)).symm⟩
    obtain ⟨q, hq⟩ := deep hp.left _ zeros
    obtain ⟨q', hq'⟩ := deep hp.right _ ones
    refine ⟨ihl q hq, ihr q' hq', fun x hx y hy => ?_⟩
    exact Bits.lt_of_first room
      (fun j hj => (hp.left x hx j hj).trans (hp.right y hy j hj).symm) (zeros x hx) (ones y hy)

theorem Holds.nodup {t : TrieNode V} {d l} (h : Holds t d l) {p} (hp : Agree p d l) : (ids l).Nodup := by
  rw [List.Nodup, List.pairwise_map]
  exact (h.sorted p hp).imp fun {a b} hab e => by rw [e] at hab; exact absurd hab (BitVec.lt_irrefl _)

theorem Holds.eq_empty {t : TrieNode V} {d l} (h : Holds t d l) (h0 : l.length = 0) : t = .Empty := by
  cases h with
  | empty => rfl
  | leaf => simp at h0
  | branch _ _ _ _ _ two => simp at h0; simp [h0] at two

theorem Holds.eq_leaf {t : TrieNode V} {d l} (h : Holds t d l) (h1 : l.length = 1) :
    ∃ a v, t = .Leaf a v ∧ l = [(idOf a, v)] := by
  cases h with
  | empty => simp at h1
  | leaf a v => exact ⟨a, v, rfl, rfl⟩
  | branch _ _ _ _ _ two => simp at h1; omega

/-- An ID whose next bit is the other one is not on this side. -/
theorem not_on_side {l : List (Dht.Id × V)} {a : Dht.Id} {d : Nat} {b : Bool}
    (h : ∀ x ∈ l, x.1.getMsbD d = b) (ha : a.getMsbD d = !b) : a ∉ ids l := fun hm => by
  obtain ⟨x, hx, rfl⟩ := List.mem_map.1 hm
  rw [h x hx] at ha; cases b <;> simp at ha

theorem mem_ids {l : List (Dht.Id × V)} {a : Dht.Id} {v : V} (h : (a, v) ∈ l) : a ∈ ids l :=
  List.mem_map.2 ⟨_, h, rfl⟩

/-! Counting and looking up. -/

theorem count_spec {t : TrieNode V} {d l} (h : Holds t d l) (hl : l.length ≤ Usize.max) :
    TrieNode.count t ⦃ c => c.val = l.length ⦄ := by
  unfold TrieNode.count
  cases h with
  | empty => simp
  | leaf => simp
  | branch _ _ _ _ _ _ cl cr =>
    simp only [index_zero, index_one, bind_ok]
    apply spec_mono (Usize.add_spec (by rw [cl, cr]; simpa using hl))
    intro c hc
    simp [hc, cl, cr]

theorem contains_spec {t : TrieNode V} {d l} (h : Holds t d l) (a : RawId) :
    ∀ u : Usize, u.val = d → TrieNode.contains t a u ⦃ b => b = decide (idOf a ∈ ids l) ⦄ := by
  induction h with
  | empty => intro u _; rw [TrieNode.contains]; simp
  | leaf e =>
    intro u _
    rw [TrieNode.contains]
    apply spec_mono (rawEq_spec e a)
    rintro b rfl
    simp [idOf_inj, eq_comm]
  | branch room _ _ zeros ones _ _ _ ihl ihr =>
    rename_i d zs os _ _ _ _ _
    intro u hu
    rw [TrieNode.contains]
    simp only [lift]
    apply spec_bind (bit_spec a u (by omega))
    rintro b hb
    simp only [bind_ok]
    rw [index_pair]
    simp only [bind_ok]
    apply spec_bind (next_spec u (by omega))
    intro v hv
    rw [hu] at hb
    cases b
    · apply spec_mono (ihl v (by omega))
      rintro _ rfl
      have := not_on_side ones hb.symm
      simp only [ids, List.map_append, List.mem_append] at this ⊢
      simp [this]
    · apply spec_mono (ihr v (by omega))
      rintro _ rfl
      have := not_on_side zeros hb.symm
      simp only [ids, List.map_append, List.mem_append] at this ⊢
      simp [this]

theorem get_spec {t : TrieNode V} {d l} (h : Holds t d l) (a : RawId) :
    ∀ u : Usize, u.val = d → TrieNode.get t a u ⦃ r => ∀ v, r = some v ↔ (idOf a, v) ∈ l ⦄ := by
  induction h with
  | empty => intro u _; rw [TrieNode.get]; simp
  | leaf e w =>
    intro u _
    rw [TrieNode.get]
    apply spec_bind (rawEq_spec e a)
    rintro b rfl
    by_cases he : e = a
    · subst he; simp [eq_comm]
    · have : idOf a ≠ idOf e := fun h => he (idOf_injective h).symm
      simp [he, this]
  | branch room _ _ zeros ones _ _ _ ihl ihr =>
    rename_i d zs os _ _ _ _ _
    intro u hu
    rw [TrieNode.get]
    simp only [lift]
    apply spec_bind (bit_spec a u (by omega))
    rintro b hb
    simp only [bind_ok]
    rw [index_pair]
    simp only [bind_ok]
    apply spec_bind (next_spec u (by omega))
    intro v hv
    rw [hu] at hb
    cases b
    · apply spec_mono (ihl v (by omega))
      intro r hr w
      have : (idOf a, w) ∉ os := fun h => not_on_side ones hb.symm (mem_ids h)
      simp [hr, this]
    · apply spec_mono (ihr v (by omega))
      intro r hr w
      have : (idOf a, w) ∉ zs := fun h => not_on_side zeros hb.symm (mem_ids h)
      simp [hr, this]

/-! Changing a value in its place. -/

/-- The value `v` at the ID `a`, if it is a member, and everything else as it was. -/
def change (a : Dht.Id) (v : V) (x : Dht.Id × V) : Dht.Id × V := if x.1 = a then (x.1, v) else x

@[simp] theorem change_fst (a : Dht.Id) (v : V) (x) : (change a v x).1 = x.1 := by
  unfold change; split <;> rfl

theorem ids_change (a : Dht.Id) (v : V) (l) : ids (l.map (change a v)) = ids l := by
  simp [ids, Function.comp_def]

theorem change_none {a : Dht.Id} (v : V) {l : List (Dht.Id × V)} (h : a ∉ ids l) :
    l.map (change a v) = l := by
  conv_rhs => rw [← List.map_id l]
  apply List.map_congr_left
  intro x hx
  have : x.1 ≠ a := fun e => h (e ▸ List.mem_map.2 ⟨x, hx, rfl⟩)
  simp [change, this]

/-- What a change in place has to do: `r.1` is the value that is there, and `r.2` puts back another. -/
theorem get_mut_spec {t : TrieNode V} {d l} (h : Holds t d l) (a : RawId) :
    ∀ u : Usize, u.val = d → TrieNode.get_mut t a u ⦃ r =>
      (∀ v, r.1 = some v ↔ (idOf a, v) ∈ l) ∧ (r.1 = none → r.2 none = t) ∧
      ∀ v, Holds (r.2 (some v)) d (l.map (change (idOf a) v)) ⦄ := by
  induction h with
  | empty d => intro u _; rw [TrieNode.get_mut]; simp; exact fun _ => .empty d
  | leaf e w d =>
    intro u _
    rw [TrieNode.get_mut]
    apply spec_bind (rawEq_spec e a)
    rintro b rfl
    by_cases he : e = a
    · subst he
      simp only [decide_true, ite_true, spec_ok]
      refine ⟨by simp [eq_comm], by simp, fun v => ?_⟩
      simp only [List.map_cons, List.map_nil, change, ite_true]
      exact .leaf e v d
    · have : idOf e ≠ idOf a := fun h => he (idOf_injective h)
      simp only [he, decide_false, Bool.false_eq_true, ite_false, spec_ok]
      refine ⟨by simp [this.symm], by simp, fun v => ?_⟩
      simp only [List.map_cons, List.map_nil, change, this, ite_false]
      exact .leaf e w d
  | branch room left right zeros ones two cl cr ihl ihr =>
    rename_i z o kz ko d zs os
    intro u hu
    rw [TrieNode.get_mut]
    simp only [lift]
    apply spec_bind (bit_spec a u (by omega))
    intro b hb
    simp only [bind_ok]
    rw [index_mut_pair]
    simp only [bind_ok]
    apply spec_bind (next_spec u (by omega))
    intro v hv
    rw [hu] at hb
    have side' : ∀ {l' : List (Dht.Id × V)} {c : Bool} (w : V), (∀ x ∈ l', x.1.getMsbD d = c) →
        ∀ x ∈ l'.map (change (idOf a) w), x.1.getMsbD d = c := by
      intro l' c w h x hx
      obtain ⟨y, hy, rfl⟩ := List.mem_map.1 hx
      rw [change_fst]; exact h y hy
    cases b
    · have hno := not_on_side ones hb.symm
      apply spec_bind (ihl v (by omega))
      rintro ⟨x, back⟩ ⟨h1, h2, h3⟩
      simp only at h1 h2 h3
      rw [uncurry_apply_pair]
      simp only [spec_ok, Bool.false_eq_true, ite_false]
      refine ⟨fun w => ?_, fun hx => by rw [h2 hx], fun w => ?_⟩
      · have : (idOf a, w) ∉ os := fun h => hno (mem_ids h)
        rw [h1]; simp [this]
      · rw [List.map_append, change_none w hno]
        exact .branch room (h3 w) right (side' w zeros) ones (by simpa using two) (by simpa using cl) cr
    · have hno := not_on_side zeros hb.symm
      apply spec_bind (ihr v (by omega))
      rintro ⟨x, back⟩ ⟨h1, h2, h3⟩
      simp only at h1 h2 h3
      rw [uncurry_apply_pair]
      simp only [spec_ok, ite_true]
      refine ⟨fun w => ?_, fun hx => by rw [h2 hx], fun w => ?_⟩
      · have : (idOf a, w) ∉ zs := fun h => hno (mem_ids h)
        rw [h1]; simp [this]
      · rw [List.map_append, change_none w hno]
        exact .branch room left (h3 w) zeros (side' w ones) (by simpa using two) cl (by simpa using cr)

/-! Adding. -/

/-- What an insertion has to do for the node it is called on. -/
def Inserts (a : RawId) (v : V) (t : TrieNode V) (d : Nat) (l : List (Dht.Id × V)) : Prop :=
  ∀ u : Usize, u.val = d → TrieNode.insert_unique t a v u
    ⦃ t' => ∃ l', Holds t' d l' ∧ l'.Perm ((idOf a, v) :: l) ⦄

/-- One step down. The branch may have one member only, as it has while a leaf is being split. -/
theorem insert_branch {a : RawId} {w : V} {z o : TrieNode V} {kz ko : Usize} {d : Nat}
    {zs os : List (Dht.Id × V)}
    (room : d < 160) (left : Holds z (d + 1) zs) (right : Holds o (d + 1) os)
    (zeros : ∀ x ∈ zs, x.1.getMsbD d = false) (ones : ∀ x ∈ os, x.1.getMsbD d = true)
    (one : 1 ≤ zs.length + os.length) (cl : kz.val = zs.length) (cr : ko.val = os.length)
    (hmax : zs.length + os.length < Usize.max)
    (hz : (idOf a).getMsbD d = false → Inserts a w z (d + 1) zs)
    (ho : (idOf a).getMsbD d = true → Inserts a w o (d + 1) os) :
    Inserts a w (.Branch (pair z o) (pair kz ko)) d (zs ++ os) := by
  intro u hu
  rw [TrieNode.insert_unique]
  simp only [lift]
  apply spec_bind (bit_spec a u (by omega))
  intro b hb
  rw [hu] at hb
  simp only [bind_ok]
  rw [index_mut_pair]
  simp only [bind_ok]
  apply spec_bind (next_spec u (by omega))
  intro v hv
  cases b
  · apply spec_bind (hz hb.symm v (by omega))
    rintro t' ⟨l', ht', hp⟩
    have hlen := hp.length_eq
    simp only [List.length_cons] at hlen
    simp only [Bool.false_eq_true, ite_false]
    rw [index_pair]
    simp only [bind_ok, Bool.false_eq_true, ite_false]
    apply spec_bind (count_spec ht' (by omega))
    intro c hc
    rw [update_pair]
    simp only [bind_ok, Bool.false_eq_true, ite_false, spec_ok]
    refine ⟨l' ++ os, .branch room ht' right ?_ ones (by omega) hc cr, ?_⟩
    · intro x hx
      rcases List.mem_cons.1 (hp.mem_iff.1 hx) with rfl | hx
      · exact hb.symm
      · exact zeros x hx
    · exact hp.append_right os
  · apply spec_bind (ho hb.symm v (by omega))
    rintro t' ⟨l', ht', hp⟩
    have hlen := hp.length_eq
    simp only [List.length_cons] at hlen
    simp only [ite_true]
    rw [index_pair]
    simp only [bind_ok, ite_true]
    apply spec_bind (count_spec ht' (by omega))
    intro c hc
    rw [update_pair]
    simp only [bind_ok, ite_true, spec_ok]
    refine ⟨zs ++ l', .branch room left ht' zeros ?_ (by omega) cl hc, ?_⟩
    · intro x hx
      rcases List.mem_cons.1 (hp.mem_iff.1 hx) with rfl | hx
      · exact hb.symm
      · exact ones x hx
    · exact (hp.append_left zs).trans List.perm_middle

/-- The first of the two insertions that split a leaf. -/
theorem insert_first (e : RawId) (w : V) (u : Usize) (hu : u.val < 160) :
    TrieNode.insert_unique
      (.Branch (Array.make 2#usize [.Empty, .Empty]) (Array.repeat 2#usize 0#usize)) e w u
    ⦃ t => t = if (idOf e).getMsbD u.val
        then .Branch (pair .Empty (.Leaf e w)) (pair 0#usize 1#usize)
        else .Branch (pair (.Leaf e w) .Empty) (pair 1#usize 0#usize) ⦄ := by
  have h0 : Array.repeat 2#usize 0#usize = pair 0#usize 0#usize := by
    rw [Std.Array.eq_iff]; simp [List.replicate]
  rw [h0, TrieNode.insert_unique]
  change (_ : Result (TrieNode V)) ⦃ _ ⦄
  simp only [lift]
  apply spec_bind (bit_spec e u hu)
  intro b hb
  simp only [bind_ok]
  erw [index_mut_pair]
  simp only [bind_ok]
  apply spec_bind (next_spec u hu)
  intro v hv
  rw [← hb]
  cases b <;>
  · simp only [Bool.false_eq_true, ite_false, ite_true]
    rw [TrieNode.insert_unique]
    simp only [bind_ok]
    rw [index_pair]
    simp only [bind_ok, Bool.false_eq_true, ite_false, ite_true, TrieNode.count]
    rw [update_pair]
    simp

theorem insert_spec (a : RawId) (w : V) : ∀ (n : Nat) {t : TrieNode V} {d : Nat}
    {l : List (Dht.Id × V)}, 160 - d = n → Holds t d l → Agree (idOf a) d l → idOf a ∉ ids l →
    l.length < Usize.max → Inserts a w t d l := by
  intro n
  induction n with
  | zero =>
    intro t d l hn h ha hnot hmax u hu
    cases h with
    | empty => rw [TrieNode.insert_unique]; simp; exact .leaf a w d
    | leaf e v =>
      exact absurd (Bits.eq_of_agree fun j hj => ha (idOf e, v) (by simp) j (by omega)).symm
        (by simpa using hnot)
    | branch room => omega
  | succ n ih =>
    intro t d l hn h ha hnot hmax
    cases h with
    | empty => intro u hu; rw [TrieNode.insert_unique]; simp; exact .leaf a w d
    | leaf e v =>
      intro u hu
      rw [TrieNode.insert_unique]
      simp only [core.mem.replace]
      apply spec_bind (insert_first e v u (by omega))
      rintro t rfl
      rw [hu]
      have he : Agree (idOf a) d [(idOf e, v)] := ha
      cases hb : (idOf e).getMsbD d
      · simp only [Bool.false_eq_true, ite_false]
        have := insert_branch (a := a) (w := w) (zs := [(idOf e, v)]) (os := []) (kz := 1#usize)
          (ko := 0#usize)
          (by omega) (.leaf e v (d + 1)) (.empty (d + 1)) (by simpa using hb) (by simp) (by simp)
          (by simp) (by simp) (by simpa using hmax)
          (fun h0 => ih (by omega) (.leaf e v _) (he.deeper (by simp [hb, h0])) hnot hmax)
          (fun h1 => ih (by omega) (.empty _) (by simp [Agree]) (by simp) (by simp at *; omega))
        simpa using this u hu
      · simp only [ite_true]
        have := insert_branch (a := a) (w := w) (zs := []) (os := [(idOf e, v)]) (kz := 0#usize)
          (ko := 1#usize)
          (by omega) (.empty (d + 1)) (.leaf e v (d + 1)) (by simp) (by simpa using hb) (by simp)
          (by simp) (by simp) (by simpa using hmax)
          (fun h0 => ih (by omega) (.empty _) (by simp [Agree]) (by simp) (by simp at *; omega))
          (fun h1 => ih (by omega) (.leaf e v _) (he.deeper (by simp [hb, h1])) hnot hmax)
        simpa using this u hu
    | branch room left right zeros ones two cl cr =>
      rw [List.length_append] at hmax
      rw [ids, List.map_append, List.mem_append, not_or] at hnot
      refine insert_branch room left right zeros ones (by omega) cl cr hmax ?_ ?_
      · intro h0
        exact ih (by omega) left (ha.left.deeper fun x hx => by rw [zeros x hx, h0]) hnot.1 (by omega)
      · intro h1
        exact ih (by omega) right (ha.right.deeper fun x hx => by rw [ones x hx, h1]) hnot.2 (by omega)

/-! Removing. -/

/-- What a removal has to do. -/
def Removes (a : RawId) (t : TrieNode V) (d : Nat) (l : List (Dht.Id × V)) : Prop :=
  ∀ u : Usize, u.val = d → TrieNode.remove t a u
    ⦃ r => (idOf a ∉ ids l ∧ r.1 = none ∧ r.2 = t) ∨
      ∃ v l', r.1 = some v ∧ Holds r.2 d l' ∧ l.Perm ((idOf a, v) :: l') ⦄

/-- After a removal: a branch that has one member left gives its place to the leaf. -/
theorem compact {z o : TrieNode V} {kz ko : Usize} {d : Nat} {zs os : List (Dht.Id × V)} (w : Option V)
    (room : d < 160) (left : Holds z (d + 1) zs) (right : Holds o (d + 1) os)
    (zeros : ∀ x ∈ zs, x.1.getMsbD d = false) (ones : ∀ x ∈ os, x.1.getMsbD d = true)
    (one : 1 ≤ zs.length + os.length) (hmax : zs.length + os.length ≤ Usize.max)
    (cl : kz.val = zs.length) (cr : ko.val = os.length) :
    (do
      let i2 ← Array.index_usize (pair kz ko) 0#usize
      let i3 ← Array.index_usize (pair kz ko) 1#usize
      let total ← i2 + i3
      if total = 0#usize
      then ok (w, TrieNode.Empty)
      else
        if total = 1#usize
        then
          let (tn3, _) ← Array.index_mut_usize (pair z o)
            (core.convert.num.FromUsizeBool.from (decide (i2 = 0#usize)))
          let (only1, _) := core.mem.replace tn3 TrieNode.Empty
          ok (w, only1)
        else ok (w, TrieNode.Branch (pair z o) (pair kz ko)) : Result (Option V × TrieNode V))
      ⦃ r => r.1 = w ∧ Holds r.2 d (zs ++ os) ⦄ := by
  simp only [index_zero, index_one, bind_ok]
  apply spec_bind (Usize.add_spec (by rw [cl, cr]; exact hmax))
  intro total ht
  have h0 : total ≠ 0#usize := by intro h; subst h; simp at ht; omega
  simp only [h0, ite_false]
  by_cases h1 : total = 1#usize
  · have hsum : zs.length + os.length = 1 := by subst h1; simp at ht; omega
    simp only [h1, ite_true]
    rw [index_mut_pair]
    simp only [bind_ok, core.mem.replace, uncurry_apply_pair, spec_ok]
    refine ⟨trivial, ?_⟩
    rcases Nat.eq_zero_or_pos zs.length with hz | hz
    · have : kz = 0#usize := by scalar_tac
      obtain ⟨a, v, rfl, rfl⟩ := right.eq_leaf (by omega)
      rw [List.eq_nil_of_length_eq_zero hz]
      simp only [this, decide_true, ite_true, List.nil_append]
      exact .leaf a v d
    · have hne : kz ≠ 0#usize := by intro h; subst h; scalar_tac
      obtain ⟨a, v, rfl, rfl⟩ := left.eq_leaf (by omega)
      have ho : os = [] := List.eq_nil_of_length_eq_zero (by omega)
      simp only [hne, decide_false, Bool.false_eq_true, ite_false, ho, List.append_nil]
      exact .leaf a v d
  · simp only [h1, ite_false, spec_ok]
    have : total.val ≠ 1 := by intro h; exact h1 (by scalar_tac)
    exact ⟨trivial, .branch room left right zeros ones (by omega) cl cr⟩

theorem remove_spec (a : RawId) {t : TrieNode V} {d : Nat} {l : List (Dht.Id × V)} (h : Holds t d l) :
    l.length ≤ Usize.max → Removes a t d l := by
  induction h with
  | empty d => intro _ u _; rw [TrieNode.remove]; simp
  | leaf e v d =>
    intro _ u _
    rw [TrieNode.remove]
    apply spec_bind (rawEq_spec e a)
    rintro b rfl
    by_cases he : e = a
    · subst he
      simp only [decide_true, ite_true, core.mem.replace, uncurry_apply_pair, spec_ok]
      exact .inr ⟨v, [], rfl, .empty d, .refl _⟩
    · have : idOf a ≠ idOf e := fun h => he (idOf_injective h).symm
      simp only [he, decide_false, Bool.false_eq_true, ite_false, spec_ok]
      exact .inl ⟨by simpa using this, trivial, trivial⟩
  | branch room left right zeros ones two cl cr ihl ihr =>
    rename_i z o kz ko d zs os
    intro hmax u hu
    rw [List.length_append] at hmax
    rw [TrieNode.remove]
    simp only [lift]
    apply spec_bind (bit_spec a u (by omega))
    intro b hb
    rw [hu] at hb
    simp only [bind_ok]
    rw [index_mut_pair]
    simp only [bind_ok]
    apply spec_bind (next_spec u (by omega))
    intro v hv
    cases b
    · have hnot := not_on_side ones hb.symm
      apply spec_bind (ihl (by omega) v (by omega))
      rintro ⟨r, t'⟩ (⟨hm, h1, h2⟩ | ⟨w, l', h1, ht', hp⟩)
      · simp only at h1 h2
        subst h1; subst h2
        rw [uncurry_apply_pair]
        simp only [core.option.Option.is_none, Option.isNone_none, ite_true, Bool.false_eq_true, ite_false, spec_ok]
        refine .inl ⟨?_, trivial, trivial⟩
        rw [ids, List.map_append, List.mem_append, not_or]
        exact ⟨hm, hnot⟩
      · simp only at h1 ht'
        subst h1
        have hlen := hp.length_eq
        rw [List.length_cons] at hlen
        rw [uncurry_apply_pair]
        simp only [core.option.Option.is_none, Option.isNone_some, Bool.false_eq_true, ite_false]
        rw [index_pair]
        simp only [bind_ok, Bool.false_eq_true, ite_false]
        apply spec_bind (count_spec ht' (by omega))
        intro c hc
        rw [update_pair]
        simp only [bind_ok, Bool.false_eq_true, ite_false]
        apply spec_mono (compact (some w) room ht' right (fun x hx => zeros x (hp.mem_iff.2
          (List.mem_cons_of_mem _ hx))) ones (by omega) (by omega) hc cr)
        rintro ⟨r, t''⟩ ⟨rfl, h''⟩
        exact .inr ⟨w, l' ++ os, rfl, h'', hp.append_right os⟩
    · have hnot := not_on_side zeros hb.symm
      apply spec_bind (ihr (by omega) v (by omega))
      rintro ⟨r, t'⟩ (⟨hm, h1, h2⟩ | ⟨w, l', h1, ht', hp⟩)
      · simp only at h1 h2
        subst h1; subst h2
        rw [uncurry_apply_pair]
        simp only [core.option.Option.is_none, Option.isNone_none, ite_true, spec_ok]
        refine .inl ⟨?_, trivial, trivial⟩
        rw [ids, List.map_append, List.mem_append, not_or]
        exact ⟨hnot, hm⟩
      · simp only at h1 ht'
        subst h1
        have hlen := hp.length_eq
        rw [List.length_cons] at hlen
        rw [uncurry_apply_pair]
        simp only [core.option.Option.is_none, Option.isNone_some, Bool.false_eq_true, ite_false, ite_true]
        rw [index_pair]
        simp only [bind_ok, ite_true]
        apply spec_bind (count_spec ht' (by omega))
        intro c hc
        rw [update_pair]
        simp only [bind_ok, ite_true]
        apply spec_mono (compact (some w) room left ht' zeros (fun x hx => ones x (hp.mem_iff.2
          (List.mem_cons_of_mem _ hx))) (by omega) (by omega) cl hc)
        rintro ⟨r, t''⟩ ⟨rfl, h''⟩
        exact .inr ⟨w, zs ++ l', rfl, h'', (hp.append_left zs).trans List.perm_middle⟩

end bitmagnet_routing_tree.TrieNode
