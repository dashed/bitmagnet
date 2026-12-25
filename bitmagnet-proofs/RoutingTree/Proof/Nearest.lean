module
public import RoutingTree.Proof.Tree
/-! How many members count as closer than an ID, and which are nearest to it. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet

namespace bitmagnet_routing_tree.TrieNode

variable {V : Type}

/-! How many count as closer. -/

theorem rank_all_equal {l : List Dht.Id} {p : Dht.Id} (h : ∀ x ∈ l, x = p) (hn : l.Nodup) :
    Bits.rank l p = l.length := by
  match l, h, hn with
  | [], _, _ => simp [Bits.rank]
  | [x], h, _ => rw [Bits.rank_single, h x (by simp)]; simp
  | x :: y :: l, h, hn =>
    have := h x (by simp); have := h y (by simp); subst_vars; simp at hn

theorem closer_spec {t : TrieNode V} {d l} (h : Holds t d l) (p : RawId) : d ≤ 160 → Agree (idOf p) d l →
    l.length ≤ Usize.max → ∀ u : Usize, u.val = d →
    TrieNode.count_closer_than_subpath t p u ⦃ n => n.val = Bits.rank (ids l) (idOf p) ⦄ := by
  induction h with
  | empty => intro _ _ _ u _; rw [TrieNode.count_closer_than_subpath]; simp [Bits.rank]
  | leaf e v d =>
    intro _ ha _ u hu
    rw [TrieNode.count_closer_than_subpath]
    simp only [ids, List.map_cons, List.map_nil]
    rw [Bits.rank_single]
    exact leaf_closer_spec e p u (by omega) fun j hj => ha (idOf e, v) (by simp) j (by omega)
  | branch room left right zeros ones two cl cr ihl ihr =>
    rename_i z o kz ko d zs os
    intro _ ha hmax u hu
    have hnd := (Holds.branch room left right zeros ones two cl cr).nodup ha
    rw [ids, List.map_append, List.nodup_append] at hnd
    rw [List.length_append] at hmax
    have two' : 2 ≤ (ids zs).length + (ids os).length := by simpa using two
    rw [ids, List.map_append]
    rw [TrieNode.count_closer_than_subpath]
    simp only [lift]
    apply spec_bind (Usize.sub_spec (x := ROUTING_ID_BITS) (y := u) (by simp [ROUTING_ID_BITS]; omega))
    intro m hm
    have hm' : m.val = 160 - d := by simp [ROUTING_ID_BITS] at hm; omega
    have h0 : m ≠ 0#usize := by intro h; subst h; simp at hm'; omega
    simp only [h0, ite_false]
    apply spec_bind (bit_spec p u (by omega))
    intro b hb
    rw [hu] at hb
    simp only [bind_ok]
    have low : (idOf p).getMsbD d = true → ∀ x ∈ ids zs, Bits.shared x (idOf p) = d ∧ x < idOf p := by
      intro hp x hx
      obtain ⟨y, hy, rfl⟩ := List.mem_map.1 hx
      exact Bits.one_apart room (ha.left y hy) (zeros y hy) hp
    have high : (idOf p).getMsbD d = false →
        ∀ x ∈ ids os, Bits.shared x (idOf p) = d ∧ ¬ x < idOf p := by
      intro hp x hx
      obtain ⟨y, hy, rfl⟩ := List.mem_map.1 hx
      exact Bits.zero_apart room (ha.right y hy) (ones y hy) hp
    have deepz : (idOf p).getMsbD d = false → Agree (idOf p) (d + 1) zs :=
      fun hp => ha.left.deeper fun x hx => by rw [zeros x hx, hp]
    have deepo : (idOf p).getMsbD d = true → Agree (idOf p) (d + 1) os :=
      fun hp => ha.right.deeper fun x hx => by rw [ones x hx, hp]
    have share : ∀ {l' : List (Dht.Id × V)}, Agree (idOf p) (d + 1) l' →
        ∀ x ∈ ids l', d < Bits.shared x (idOf p) := by
      intro l' h x hx
      obtain ⟨y, hy, rfl⟩ := List.mem_map.1 hx
      exact Bits.le_shared (d := d + 1) room (h y hy)
    by_cases h1 : m = 1#usize
    · have hd : d + 1 = 160 := by subst h1; simp at hm'; omega
      have all : ∀ {l' : List (Dht.Id × V)}, Agree (idOf p) (d + 1) l' → ∀ x ∈ ids l', x = idOf p := by
        intro l' h x hx
        obtain ⟨y, hy, rfl⟩ := List.mem_map.1 hx
        exact Bits.eq_of_agree fun j hj => h y hy j (by omega)
      simp only [h1, ite_true]
      cases b
      · rw [Bits.rank_append_zero (high hb.symm) (share (deepz hb.symm)) two' hnd.2.1,
          rank_all_equal (all (deepz hb.symm)) hnd.1]
        have e : side false = 0#usize := rfl
        simp only [e, ite_true, index_zero, spec_ok, List.length_map]
        exact cl
      · rw [Bits.rank_append_one (low hb.symm) (share (deepo hb.symm)) two' hnd.1,
          rank_all_equal (all (deepo hb.symm)) hnd.2.1]
        have e : (side true = 0#usize) = False := by simp [side, core.convert.num.FromUsizeBool.from]
        simp only [e, ite_false, index_zero, index_one, bind_ok]
        apply spec_mono (Usize.add_spec (by rw [cl, cr]; exact hmax))
        intro c hc; rw [hc, cl, cr, List.length_map, List.length_map]
    · simp only [h1, ite_false]
      cases b
      · rw [Bits.rank_append_zero (high hb.symm) (share (deepz hb.symm)) two' hnd.2.1]
        have e : side false = 0#usize := rfl
        simp only [e, ite_true, index_zero, bind_ok]
        apply spec_bind (next_spec u (by omega))
        intro v hv
        exact ihl (by omega) (deepz hb.symm) (by omega) v (by omega)
      · rw [Bits.rank_append_one (low hb.symm) (share (deepo hb.symm)) two' hnd.1]
        have e : (side true = 0#usize) = False := by simp [side, core.convert.num.FromUsizeBool.from]
        simp only [e, ite_false, index_zero, index_one, bind_ok]
        apply spec_bind (next_spec u (by omega))
        intro v hv
        apply spec_bind (ihr (by omega) (deepo hb.symm) (by omega) v (by omega))
        intro r hr
        have := List.countP_le_length (p := Bits.countsAs (ids os) (idOf p)) (l := ids os)
        rw [List.length_map] at this
        apply spec_mono (Usize.add_spec (by rw [cl, hr]; unfold Bits.rank; omega))
        intro c hc; rw [hc, cl, hr, List.length_map]

/-! The nearest. In the tree is the distance of an ID to the origin `o`, and in the result the ID. -/

/-- The members in a vector. -/
def out (v : alloc.vec.Vec (RawId × V)) : List (Dht.Id × V) := v.val.map fun x => (idOf x.1, x.2)

/-- From a distance to the ID. -/
def shift (o : Dht.Id) (x : Dht.Id × V) : Dht.Id × V := (x.1 ^^^ o, x.2)

theorem out_length (v : alloc.vec.Vec (RawId × V)) : (out v).length = v.val.length := by simp [out]

/-- What a leaf adds, if there is room for one more. -/
theorem push_leaf (e o : RawId) (v : V) (found : alloc.vec.Vec (RawId × V))
    (h : found.val.length < Usize.max) :
    (do let a ← xor e o; alloc.vec.Vec.push found (a, v)) ⦃ r => out r = out found ++ [shift (idOf o) (idOf e, v)] ⦄ := by
  apply spec_bind (xor_spec e o)
  intro a ha
  apply spec_mono (alloc.vec.Vec.push_spec found (a, v) h)
  intro r hr
  simp [out, hr, shift, ha]

theorem closest_without_path_spec {t : TrieNode V} {d l} (h : Holds t d l) (o : RawId) (n : Usize) :
    ∀ found : alloc.vec.Vec (RawId × V), TrieNode.closest_without_path t o n found
      ⦃ r => out r = out found ++ (l.take (n.val - found.val.length)).map (shift (idOf o)) ⦄ := by
  induction h with
  | empty =>
    intro found; rw [TrieNode.closest_without_path]
    split <;> simp
  | leaf e v =>
    intro found; rw [TrieNode.closest_without_path]
    by_cases hf : alloc.vec.Vec.len found ≥ n
    · have : n.val ≤ found.val.length := by simpa using hf
      simp only [hf, ite_true, spec_ok]
      rw [Nat.sub_eq_zero_of_le this]; simp
    · have : found.val.length < n.val := by simpa using hf
      simp only [hf, ite_false]
      apply spec_mono (push_leaf e o v found (by scalar_tac))
      intro r hr
      rw [hr, List.take_of_length_le (by simp; omega)]; simp
  | branch room left right zeros ones two cl cr ihl ihr =>
    rename_i z o' kz ko d zs os
    intro found; rw [TrieNode.closest_without_path]
    by_cases hf : alloc.vec.Vec.len found ≥ n
    · have : n.val ≤ found.val.length := by simpa using hf
      simp only [hf, ite_true, spec_ok]
      rw [Nat.sub_eq_zero_of_le this]; simp
    · simp only [hf, ite_false, index_zero, index_one, bind_ok]
      apply spec_bind (ihl found)
      intro r hr
      have hrl := congrArg List.length hr
      simp only [out_length, List.length_append, List.length_map, List.length_take] at hrl
      apply spec_mono (ihr r)
      intro r' hr'
      rw [hr', hr, List.append_assoc, ← List.map_append, List.take_append]
      congr 4; omega

theorem sorted_top {α : Type} {R : α → α → Prop} {l : List α} (h : l.Pairwise R) (n : Nat) :
    Bits.Top R l n (l.take n) := by
  have h' := h
  rw [← List.take_append_drop n l, List.pairwise_append] at h'
  exact ⟨l.drop n, by rw [List.take_append_drop], h'.1, h'.2.2, List.length_take⟩

theorem one_minus (b : Bool) : (1#usize - side b : Result Usize) ⦃ s => s = side !b ⦄ := by
  have h1 : (1#usize).val = 1 := rfl
  have h := side_val b
  have h' := side_val !b
  apply spec_mono (Usize.sub_spec (by rw [h, h1]; cases b <;> simp))
  intro s hs
  have : s.val = (side !b).val := by rw [h1, h] at hs; rw [h']; cases b <;> simp at hs ⊢ <;> omega
  scalar_tac

/-- The order of members: by their IDs. -/
def Before (p : Dht.Id) (x y : Dht.Id × V) : Prop := Bits.Before p x.1 y.1

theorem nearer {p : Dht.Id} {d : Nat} {ns fs : List (Dht.Id × V)}
    (same : ∀ x ∈ ns, d < Bits.shared x.1 p) (other : ∀ x ∈ fs, Bits.shared x.1 p = d) :
    ∀ x ∈ ns, ∀ y ∈ fs, Before p x y :=
  fun x hx y hy => .inl (by rw [other y hy]; exact same x hx)

/-- After the side of the target, the rest comes from the other side, in rising order. -/
theorem far_side {far : TrieNode V} {o : RawId} {p : Dht.Id} {d d' : Nat} {ns fs m : List (Dht.Id × V)}
    {n : Usize} {found res : alloc.vec.Vec (RawId × V)} (h : Holds far d' fs)
    (hsort : fs.Pairwise (fun x y => x.1 < y.1)) (same : ∀ x ∈ ns, d < Bits.shared x.1 p)
    (other : ∀ x ∈ fs, Bits.shared x.1 p = d)
    (hres : out res = out found ++ m.map (shift (idOf o)))
    (hm : Bits.Top (Before p) ns (n.val - found.val.length) m) :
    TrieNode.closest_without_path far o n res ⦃ r => ∃ m', out r = out found ++ m'.map (shift (idOf o)) ∧
      Bits.Top (Before p) (ns ++ fs) (n.val - found.val.length) m' ⦄ := by
  have hrl := congrArg List.length hres
  simp only [out_length, List.length_append, List.length_map] at hrl
  apply spec_mono (closest_without_path_spec h o n res)
  intro r hr
  refine ⟨m ++ fs.take (n.val - res.val.length), by rw [hr, hres]; simp, ?_⟩
  refine hm.append ?_ (nearer same other)
  have : n.val - found.val.length - m.length = n.val - res.val.length := by omega
  rw [this]
  exact (sorted_top hsort _).mono fun x hx y hy hxy => .inr ⟨by rw [other x hx, other y hy], hxy⟩

theorem closest_spec {t : TrieNode V} {d l} (h : Holds t d l) (p o : RawId) (n : Usize) :
    Agree (idOf p) d l → ∀ u : Usize, u.val = d → ∀ found : alloc.vec.Vec (RawId × V),
    TrieNode.closest_to_subpath t p u o n found ⦃ r => ∃ m, out r = out found ++ m.map (shift (idOf o)) ∧
      Bits.Top (Before (idOf p)) l (n.val - found.val.length) m ⦄ := by
  have full : ∀ {l : List (Dht.Id × V)} {found : alloc.vec.Vec (RawId × V)},
      alloc.vec.Vec.len found ≥ n → ∃ m, out found = out found ++ m.map (shift (idOf o)) ∧
        Bits.Top (Before (idOf p)) l (n.val - found.val.length) m := by
    intro l found hf
    have : n.val ≤ found.val.length := by simpa using hf
    rw [Nat.sub_eq_zero_of_le this]
    exact ⟨[], by simp, Bits.Top.zero _⟩
  induction h with
  | empty =>
    intro _ u _ found; rw [TrieNode.closest_to_subpath]
    by_cases hf : alloc.vec.Vec.len found ≥ n
    · simp only [hf, ite_true, spec_ok]; exact full hf
    · simp only [hf, ite_false, spec_ok]; exact ⟨[], by simp, Bits.Top.nil _⟩
  | leaf e v =>
    intro _ u _ found; rw [TrieNode.closest_to_subpath]
    by_cases hf : alloc.vec.Vec.len found ≥ n
    · simp only [hf, ite_true, spec_ok]; exact full hf
    · have : found.val.length < n.val := by simpa using hf
      simp only [hf, ite_false]
      apply spec_mono (push_leaf e o v found (by scalar_tac))
      intro r hr
      exact ⟨[(idOf e, v)], by rw [hr]; simp, Bits.Top.single _ (by omega)⟩
  | branch room left right zeros ones two cl cr ihl ihr =>
    rename_i z o' kz ko d zs os
    intro ha u hu found
    have hsort := (Holds.branch room left right zeros ones two cl cr).sorted _ ha
    rw [List.pairwise_append] at hsort
    rw [TrieNode.closest_to_subpath]
    by_cases hf : alloc.vec.Vec.len found ≥ n
    · simp only [hf, ite_true, spec_ok]; exact full hf
    simp only [hf, ite_false, lift]
    apply spec_bind (bit_spec p u (by omega))
    intro b hb
    rw [hu] at hb
    simp only [bind_ok]
    rw [index_pair]
    simp only [bind_ok]
    apply spec_bind (next_spec u (by omega))
    intro v hv
    cases b
    · have same : ∀ x ∈ zs, d < Bits.shared x.1 (idOf p) := fun x hx =>
        Bits.lt_shared room (ha.left x hx) (by rw [zeros x hx, hb])
      have other : ∀ x ∈ os, Bits.shared x.1 (idOf p) = d := fun x hx =>
        Bits.shared_eq room (ha.right x hx) (by rw [ones x hx, ← hb]; simp)
      apply spec_bind (ihl (ha.left.deeper fun x hx => by rw [zeros x hx, hb]) v (by omega) found)
      rintro res ⟨m, hres, hm⟩
      apply spec_bind (one_minus false)
      rintro _ rfl
      rw [index_pair]
      simp only [bind_ok]
      exact far_side right hsort.2.1 same other hres hm
    · have same : ∀ x ∈ os, d < Bits.shared x.1 (idOf p) := fun x hx =>
        Bits.lt_shared room (ha.right x hx) (by rw [ones x hx, hb])
      have other : ∀ x ∈ zs, Bits.shared x.1 (idOf p) = d := fun x hx =>
        Bits.shared_eq room (ha.left x hx) (by rw [zeros x hx, ← hb]; simp)
      apply spec_bind (ihr (ha.right.deeper fun x hx => by rw [ones x hx, hb]) v (by omega) found)
      rintro res ⟨m, hres, hm⟩
      apply spec_bind (one_minus true)
      rintro _ rfl
      rw [index_pair]
      simp only [bind_ok]
      exact spec_mono (far_side left hsort.1 same other hres hm) fun r ⟨m', h1, h2⟩ => ⟨m', h1, h2.swap⟩

end bitmagnet_routing_tree.TrieNode
