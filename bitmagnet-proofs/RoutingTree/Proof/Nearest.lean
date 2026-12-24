module
public import RoutingTree.Proof.Tree
/-! How many members count as closer than an ID, and which are nearest to it. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet

namespace bitmagnet_routing_tree.TrieNode

/-! How many count as closer. -/

theorem rank_all_equal {l : List Dht.Id} {p : Dht.Id} (h : ∀ x ∈ l, x = p) (hn : l.Nodup) :
    Bits.rank l p = l.length := by
  match l, h, hn with
  | [], _, _ => simp [Bits.rank]
  | [x], h, _ => rw [Bits.rank_single, h x (by simp)]; simp
  | x :: y :: l, h, hn =>
    have := h x (by simp); have := h y (by simp); subst_vars; simp at hn

theorem closer_spec {t d l} (h : Holds t d l) (p : RawId) : d ≤ 160 → Agree (idOf p) d l →
    l.length ≤ Usize.max → ∀ u : Usize, u.val = d →
    TrieNode.count_closer_than_subpath t p u ⦃ n => n.val = Bits.rank l (idOf p) ⦄ := by
  induction h with
  | empty => intro _ _ _ u _; rw [TrieNode.count_closer_than_subpath]; simp [Bits.rank]
  | leaf e d =>
    intro _ ha _ u hu
    rw [TrieNode.count_closer_than_subpath]
    rw [Bits.rank_single]
    exact leaf_closer_spec e p u (by omega) fun j hj => ha (idOf e) (by simp) j (by omega)
  | branch room left right zeros ones two cl cr ihl ihr =>
    rename_i z o kz ko d zs os
    intro _ ha hmax u hu
    have hnd := (Holds.branch room left right zeros ones two cl cr).nodup ha
    rw [List.nodup_append] at hnd
    rw [List.length_append] at hmax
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
    have low : ∀ x ∈ zs, (idOf p).getMsbD d = true → Bits.shared x (idOf p) = d ∧ x < idOf p :=
      fun x hx hp => Bits.one_apart room (ha.left x hx) (zeros x hx) hp
    have high : ∀ x ∈ os, (idOf p).getMsbD d = false → Bits.shared x (idOf p) = d ∧ ¬ x < idOf p :=
      fun x hx hp => Bits.zero_apart room (ha.right x hx) (ones x hx) hp
    have deepz : (idOf p).getMsbD d = false → Agree (idOf p) (d + 1) zs :=
      fun hp => ha.left.deeper fun x hx => by rw [zeros x hx, hp]
    have deepo : (idOf p).getMsbD d = true → Agree (idOf p) (d + 1) os :=
      fun hp => ha.right.deeper fun x hx => by rw [ones x hx, hp]
    have share : ∀ {l' : List Dht.Id}, Agree (idOf p) (d + 1) l' →
        ∀ x ∈ l', d < Bits.shared x (idOf p) := fun h x hx => Bits.le_shared (d := d + 1) room (h x hx)
    by_cases h1 : m = 1#usize
    · have hd : d + 1 = 160 := by subst h1; simp at hm'; omega
      have all : ∀ {l' : List Dht.Id}, Agree (idOf p) (d + 1) l' → ∀ x ∈ l', x = idOf p :=
        fun h x hx => Bits.eq_of_agree fun j hj => h x hx j (by omega)
      simp only [h1, ite_true]
      cases b
      · rw [Bits.rank_append_zero (fun x hx => high x hx hb.symm) (share (deepz hb.symm)) two hnd.2.1,
          rank_all_equal (all (deepz hb.symm)) hnd.1]
        have e : side false = 0#usize := rfl
        simp only [e, ite_true, index_zero, spec_ok]
        exact cl
      · rw [Bits.rank_append_one (fun x hx => low x hx hb.symm) (share (deepo hb.symm)) two hnd.1,
          rank_all_equal (all (deepo hb.symm)) hnd.2.1]
        have e : (side true = 0#usize) = False := by simp [side, core.convert.num.FromUsizeBool.from]
        simp only [e, ite_false, index_zero, index_one, bind_ok]
        apply spec_mono (Usize.add_spec (by rw [cl, cr]; exact hmax))
        intro c hc; rw [hc, cl, cr]
    · simp only [h1, ite_false]
      cases b
      · rw [Bits.rank_append_zero (fun x hx => high x hx hb.symm) (share (deepz hb.symm)) two hnd.2.1]
        have e : side false = 0#usize := rfl
        simp only [e, ite_true, index_zero, bind_ok]
        apply spec_bind (next_spec u (by omega))
        intro v hv
        exact ihl (by omega) (deepz hb.symm) (by omega) v (by omega)
      · rw [Bits.rank_append_one (fun x hx => low x hx hb.symm) (share (deepo hb.symm)) two hnd.1]
        have e : (side true = 0#usize) = False := by simp [side, core.convert.num.FromUsizeBool.from]
        simp only [e, ite_false, index_zero, index_one, bind_ok]
        apply spec_bind (next_spec u (by omega))
        intro v hv
        apply spec_bind (ihr (by omega) (deepo hb.symm) (by omega) v (by omega))
        intro r hr
        have := List.countP_le_length (p := Bits.countsAs os (idOf p)) (l := os)
        apply spec_mono (Usize.add_spec (by rw [cl, hr]; unfold Bits.rank; omega))
        intro c hc; rw [hc, cl, hr]

/-! The nearest. -/

/-- The IDs in a vector. -/
def idsOf (v : alloc.vec.Vec RawId) : List Dht.Id := v.val.map idOf

theorem clone_eq (x : RawId) : (core.clone.CloneArray 20#usize core.clone.CloneU8).clone x = ok x := by
  obtain ⟨y, hy, rfl⟩ := triple_iff.1 (core.array.CloneArray.clone_spec core.clone.CloneU8 x
    (fun _ _ => rfl))
  exact hy

/-- What a leaf answers. -/
theorem one_spec (a : RawId) :
    alloc.slice.Slice.to_vec (core.clone.CloneArray 20#usize core.clone.CloneU8)
      (Std.Array.to_slice (Array.make 1#usize [a])) ⦃ r => idsOf r = [idOf a] ⦄ := by
  apply spec_mono (alloc.slice.Slice.to_vec_spec _ _ fun x _ => clone_eq x)
  intro r hr
  have e : r.val = [a] := by
    have : r.val = r.slice.val := rfl
    rw [this, ← hr]; simp
  simp [idsOf, e]

theorem extend_spec (v w : alloc.vec.Vec RawId) (h : v.val.length + w.val.length ≤ Usize.max) :
    alloc.vec.Vec.extend_from_slice (core.clone.CloneArray 20#usize core.clone.CloneU8) v
      (alloc.vec.Vec.deref w) ⦃ r => idsOf r = idsOf v ++ idsOf w ⦄ := by
  have hw : (alloc.vec.Vec.deref w).val = w.val := by simp [alloc.vec.Vec.deref]
  unfold alloc.vec.Vec.extend_from_slice
  split
  · apply spec_bind (List.clone_spec (l := (alloc.vec.Vec.deref w).val) fun x _ => clone_eq x)
    rintro s ⟨hs, _⟩
    simp only [spec_ok, idsOf]
    have e : s.val = w.val := hs.trans hw
    simp [e]
  · rename_i hn
    exact absurd (by simpa [Slice.length, hw] using h) hn

theorem closest_without_path_spec {t d l} (h : Holds t d l) : l.length ≤ Usize.max →
    ∀ n : Usize, TrieNode.closest_without_path t n ⦃ r => idsOf r = l.take n.val ⦄ := by
  induction h with
  | empty =>
    intro _ n; rw [TrieNode.closest_without_path]
    split <;> simp [idsOf]
  | leaf a =>
    intro _ n; rw [TrieNode.closest_without_path]
    split
    · rename_i h; subst h; simp [idsOf]
    · rename_i h
      simp only [lift, bind_ok]
      apply spec_mono (one_spec a)
      intro r hr
      rw [hr, List.take_of_length_le]
      have : n.val ≠ 0 := fun h' => h (by scalar_tac)
      simp; omega
  | branch room left right zeros ones two cl cr ihl ihr =>
    rename_i z o kz ko d zs os
    intro hmax n
    rw [List.length_append] at hmax
    rw [TrieNode.closest_without_path]
    split
    · rename_i h; subst h; simp [idsOf]
    · simp only [index_zero, index_one, bind_ok]
      apply spec_bind (ihl (by omega) n)
      intro r hr
      have hrl : r.val.length = min n.val zs.length := by
        have := congrArg List.length hr
        simpa [idsOf] using this
      have hsum : l.length = l.length := rfl
      by_cases hlt : alloc.vec.Vec.len r < n
      · have hlt' : r.val.length < n.val := by simpa using hlt
        simp only [hlt, ite_true]
        apply spec_bind (Usize.sub_spec (x := n) (y := alloc.vec.Vec.len r) (by simp; omega))
        intro m hm
        have hm : m.val = n.val - r.val.length := by simp at hm; omega
        apply spec_bind (ihr (by omega) m)
        intro r' hr'
        have hr'l : r'.val.length = min m.val os.length := by
          have := congrArg List.length hr'
          simpa [idsOf] using this
        apply spec_mono (extend_spec r r' (by omega))
        intro w hw
        rw [hw, hr, hr', List.take_append, hm]
        congr 2; omega
      · have hge : n.val ≤ r.val.length := by simpa using hlt
        simp only [hlt, ite_false, spec_ok]
        rw [hr, List.take_append_of_le_length (by omega)]

theorem sorted_top {l : List Dht.Id} (h : l.Pairwise (· < ·)) (n : Nat) :
    Bits.Top (· < ·) l n (l.take n) := by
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

theorem nearer {p : Dht.Id} {d : Nat} {ns fs : List Dht.Id} (same : ∀ x ∈ ns, d < Bits.shared x p)
    (other : ∀ x ∈ fs, Bits.shared x p = d) : ∀ x ∈ ns, ∀ y ∈ fs, Bits.Before p x y :=
  fun x hx y hy => .inl (by rw [other y hy]; exact same x hx)

/-- The side of the target had too few: the rest comes from the other side, in rising order. -/
theorem far_side {far : TrieNode} {p : Dht.Id} {d d' : Nat} {ns fs : List Dht.Id} {n : Usize}
    {res : alloc.vec.Vec RawId} (h : Holds far d' fs) (hmax : ns.length + fs.length ≤ Usize.max)
    (hsort : fs.Pairwise (· < ·)) (same : ∀ x ∈ ns, d < Bits.shared x p)
    (other : ∀ x ∈ fs, Bits.shared x p = d) (hres : Bits.Top (Bits.Before p) ns n.val (idsOf res))
    (hlt : res.val.length < n.val) :
    (do
      let i4 ← n - alloc.vec.Vec.len res
      let more ← TrieNode.closest_without_path far i4
      alloc.vec.Vec.extend_from_slice (core.clone.CloneArray 20#usize core.clone.CloneU8) res
        (alloc.vec.Vec.deref more))
    ⦃ r => Bits.Top (Bits.Before p) (ns ++ fs) n.val (idsOf r) ⦄ := by
  have hrl : res.val.length = min n.val ns.length := by simpa [idsOf] using hres.length
  apply spec_bind (Usize.sub_spec (x := n) (y := alloc.vec.Vec.len res) (by simp; omega))
  intro m hm
  have hm : m.val = n.val - res.val.length := by simp at hm; omega
  apply spec_bind (closest_without_path_spec h (by omega) m)
  intro r' hr'
  have hr'l : r'.val.length = min m.val fs.length := by
    have := congrArg List.length hr'
    simpa [idsOf] using this
  apply spec_mono (extend_spec res r' (by omega))
  intro w hw
  rw [hw]
  refine hres.append ?_ (nearer same other)
  have : (idsOf res).length = res.val.length := by simp [idsOf]
  rw [hr', this, ← hm]
  exact (sorted_top hsort m.val).mono fun x hx y hy hxy =>
    .inr ⟨by rw [other x hx, other y hy], hxy⟩

theorem closest_spec {t d l} (h : Holds t d l) (p : RawId) : Agree (idOf p) d l →
    l.length ≤ Usize.max → ∀ u : Usize, u.val = d → ∀ n : Usize,
    TrieNode.closest_to_subpath t p u n ⦃ r => Bits.Top (Bits.Before (idOf p)) l n.val (idsOf r) ⦄ := by
  induction h with
  | empty =>
    intro _ _ u _ n; rw [TrieNode.closest_to_subpath]
    split <;> simp [idsOf, Bits.Top.nil]
  | leaf a =>
    intro _ _ u _ n; rw [TrieNode.closest_to_subpath]
    split
    · rename_i h; subst h; simp [idsOf]; exact Bits.Top.zero _
    · rename_i h
      simp only [lift, bind_ok]
      apply spec_mono (one_spec a)
      intro r hr
      rw [hr]
      exact Bits.Top.single _ (Nat.pos_of_ne_zero fun h' => h (by scalar_tac))
  | branch room left right zeros ones two cl cr ihl ihr =>
    rename_i z o kz ko d zs os
    intro ha hmax u hu n
    have hsort := (Holds.branch room left right zeros ones two cl cr).sorted _ ha
    rw [List.pairwise_append] at hsort
    rw [List.length_append] at hmax
    rw [TrieNode.closest_to_subpath]
    split
    · rename_i h; subst h; simp [idsOf]; exact Bits.Top.zero _
    · have hud : u ≠ ROUTING_ID_BITS := by intro h; rw [h] at hu; simp [ROUTING_ID_BITS] at hu; omega
      simp only [hud, ite_false, lift]
      apply spec_bind (spec_bind (bit_spec p u (by omega)) (Pₖ := fun s => ∃ b, s = side b ∧
        b = (idOf p).getMsbD d) (fun b hb => by simp only [spec_ok]; exact ⟨b, rfl, by rw [hb, hu]⟩))
      rintro s ⟨b, rfl, hb⟩
      apply spec_bind (next_spec u (by omega))
      intro v hv
      simp only [bind_ok]
      have hv' : (core.cmp.impls.OrdUsize.min v ROUTING_ID_BITS).val = d + 1 := by
        simp [ROUTING_ID_BITS]; omega
      rw [index_pair]
      simp only [bind_ok]
      cases b
      · have same : ∀ x ∈ zs, d < Bits.shared x (idOf p) := fun x hx =>
          Bits.lt_shared room (ha.left x hx) (by rw [zeros x hx, hb])
        have other : ∀ x ∈ os, Bits.shared x (idOf p) = d := fun x hx =>
          Bits.shared_eq room (ha.right x hx) (by rw [ones x hx, ← hb]; simp)
        apply spec_bind (ihl (ha.left.deeper fun x hx => by rw [zeros x hx, hb]) (by omega) _ hv' n)
        intro res hres
        have hrl := hres.length
        split
        · rename_i hlt
          apply spec_bind (one_minus false)
          rintro _ rfl
          rw [index_pair]
          simp only [bind_ok]
          exact far_side right (by omega) hsort.2.1 same other hres (by simpa using hlt)
        · rename_i hge
          simp only [spec_ok]
          exact hres.enough (by simpa [idsOf] using hge) (nearer same other)
      · have same : ∀ x ∈ os, d < Bits.shared x (idOf p) := fun x hx =>
          Bits.lt_shared room (ha.right x hx) (by rw [ones x hx, hb])
        have other : ∀ x ∈ zs, Bits.shared x (idOf p) = d := fun x hx =>
          Bits.shared_eq room (ha.left x hx) (by rw [zeros x hx, ← hb]; simp)
        apply spec_bind (ihr (ha.right.deeper fun x hx => by rw [ones x hx, hb]) (by omega) _ hv' n)
        intro res hres
        have hrl := hres.length
        split
        · rename_i hlt
          apply spec_bind (one_minus true)
          rintro _ rfl
          rw [index_pair]
          simp only [bind_ok]
          exact spec_mono (far_side left (by omega) hsort.1 same other hres (by simpa using hlt))
            fun r h => h.swap
        · rename_i hge
          simp only [spec_ok]
          exact (hres.enough (by simpa [idsOf] using hge) (nearer same other)).swap

end bitmagnet_routing_tree.TrieNode
