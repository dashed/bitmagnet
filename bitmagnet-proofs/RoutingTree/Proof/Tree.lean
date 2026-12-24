module
public import RoutingTree.Proof.Scalars
public import RoutingTree.Proof.Pairs
public import RoutingTree.Proof.Rank
/-! What each function of the tree does, for a node that holds exactly the IDs of a list. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet

namespace bitmagnet_routing_tree.TrieNode

/-- The node that is reached after `d` bits holds exactly the IDs in the list, in rising order, and it is
in order: each ID is on its side, a branch has at least two, and its two counts are true. -/
inductive Holds : TrieNode → Nat → List Dht.Id → Prop
  | empty (d : Nat) : Holds .Empty d []
  | leaf (a : RawId) (d : Nat) : Holds (.Leaf a) d [idOf a]
  | branch {z o : TrieNode} {kz ko : Usize} {d : Nat} {zs os : List Dht.Id}
      (room : d < 160) (left : Holds z (d + 1) zs) (right : Holds o (d + 1) os)
      (zeros : ∀ x ∈ zs, x.getMsbD d = false) (ones : ∀ x ∈ os, x.getMsbD d = true)
      (two : 2 ≤ zs.length + os.length)
      (countLeft : kz.val = zs.length) (countRight : ko.val = os.length) :
      Holds (.Branch (pair z o) (pair kz ko)) d (zs ++ os)

/-- All members have the first `d` bits of `p`. -/
def Agree (p : Dht.Id) (d : Nat) (l : List Dht.Id) : Prop :=
  ∀ x ∈ l, ∀ j < d, x.getMsbD j = p.getMsbD j

theorem Agree.zero (p : Dht.Id) (l) : Agree p 0 l := fun _ _ j hj => absurd hj (Nat.not_lt_zero j)

theorem Agree.left {p d} {zs os : List Dht.Id} (h : Agree p d (zs ++ os)) : Agree p d zs :=
  fun x hx => h x (List.mem_append_left _ hx)

theorem Agree.right {p d} {zs os : List Dht.Id} (h : Agree p d (zs ++ os)) : Agree p d os :=
  fun x hx => h x (List.mem_append_right _ hx)

theorem Agree.deeper {p d} {l : List Dht.Id} (h : Agree p d l)
    (hb : ∀ x ∈ l, x.getMsbD d = p.getMsbD d) : Agree p (d + 1) l := fun x hx j hj => by
  rcases Nat.lt_succ_iff_lt_or_eq.1 hj with h' | rfl
  · exact h x hx j h'
  · exact hb x hx

/-- Members of one node have their first `d` bits in common, whatever these are. -/
theorem Agree.self {p d} {l : List Dht.Id} (h : Agree p d l) {q} (hq : q ∈ l) : Agree q d l :=
  fun x hx j hj => (h x hx j hj).trans (h q hq j hj).symm

theorem Holds.sorted {t d l} (h : Holds t d l) : ∀ p, Agree p d l → l.Pairwise (· < ·) := by
  induction h with
  | empty => simp
  | leaf => simp
  | branch room left right zeros ones two cl cr ihl ihr =>
    rename_i d zs os
    intro p hp
    rw [List.pairwise_append]
    have deep : ∀ {l' : List Dht.Id}, Agree p d l' → ∀ v, (∀ x ∈ l', x.getMsbD d = v) →
        ∃ q, Agree q (d + 1) l' := by
      intro l' ha v hv
      cases l' with
      | nil => exact ⟨0, by simp [Agree]⟩
      | cons q l' =>
        exact ⟨q, (ha.self (by simp)).deeper fun x hx => (hv x hx).trans (hv q (by simp)).symm⟩
    obtain ⟨q, hq⟩ := deep hp.left _ zeros
    obtain ⟨q', hq'⟩ := deep hp.right _ ones
    refine ⟨ihl q hq, ihr q' hq', fun x hx y hy => ?_⟩
    exact Bits.lt_of_first room
      (fun j hj => (hp.left x hx j hj).trans (hp.right y hy j hj).symm) (zeros x hx) (ones y hy)

theorem Holds.nodup {t d l} (h : Holds t d l) {p} (hp : Agree p d l) : l.Nodup :=
  (h.sorted p hp).imp fun {a b} hab e => by subst e; exact absurd hab (BitVec.lt_irrefl a)

theorem Holds.eq_empty {t d l} (h : Holds t d l) (h0 : l.length = 0) : t = .Empty := by
  cases h with
  | empty => rfl
  | leaf => simp at h0
  | branch _ _ _ _ _ two => simp at h0; simp [h0] at two

theorem Holds.eq_leaf {t d l} (h : Holds t d l) (h1 : l.length = 1) :
    ∃ a, t = .Leaf a ∧ l = [idOf a] := by
  cases h with
  | empty => simp at h1
  | leaf a => exact ⟨a, rfl, rfl⟩
  | branch _ _ _ _ _ two => simp at h1; omega

/-! Counting and looking up. -/

theorem count_spec {t d l} (h : Holds t d l) (hl : l.length ≤ Usize.max) :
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

theorem contains_spec {t d l} (h : Holds t d l) (a : RawId) :
    ∀ u : Usize, u.val = d → TrieNode.contains t a u ⦃ b => b = decide (idOf a ∈ l) ⦄ := by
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
      have : idOf a ∉ os := fun hm => by have := ones _ hm; simp [← hb] at this
      simp [this]
    · apply spec_mono (ihr v (by omega))
      rintro _ rfl
      have : idOf a ∉ zs := fun hm => by have := zeros _ hm; simp [← hb] at this
      simp [this]

/-! Adding. -/

/-- What an insertion has to do for the node it is called on. -/
def Inserts (a : RawId) (t : TrieNode) (d : Nat) (l : List Dht.Id) : Prop :=
  ∀ u : Usize, u.val = d → TrieNode.insert_unique t a u
    ⦃ t' => ∃ l', Holds t' d l' ∧ l'.Perm (idOf a :: l) ⦄

/-- One step down. The branch may have one member only, as it has while a leaf is being split. -/
theorem insert_branch {a : RawId} {z o : TrieNode} {kz ko : Usize} {d : Nat} {zs os : List Dht.Id}
    (room : d < 160) (left : Holds z (d + 1) zs) (right : Holds o (d + 1) os)
    (zeros : ∀ x ∈ zs, x.getMsbD d = false) (ones : ∀ x ∈ os, x.getMsbD d = true)
    (one : 1 ≤ zs.length + os.length) (cl : kz.val = zs.length) (cr : ko.val = os.length)
    (hmax : zs.length + os.length < Usize.max)
    (hz : (idOf a).getMsbD d = false → Inserts a z (d + 1) zs)
    (ho : (idOf a).getMsbD d = true → Inserts a o (d + 1) os) :
    Inserts a (.Branch (pair z o) (pair kz ko)) d (zs ++ os) := by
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
theorem insert_first (e : RawId) (u : Usize) (hu : u.val < 160) :
    TrieNode.insert_unique
      (.Branch (Array.make 2#usize [.Empty, .Empty]) (Array.repeat 2#usize 0#usize)) e u
    ⦃ t => t = if (idOf e).getMsbD u.val
        then .Branch (pair .Empty (.Leaf e)) (pair 0#usize 1#usize)
        else .Branch (pair (.Leaf e) .Empty) (pair 1#usize 0#usize) ⦄ := by
  have h0 : Array.repeat 2#usize 0#usize = pair 0#usize 0#usize := by
    rw [Std.Array.eq_iff]; simp [List.replicate]
  rw [h0, TrieNode.insert_unique]
  change (_ : Result TrieNode) ⦃ _ ⦄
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

theorem insert_spec (a : RawId) : ∀ (n : Nat) {t : TrieNode} {d : Nat} {l : List Dht.Id},
    160 - d = n → Holds t d l → Agree (idOf a) d l → idOf a ∉ l → l.length < Usize.max →
    Inserts a t d l := by
  intro n
  induction n with
  | zero =>
    intro t d l hn h ha hnot hmax u hu
    cases h with
    | empty => rw [TrieNode.insert_unique]; simp; exact .leaf a d
    | leaf e =>
      exact absurd (Bits.eq_of_agree fun j hj => ha (idOf e) (by simp) j (by omega)).symm
        (by simpa using hnot)
    | branch room => omega
  | succ n ih =>
    intro t d l hn h ha hnot hmax
    cases h with
    | empty => intro u hu; rw [TrieNode.insert_unique]; simp; exact .leaf a d
    | leaf e =>
      intro u hu
      have hne : e ≠ a := fun h => hnot (by simp [h])
      rw [TrieNode.insert_unique]
      apply spec_bind (rawEq_spec e a)
      rintro b rfl
      simp only [hne, decide_false, Bool.false_eq_true, not_false_eq_true, massert, ite_true, bind_ok]
      apply spec_bind (insert_first e u (by omega))
      rintro t rfl
      rw [hu]
      have he : Agree (idOf a) d [idOf e] := ha
      cases hb : (idOf e).getMsbD d
      · simp only [Bool.false_eq_true, ite_false]
        have := insert_branch (a := a) (zs := [idOf e]) (os := []) (kz := 1#usize) (ko := 0#usize)
          (by omega) (.leaf e (d + 1)) (.empty (d + 1)) (by simpa using hb) (by simp) (by simp)
          (by simp) (by simp) (by simpa using hmax)
          (fun h0 => ih (by omega) (.leaf e _) (he.deeper (by simp [hb, h0])) hnot hmax)
          (fun h1 => ih (by omega) (.empty _) (by simp [Agree]) (by simp) (by simp at *; omega))
        simpa using this u hu
      · simp only [ite_true]
        have := insert_branch (a := a) (zs := []) (os := [idOf e]) (kz := 0#usize) (ko := 1#usize)
          (by omega) (.empty (d + 1)) (.leaf e (d + 1)) (by simp) (by simpa using hb) (by simp)
          (by simp) (by simp) (by simpa using hmax)
          (fun h0 => ih (by omega) (.empty _) (by simp [Agree]) (by simp) (by simp at *; omega))
          (fun h1 => ih (by omega) (.leaf e _) (he.deeper (by simp [hb, h1])) hnot hmax)
        simpa using this u hu
    | branch room left right zeros ones two cl cr =>
      rw [List.length_append] at hmax
      refine insert_branch room left right zeros ones (by omega) cl cr hmax ?_ ?_
      · intro h0
        exact ih (by omega) left (ha.left.deeper fun x hx => by rw [zeros x hx, h0])
          (fun hm => hnot (List.mem_append_left _ hm)) (by omega)
      · intro h1
        exact ih (by omega) right (ha.right.deeper fun x hx => by rw [ones x hx, h1])
          (fun hm => hnot (List.mem_append_right _ hm)) (by omega)

/-! Removing. -/

theorem only_id_leaf (a : RawId) : TrieNode.only_id (.Leaf a) = ok (some a) := by
  rw [TrieNode.only_id]

/-- What is left when one member of a branch is: a leaf, on the side whose count is not 0. -/
theorem only_id_spec {z o : TrieNode} {kz ko : Usize} {d : Nat} {zs os : List Dht.Id}
    (left : Holds z (d + 1) zs) (right : Holds o (d + 1) os)
    (one : zs.length + os.length = 1) (cl : kz.val = zs.length) (cr : ko.val = os.length) :
    TrieNode.only_id (.Branch (pair z o) (pair kz ko))
      ⦃ r => ∃ a, r = some a ∧ zs ++ os = [idOf a] ⦄ := by
  rw [TrieNode.only_id]
  simp only [index_zero, index_one, bind_ok, lift]
  apply spec_bind (Usize.add_spec (by rw [cl, cr, one]; scalar_tac))
  intro t ht
  have : t = 1#usize := by scalar_tac
  subst this
  simp only [massert, ite_true, bind_ok]
  rcases Nat.eq_zero_or_pos zs.length with h0 | h0
  · have : kz = 0#usize := by scalar_tac
    subst this
    obtain ⟨a, rfl, rfl⟩ := right.eq_leaf (by omega)
    simp only [decide_true]
    erw [index_pair]
    simp only [bind_ok, ite_true, only_id_leaf, spec_ok]
    exact ⟨a, rfl, by simp [List.eq_nil_of_length_eq_zero h0]⟩
  · have hne : kz ≠ 0#usize := by intro h; subst h; scalar_tac
    obtain ⟨a, rfl, rfl⟩ := left.eq_leaf (by omega)
    simp only [hne, decide_false]
    erw [index_pair]
    simp only [bind_ok, Bool.false_eq_true, ite_false, only_id_leaf, spec_ok]
    exact ⟨a, rfl, by simpa using one⟩

/-- What a removal has to do. -/
def Removes (a : RawId) (t : TrieNode) (d : Nat) (l : List Dht.Id) : Prop :=
  ∀ u : Usize, u.val = d → TrieNode.remove t a u
    ⦃ r => r.1 = decide (idOf a ∈ l) ∧ (r.1 = false → r.2 = t) ∧
      ∃ l', Holds r.2 d l' ∧ l'.Perm (l.erase (idOf a)) ⦄

/-- After a removal: the counts, and the leaf in place of a branch that has one member left. -/
theorem compact {z o : TrieNode} {kz ko : Usize} {d : Nat} {zs os : List Dht.Id}
    (room : d < 160) (left : Holds z (d + 1) zs) (right : Holds o (d + 1) os)
    (zeros : ∀ x ∈ zs, x.getMsbD d = false) (ones : ∀ x ∈ os, x.getMsbD d = true)
    (one : 1 ≤ zs.length + os.length) (hmax : zs.length + os.length ≤ Usize.max)
    (cl : kz.val = zs.length) (cr : ko.val = os.length) :
    (do
      let i2 ← Array.index_usize (pair kz ko) 0#usize
      let i3 ← Array.index_usize (pair kz ko) 1#usize
      let total ← i2 + i3
      if total = 0#usize
      then ok (true, TrieNode.Empty)
      else
        if total = 1#usize
        then
          let o ← TrieNode.only_id (TrieNode.Branch (pair z o) (pair kz ko))
          let a ←
            core.option.Option.expect o (toStr
              "a one-item branch has exactly one leaf")
          ok (true, TrieNode.Leaf a)
        else ok (true, TrieNode.Branch (pair z o) (pair kz ko)) : Result (Bool × TrieNode))
      ⦃ r => r.1 = true ∧ ∃ l', Holds r.2 d l' ∧ l'.Perm (zs ++ os) ⦄ := by
  simp only [index_zero, index_one, bind_ok]
  apply spec_bind (Usize.add_spec (by rw [cl, cr]; exact hmax))
  intro total ht
  have h0 : total ≠ 0#usize := by intro h; subst h; simp at ht; omega
  simp only [h0, ite_false]
  by_cases h1 : total = 1#usize
  · simp only [h1, ite_true]
    apply spec_bind (only_id_spec left right (by subst h1; simp at ht; omega) cl cr)
    rintro r ⟨a, rfl, hl⟩
    simp only [core.option.Option.expect, Result.ofOption, bind_ok, spec_ok]
    exact ⟨trivial, [idOf a], .leaf a d, by rw [hl]⟩
  · simp only [h1, ite_false, spec_ok]
    have : total.val ≠ 1 := by intro h; exact h1 (by scalar_tac)
    exact ⟨trivial, _, .branch room left right zeros ones (by omega) cl cr, .refl _⟩

theorem remove_spec (a : RawId) {t : TrieNode} {d : Nat} {l : List Dht.Id} (h : Holds t d l) :
    l.length ≤ Usize.max → Removes a t d l := by
  induction h with
  | empty d => intro _ u _; rw [TrieNode.remove]; simp; exact .empty d
  | leaf e d =>
    intro _ u _
    rw [TrieNode.remove]
    apply spec_bind (rawEq_spec e a)
    rintro b rfl
    by_cases he : e = a
    · subst he; simp; exact .empty d
    · have : idOf e ≠ idOf a := fun h => he (idOf_injective h)
      simp only [he, decide_false, Bool.false_eq_true, ite_false, spec_ok]
      refine ⟨by simp [this.symm], by simp, _, .leaf e d, ?_⟩
      rw [List.erase_of_not_mem (by simp [this.symm])]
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
    · have hnot : idOf a ∉ os := fun hm => by have := ones _ hm; simp [← hb] at this
      apply spec_bind (ihl (by omega) v (by omega))
      rintro ⟨r, t'⟩ ⟨h1, h2, l', ht', hp⟩
      simp only at h1 h2 ht' hp ⊢
      by_cases hm : idOf a ∈ zs
      · have hlen := hp.length_eq
        rw [List.length_erase_of_mem hm] at hlen
        have hpos := List.length_pos_of_mem hm
        have hr : r = true := by simp [h1, hm]
        subst hr
        rw [uncurry_apply_pair]
        simp only [Bool.false_eq_true, ite_false, ite_true]
        rw [index_pair]
        simp only [bind_ok, Bool.false_eq_true, ite_false]
        apply spec_bind (count_spec ht' (by omega))
        intro c hc
        rw [update_pair]
        simp only [bind_ok, Bool.false_eq_true, ite_false]
        apply spec_mono (compact room ht' right (fun x hx => zeros x (List.mem_of_mem_erase
          (hp.mem_iff.1 hx))) ones (by omega) (by omega) hc cr)
        rintro ⟨r, t''⟩ ⟨rfl, l'', h'', hp''⟩
        refine ⟨by simp [hm], by simp, l'', h'', hp''.trans ?_⟩
        rw [List.erase_append_left _ hm]
        exact hp.append_right os
      · have hr : r = false := by simp [h1, hm]
        subst hr
        rw [uncurry_apply_pair]
        simp only [Bool.false_eq_true, ite_false, spec_ok]
        have hall : idOf a ∉ zs ++ os := by simp [hm, hnot]
        rw [h2 rfl]
        refine ⟨by simp [hm, hnot], fun _ => rfl, _, .branch room left right zeros ones two cl cr, ?_⟩
        rw [List.erase_of_not_mem hall]
    · have hnot : idOf a ∉ zs := fun hm => by have := zeros _ hm; simp [← hb] at this
      apply spec_bind (ihr (by omega) v (by omega))
      rintro ⟨r, t'⟩ ⟨h1, h2, l', ht', hp⟩
      simp only at h1 h2 ht' hp ⊢
      by_cases hm : idOf a ∈ os
      · have hlen := hp.length_eq
        rw [List.length_erase_of_mem hm] at hlen
        have hpos := List.length_pos_of_mem hm
        have hr : r = true := by simp [h1, hm]
        subst hr
        rw [uncurry_apply_pair]
        simp only [ite_true]
        rw [index_pair]
        simp only [bind_ok, ite_true]
        apply spec_bind (count_spec ht' (by omega))
        intro c hc
        rw [update_pair]
        simp only [bind_ok, ite_true]
        apply spec_mono (compact room left ht' zeros (fun x hx => ones x (List.mem_of_mem_erase
          (hp.mem_iff.1 hx))) (by omega) (by omega) cl hc)
        rintro ⟨r, t''⟩ ⟨rfl, l'', h'', hp''⟩
        refine ⟨by simp [hm], by simp, l'', h'', hp''.trans ?_⟩
        rw [List.erase_append_right _ hnot]
        exact hp.append_left zs
      · have hr : r = false := by simp [h1, hm]
        subst hr
        rw [uncurry_apply_pair]
        simp only [Bool.false_eq_true, ite_false, ite_true, spec_ok]
        have hall : idOf a ∉ zs ++ os := by simp [hm, hnot]
        rw [h2 rfl]
        refine ⟨by simp [hm, hnot], fun _ => rfl, _, .branch room left right zeros ones two cl cr, ?_⟩
        rw [List.erase_of_not_mem hall]

end bitmagnet_routing_tree.TrieNode
