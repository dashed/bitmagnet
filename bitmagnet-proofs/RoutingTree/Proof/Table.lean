module
public import RoutingTree.Proof.Nearest
public import Mathlib.Data.Finset.Dedup
/-! The four public functions, beside the abstract set. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet

namespace bitmagnet_routing_tree.RoutingTree

/-- The code's tree `t` stands for the set `S`, under the rules `r`. -/
structure Stands (r : Dht.Rules) (t : RoutingTree) (S : Finset Dht.Id) : Prop where
  origin : idOf t.origin = r.origin
  capacity : t.bucket_capacity.val = r.capacity
  splitting : t.splitting_enabled = r.splitting
  clean : r.origin ∉ S
  /-- The root holds the distances of the members, and each branch below it has true counts. -/
  tree : ∃ l, TrieNode.Holds t.root 0 l ∧ ∀ x, r.distance x ∈ l ↔ x ∈ S
  /-- `bucket_counts` is how the members are spread over the buckets. -/
  buckets : ∀ b < 160, ∀ h, (t.bucket_counts.val[b]'h).val = r.inBucket S b

variable {r : Dht.Rules} {t : RoutingTree} {S : Finset Dht.Id}

theorem distance_distance (x : Dht.Id) : r.distance (r.distance x) = x := by
  simp [Dht.Rules.distance, BitVec.xor_assoc]

theorem distance_inj {x y : Dht.Id} : r.distance x = r.distance y ↔ x = y :=
  ⟨fun h => by rw [← distance_distance (r := r) x, h, distance_distance], congrArg _⟩

theorem distance_origin {x : Dht.Id} : r.distance x = 0 ↔ x = r.origin := by
  simp [Dht.Rules.distance, BitVec.xor_eq_zero_iff]

/-- The members, as the list of their distances: no matter how something is counted. -/
theorem card_eq {l : List Dht.Id} (hl : ∀ x, r.distance x ∈ l ↔ x ∈ S) (hn : l.Nodup)
    (p : Dht.Id → Prop) [DecidablePred p] (q : Dht.Id → Bool)
    (hpq : ∀ x ∈ S, p x ↔ q (r.distance x) = true) : (S.filter p).card = l.countP q := by
  have h1 : (S.filter p).image r.distance = (l.filter q).toFinset := by
    ext d
    simp only [Finset.mem_image, Finset.mem_filter, List.mem_toFinset, List.mem_filter]
    constructor
    · rintro ⟨x, ⟨hx, hp⟩, rfl⟩
      exact ⟨(hl x).2 hx, (hpq x hx).1 hp⟩
    · rintro ⟨hd, hq⟩
      have hx : r.distance d ∈ S := (hl _).1 (by rwa [distance_distance])
      exact ⟨r.distance d, ⟨hx, (hpq _ hx).2 (by rwa [distance_distance])⟩, distance_distance d⟩
  rw [List.countP_eq_length_filter, ← List.toFinset_card_of_nodup (hn.filter q), ← h1,
    Finset.card_image_of_injective _ fun x y h => distance_inj.1 h]

theorem card_all {l : List Dht.Id} (hl : ∀ x, r.distance x ∈ l ↔ x ∈ S) (hn : l.Nodup) :
    S.card = l.length := by
  have := card_eq hl hn (fun _ => True) (fun _ => true) (by simp)
  simpa using this

theorem shared_distance (x y : Dht.Id) :
    Bits.shared (r.distance x) (r.distance y) = Dht.shared x y := by
  unfold Bits.shared Dht.shared Dht.Rules.distance
  congr 2
  ext i
  simp
  cases x[i] <;> cases y[i] <;> cases r.origin[i] <;> rfl

theorem bucket_eq (x : Dht.Id) : r.bucket x = (r.distance x).clz.toNat := rfl

theorem bucket_lt {x : Dht.Id} (h : x ≠ r.origin) : r.bucket x < 160 := by
  rcases Nat.lt_or_ge (r.bucket x) 160 with h' | h'
  · exact h'
  · exfalso
    apply h
    apply Bits.eq_of_agree
    intro j hj
    exact Bits.agree_of_lt_shared (by unfold Dht.Rules.bucket Dht.shared at h'; unfold Bits.shared; omega)

/-- The rule of admission, on the list of distances. -/
theorem closer_eq {l : List Dht.Id} (hl : ∀ x, r.distance x ∈ l ↔ x ∈ S) (hn : l.Nodup) (a : Dht.Id) :
    r.closer S a = Bits.rank l (r.distance a) := by
  unfold Dht.Rules.closer Bits.rank
  apply card_eq hl hn
  intro x hx
  have : Dht.Rules.Nearest S a x ↔ Bits.Nearest l (r.distance a) (r.distance x) := by
    unfold Dht.Rules.Nearest Bits.Nearest
    constructor
    · intro h y hy hne
      have hyS : r.distance y ∈ S := (hl _).1 (by rwa [distance_distance])
      have := h (r.distance y) hyS (fun h' => hne (by rw [← h', distance_distance]))
      rw [← shared_distance (r := r), distance_distance, ← shared_distance (r := r) x a] at this
      exact this
    · intro h y hy hne
      have := h (r.distance y) ((hl y).2 hy) (fun h' => hne (distance_inj.1 h'))
      rwa [shared_distance, shared_distance] at this
  unfold Bits.countsAs
  by_cases h : Dht.Rules.Nearest S a x
  · simp [h, this.1 h]
  · have h' : ¬ Bits.Nearest l (r.distance a) (r.distance x) := fun q => h (this.2 q)
    simp [h, h']

/-! The functions. -/

theorem new_spec (o : RawId) (c : Usize) (s : Bool) :
    RoutingTree.new o c s ⦃ t => Stands ⟨idOf o, c.val, s⟩ t ∅ ⦄ := by
  unfold RoutingTree.new
  simp only [spec_ok]
  refine ⟨rfl, rfl, rfl, by simp, ⟨[], .empty 0, by simp⟩, ?_⟩
  intro b hb h
  have all : ∀ x ∈ (Array.repeat 160#usize 0#usize).val, x = 0#usize := by
    rw [Array.repeat_val]; exact fun x hx => List.eq_of_mem_replicate hx
  rw [all _ (List.getElem_mem _)]
  simp [Dht.Rules.inBucket]

theorem contains_spec (h : Stands r t S) (a : RawId) :
    t.contains a ⦃ b => b = decide (idOf a ∈ S) ⦄ := by
  obtain ⟨l, hl, hm⟩ := h.tree
  unfold RoutingTree.contains
  apply spec_bind (xor_spec a t.origin)
  intro d hd
  apply spec_mono (TrieNode.contains_spec hl d 0#usize (by simp))
  rintro _ rfl
  have : idOf d = r.distance (idOf a) := by rw [hd, h.origin]; rfl
  rw [this]
  exact decide_eq_decide.2 (hm _)

theorem count_spec (h : Stands r t S) (hc : S.card ≤ Usize.max) :
    t.count ⦃ n => n.val = S.card ⦄ := by
  obtain ⟨l, hl, hm⟩ := h.tree
  have hn := hl.nodup (TrieNode.Agree.zero 0 l)
  unfold RoutingTree.count
  rw [card_all hm hn] at hc ⊢
  exact TrieNode.count_spec hl hc

/-- The answers, as the code gives them. -/
def answerOf : RoutingPutResult → Dht.Answer
  | .Rejected => .rejected
  | .Accepted => .accepted
  | .AlreadyExists => .alreadyExists

theorem inBucket_insert {x : Dht.Id} (hx : x ∉ S) (b : Nat) :
    r.inBucket (insert x S) b = r.inBucket S b + if b = r.bucket x then 1 else 0 := by
  unfold Dht.Rules.inBucket
  rw [Finset.filter_insert]
  by_cases h : r.bucket x = b
  · rw [ite_eq_left h, ite_eq_left h.symm, Finset.card_insert_of_notMem (by simp [hx])]
  · rw [ite_eq_right h, ite_eq_right (Ne.symm h)]; rfl

theorem inBucket_erase {x : Dht.Id} (hx : x ∈ S) (b : Nat) :
    r.inBucket S b = r.inBucket (S.erase x) b + if b = r.bucket x then 1 else 0 := by
  conv_lhs => rw [← Finset.insert_erase hx]
  exact inBucket_insert (Finset.notMem_erase x S) b

theorem inBucket_le (b : Nat) : r.inBucket S b ≤ S.card := Finset.card_filter_le _ _

/-- The way that `put` ends for an ID that is let in. -/
theorem accept_spec (h : Stands r t S) (a d : RawId) (b i : Usize) (hc : S.card < Usize.max)
    (hd : idOf d = r.distance (idOf a)) (hin : idOf a ∉ S) (ho : idOf a ≠ r.origin)
    (hb : b.val = r.bucket (idOf a)) (hi : i.val = r.inBucket S (r.bucket (idOf a))) :
    (do
      let tn ← TrieNode.insert_unique t.root d 0#usize
      let i2 ← i + 1#usize
      let c ← Array.update t.bucket_counts b i2
      ok (RoutingPutResult.Accepted, { t with root := tn, bucket_counts := c }) :
        Result (RoutingPutResult × RoutingTree))
    ⦃ x => x.1 = .Accepted ∧ Stands r x.2 (insert (idOf a) S) ⦄ := by
  obtain ⟨l, hl, hm⟩ := h.tree
  have hn := hl.nodup (TrieNode.Agree.zero 0 l)
  have hcard := card_all hm hn
  have hlt := bucket_lt ho
  have hle := inBucket_le (r := r) (S := S) (r.bucket (idOf a))
  apply spec_bind (TrieNode.insert_spec d 160 rfl hl (TrieNode.Agree.zero _ l)
    (by rw [hd, hm]; exact hin) (by omega) 0#usize (by simp))
  rintro t' ⟨l', ht', hp⟩
  apply spec_bind (Usize.add_spec (x := i) (y := 1#usize) (by simp; omega))
  intro i2 hi2
  apply spec_bind (Array.update_spec t.bucket_counts b i2 (by simp; omega))
  rintro c rfl
  simp only [spec_ok]
  refine ⟨trivial, h.origin, h.capacity, h.splitting, ?_, ⟨l', ht', ?_⟩, ?_⟩
  · simp only [Finset.mem_insert, not_or]; exact ⟨ho.symm, h.clean⟩
  · intro x
    rw [hp.mem_iff, List.mem_cons, Finset.mem_insert, hm, hd, distance_inj]
  · intro k hk hk'
    rw [inBucket_insert hin]
    have := h.buckets k hk (by simp; omega)
    simp only [Array.set_val_eq, List.getElem_set]
    by_cases hkb : k = r.bucket (idOf a)
    · subst hkb; simp [hb, hi2, hi]
    · rw [ite_eq_right (by omega), ite_eq_right hkb]; exact this

theorem put_spec (h : Stands r t S) (a : RawId) (hc : S.card < Usize.max) :
    t.put a ⦃ x => answerOf x.1 = (r.put S (idOf a)).1 ∧ Stands r x.2 (r.put S (idOf a)).2 ∧
      (x.1 ≠ .Accepted → x.2 = t) ⦄ := by
  obtain ⟨l, hl, hm⟩ := h.tree
  have hn := hl.nodup (TrieNode.Agree.zero 0 l)
  have hcard := card_all hm hn
  unfold RoutingTree.put Dht.Rules.put
  apply spec_bind (rawEq_spec a t.origin)
  rintro b rfl
  by_cases ho : a = t.origin
  · have : idOf a = r.origin := by rw [ho, h.origin]
    simp only [ho, h.origin, decide_true, ite_true, spec_ok]
    exact ⟨rfl, h, by simp⟩
  have ho' : idOf a ≠ r.origin := fun e => ho (idOf_injective (e.trans h.origin.symm))
  simp only [ho, ho', decide_false, Bool.false_eq_true, ite_false]
  apply spec_bind (xor_spec a t.origin)
  intro d hd
  have hd : idOf d = r.distance (idOf a) := by rw [hd, h.origin]; rfl
  apply spec_bind (TrieNode.contains_spec hl d 0#usize (by simp))
  intro b hb
  have hb : b = decide (idOf a ∈ S) := by rw [hb, hd]; exact decide_eq_decide.2 (hm _)
  subst hb
  by_cases hin : idOf a ∈ S
  · simp only [hin, decide_true, ite_true, spec_ok]
    exact ⟨rfl, h, by simp⟩
  simp only [hin, decide_false, Bool.false_eq_true, ite_false]
  apply spec_bind (leading_zeros_spec d)
  intro b hb
  have hb : b.val = r.bucket (idOf a) := by rw [hb, hd]; rfl
  have hlt := bucket_lt ho'
  apply spec_bind (Array.index_usize_spec t.bucket_counts b (by simp; omega))
  intro i hi
  have hi : i.val = r.inBucket S (r.bucket (idOf a)) := by
    rw [hi, ← h.buckets _ hlt (by simp; omega)]; congr 2
  have yes : r.HasRoom S (idOf a) → _ := fun hr => spec_mono (accept_spec h a d b i hc hd hin ho' hb hi)
    (P₁ := fun x => answerOf x.1 = (if r.HasRoom S (idOf a) then (Dht.Answer.accepted, insert (idOf a) S)
      else (.rejected, S)).1 ∧ Stands r x.2 (if r.HasRoom S (idOf a) then
        (Dht.Answer.accepted, insert (idOf a) S) else (.rejected, S)).2 ∧ (x.1 ≠ .Accepted → x.2 = t))
    fun x ⟨h1, h2⟩ => by rw [ite_eq_left hr]; exact ⟨by rw [h1]; rfl, h2, fun h' => absurd h1 h'⟩
  have hcap := h.capacity
  by_cases hfull : i ≥ t.bucket_capacity
  · have hfull' : ¬ r.inBucket S (r.bucket (idOf a)) < r.capacity := by scalar_tac
    simp only [hfull, ite_true]
    split
    case isFalse hs =>
      have : ¬ r.HasRoom S (idOf a) := by
        rintro (h' | h')
        · exact hfull' h'
        · rw [← h.splitting] at h'; exact hs h'.1
      simp only [spec_ok, this, ite_false]
      exact ⟨rfl, h, by simp⟩
    case isTrue hs =>
      apply spec_bind (TrieNode.closer_spec hl d (by omega) (TrieNode.Agree.zero _ l) (by omega)
        0#usize (by simp))
      intro i1 hi1
      have hi1 : i1.val = r.closer S (idOf a) := by rw [hi1, hd, closer_eq hm hn]
      by_cases hfar : i1 ≥ t.bucket_capacity
      · have : ¬ r.HasRoom S (idOf a) := by
          rintro (h' | h')
          · exact hfull' h'
          · have := h'.2; scalar_tac
        simp only [hfar, ite_true, spec_ok, this, ite_false]
        exact ⟨rfl, h, by simp⟩
      · simp only [hfar, ite_false]
        exact yes (.inr ⟨by rw [← h.splitting, hs], by scalar_tac⟩)
  · simp only [hfull, ite_false]
    exact yes (.inl (by scalar_tac))

theorem drop_spec (h : Stands r t S) (a : RawId) (hc : S.card ≤ Usize.max) :
    t.drop a ⦃ x => x.1 = (Dht.drop S (idOf a)).1 ∧ Stands r x.2 (Dht.drop S (idOf a)).2 ⦄ := by
  obtain ⟨l, hl, hm⟩ := h.tree
  have hn := hl.nodup (TrieNode.Agree.zero 0 l)
  have hcard := card_all hm hn
  unfold RoutingTree.drop Dht.drop
  apply spec_bind (xor_spec a t.origin)
  intro d hd
  have hd : idOf d = r.distance (idOf a) := by rw [hd, h.origin]; rfl
  apply spec_bind (TrieNode.remove_spec d hl (by omega) 0#usize (by simp))
  rintro ⟨b, t'⟩ ⟨h1, h2, l', ht', hp⟩
  simp only at h1 h2 ht' hp ⊢
  have hb : b = decide (idOf a ∈ S) := by rw [h1, hd]; exact decide_eq_decide.2 (hm _)
  by_cases hin : idOf a ∈ S
  · have ho : idOf a ≠ r.origin := fun e => h.clean (e ▸ hin)
    have hlt := bucket_lt ho
    have : b = true := by simp [hb, hin]
    subst this
    rw [uncurry_apply_pair]
    simp only [ite_true]
    apply spec_bind (leading_zeros_spec d)
    intro b hb
    have hb : b.val = r.bucket (idOf a) := by rw [hb, hd]; rfl
    apply spec_bind (Array.index_usize_spec t.bucket_counts b (by simp; omega))
    intro i hi
    have hi : i.val = r.inBucket S (r.bucket (idOf a)) := by
      rw [hi, ← h.buckets _ hlt (by simp; omega)]; congr 2
    have hone := inBucket_erase (r := r) hin (r.bucket (idOf a))
    simp only [ite_true] at hone
    apply spec_bind (Usize.sub_spec (x := i) (y := 1#usize) (by simp; omega))
    intro i1 hi1
    apply spec_bind (Array.update_spec t.bucket_counts b i1 (by simp; omega))
    rintro c rfl
    simp only [spec_ok]
    refine ⟨by simp [hin], h.origin, h.capacity, h.splitting, ?_, ⟨l', ht', ?_⟩, ?_⟩
    · intro hm'; exact h.clean (Finset.mem_of_mem_erase hm')
    · intro x
      rw [hp.mem_iff, hn.mem_erase_iff, Finset.mem_erase, hm, hd, Ne, distance_inj]
    · intro k hk hk'
      have h' := h.buckets k hk (by simp; omega)
      have h'' := inBucket_erase (r := r) hin k
      simp only [Array.set_val_eq, List.getElem_set]
      by_cases hkb : k = r.bucket (idOf a)
      · subst hkb; simp only [hb, ite_true]; simp at hi1; omega
      · rw [ite_eq_right (by omega)]; rw [ite_eq_right hkb] at h''; omega
  · have : b = false := by simp [hb, hin]
    subst this
    rw [h2 rfl, uncurry_apply_pair]
    simp only [Bool.false_eq_true, ite_false, spec_ok, Finset.erase_eq_of_notMem hin]
    exact ⟨by simp [hin], h⟩

theorem closest_loop_spec (o : RawId) (v : alloc.vec.Vec RawId) :
    RoutingTree.closest_loop o v 0#usize
      ⦃ w => TrieNode.idsOf w = (TrieNode.idsOf v).map (· ^^^ idOf o) ⦄ := by
  unfold RoutingTree.closest_loop
  apply loop.spec_decr_nat (fun s => s.1.length - s.2.val)
    (fun s => s.2.val ≤ s.1.length ∧ s.1.length = v.length ∧
      ∀ j (h : j < s.1.length) (h' : j < v.length), idOf (s.1.val[j]) =
        if j < s.2.val then idOf (v.val[j]) ^^^ idOf o else idOf (v.val[j]))
  · rintro ⟨w, i⟩ ⟨h1, h2, h3⟩
    simp only at h1 h2 h3 ⊢
    unfold RoutingTree.closest_loop.body
    dsimp only
    by_cases hlt : i < alloc.vec.Vec.len w
    · have hlt' : i.val < w.length := by simpa using hlt
      have hmax : w.length ≤ Usize.max := w.property
      simp only [hlt, ite_true, alloc.vec.Vec.index_slice_index, alloc.vec.Vec.index_mut_slice_index]
      apply spec_bind (alloc.vec.Vec.index_usize_spec w i hlt')
      intro x hx
      apply spec_bind (xor_spec x o)
      intro y hy
      apply spec_bind (alloc.vec.Vec.index_mut_usize_spec w i hlt')
      rintro ⟨z, back⟩ ⟨hz, rfl⟩
      apply spec_bind (Usize.add_spec (x := i) (y := 1#usize) (by simp; omega))
      intro i' hi'
      have hi' : i'.val = i.val + 1 := by simpa using hi'
      refine (spec_ok _).2 ?_
      have hlen : (alloc.vec.Vec.set w i y).length = w.length := by simp
      refine ⟨⟨by simp only; omega, by simp only; omega, ?_⟩, by simp only; omega⟩
      intro j hj hj'
      simp only [hi']
      have old := h3 j (by omega) hj'
      have e : (alloc.vec.Vec.set w i y).val = w.val.set i.val y := by simp
      simp only [e, List.getElem_set]
      by_cases hij : i.val = j
      · subst hij
        rw [ite_eq_left rfl, hy, hx, old, ite_eq_right (by omega), ite_eq_left (by omega)]
      · rw [ite_eq_right hij, old]
        by_cases hj2 : j < i.val
        · rw [ite_eq_left hj2, ite_eq_left (by omega)]
        · rw [ite_eq_right hj2, ite_eq_right (by omega)]
    · have hge : v.length ≤ i.val := by
        have : ¬ i.val < w.length := by simpa using hlt
        omega
      simp only [hlt, ite_false]
      refine (spec_ok _).2 ?_
      unfold TrieNode.idsOf
      apply List.ext_getElem (by simpa using h2)
      intro j hj hj'
      simp only [List.getElem_map]
      have hjv : j < v.length := by simpa using hj'
      rw [h3 j (by omega) hjv, ite_eq_left (by omega)]
  · exact ⟨by simp, rfl, fun j _ _ => by simp⟩

theorem closest_spec (h : Stands r t S) (a : RawId) (n : Usize) (hc : S.card ≤ Usize.max) :
    t.closest a n ⦃ v => r.IsClosest S (idOf a) n.val (TrieNode.idsOf v) ⦄ := by
  obtain ⟨l, hl, hm⟩ := h.tree
  have hn := hl.nodup (TrieNode.Agree.zero 0 l)
  have hcard := card_all hm hn
  unfold RoutingTree.closest
  apply spec_bind (xor_spec a t.origin)
  intro d hd
  have hd : idOf d = r.distance (idOf a) := by rw [hd, h.origin]; rfl
  apply spec_bind (TrieNode.closest_spec hl d (TrieNode.Agree.zero _ l) (by omega) 0#usize (by simp) n)
  rintro v ⟨rest, hp, hord, hbef, hlen⟩
  apply spec_mono (closest_loop_spec t.origin v)
  intro w hw
  have hw : TrieNode.idsOf w = (TrieNode.idsOf v).map r.distance := by rw [hw, h.origin]; rfl
  rw [hw]
  generalize TrieNode.idsOf v = found at *
  have mem : ∀ x, x ∈ found → r.distance x ∈ S := fun x hx =>
    (hm _).1 (by rw [distance_distance]; exact hp.mem_iff.1 (List.mem_append_left _ hx))
  have before : ∀ x y, Bits.Before (idOf d) x y → r.Before (idOf a) (r.distance x) (r.distance y) := by
    intro x y hxy
    unfold Bits.Before at hxy
    unfold Dht.Rules.Before
    rw [distance_distance, distance_distance, ← shared_distance (r := r), ← shared_distance (r := r),
      distance_distance, distance_distance, ← hd]
    exact hxy
  have hnf : found.Nodup := (List.nodup_append.1 (hp.nodup_iff.2 hn)).1
  refine ⟨?_, ?_, ?_, ?_, ?_⟩
  · intro x hx
    obtain ⟨y, hy, rfl⟩ := List.mem_map.1 hx
    exact mem y hy
  · exact hnf.map fun x y e => distance_inj.1 e
  · rw [List.length_map, hlen, hcard]
  · rw [List.pairwise_map]
    exact hord.imp fun hxy => before _ _ hxy
  · intro x hx y hy hny
    obtain ⟨x', hx', rfl⟩ := List.mem_map.1 hx
    have hy' : r.distance y ∈ found ++ rest := hp.mem_iff.2 ((hm y).2 hy)
    have hnf : r.distance y ∉ found := fun h' =>
      hny (List.mem_map.2 ⟨_, h', distance_distance y⟩)
    have := before _ _ (hbef x' hx' _ ((List.mem_append.1 hy').resolve_left hnf))
    rwa [distance_distance] at this

end bitmagnet_routing_tree.RoutingTree
