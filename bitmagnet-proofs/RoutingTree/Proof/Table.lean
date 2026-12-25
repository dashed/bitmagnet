module
public import RoutingTree.Proof.Nearest
public import Mathlib.Data.Finset.Dedup
/-! The public functions, beside the abstract table. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet

namespace bitmagnet_routing_tree.RoutingTree

/-- The code's tree `t` stands for the members `M`, under the rules `r`. -/
structure Stands {V : Type} (r : Dht.Rules) (t : RoutingTree V) (M : Dht.Members V) : Prop where
  origin : idOf t.origin = r.origin
  capacity : t.bucket_capacity.val = r.capacity
  splitting : t.splitting_enabled = r.splitting
  clean : r.origin ∉ M.ids
  /-- The root holds the distances of the members with their values, and each branch below it has true counts. -/
  tree : ∃ l, TrieNode.Holds t.root 0 l ∧ ∀ x v, (r.distance x, v) ∈ l ↔ M.value x = some v
  /-- `bucket_counts` is how the members are spread over the buckets. -/
  buckets : ∀ b < 160, ∀ h, (t.bucket_counts.val[b]'h).val = r.inBucket M.ids b

variable {V : Type} {t : RoutingTree V} {M : Dht.Members V}
variable {r : Dht.Rules} {S : Finset Dht.Id}

theorem distance_distance (x : Dht.Id) : r.distance (r.distance x) = x := by
  simp [Dht.Rules.distance, BitVec.xor_assoc]

theorem distance_inj {x y : Dht.Id} : r.distance x = r.distance y ↔ x = y :=
  ⟨fun h => by rw [← distance_distance (r := r) x, h, distance_distance], congrArg _⟩

theorem distance_origin {x : Dht.Id} : r.distance x = 0 ↔ x = r.origin := by
  simp [Dht.Rules.distance, BitVec.xor_eq_zero_iff]

/-- Who is a member is said twice, by the set and by the values. -/
theorem ids_iff {l : List (Dht.Id × V)} (h : ∀ x v, (r.distance x, v) ∈ l ↔ M.value x = some v) (x : Dht.Id) :
    r.distance x ∈ TrieNode.ids l ↔ x ∈ M.ids := by
  rw [M.each_has_one, Option.isSome_iff_exists]
  constructor
  · intro hx
    obtain ⟨⟨y, v⟩, hy, rfl⟩ := List.mem_map.1 hx
    exact ⟨v, (h _ _).1 hy⟩
  · rintro ⟨v, hv⟩
    exact TrieNode.mem_ids ((h _ _).2 hv)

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
    RoutingTree.new V o c s ⦃ t => Stands ⟨idOf o, c.val, s⟩ t (Dht.Members.empty : Dht.Members V) ⦄ := by
  unfold RoutingTree.new
  simp only [spec_ok]
  refine ⟨rfl, rfl, rfl, by simp [Dht.Members.empty], ⟨[], .empty 0, by simp [Dht.Members.empty]⟩, ?_⟩
  intro b hb h
  have all : ∀ x ∈ (Array.repeat 160#usize 0#usize).val, x = 0#usize := by
    rw [Array.repeat_val]; exact fun x hx => List.eq_of_mem_replicate hx
  rw [all _ (List.getElem_mem _)]
  simp [Dht.Rules.inBucket, Dht.Members.empty]

theorem contains_spec (h : Stands r t M) (a : RawId) :
    t.contains a ⦃ b => b = decide (idOf a ∈ M.ids) ⦄ := by
  obtain ⟨l, hl, hm⟩ := h.tree
  unfold RoutingTree.contains
  apply spec_bind (xor_spec a t.origin)
  intro d hd
  apply spec_mono (TrieNode.contains_spec hl d 0#usize (by simp))
  rintro _ rfl
  have : idOf d = r.distance (idOf a) := by rw [hd, h.origin]; rfl
  rw [this]
  exact decide_eq_decide.2 (ids_iff hm _)

theorem get_spec (h : Stands r t M) (a : RawId) : t.get a ⦃ v => v = M.value (idOf a) ⦄ := by
  obtain ⟨l, hl, hm⟩ := h.tree
  unfold RoutingTree.get
  apply spec_bind (xor_spec a t.origin)
  intro d hd
  apply spec_mono (TrieNode.get_spec hl d 0#usize (by simp))
  intro v hv
  have : idOf d = r.distance (idOf a) := by rw [hd, h.origin]; rfl
  apply Option.ext
  intro w
  rw [hv, this, hm]

/-- `x.1` is the value that is there, and `x.2` puts another in its place. -/
theorem get_mut_spec (h : Stands r t M) (a : RawId) :
    t.get_mut a ⦃ x => x.1 = M.value (idOf a) ∧ (x.1 = none → x.2 none = t) ∧
      ∀ v, idOf a ∈ M.ids → Stands r (x.2 (some v)) (M.put (idOf a) v) ⦄ := by
  obtain ⟨l, hl, hm⟩ := h.tree
  unfold RoutingTree.get_mut
  apply spec_bind (xor_spec a t.origin)
  intro d hd
  have hd : idOf d = r.distance (idOf a) := by rw [hd, h.origin]; rfl
  apply spec_bind (TrieNode.get_mut_spec hl d 0#usize (by simp))
  rintro ⟨x, back⟩ ⟨h1, h2, h3⟩
  rw [uncurry_apply_pair]
  simp only [spec_ok]
  simp only at h1 h2 h3
  refine ⟨Option.ext fun w => by rw [h1, hd, hm], fun hx => by rw [h2 hx], fun v hin => ?_⟩
  have hids : (M.put (idOf a) v).ids = M.ids := Finset.insert_eq_of_mem hin
  refine ⟨h.origin, h.capacity, h.splitting, by rw [hids]; exact h.clean, ⟨_, h3 v, ?_⟩, ?_⟩
  · intro x w
    rw [List.mem_map]
    simp only [Dht.Members.put]
    constructor
    · rintro ⟨⟨y, u⟩, hy, he⟩
      unfold TrieNode.change at he
      by_cases hya : y = idOf d
      · simp only [hya, ite_true, Prod.mk.injEq] at he
        have : x = idOf a := distance_inj.1 (he.1.symm.trans hd)
        simp [this, he.2]
      · simp only [hya, ite_false, Prod.mk.injEq] at he
        obtain ⟨rfl, rfl⟩ := he
        have : x ≠ idOf a := fun e => hya (by rw [e, hd])
        simp only [this, ite_false]
        exact (hm _ _).1 hy
    · by_cases hx : x = idOf a
      · subst hx
        simp only [ite_true, Option.some.injEq]
        rintro rfl
        obtain ⟨u, hu⟩ := Option.isSome_iff_exists.1 ((M.each_has_one _).1 hin)
        exact ⟨_, (hm _ _).2 hu, by simp [TrieNode.change, hd]⟩
      · simp only [hx, ite_false]
        intro hw
        refine ⟨_, (hm _ _).2 hw, ?_⟩
        have : r.distance x ≠ idOf d := fun e => hx (distance_inj.1 (e.trans hd))
        simp [TrieNode.change, this]
  · intro b hb hb'; rw [hids]; exact h.buckets b hb hb'

theorem count_spec (h : Stands r t M) (hc : M.ids.card ≤ Usize.max) :
    t.count ⦃ n => n.val = M.ids.card ⦄ := by
  obtain ⟨l, hl, hm⟩ := h.tree
  have hn := hl.nodup (TrieNode.Agree.zero 0 l)
  unfold RoutingTree.count
  rw [card_all (ids_iff hm) hn, List.length_map] at hc ⊢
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
theorem accept_spec (h : Stands r t M) (a d : RawId) (w : V) (b i : Usize) (hc : M.ids.card < Usize.max)
    (hd : idOf d = r.distance (idOf a)) (hin : idOf a ∉ M.ids) (ho : idOf a ≠ r.origin)
    (hb : b.val = r.bucket (idOf a)) (hi : i.val = r.inBucket M.ids (r.bucket (idOf a))) :
    (do
      let tn ← TrieNode.insert_unique t.root d w 0#usize
      let i2 ← i + 1#usize
      let c ← Array.update t.bucket_counts b i2
      ok (RoutingPutResult.Accepted, { t with root := tn, bucket_counts := c }) :
        Result (RoutingPutResult × RoutingTree V))
    ⦃ x => x.1 = .Accepted ∧ Stands r x.2 (M.put (idOf a) w) ⦄ := by
  obtain ⟨l, hl, hm⟩ := h.tree
  have hn := hl.nodup (TrieNode.Agree.zero 0 l)
  have hcard := card_all (ids_iff hm) hn
  rw [List.length_map] at hcard
  have hlt := bucket_lt ho
  have hle := inBucket_le (r := r) (S := M.ids) (r.bucket (idOf a))
  apply spec_bind (TrieNode.insert_spec d w 160 rfl hl (TrieNode.Agree.zero _ l)
    (by rw [hd, ids_iff hm]; exact hin) (by omega) 0#usize (by simp))
  rintro t' ⟨l', ht', hp⟩
  apply spec_bind (Usize.add_spec (x := i) (y := 1#usize) (by simp; omega))
  intro i2 hi2
  apply spec_bind (Array.update_spec t.bucket_counts b i2 (by simp; omega))
  rintro c rfl
  simp only [spec_ok]
  refine ⟨trivial, h.origin, h.capacity, h.splitting, ?_, ⟨l', ht', ?_⟩, ?_⟩
  · simp only [Dht.Members.put, Finset.mem_insert, not_or]; exact ⟨ho.symm, h.clean⟩
  · intro x v
    rw [hp.mem_iff, List.mem_cons, Prod.mk.injEq, hd, distance_inj, hm]
    simp only [Dht.Members.put]
    by_cases hx : x = idOf a
    · subst hx
      have : M.value (idOf a) = none := by
        rw [M.each_has_one] at hin; simpa using hin
      simp [this, eq_comm]
    · simp [hx]
  · intro k hk hk'
    simp only [Dht.Members.put]
    rw [inBucket_insert hin]
    have := h.buckets k hk (by simp; omega)
    simp only [Array.set_val_eq, List.getElem_set]
    by_cases hkb : k = r.bucket (idOf a)
    · subst hkb; simp [hb, hi2, hi]
    · rw [ite_eq_right (by omega), ite_eq_right hkb]; exact this

theorem put_spec (h : Stands r t M) (a : RawId) (w : V) (hc : M.ids.card < Usize.max) :
    t.put a w ⦃ x => answerOf x.1 = (r.put M (idOf a) w).1 ∧ Stands r x.2 (r.put M (idOf a) w).2 ∧
      (x.1 ≠ .Accepted → x.2 = t) ⦄ := by
  obtain ⟨l, hl, hm⟩ := h.tree
  have hn := hl.nodup (TrieNode.Agree.zero 0 l)
  have hcard := card_all (ids_iff hm) hn
  rw [List.length_map] at hcard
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
  have hb : b = decide (idOf a ∈ M.ids) := by rw [hb, hd]; exact decide_eq_decide.2 (ids_iff hm _)
  subst hb
  by_cases hin : idOf a ∈ M.ids
  · simp only [hin, decide_true, ite_true, spec_ok]
    exact ⟨rfl, h, by simp⟩
  simp only [hin, decide_false, Bool.false_eq_true, ite_false]
  apply spec_bind (leading_zeros_spec d)
  intro b hb
  have hb : b.val = r.bucket (idOf a) := by rw [hb, hd]; rfl
  have hlt := bucket_lt ho'
  apply spec_bind (Array.index_usize_spec t.bucket_counts b (by simp; omega))
  intro i hi
  have hi : i.val = r.inBucket M.ids (r.bucket (idOf a)) := by
    rw [hi, ← h.buckets _ hlt (by simp; omega)]; congr 2
  have yes : r.HasRoom M.ids (idOf a) → _ := fun hr =>
    spec_mono (accept_spec h a d w b i hc hd hin ho' hb hi)
    (P₁ := fun x => answerOf x.1 = (if r.HasRoom M.ids (idOf a) then
        (Dht.Answer.accepted, M.put (idOf a) w) else (.rejected, M)).1 ∧
      Stands r x.2 (if r.HasRoom M.ids (idOf a) then
        (Dht.Answer.accepted, M.put (idOf a) w) else (.rejected, M)).2 ∧ (x.1 ≠ .Accepted → x.2 = t))
    fun x ⟨h1, h2⟩ => by rw [ite_eq_left hr]; exact ⟨by rw [h1]; rfl, h2, fun h' => absurd h1 h'⟩
  have hcap := h.capacity
  by_cases hfull : i ≥ t.bucket_capacity
  · have hfull' : ¬ r.inBucket M.ids (r.bucket (idOf a)) < r.capacity := by scalar_tac
    simp only [hfull, ite_true]
    split
    case isFalse hs =>
      have : ¬ r.HasRoom M.ids (idOf a) := by
        rintro (h' | h')
        · exact hfull' h'
        · rw [← h.splitting] at h'; exact hs h'.1
      simp only [spec_ok, this, ite_false]
      exact ⟨rfl, h, by simp⟩
    case isTrue hs =>
      apply spec_bind (TrieNode.closer_spec hl d (by omega) (TrieNode.Agree.zero _ l) (by omega)
        0#usize (by simp))
      intro i1 hi1
      have hi1 : i1.val = r.closer M.ids (idOf a) := by rw [hi1, hd, closer_eq (ids_iff hm) hn]
      by_cases hfar : i1 ≥ t.bucket_capacity
      · have : ¬ r.HasRoom M.ids (idOf a) := by
          rintro (h' | h')
          · exact hfull' h'
          · have := h'.2; scalar_tac
        simp only [hfar, ite_true, spec_ok, this, ite_false]
        exact ⟨rfl, h, by simp⟩
      · simp only [hfar, ite_false]
        exact yes (.inr ⟨by rw [← h.splitting, hs], by scalar_tac⟩)
  · simp only [hfull, ite_false]
    exact yes (.inl (by scalar_tac))

theorem drop_spec (h : Stands r t M) (a : RawId) (hc : M.ids.card ≤ Usize.max) :
    t.drop a ⦃ x => x.1 = M.value (idOf a) ∧ Stands r x.2 (M.drop (idOf a)) ⦄ := by
  obtain ⟨l, hl, hm⟩ := h.tree
  have hn := hl.nodup (TrieNode.Agree.zero 0 l)
  have hcard := card_all (ids_iff hm) hn
  rw [List.length_map] at hcard
  unfold RoutingTree.drop
  apply spec_bind (xor_spec a t.origin)
  intro d hd
  have hd : idOf d = r.distance (idOf a) := by rw [hd, h.origin]; rfl
  apply spec_bind (TrieNode.remove_spec d hl (by omega) 0#usize (by simp))
  rintro ⟨x, t'⟩ (⟨hno, h1, h2⟩ | ⟨v, l', h1, ht', hp⟩)
  · simp only at h1 h2
    subst h1; subst h2
    have hin : idOf a ∉ M.ids := by rwa [hd, ids_iff hm] at hno
    have hnone : M.value (idOf a) = none := by
      rw [M.each_has_one] at hin; simpa using hin
    have : M.drop (idOf a) = M := by
      have e1 : M.ids.erase (idOf a) = M.ids := Finset.erase_eq_of_notMem hin
      have e2 : (fun x => if x = idOf a then none else M.value x) = M.value := by
        funext x; by_cases hx : x = idOf a <;> simp [hx, hnone]
      cases M
      simp only [Dht.Members.drop, Dht.Members.mk.injEq]
      exact ⟨e1, e2⟩
    rw [uncurry_apply_pair, this]
    simp only [spec_ok]
    exact ⟨hnone.symm, h⟩
  · simp only at h1 ht'
    subst h1
    have hval : M.value (idOf a) = some v := by rw [← hm, ← hd]; exact hp.mem_iff.2 (by simp)
    have hin : idOf a ∈ M.ids := by rw [M.each_has_one, hval]; rfl
    have ho : idOf a ≠ r.origin := fun e => h.clean (e ▸ hin)
    have hlt := bucket_lt ho
    have hout : idOf d ∉ TrieNode.ids l' := by
      have := ((hp.map Prod.fst).nodup_iff).1 hn
      simp only [List.map_cons, List.nodup_cons] at this
      exact this.1
    rw [uncurry_apply_pair]
    simp only
    apply spec_bind (leading_zeros_spec d)
    intro b hb
    have hb : b.val = r.bucket (idOf a) := by rw [hb, hd]; rfl
    apply spec_bind (Array.index_usize_spec t.bucket_counts b (by simp; omega))
    intro i hi
    have hi : i.val = r.inBucket M.ids (r.bucket (idOf a)) := by
      rw [hi, ← h.buckets _ hlt (by simp; omega)]; congr 2
    have hone := inBucket_erase (r := r) hin (r.bucket (idOf a))
    simp only [ite_true] at hone
    apply spec_bind (Usize.sub_spec (x := i) (y := 1#usize) (by simp; omega))
    intro i1 hi1
    apply spec_bind (Array.update_spec t.bucket_counts b i1 (by simp; omega))
    rintro c rfl
    simp only [spec_ok]
    refine ⟨hval.symm, h.origin, h.capacity, h.splitting, ?_, ⟨l', ht', ?_⟩, ?_⟩
    · intro hm'; exact h.clean (Finset.mem_of_mem_erase hm')
    · intro x w
      simp only [Dht.Members.drop]
      by_cases hx : x = idOf a
      · subst hx
        simp only [ite_true, reduceCtorEq, iff_false]
        intro hw; rw [← hd] at hw; exact hout (TrieNode.mem_ids hw)
      · simp only [hx, ite_false]
        rw [← hm, hp.mem_iff, List.mem_cons, Prod.mk.injEq, hd, distance_inj]
        simp [hx]
    · intro k hk hk'
      have h' := h.buckets k hk (by simp; omega)
      have h'' := inBucket_erase (r := r) hin k
      simp only [Array.set_val_eq, List.getElem_set, Dht.Members.drop]
      by_cases hkb : k = r.bucket (idOf a)
      · subst hkb; simp only [hb, ite_true]; simp at hi1; omega
      · rw [ite_eq_right (by omega)]; rw [ite_eq_right hkb] at h''; omega

/-- The IDs that a lookup gives, and for each its value. -/
theorem closest_spec (h : Stands r t M) (a : RawId) (n : Usize) :
    t.closest a n ⦃ v => r.IsClosest M.ids (idOf a) n.val (TrieNode.ids (TrieNode.out v)) ∧
      ∀ x ∈ TrieNode.out v, M.value x.1 = some x.2 ⦄ := by
  obtain ⟨l, hl, hm⟩ := h.tree
  have hn := hl.nodup (TrieNode.Agree.zero 0 l)
  have hcard := card_all (ids_iff hm) hn
  rw [List.length_map] at hcard
  unfold RoutingTree.closest
  apply spec_bind (xor_spec a t.origin)
  intro d hd
  have hd : idOf d = r.distance (idOf a) := by rw [hd, h.origin]; rfl
  apply spec_mono (TrieNode.closest_spec hl d t.origin n (TrieNode.Agree.zero _ l) 0#usize (by simp)
    (alloc.vec.Vec.new _))
  rintro v ⟨found, hv, rest, hp, hord, hbef, hlen⟩
  have hv : TrieNode.out v = found.map (TrieNode.shift r.origin) := by
    rw [hv, h.origin]; simp [TrieNode.out]
  have hlen : found.length = min n.val l.length := by simpa using hlen
  rw [hv]
  have shifted : ∀ x : Dht.Id × V, (TrieNode.shift r.origin x).1 = r.distance x.1 := fun _ => rfl
  have mem : ∀ x, x ∈ found → M.value (r.distance x.1) = some x.2 := fun x hx =>
    (hm _ _).1 (by rw [distance_distance]; exact hp.mem_iff.1 (List.mem_append_left _ hx))
  have hids : TrieNode.ids (found.map (TrieNode.shift r.origin)) = found.map fun x => r.distance x.1 := by
    simp [TrieNode.ids, Function.comp_def, shifted]
  have before : ∀ x y : Dht.Id, Bits.Before (idOf d) x y →
      r.Before (idOf a) (r.distance x) (r.distance y) := by
    intro x y hxy
    unfold Bits.Before at hxy
    unfold Dht.Rules.Before
    rw [distance_distance, distance_distance, ← shared_distance (r := r), ← shared_distance (r := r),
      distance_distance, distance_distance, ← hd]
    exact hxy
  have hnf : (TrieNode.ids found).Nodup := by
    have := ((hp.map Prod.fst).nodup_iff).2 hn
    rw [List.map_append] at this
    exact (List.nodup_append.1 this).1
  rw [hids]
  refine ⟨⟨?_, ?_, ?_, ?_, ?_⟩, ?_⟩
  · intro x hx
    obtain ⟨y, hy, rfl⟩ := List.mem_map.1 hx
    rw [M.each_has_one, mem y hy]; rfl
  · have := hnf.map (f := r.distance) fun x y e => distance_inj.1 e
    simpa [Function.comp_def] using this
  · rw [List.length_map, hlen, hcard]
  · rw [List.pairwise_map]
    exact hord.imp fun hxy => before _ _ hxy
  · intro x hx y hy hny
    obtain ⟨x', hx', rfl⟩ := List.mem_map.1 hx
    obtain ⟨w, hw⟩ := Option.isSome_iff_exists.1 ((M.each_has_one y).1 hy)
    have hy' : (r.distance y, w) ∈ found ++ rest := hp.mem_iff.2 ((hm y w).2 hw)
    have hnf : (r.distance y, w) ∉ found := fun h' =>
      hny (List.mem_map.2 ⟨_, h', distance_distance y⟩)
    have := before _ _ (hbef x' hx' _ ((List.mem_append.1 hy').resolve_left hnf))
    rwa [distance_distance] at this
  · intro x hx
    obtain ⟨y, hy, rfl⟩ := List.mem_map.1 hx
    exact mem y hy

/-- Every member once, each with its value. -/
theorem all_spec (h : Stands r t M) (hc : M.ids.card ≤ Usize.max) :
    t.all ⦃ v => (∀ x w, (x, w) ∈ TrieNode.out v ↔ M.value x = some w) ∧ (TrieNode.ids (TrieNode.out v)).Nodup ⦄ := by
  unfold RoutingTree.all
  apply spec_mono (closest_spec h t.origin core.num.Usize.MAX)
  rintro v ⟨hv, hval⟩
  have hmax : core.num.Usize.MAX.val = Usize.max := by simp [core.num.Usize.MAX]
  have hlen : (TrieNode.ids (TrieNode.out v)).length = M.ids.card := by rw [hv.length, hmax]; omega
  have every : (TrieNode.ids (TrieNode.out v)).toFinset = M.ids :=
    Finset.eq_of_subset_of_card_le (fun x hx => hv.members x (List.mem_toFinset.1 hx))
      (by rw [List.toFinset_card_of_nodup hv.distinct, hlen])
  refine ⟨fun x w => ⟨fun hx => hval (x, w) hx, fun hw => ?_⟩, hv.distinct⟩
  have hx : x ∈ TrieNode.ids (TrieNode.out v) := by
    rw [← List.mem_toFinset, every, M.each_has_one, hw]; rfl
  obtain ⟨⟨y, u⟩, hy, rfl⟩ := List.mem_map.1 hx
  have := hval _ hy
  simp only at this hw
  rw [this] at hw
  cases hw
  exact hy

end bitmagnet_routing_tree.RoutingTree
