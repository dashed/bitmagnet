module
public import RoutingTree.Translated
public import RoutingTree.Proof.Rank
public import RoutingTree.Proof.Bytes
public import RoutingTree.Spec
/-! What the small functions of the translated code do, in terms of numbers of 160 bits. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet

namespace bitmagnet_routing_tree

theorem eq_of_bv {ty} {x y : UScalar ty} (h : x.bv = y.bv) : x = y := by
  cases x; cases y; simp only at h; rw [h]

/-- What a triple says: the call ends with a value, and the value has the property. -/
theorem triple_iff {α : Type} {m : Result α} {p : α → Prop} : m ⦃ p ⦄ ↔ ∃ x, m = ok x ∧ p x := by
  constructor
  · intro h
    cases m with
    | ret x => exact ⟨x, rfl, (spec_ok x).1 h⟩
    | vis e k => exact ((spec_vis e k).1 h).elim
    | div => exact (spec_div.1 h).elim
  · rintro ⟨x, rfl, h⟩; exact (spec_ok x).2 h

/-- 20 bytes, as the code has them. -/
abbrev RawId := Array U8 20#usize

/-- The ID that 20 bytes stand for. -/
def idOf (a : RawId) : Dht.Id := BitVec.ofNat 160 (Bits.number (a.val.map (·.bv)))

theorem msb_idOf (a : RawId) {i : Nat} (hi : i < 160) :
    (idOf a).getMsbD i = (a.val[i / 8]'(by simp; omega)).bv.getMsbD (i % 8) := by
  rw [idOf, Bits.msb_number (by simp) hi]
  have h : i / 8 < a.val.length := by simp; omega
  rw [List.getElem?_map, List.getElem?_eq_getElem h]; rfl

theorem idOf_injective {a b : RawId} (h : idOf a = idOf b) : a = b := by
  rw [Std.Array.eq_iff]
  apply List.ext_getElem (by simp)
  intro i h1 h2
  have hi : i < 20 := by simpa using h1
  have : (a.val[i]).bv = (b.val[i]).bv := by
    apply BitVec.eq_of_getMsbD_eq
    intro j hj
    have e : (idOf a).getMsbD (8 * i + j) = (idOf b).getMsbD (8 * i + j) := by rw [h]
    rw [msb_idOf a (by omega), msb_idOf b (by omega)] at e
    have e1 : (8 * i + j) / 8 = i := by omega
    have e2 : (8 * i + j) % 8 = j := by omega
    simpa [e1, e2] using e
  exact eq_of_bv this

theorem idOf_inj {a b : RawId} : idOf a = idOf b ↔ a = b := ⟨idOf_injective, congrArg _⟩

theorem mask (x : BitVec 8) {k : Nat} (hk : k < 8) :
    (x &&& (1#8 <<< (7 - k)) != 0#8) = x.getMsbD k := by
  have h : 1#8 <<< (7 - k) = BitVec.twoPow 8 (7 - k) := by
    rw [BitVec.twoPow_eq]
  rw [h, BitVec.and_twoPow, BitVec.getMsbD_eq_getLsbD]
  have hk' : (decide (k < 8)) = true := by simpa using hk
  rw [hk', Bool.true_and]
  have h2 : 8 - 1 - k = 7 - k := by omega
  rw [h2]
  cases hx : x.getLsbD (7 - k)
  · simp
  · have : BitVec.twoPow 8 (7 - k) ≠ 0#8 := by
      intro h0
      have := congrArg (fun y : BitVec 8 => y.getLsbD (7 - k)) h0
      rw [BitVec.getLsbD_twoPow] at this
      simp at this; omega
    simpa [bne_iff_ne] using this

theorem bit_spec (a : RawId) (i : Usize) (hi : i.val < 160) :
    bit a i ⦃ b => b = (idOf a).getMsbD i.val ⦄ := by
  unfold bit
  step as ⟨k, hk⟩
  step as ⟨x, hx⟩
  step as ⟨r, hr⟩
  step as ⟨s, hs⟩
  step as ⟨m, hm⟩
  step as ⟨y, hy⟩
  rw [msb_idOf a hi]
  have h2 : k.val < 20 := by omega
  have e : m.bv = 1#8 <<< (7 - i.val % 8) := by
    rename_i h3 h4
    rw [hs, hr] at h3; exact h3
  have e' : y.bv = (a.val[i.val / 8]'(by simp; omega)).bv &&& 1#8 <<< (7 - i.val % 8) := by
    rename_i h3
    have h3 : y.bv = x.bv &&& (1#8 <<< (7 - i.val % 8)) := h3.trans (congrArg (x.bv &&& ·) e)
    rw [hx] at h3; simp only [hk] at h3; exact h3
  rw [← mask _ (by omega : i.val % 8 < 8), ← e']
  have : (y = 0#u8) ↔ y.bv = 0#8 := ⟨fun h => by rw [h]; rfl, fun h => eq_of_bv h⟩
  rw [Bool.eq_iff_iff, bne_iff_ne, bne_iff_ne, Ne, Ne, this]

/-- `==` on two IDs. -/
theorem rawEq_spec (a b : RawId) :
    core.array.equality.PartialEqArray.eq core.cmp.PartialEqU8 a b ⦃ e => e = decide (a = b) ⦄ := by
  have h := core.slice.cmp.PartialEqSlice.eq_homo_spec core.cmp.PartialEqU8 a.to_slice b.to_slice
    (by intro x y; simp)
  have e : core.array.equality.PartialEqArray.eq core.cmp.PartialEqU8 a b =
      core.slice.cmp.PartialEqSlice.eq core.cmp.PartialEqU8 a.to_slice b.to_slice := by
    simp [core.array.equality.PartialEqArray.eq, core.slice.cmp.PartialEqSlice.eq]
  rw [e]
  apply spec_mono h
  intro r hr
  have : a.to_slice = b.to_slice ↔ a = b := by
    rw [Slice.eq_iff, Array.val_to_slice, Array.val_to_slice, Array.eq_iff]
  rw [this] at hr
  cases r <;> simp_all

theorem next_spec (u : Usize) (h : u.val < 160) : (u + 1#usize) ⦃ v => v.val = u.val + 1 ⦄ :=
  spec_mono (Usize.add_spec (by scalar_tac)) (by simp)

/-- `xor` on 20 bytes is `xor` on the numbers. -/
theorem xor_spec (a b : RawId) : xor a b ⦃ c => idOf c = idOf a ^^^ idOf b ⦄ := by
  unfold xor
  apply spec_mono (core.array.from_fn.spec_stateless_getElem! 20#usize _ (a, b)
    (fun i v => v.bv = a.val[i]!.bv ^^^ b.val[i]!.bv) ?_)
  · intro c hc
    apply BitVec.eq_of_getMsbD_eq
    intro j hj
    have := hc (j / 8) (by simp; omega)
    rw [msb_idOf c hj, BitVec.getMsbD_xor, msb_idOf a hj, msb_idOf b hj, ← BitVec.getMsbD_xor]
    have h20 : j / 8 < 20 := by omega
    rw [Array.getElem!_Nat_eq, getElem!_pos c.val _ (by simp; omega),
      getElem!_pos a.val _ (by simp; omega), getElem!_pos b.val _ (by simp; omega)] at this
    exact congrArg (BitVec.getMsbD · (j % 8)) this
  · intro i hi
    unfold xor.closure.Insts.CoreOpsFunctionFnMutTupleUsizeU8
      xor.closure.Insts.CoreOpsFunctionFnMutTupleUsizeU8.call_mut
    have hi : i.val < 20 := hi
    change (do
      let x ← Array.index_usize a i
      let y ← Array.index_usize b i
      let z ← lift (x ^^^ y)
      ok (z, ((a, b) : xor.closure))) ⦃ _ ⦄
    step as ⟨x, hx⟩
    step as ⟨y, hy⟩
    step as ⟨z, hz⟩
    rename_i h
    rw [hx, hy] at h
    rw [getElem!_pos a.val _ (by simp; omega), getElem!_pos b.val _ (by simp; omega)]
    exact h

/-- Where the first 1 is. -/
theorem leading_zeros_spec (a : RawId) : leading_zeros a ⦃ n => n.val = (idOf a).clz.toNat ⦄ := by
  unfold leading_zeros leading_zeros_loop
  apply loop.spec_decr_nat (fun r => 160 - r.start.val)
    (fun r => r.start.val ≤ 160 ∧ r.end.val = 160 ∧ ∀ j < r.start.val, (idOf a).getMsbD j = false)
  · rintro r ⟨h1, h2, h3⟩
    unfold leading_zeros_loop.body
    rcases Nat.lt_or_ge r.start.val 160 with h | h
    · apply spec_bind (core.iter.range.IteratorRange.next_Usize_some_spec r (by omega))
      rintro ⟨o, r'⟩ ⟨rfl, hs, he⟩
      apply spec_bind (bit_spec a r.start h)
      intro b hb
      cases b
      · simp only [Bool.false_eq_true, ite_false, spec_ok]
        refine ⟨⟨by omega, by rw [he]; exact h2, ?_⟩, by omega⟩
        intro j hj
        rcases Nat.lt_succ_iff_lt_or_eq.1 (hs ▸ hj) with h' | rfl
        · exact h3 j h'
        · exact hb.symm
      · simp only [ite_true, spec_ok]
        exact (Bits.clz_eq_of h h3 hb.symm).symm
    · apply spec_bind (core.iter.range.IteratorRange.next_Usize_none_spec r (by omega))
      rintro ⟨o, r'⟩ ⟨rfl, _⟩
      refine (spec_ok _).2 ?_
      rw [Bits.clz_eq_width fun j hj => h3 j (by omega)]
      simp [ROUTING_ID_BITS]
  · simp [ROUTING_ID_BITS]

/-- What a leaf answers in `count_closer_than_subpath`. -/
theorem leaf_closer_spec (e p : RawId) (u : Usize) (hu : u.val ≤ 160)
    (h : ∀ j < u.val, (idOf e).getMsbD j = (idOf p).getMsbD j) :
    TrieNode.count_closer_than_subpath_loop { start := u, «end» := ROUTING_ID_BITS } e p
    ⦃ n => n.val = if idOf p &&& idOf e = idOf p then 1 else 0 ⦄ := by
  unfold TrieNode.count_closer_than_subpath_loop
  apply loop.spec_decr_nat (fun r => 160 - r.start.val)
    (fun r => r.start.val ≤ 160 ∧ r.end.val = 160 ∧
      ∀ j < r.start.val, (idOf p).getMsbD j = true → (idOf e).getMsbD j = true)
  · rintro r ⟨h1, h2, h3⟩
    unfold TrieNode.count_closer_than_subpath_loop.body
    rcases Nat.lt_or_ge r.start.val 160 with h | h
    · apply spec_bind (core.iter.range.IteratorRange.next_Usize_some_spec r (by omega))
      rintro ⟨o, r'⟩ ⟨rfl, hs, he⟩
      have go : ((idOf p).getMsbD r.start.val = true → (idOf e).getMsbD r.start.val = true) →
          (r'.start.val ≤ 160 ∧ r'.end.val = 160 ∧
            ∀ j < r'.start.val, (idOf p).getMsbD j = true → (idOf e).getMsbD j = true) ∧
          160 - r'.start.val < 160 - r.start.val := by
        intro hb
        refine ⟨⟨by omega, by rw [he]; exact h2, ?_⟩, by omega⟩
        intro j hj
        rcases Nat.lt_succ_iff_lt_or_eq.1 (hs ▸ hj) with h' | rfl
        · exact h3 j h'
        · exact hb
      apply spec_bind (bit_spec p r.start h)
      intro b hb
      cases b
      · simp only [Bool.false_eq_true, ite_false, spec_ok]
        exact go (by simp [← hb])
      · simp only [ite_true]
        apply spec_bind (bit_spec e r.start h)
        intro c hc
        cases c
        · simp only [Bool.false_eq_true, ite_false, spec_ok]
          have : ¬ idOf p &&& idOf e = idOf p := fun hs => by
            have := Bits.subset_iff.1 hs r.start.val h hb.symm
            simp [← hc] at this
          simp [this]
        · simp only [ite_true, spec_ok]
          exact go (by simp [← hc])
    · apply spec_bind (core.iter.range.IteratorRange.next_Usize_none_spec r (by omega))
      rintro ⟨o, r'⟩ ⟨rfl, _⟩
      refine (spec_ok _).2 ?_
      rw [ite_eq_left (Bits.subset_iff.2 fun j hj => h3 j (by omega))]
      simp
  · refine ⟨hu, by simp [ROUTING_ID_BITS], fun j hj hp => ?_⟩
    rw [h j hj]; exact hp

end bitmagnet_routing_tree
