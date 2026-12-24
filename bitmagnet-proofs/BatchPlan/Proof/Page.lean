module
public import BatchPlan.Proof.Kernel
/-! A page: the translated code decides what the definition decides, for every chunk and every page. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet.Queue

namespace bitmagnet_batch_plan

theorem ends_after_spec (c : Chunk) (count : U64) :
    c.ends_after count ⦃ b => b = (c.ended || decide (count.val < c.request.page_size.val)) ⦄ := by
  unfold Chunk.ends_after
  split <;> rename_i h <;> simp [h]

/-- The number of a page's torrents, as the code counts them: a length always fits into 64 bits. -/
theorem count_val (page : alloc.vec.Vec RawHash) :
    (UScalar.cast .U64 (alloc.vec.Vec.len page)).val = page.val.length := by
  have : (alloc.vec.Vec.len page).val < 2 ^ 64 :=
    lt_of_lt_of_le (alloc.vec.Vec.len page).hBounds
      (Nat.pow_le_pow_right (by decide) (by cases System.Platform.numBits_eq <;> simp [*]))
  rw [UScalar.cast_val_mod_pow_of_inBounds_eq _ _ (by simpa using this)]
  simp

theorem add_spec (a b : U64) : add a b ⦃ c => number c = .ofNatClamp ((number a).toNat + b.val) ⦄ := by
  have clamped (n : Nat) : (UInt64.ofNatClamp n).toNat = min n (2 ^ 64 - 1) :=
    BitVec.toNat_ofNatClamp (w := 64)
  have top : (core.num.U64.MAX).val = 2 ^ 64 - 1 := rfl
  have limit : U64.rMax = 2 ^ 64 - 1 := rfl
  have ha : a.val < 2 ^ 64 := a.hBounds
  have hb : b.val < 2 ^ 64 := b.hBounds
  unfold add
  step as ⟨room, hroom⟩
  rw [limit] at hroom
  by_cases h : b > room
  · have : room.val < b.val := h
    rw [ite_eq_left h, spec_ok, ← UInt64.toNat_inj, number_toNat, number_toNat, clamped, top]; omega
  · have : ¬ room.val < b.val := h
    rw [ite_eq_right h]
    step as ⟨sum, hsum⟩
    rw [← UInt64.toNat_inj, number_toNat, number_toNat, clamped]; omega

theorem page_spec (c : Chunk) (page : alloc.vec.Vec RawHash) :
    c.page page ⦃ answer => meansOf answer = c.means.page (hashesOf page) ⦄ := by
  have length : (hashesOf page).length = page.val.length := by simp [hashesOf]
  have size : c.means.request.pageSize.toNat = c.request.page_size.val := rfl
  have positive : c.means.request.pageSize > 0 ↔ 0 < c.request.page_size.val := by
    rw [gt_iff_lt, UInt64.lt_iff_toNat_lt]; rfl
  unfold Chunk.page
  simp only [lift]
  have count := count_val page
  generalize UScalar.cast .U64 (alloc.vec.Vec.len page) = n at count ⊢
  by_cases none : n = 0#u64
  · have empty : hashesOf page = [] := by
      apply List.eq_nil_of_length_eq_zero; rw [length, ← count, none]; rfl
    refine spec_bind ((spec_ok _).2 rfl) ?_
    rintro _ rfl
    simp only [none, ite_true, spec_ok]
    simp [meansOf, BatchPlan.Chunk.page, empty, Chunk.means]
  have some_ : hashesOf page ≠ [] := by
    intro h
    rw [h, List.length_nil, ← count] at length
    exact none (by scalar_tac)
  have more : 0 < page.val.length := by rw [← length]; exact List.length_pos_iff.2 some_
  refine spec_bind ((spec_ok _).2 rfl) ?_
  rintro _ rfl
  simp only [none, ite_false]
  -- What both branches do from there on.
  have rest : ¬ (0 < c.request.page_size.val ∧ page.val.length > c.request.page_size.val) →
      (do
        let b ← ascend c.after (alloc.vec.Vec.deref page)
        if b then
          let i2 ← alloc.vec.Vec.len page - 1#usize
          let a ← alloc.vec.Vec.index (core.slice.index.SliceIndexUsizeSlice RawHash) page i2
          let i3 ← add c.selected n
          let b1 ← Chunk.ends_after c n
          if c.request.apis_disabled then
            ok (core.result.Result.Ok (E := Refused) (⟨some ⟨page, 4#i32⟩, ⟨c.request, a, i3, b1⟩⟩ : Answer))
          else
            ok (core.result.Result.Ok (⟨some ⟨page, 10#i32⟩, ⟨c.request, a, i3, b1⟩⟩ : Answer))
        else ok (core.result.Result.Err ()))
      ⦃ answer => meansOf answer = c.means.page (hashesOf page) ⦄ := by
    intro fits
    apply spec_bind (ascend_spec c.after (alloc.vec.Vec.deref page))
    intro up hup
    replace hup : up = BatchPlan.ascendsFrom c.means.after (hashesOf page) := by
      rw [hup]; simp [hashesOf, Chunk.means, alloc.vec.Vec.deref]
    have fits : ¬ (c.means.request.pageSize > 0 ∧
        (hashesOf page).length > c.means.request.pageSize.toNat) := by
      rw [positive, size, length]; exact fits
    unfold BatchPlan.Chunk.page
    rw [dite_eq_right some_, ite_eq_right fits, ← hup]
    cases up
    · simp [spec_ok, meansOf]
    · simp only [ite_true, Bool.not_true, Bool.false_eq_true, ite_false, alloc.vec.Vec.index_slice_index]
      step as ⟨last, hlast⟩
      step as ⟨a, ha⟩
      apply spec_bind (add_spec c.selected n)
      intro sum hsum
      apply spec_bind (ends_after_spec c n)
      rintro ended rfl
      have final : hashOf a = (hashesOf page).getLast some_ := by
        rw [List.getLast_eq_getElem, ha]
        simp only [hashesOf, List.getElem_map, List.length_map]
        congr 2
      split <;> rename_i apis <;>
        simp [spec_ok, meansOf, Chunk.means, Request.means, Plan.means, hashesOf, apis, final,
          hsum, count, number_toNat]
  by_cases limited : c.request.page_size > 0#u64
  · simp only [limited, ite_true]
    by_cases large : n > c.request.page_size
    · simp only [large, ite_true, spec_ok, meansOf, BatchPlan.Chunk.page]
      rw [dite_eq_right some_, ite_eq_left]
      rw [positive, size, length]; constructor <;> scalar_tac
    · simp only [large, ite_false]
      exact rest (by rintro ⟨_, h⟩; scalar_tac)
  · simp only [limited, ite_false]
    exact rest (by rintro ⟨h, _⟩; scalar_tac)

end bitmagnet_batch_plan
