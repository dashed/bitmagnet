module
public import StagePlaces.Translated
public import StagePlaces.Proof.Sums
/-! What the translated code computes: the split of the definition, without an overflow. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open StagePlaces

namespace bitmagnet_stage_places

variable {N : Usize}

/-- The numbers of the code, as the definition has them. -/
def stagesOf (stages : Array Stage N) : Stages N.val where
  cost i := (stages.val[i.val]'(by simp)).cost.val
  held i := (stages.val[i.val]'(by simp)).held.val

def placesOf (places : Array U64 N) (i : Fin N.val) : Nat := (places.val[i.val]'(by simp)).val

theorem cost_le (stages : Array Stage N) (i : Fin N.val) : (stagesOf stages).cost i ≤ 2 ^ 32 := by
  unfold stagesOf; scalar_tac

theorem held_le (stages : Array Stage N) (i : Fin N.val) : (stagesOf stages).held i ≤ 2 ^ 32 := by
  unfold stagesOf; scalar_tac

/-- Every number of every stage is at least 1. -/
def Positive (c : Stages N.val) : Prop := ∀ i, 0 < c.cost i ∧ 0 < c.held i

/-- The sums fit, for as many stages as an array can have. -/
theorem sums_fit (stages : Array Stage N) (k : Nat) :
    upTo (stagesOf stages).cost k ≤ 2 ^ 127 ∧
      upTo (fun i => (stagesOf stages).cost i * (stagesOf stages).held i) k ≤ (2 ^ 64 - 1) * 2 ^ 64 := by
  have n : N.val ≤ 2 ^ 64 - 1 := by
    have small : N.val < 2 ^ System.Platform.numBits := N.hBounds
    rcases System.Platform.numBits_eq with bits | bits <;> rw [bits] at small <;> omega
  constructor
  · refine (upTo_le _ (cost_le stages) k).trans ((Nat.mul_le_mul_right _ n).trans ?_)
    decide
  · exact (upTo_le _ (fun i => Nat.mul_le_mul (cost_le stages i) (held_le stages i)) k).trans
      (Nat.mul_le_mul_right _ n)

theorem needs_spec (stages : Array Stage N) :
    needs stages ⦃ r => match r with
      | none => ¬ Positive (stagesOf stages)
      | some all => Positive (stagesOf stages) ∧ all.one_each.val = (stagesOf stages).oneEach ∧
          all.per_torrent.val = (stagesOf stages).perTorrent ⦄ := by
  unfold needs needs_loop
  apply loop.spec_decr_nat (fun s => N.val - s.2.2.val)
    (fun s => s.2.2.val ≤ N.val ∧ s.1.val = upTo (stagesOf stages).cost s.2.2.val ∧
      s.2.1.val = upTo (fun i => (stagesOf stages).cost i * (stagesOf stages).held i) s.2.2.val ∧
      ∀ j : Fin N.val, j.val < s.2.2.val → 0 < (stagesOf stages).cost j ∧ 0 < (stagesOf stages).held j)
  · rintro ⟨each, all, i⟩ ⟨top, sum, product, positive⟩
    simp only at top sum product positive ⊢
    unfold needs_loop.body
    by_cases more : i < N
    · have lt : i.val < N.val := by scalar_tac
      simp only [more, ite_true]
      have fits := sums_fit stages (i.val + 1)
      rw [upTo_succ _ lt, upTo_succ _ lt] at fits
      step as ⟨s, hs⟩
      have cost : (stagesOf stages).cost ⟨i.val, lt⟩ = s.cost.val := by simp [stagesOf, hs]
      have held : (stagesOf stages).held ⟨i.val, lt⟩ = s.held.val := by simp [stagesOf, hs]
      rw [cost, held] at fits
      apply spec_bind (UScalar.cast_inBounds_spec .U128 s.cost (by scalar_tac))
      intro c hc
      apply spec_bind (UScalar.cast_inBounds_spec .U128 s.held (by scalar_tac))
      intro h hh
      split
      · rename_i zero
        have : s.cost.val = 0 := by rw [← hc, zero]; rfl
        simp only [spec_ok]
        intro all
        have := (all ⟨i.val, lt⟩).1
        omega
      · split
        · rename_i zero
          have : s.held.val = 0 := by rw [← hh, zero]; rfl
          simp only [spec_ok]
          intro all
          have := (all ⟨i.val, lt⟩).2
          omega
        · rename_i c0 h0
          have c0 : 0 < s.cost.val := by rw [← hc]; scalar_tac
          have h0 : 0 < s.held.val := by rw [← hh]; scalar_tac
          have most : UScalar.max .U128 = 2 ^ 128 - 1 := by scalar_tac
          apply spec_bind (UScalar.add_spec (by rw [most, sum, hc]; omega))
          intro each' heach
          apply spec_bind (UScalar.mul_spec (by rw [most, hc, hh]; omega))
          intro one hone
          apply spec_bind (UScalar.add_spec (by rw [most, product, hone, hc, hh]; omega))
          intro all' hall
          step as ⟨next, hnext⟩
          refine ⟨by omega, ?_, ?_, ?_, by omega⟩
          · rw [hnext, upTo_succ _ lt, cost, heach, sum, hc]
          · rw [hnext, upTo_succ _ lt, cost, held, hall, product, hone, hc, hh]
          · intro j hj
            rcases Nat.lt_succ_iff_lt_or_eq.1 (by omega : j.val < i.val + 1) with old | same
            · exact positive j old
            · obtain rfl : j = ⟨i.val, lt⟩ := Fin.ext same
              exact ⟨cost ▸ c0, held ▸ h0⟩
    · have all : i.val = N.val := by scalar_tac
      simp only [more, ite_false, spec_ok]
      refine ⟨fun j => positive j (by omega), ?_, ?_⟩
      · rw [sum, all, upTo_all]; rfl
      · rw [product, all, upTo_all]; rfl
  · exact ⟨by simp, by simp [upTo_zero], by simp [upTo_zero], fun j hj => absurd hj (by simp)⟩

theorem divide_spec (budget : U64) (rest all : U128) (stages : Array Stage N) (positive : Positive (stagesOf stages))
    (enough : (stagesOf stages).oneEach ≤ budget.val) (hrest : rest.val = budget.val - (stagesOf stages).oneEach)
    (hall : all.val = (stagesOf stages).perTorrent) :
    divide rest all stages ⦃ r => placesOf r = (stagesOf stages).split budget.val ⦄ := by
  unfold divide divide_loop
  apply loop.spec_decr_nat (fun s => N.val - s.2.val)
    (fun s => s.2.val ≤ N.val ∧
      ∀ j : Fin N.val, placesOf s.1 j = if j.val < s.2.val then (stagesOf stages).split budget.val j else 1)
  · rintro ⟨places, i⟩ ⟨top, done⟩
    simp only at top done ⊢
    unfold divide_loop.body
    by_cases more : i < N
    · have lt : i.val < N.val := by scalar_tac
      simp only [more, ite_true]
      have fits := (stagesOf stages).split_le enough ⟨i.val, lt⟩ (positive _).1
      unfold Stages.split at fits
      rw [← hrest, ← hall] at fits
      have small := held_le stages ⟨i.val, lt⟩
      step as ⟨s, hs⟩
      have held : (stagesOf stages).held ⟨i.val, lt⟩ = s.held.val := by simp [stagesOf, hs]
      rw [held] at fits small
      have h0 : 0 < s.held.val := held ▸ (positive _).2
      have most : UScalar.max .U128 = 2 ^ 128 - 1 := by scalar_tac
      have less : rest.val ≤ 2 ^ 64 := by scalar_tac
      have product : rest.val * s.held.val ≤ 2 ^ 64 * 2 ^ 32 := Nat.mul_le_mul less small
      apply spec_bind (UScalar.cast_inBounds_spec .U128 s.held (by scalar_tac))
      intro h hh
      apply spec_bind (UScalar.mul_spec (by rw [most, hh]; omega))
      intro part hpart
      have some : all.val ≠ 0 := by
        have := Finset.single_le_sum (f := fun i => (stagesOf stages).cost i * (stagesOf stages).held i)
          (fun _ _ => Nat.zero_le _) (Finset.mem_univ ⟨i.val, lt⟩)
        have := Nat.mul_pos (positive ⟨i.val, lt⟩).1 (positive ⟨i.val, lt⟩).2
        unfold Stages.perTorrent at hall
        omega
      obtain ⟨share, eq, hshare⟩ := UScalar.div_spec part some
      rw [eq]
      simp only [bind_ok]
      rw [hpart, hh] at hshare
      rw [← hshare] at fits
      apply spec_bind (UScalar.cast_inBounds_spec .U64 share (by scalar_tac))
      intro short hshort
      apply spec_bind (UScalar.add_spec (by rw [hshort]; scalar_tac))
      intro mine hmine
      apply spec_bind (Array.update_spec places i mine (by simpa using lt))
      intro places' hplaces
      step as ⟨next, hnext⟩
      refine ⟨by omega, fun j => ?_, by omega⟩
      have value : placesOf places' j = if i.val = j.val then mine.val else placesOf places j := by
        have : places'.val = places.val.set i.val mine := by rw [hplaces]; simp
        simp only [placesOf, this, List.getElem_set]
        split <;> rfl
      rw [value, done j]
      by_cases same : i.val = j.val
      · obtain rfl : j = ⟨i.val, lt⟩ := Fin.ext same.symm
        rw [ite_eq_left rfl, ite_eq_left (by simp only; omega)]
        unfold Stages.split
        rw [held, ← hrest, ← hall, ← hshare, hmine, hshort]
        rfl
      · rw [ite_eq_right same]
        by_cases before : j.val < i.val
        · rw [ite_eq_left before, ite_eq_left (by omega)]
        · rw [ite_eq_right before, ite_eq_right (by omega)]
    · have all : i.val = N.val := by scalar_tac
      simp only [more, ite_false, spec_ok]
      funext j
      rw [done j, ite_eq_left (by omega)]
  · exact ⟨by simp, fun j => by simp [placesOf]⟩

theorem places_spec (budget : U64) (stages : Array Stage N) :
    places budget stages ⦃ r => match r with
      | none => ¬ Positive (stagesOf stages) ∨ budget.val < (stagesOf stages).oneEach
      | some places => Positive (stagesOf stages) ∧ (stagesOf stages).oneEach ≤ budget.val ∧
          placesOf places = (stagesOf stages).split budget.val ⦄ := by
  unfold places
  apply spec_bind (UScalar.cast_inBounds_spec .U128 budget (by scalar_tac))
  intro b hb
  apply spec_bind (needs_spec stages)
  rintro (_ | all) h
  · exact (spec_ok _).2 (.inl h)
  · obtain ⟨positive, each, torrent⟩ := h
    simp only
    split
    · rename_i le
      have enough : (stagesOf stages).oneEach ≤ budget.val := by rw [← each, ← hb]; scalar_tac
      apply spec_bind (UScalar.sub_spec (by scalar_tac))
      intro rest hrest
      apply spec_bind (divide_spec budget rest all.per_torrent stages positive enough
        (by rw [hrest.1, hb, each]) torrent)
      intro places hplaces
      exact (spec_ok _).2 ⟨positive, enough, hplaces⟩
    · rename_i more
      refine (spec_ok _).2 (.inr ?_)
      rw [← each, ← hb]
      scalar_tac

end bitmagnet_stage_places
