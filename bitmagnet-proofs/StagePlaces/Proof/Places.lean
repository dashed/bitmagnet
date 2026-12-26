module
public import StagePlaces.Translated
public import StagePlaces.Proof.Best
public import StagePlaces.Proof.Sums
import Mathlib.Tactic.Ring
/-! What the translated code computes: the best split, without an overflow. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open StagePlaces

namespace bitmagnet_stage_places

variable {N : Usize}

/-- The numbers of the code, as the definition has them. -/
def stagesOf (stages : Array Stage N) : Stages N.val where
  cost i := (stages.val[i.val]'(by simp)).cost.val
  held i := (stages.val[i.val]'(by simp)).held.val
  most i := (stages.val[i.val]'(by simp)).most.map (·.val)

def placesOf (places : Array U64 N) (i : Fin N.val) : Nat := (places.val[i.val]'(by simp)).val

/-- Every number of every stage is at least 1. -/
def Positive (c : Stages N.val) : Prop := ∀ i, 0 < c.cost i ∧ 0 < c.held i

theorem are_measured_spec (stages : Array Stage N) :
    are_measured stages ⦃ r => r = true ↔ Positive (stagesOf stages) ⦄ := by
  unfold are_measured are_measured_loop
  apply loop.spec_decr_nat (fun i => N.val - i.val)
    (fun i => i.val ≤ N.val ∧
      ∀ j : Fin N.val, j.val < i.val → 0 < (stagesOf stages).cost j ∧ 0 < (stagesOf stages).held j)
  · rintro i ⟨top, positive⟩
    unfold are_measured_loop.body
    by_cases more : i < N
    · have lt : i.val < N.val := by scalar_tac
      simp only [more, ite_true]
      step as ⟨s, hs⟩
      have cost : (stagesOf stages).cost ⟨i.val, lt⟩ = s.cost.val := by simp [stagesOf, hs]
      have held : (stagesOf stages).held ⟨i.val, lt⟩ = s.held.val := by simp [stagesOf, hs]
      split
      · rename_i zero
        have : s.cost.val = 0 := by rw [zero]; rfl
        simp only [spec_ok]
        refine ⟨fun no => by simp at no, fun all => ?_⟩
        have := (all ⟨i.val, lt⟩).1
        omega
      · split
        · rename_i zero
          have : s.held.val = 0 := by rw [zero]; rfl
          simp only [spec_ok]
          refine ⟨fun no => by simp at no, fun all => ?_⟩
          have := (all ⟨i.val, lt⟩).2
          omega
        · rename_i c0 h0
          have c0 : 0 < s.cost.val := by scalar_tac
          have h0 : 0 < s.held.val := by scalar_tac
          step as ⟨next, hnext⟩
          refine ⟨by omega, fun j hj => ?_, by omega⟩
          rcases Nat.lt_succ_iff_lt_or_eq.1 (by omega : j.val < i.val + 1) with old | same
          · exact positive j old
          · obtain rfl : j = ⟨i.val, lt⟩ := Fin.ext same
            exact ⟨cost ▸ c0, held ▸ h0⟩
    · have all : i.val = N.val := by scalar_tac
      simp only [more, ite_false, spec_ok]
      exact ⟨fun _ j => positive j (by omega), fun _ => trivial⟩
  · exact ⟨by simp, fun j hj => absurd hj (by simp)⟩

/-- It is rounded up, at least one, and far from an overflow. -/
theorem need_spec (stage : Stage) (rate : Rate) (pos : 0 < rate.ticks.val) :
    need stage rate ⦃ r => r.val =
        max 1 (rate.saved.val * stage.held.val ⌈/⌉ rate.ticks.val) ∧ r.val ≤ 2 ^ 96 ⦄ := by
  unfold need
  have top : UScalar.max .U128 = 2 ^ 128 - 1 := by scalar_tac
  have saved : rate.saved.val ≤ 2 ^ 64 - 1 := by scalar_tac
  have held : stage.held.val ≤ 2 ^ 32 - 1 := by scalar_tac
  have product : rate.saved.val * stage.held.val ≤ (2 ^ 64 - 1) * (2 ^ 32 - 1) := Nat.mul_le_mul saved held
  apply spec_bind (UScalar.cast_inBounds_spec .U128 rate.saved (by scalar_tac))
  intro s hs
  apply spec_bind (UScalar.cast_inBounds_spec .U128 stage.held (by scalar_tac))
  intro h hh
  apply spec_bind (UScalar.mul_spec (by rw [top, hs, hh]; omega))
  intro work hwork
  rw [hs, hh] at hwork
  apply spec_bind (UScalar.cast_inBounds_spec .U128 rate.ticks (by scalar_tac))
  intro t ht
  apply spec_bind (core.num.U128.div_ceil.spec work t (by omega))
  intro whole hwhole
  rw [hwork, ht] at hwhole
  have small : whole.val ≤ rate.saved.val * stage.held.val :=
    hwhole ▸ (ceilDiv_le_iff_le_mul pos).2 (Nat.le_mul_of_pos_left _ pos)
  rw [← hwhole]
  split
  · rename_i zero
    have : whole.val = 0 := by rw [zero]; rfl
    rw [this]
    exact (spec_ok _).2 ⟨rfl, by decide⟩
  · rename_i some
    have : 0 < whole.val := by scalar_tac
    exact (spec_ok _).2 ⟨by omega, by omega⟩

theorem can_use_spec (stage : Stage) (need : U128) :
    can_use stage need ⦃ r => r = true ↔ ∀ most ∈ stage.most.map (·.val), need.val ≤ most ⦄ := by
  unfold can_use
  rcases stage.most with _ | most
  · simp
  · simp only
    apply spec_bind (UScalar.cast_inBounds_spec .U128 most (by scalar_tac))
    intro m hm
    simp only [spec_ok, decide_eq_true_eq, Option.map_some, Option.mem_def, Option.some.injEq, forall_eq', ← hm]
    exact Iff.rfl

theorem fits_spec (budget : U64) (stages : Array Stage N) (rate : Rate) (pos : 0 < rate.ticks.val) :
    fits budget stages rate ⦃ r => r = true ↔ (stagesOf stages).Allows budget.val
      ((stagesOf stages).needs rate.saved.val rate.ticks.val) ⦄ := by
  unfold fits
  apply spec_bind (UScalar.cast_inBounds_spec .U128 budget (by scalar_tac))
  intro all hall
  unfold fits_loop
  let price i := (stagesOf stages).cost i * (stagesOf stages).needs rate.saved.val rate.ticks.val i
  apply loop.spec_decr_nat (fun s => N.val - s.2.val)
    (fun s => s.2.val ≤ N.val ∧ s.1.val + upTo price s.2.val = budget.val ∧
      ∀ j : Fin N.val, j.val < s.2.val → ∀ most ∈ (stagesOf stages).most j,
        (stagesOf stages).needs rate.saved.val rate.ticks.val j ≤ most)
  · rintro ⟨left, i⟩ ⟨top, paid, usable⟩
    simp only at top paid usable ⊢
    unfold fits_loop.body
    by_cases more : i < N
    · have lt : i.val < N.val := by scalar_tac
      simp only [more, ite_true]
      step as ⟨s, hs⟩
      have cost : (stagesOf stages).cost ⟨i.val, lt⟩ = s.cost.val := by simp [stagesOf, hs]
      have held : (stagesOf stages).held ⟨i.val, lt⟩ = s.held.val := by simp [stagesOf, hs]
      have most : (stagesOf stages).most ⟨i.val, lt⟩ = s.most.map (·.val) := by simp [stagesOf, hs]
      apply spec_bind (need_spec s rate pos)
      rintro n ⟨hn, small⟩
      have hn : (stagesOf stages).needs rate.saved.val rate.ticks.val ⟨i.val, lt⟩ = n.val := by
        rw [hn, Stages.needs, held]
      have cheap : s.cost.val ≤ 2 ^ 32 - 1 := by scalar_tac
      have product : s.cost.val * n.val ≤ (2 ^ 32 - 1) * 2 ^ 96 := Nat.mul_le_mul cheap small
      have highest : UScalar.max .U128 = 2 ^ 128 - 1 := by scalar_tac
      apply spec_bind (UScalar.cast_inBounds_spec .U128 s.cost (by scalar_tac))
      intro c hc
      apply spec_bind (UScalar.mul_spec (by rw [highest, hc]; omega))
      intro mine hmine
      have next : upTo price (i.val + 1) = upTo price i.val + mine.val := by
        rw [upTo_succ _ lt, hmine, hc, ← cost, ← hn]
      split
      · rename_i dear
        have dear : left.val < mine.val := by scalar_tac
        simp only [spec_ok]
        refine ⟨fun no => by simp at no, fun allowed => ?_⟩
        have within : ∑ j, price j ≤ budget.val := allowed.within
        have := upTo_le_all price (i.val + 1)
        omega
      · rename_i enough
        have enough : mine.val ≤ left.val := by scalar_tac
        apply spec_bind (can_use_spec s n)
        intro can hcan
        rw [← most, ← hn] at hcan
        split
        · rename_i yes
          apply spec_bind (UScalar.sub_spec enough)
          intro left' hleft
          step as ⟨i', hi⟩
          refine ⟨by omega, by rw [hi, next, hleft.1]; omega, fun j hj => ?_, by omega⟩
          rcases Nat.lt_succ_iff_lt_or_eq.1 (by omega : j.val < i.val + 1) with old | same
          · exact usable j old
          · obtain rfl : j = ⟨i.val, lt⟩ := Fin.ext same
            exact hcan.1 yes
        · rename_i no
          simp only [spec_ok]
          exact ⟨fun yes => by simp at yes, fun allowed => absurd (hcan.2 (allowed.usable _)) no⟩
    · have last : i.val = N.val := by scalar_tac
      simp only [more, ite_false, spec_ok]
      refine ⟨fun _ => ⟨Stages.one_le_needs _ _ _, fun j => usable j (by omega), ?_⟩, fun _ => trivial⟩
      have : upTo price i.val = ∑ j, price j := by rw [last]; exact upTo_all price
      change ∑ j, price j ≤ budget.val
      omega
  · exact ⟨by simp, by simp [upTo_zero, hall], fun j hj => absurd hj (by simp)⟩

/-- It finds the last number that fits. -/
theorem most_saved_spec (budget : U64) (stages : Array Stage N) (ticks : U32) (j : Fin N.val)
    (same : ticks.val = (stagesOf stages).held j) (positive : Positive (stagesOf stages))
    (one_each : (stagesOf stages).Allows budget.val fun _ => 1) :
    most_saved budget stages ticks ⦃ r =>
      (stagesOf stages).Allows budget.val ((stagesOf stages).needs r.val ticks.val) ∧
        ∀ k, (stagesOf stages).Allows budget.val ((stagesOf stages).needs k ticks.val) → k ≤ r.val ⦄ := by
  have pos : 0 < ticks.val := same ▸ (positive j).2
  unfold most_saved most_saved_loop
  apply loop.spec_decr_nat (fun s => s.2.val - s.1.val)
    (fun s => s.1.val ≤ s.2.val ∧
      (stagesOf stages).Allows budget.val ((stagesOf stages).needs s.1.val ticks.val) ∧
        ∀ k, (stagesOf stages).Allows budget.val ((stagesOf stages).needs k ticks.val) → k ≤ s.2.val)
  · rintro ⟨fit, most⟩ ⟨order, fits, last⟩
    simp only at order fits last ⊢
    unfold most_saved_loop.body
    by_cases more : fit < most
    · have lt : fit.val < most.val := by scalar_tac
      simp only [more, ite_true]
      apply spec_bind (UScalar.sub_spec order)
      intro range hrange
      obtain ⟨half, eq, hhalf⟩ := UScalar.div_spec range (y := 2#u64) (by decide)
      rw [eq]
      simp only [bind_ok]
      have hhalf : half.val = (most.val - fit.val) / 2 := by rw [hhalf, hrange.1]; rfl
      apply spec_bind (UScalar.sub_spec (by omega))
      intro middle hmiddle
      have hmiddle : middle.val = most.val - (most.val - fit.val) / 2 := by rw [hmiddle.1, hhalf]
      apply spec_bind (fits_spec budget stages { saved := middle, ticks } pos)
      intro yes hyes
      simp only at hyes
      split
      · rename_i does
        exact (spec_ok _).2 ⟨⟨by simp only; omega, hyes.1 does, last⟩, by simp only; omega⟩
      · rename_i does_not
        apply spec_bind (UScalar.sub_spec (by scalar_tac))
        intro below hbelow
        have hbelow : below.val = middle.val - 1 := hbelow.1
        refine (spec_ok _).2 ⟨⟨by simp only; omega, fits, fun k allowed => ?_⟩, by simp only; omega⟩
        by_contra above
        simp only at above
        have le : middle.val ≤ k := by omega
        exact does_not (hyes.2 (allowed.fewer (Stages.one_le_needs _ _ _) (Stages.needs_mono _ pos le)))
    · have : fit.val = most.val := by scalar_tac
      simp only [more, ite_false, spec_ok]
      exact ⟨fits, fun k allowed => this ▸ last k allowed⟩
  · refine ⟨by simp, ?_, fun k allowed => ?_⟩
    · have : (0#u64).val = 0 := rfl
      simp only [this]
      rw [Stages.needs_nothing _ pos]
      exact one_each
    · have enough := ((stagesOf stages).needs_carries (saved := k) pos) j
      rw [← same] at enough
      have few : k ≤ (stagesOf stages).needs k ticks.val j := Nat.le_of_mul_le_mul_right enough pos
      have one := Finset.single_le_sum
        (f := fun i => (stagesOf stages).cost i * (stagesOf stages).needs k ticks.val i)
        (fun _ _ => Nat.zero_le _) (Finset.mem_univ j)
      exact (few.trans (Nat.le_mul_of_pos_left _ (positive j).1)).trans (one.trans allowed.within)

theorem faster_spec (one other : Rate) :
    faster one other ⦃ r => (r = one ∨ r = other) ∧
      one.saved.val * r.ticks.val ≤ r.saved.val * one.ticks.val ∧
        other.saved.val * r.ticks.val ≤ r.saved.val * other.ticks.val ⦄ := by
  unfold faster
  have top : UScalar.max .U128 = 2 ^ 128 - 1 := by scalar_tac
  have fits (a : U64) (b : U32) : a.val * b.val ≤ 2 ^ 64 * 2 ^ 32 :=
    Nat.mul_le_mul (by scalar_tac) (by scalar_tac)
  have left := fits one.saved other.ticks
  have right := fits other.saved one.ticks
  apply spec_bind (UScalar.cast_inBounds_spec .U128 one.saved (by scalar_tac))
  intro a ha
  apply spec_bind (UScalar.cast_inBounds_spec .U128 other.ticks (by scalar_tac))
  intro b hb
  apply spec_bind (UScalar.mul_spec (by rw [top, ha, hb]; omega))
  intro ab hab
  apply spec_bind (UScalar.cast_inBounds_spec .U128 other.saved (by scalar_tac))
  intro c hc
  apply spec_bind (UScalar.cast_inBounds_spec .U128 one.ticks (by scalar_tac))
  intro d hd
  apply spec_bind (UScalar.mul_spec (by rw [top, hc, hd]; omega))
  intro cd hcd
  rw [ha, hb] at hab
  rw [hc, hd] at hcd
  split
  · rename_i less
    have less : ab.val < cd.val := by scalar_tac
    exact (spec_ok _).2 ⟨.inr rfl, by omega, Nat.le_refl _⟩
  · rename_i not_less
    have not_less : cd.val ≤ ab.val := by scalar_tac
    exact (spec_ok _).2 ⟨.inl rfl, Nat.le_refl _, by omega⟩

/-- It fits, and no other whole number of places in one of the stages gives a higher rate that does. -/
theorem best_rate_spec (budget : U64) (stages : Array Stage N) (nothing : Rate) (pos : 0 < nothing.ticks.val)
    (positive : Positive (stagesOf stages)) (one_each : (stagesOf stages).Allows budget.val fun _ => 1)
    (fits : (stagesOf stages).Allows budget.val
      ((stagesOf stages).needs nothing.saved.val nothing.ticks.val)) :
    best_rate budget stages nothing ⦃ r => 0 < r.ticks.val ∧
      (stagesOf stages).Allows budget.val ((stagesOf stages).needs r.saved.val r.ticks.val) ∧
        ∀ j k, (stagesOf stages).Allows budget.val ((stagesOf stages).needs k ((stagesOf stages).held j)) →
          k * r.ticks.val ≤ r.saved.val * (stagesOf stages).held j ⦄ := by
  unfold best_rate best_rate_loop
  apply loop.spec_decr_nat (fun s => N.val - s.2.val)
    (fun s => s.2.val ≤ N.val ∧ 0 < s.1.ticks.val ∧
      (stagesOf stages).Allows budget.val ((stagesOf stages).needs s.1.saved.val s.1.ticks.val) ∧
        ∀ j : Fin N.val, j.val < s.2.val → ∀ k,
          (stagesOf stages).Allows budget.val ((stagesOf stages).needs k ((stagesOf stages).held j)) →
            k * s.1.ticks.val ≤ s.1.saved.val * (stagesOf stages).held j)
  · rintro ⟨best, i⟩ ⟨top, pos, fits, highest⟩
    simp only at top pos fits highest ⊢
    unfold best_rate_loop.body
    by_cases more : i < N
    · have lt : i.val < N.val := by scalar_tac
      simp only [more, ite_true]
      step as ⟨s, hs⟩
      have held : s.held.val = (stagesOf stages).held ⟨i.val, lt⟩ := by simp [stagesOf, hs]
      apply spec_bind (most_saved_spec budget stages s.held ⟨i.val, lt⟩ held positive one_each)
      rintro saved ⟨saved_fits, last⟩
      apply spec_bind (faster_spec best { saved, ticks := s.held })
      rintro rate ⟨which, not_slower, enough⟩
      simp only at enough
      step as ⟨next, hnext⟩
      have rate_pos : 0 < rate.ticks.val := by
        rcases which with rfl | rfl
        · exact pos
        · exact held ▸ (positive _).2
      refine ⟨by omega, rate_pos, ?_, fun j hj k allowed => ?_, by omega⟩
      · rcases which with rfl | rfl
        · exact fits
        · exact saved_fits
      · rcases Nat.lt_succ_iff_lt_or_eq.1 (by omega : j.val < i.val + 1) with old | same
        · have before := highest j old k allowed
          refine Nat.le_of_mul_le_mul_right ?_ pos
          calc k * rate.ticks.val * best.ticks.val = k * best.ticks.val * rate.ticks.val := by ring
            _ ≤ best.saved.val * (stagesOf stages).held j * rate.ticks.val := Nat.mul_le_mul_right _ before
            _ = best.saved.val * rate.ticks.val * (stagesOf stages).held j := by ring
            _ ≤ rate.saved.val * best.ticks.val * (stagesOf stages).held j := Nat.mul_le_mul_right _ not_slower
            _ = rate.saved.val * (stagesOf stages).held j * best.ticks.val := by ring
        · obtain rfl : j = ⟨i.val, lt⟩ := Fin.ext same
          rw [← held] at allowed ⊢
          exact (Nat.mul_le_mul_right _ (last k allowed)).trans enough
    · have all : i.val = N.val := by scalar_tac
      simp only [more, ite_false, spec_ok]
      exact ⟨pos, fits, fun j => highest j (by omega)⟩
  · exact ⟨by simp, pos, fits, fun j hj => absurd hj (by simp)⟩

theorem split_spec (budget : U64) (stages : Array Stage N) (rate : Rate) (pos : 0 < rate.ticks.val)
    (positive : Positive (stagesOf stages))
    (fits : (stagesOf stages).Allows budget.val ((stagesOf stages).needs rate.saved.val rate.ticks.val)) :
    split stages rate ⦃ r => placesOf r = (stagesOf stages).needs rate.saved.val rate.ticks.val ⦄ := by
  unfold split split_loop
  apply loop.spec_decr_nat (fun s => N.val - s.2.val)
    (fun s => s.2.val ≤ N.val ∧ ∀ j : Fin N.val, j.val < s.2.val →
      placesOf s.1 j = (stagesOf stages).needs rate.saved.val rate.ticks.val j)
  · rintro ⟨places, i⟩ ⟨top, done⟩
    simp only at top done ⊢
    unfold split_loop.body
    by_cases more : i < N
    · have lt : i.val < N.val := by scalar_tac
      simp only [more, ite_true]
      step as ⟨s, hs⟩
      have held : (stagesOf stages).held ⟨i.val, lt⟩ = s.held.val := by simp [stagesOf, hs]
      apply spec_bind (need_spec s rate pos)
      rintro n ⟨hn, _⟩
      have hn : (stagesOf stages).needs rate.saved.val rate.ticks.val ⟨i.val, lt⟩ = n.val := by
        rw [hn, Stages.needs, held]
      have small : n.val ≤ budget.val := by
        have one := Finset.single_le_sum
          (f := fun i => (stagesOf stages).cost i * (stagesOf stages).needs rate.saved.val rate.ticks.val i)
          (fun _ _ => Nat.zero_le _) (Finset.mem_univ ⟨i.val, lt⟩)
        rw [← hn]
        exact (Nat.le_mul_of_pos_left _ (positive _).1).trans (one.trans fits.within)
      apply spec_bind (UScalar.cast_inBounds_spec .U64 n (by scalar_tac))
      intro mine hmine
      apply spec_bind (Array.update_spec places i mine (by simpa using lt))
      intro places' hplaces
      step as ⟨next, hnext⟩
      refine ⟨by omega, fun j hj => ?_, by omega⟩
      have value : placesOf places' j = if i.val = j.val then mine.val else placesOf places j := by
        have : places'.val = places.val.set i.val mine := by rw [hplaces]; simp
        simp only [placesOf, this, List.getElem_set]
        split <;> rfl
      rw [value]
      by_cases same : i.val = j.val
      · obtain rfl : j = ⟨i.val, lt⟩ := Fin.ext same.symm
        rw [ite_eq_left rfl, hmine, hn]
      · rw [ite_eq_right same]
        exact done j (by omega)
    · have all : i.val = N.val := by scalar_tac
      simp only [more, ite_false, spec_ok]
      funext j
      exact done j (by omega)
  · exact ⟨by simp, fun j hj => absurd hj (by simp)⟩

theorem places_spec (budget : U64) (stages : Array Stage N) :
    places budget stages ⦃ r => match r with
      | none => ¬ Positive (stagesOf stages) ∨ ¬ ∃ split, (stagesOf stages).Allows budget.val split
      | some places => Positive (stagesOf stages) ∧ (stagesOf stages).IsBest budget.val (placesOf places) ⦄ := by
  unfold places
  apply spec_bind (are_measured_spec stages)
  intro measured hmeasured
  split
  · rename_i yes
    have positive := hmeasured.1 yes
    have pos : 0 < (1#u32).val := by decide
    apply spec_bind (fits_spec budget stages { saved := 0#u64, ticks := 1#u32 } pos)
    intro fit hfit
    have nothing : (stagesOf stages).needs (0#u64).val (1#u32).val = fun _ => 1 := Stages.needs_nothing _ pos
    simp only [nothing] at hfit
    split
    · rename_i does
      have one_each := hfit.1 does
      apply spec_bind (best_rate_spec budget stages { saved := 0#u64, ticks := 1#u32 } pos positive one_each
        (by simp only [nothing]; exact one_each))
      rintro rate ⟨rate_pos, fits, highest⟩
      apply spec_bind (split_spec budget stages rate rate_pos positive fits)
      intro places hplaces
      refine (spec_ok _).2 ⟨positive, ?_⟩
      rw [hplaces]
      exact Stages.needs_is_best _ rate_pos (fun i => (positive i).2) fits highest
    · rename_i does_not
      exact (spec_ok _).2 (.inr fun some => does_not (hfit.2 ((Stages.allows_some_iff _ _).1 some)))
  · rename_i no
    exact (spec_ok _).2 (.inl fun positive => no (hmeasured.2 positive))

end bitmagnet_stage_places
