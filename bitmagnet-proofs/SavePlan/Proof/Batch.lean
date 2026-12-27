module
public import SavePlan.Proof.Finds
/-! The verdict of the code is that of the rule, for each find and for a whole batch. And the chunks are right. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet.SavePlan (Find Before verdict_cases judge judge_append)

namespace bitmagnet_save_plan

variable {f : Find} {before : Before}

theorem verdict_other (h : f.isStoredElsewhere = true ∨
    ∃ g ∈ before, g.2 ≠ .hasAnotherName ∧ f.isSameTorrent g.1 = true ∧ g.1.name ≠ f.name) :
    f.verdict before = .hasAnotherName := by
  simp only [Find.verdict]
  rw [ite_eq_left]
  refine h.imp id fun ⟨g, hg, hc, h⟩ => ?_
  have hg : g ∈ before.filter fun g => decide (g.2 ≠ .hasAnotherName) := List.mem_filter.2 ⟨hg, decide_eq_true hc⟩
  exact List.any_eq_true.2 ⟨g, hg, decide_eq_true h⟩

theorem verdict_rest (a : f.isStoredElsewhere = false)
    (b : ∀ g ∈ before, g.2 ≠ .hasAnotherName → f.isSameTorrent g.1 = true → g.1.name = f.name) {new : Bool}
    (hn : new = true ↔ ¬ ∃ g ∈ before, g.2 ≠ .hasAnotherName ∧ g.1.name = f.name) :
    f.verdict before = if new then (if f.isItsMetadata then .save else .wrongMetadata) else .again := by
  rcases verdict_cases f before with ⟨e, h | ⟨g, hg, hc, hs, hne⟩⟩ | ⟨e, h⟩ | ⟨h, _, others⟩
  · rw [a] at h; cases h
  · exact absurd (b g hg hc hs) hne
  · have : new = false := by cases new with
      | false => rfl
      | true => exact absurd h (hn.1 rfl)
    rw [e, this]; rfl
  · have : new = true := hn.2 fun ⟨g, hg, hc, e⟩ => (others g hg hc).1 e
    rw [this]
    rcases h with ⟨e, h⟩ | ⟨e, h⟩ <;> rw [e, h] <;> rfl

/-- What follows once the find has no other name. -/
theorem name_is_new_spec {batch : Batch} {f : Found} (h : batch.Shows before) (room : before.length < Usize.max)
    (a : f.means.isStoredElsewhere = false)
    (b : ∀ g ∈ before, g.2 ≠ .hasAnotherName → f.means.isSameTorrent g.1 = true → g.1.name = f.means.name)
    {full : alloc.vec.Vec (Array U8 32#usize × Array U8 20#usize)} (hf : full.length ≤ batch.full.length + 1)
    (hp : ∀ w m, (w, m) ∈ ({ names := batch.names, full } : Batch).pairs ↔
      (w, m) ∈ batch.pairs ∨ f.means.isItsMetadata = true ∧ f.means.v2 = some w ∧ f.means.name = m) :
    (do
      let (new, names) ← names.Names.is_new batch.names f.name
      if new
      then
        if f.means.isItsMetadata
        then ok (Verdict.Save, ({ names, full } : Batch))
        else ok (Verdict.WrongMetadata, ({ names, full } : Batch))
      else ok (Verdict.Again, ({ names, full } : Batch))) ⦃ x =>
        x.1.means = f.means.verdict before ∧ x.2.Shows (before ++ [(f.means, f.means.verdict before)]) ⦄ := by
  apply spec_bind (is_new_spec batch.names f.name (by have := h.room.1; omega))
  rintro ⟨new, names⟩ ⟨h1, h2, h3⟩
  simp only at h1 h2 h3 ⊢
  have hv := verdict_rest a b (new := new) (by
    rw [h1, decide_eq_true_eq, h.names]; rfl)
  have ne : f.means.verdict before ≠ .hasAnotherName := by
    rw [hv]; cases new <;> cases f.means.isItsMetadata <;> simp
  have shows := h.add (full := full) ne h2 h3 hp hf
  cases new with
  | false => exact (spec_ok (Verdict.Again, ({ names, full } : Batch))).2 ⟨by rw [hv]; rfl, shows⟩
  | true =>
    cases hm : f.means.isItsMetadata with
    | false => exact (spec_ok (Verdict.WrongMetadata, ({ names, full } : Batch))).2 ⟨by rw [hv, hm]; rfl, shows⟩
    | true => exact (spec_ok (Verdict.Save, ({ names, full } : Batch))).2 ⟨by rw [hv, hm]; rfl, shows⟩

theorem find_spec {batch : Batch} (h : batch.Shows before) (room : before.length < Usize.max) (f : Found) :
    batch.find f ⦃ x =>
      x.1.means = f.means.verdict before ∧ x.2.Shows (before ++ [(f.means, f.means.verdict before)]) ⦄ := by
  unfold Batch.find
  apply spec_bind (is_a_name_of_spec f)
  rintro _ rfl
  have same : ∀ w m, (f.means.isItsMetadata = true → f.means.v2 = none) →
      ((w, m) ∈ ({ names := batch.names, full := batch.full } : Batch).pairs ↔
        (w, m) ∈ batch.pairs ∨ f.means.isItsMetadata = true ∧ f.means.v2 = some w ∧ f.means.name = m) := by
    intro w m n
    refine ⟨.inl, fun h => h.elim id fun ⟨h1, h2, _⟩ => ?_⟩
    rw [n h1] at h2; cases h2
  cases hm : f.means.isItsMetadata with
  | false =>
    simp only [Bool.false_eq_true, ite_false]
    have := name_is_new_spec h room (by simp [Find.isStoredElsewhere, hm])
      (fun g _ _ hs => by simp [Find.isSameTorrent, hm] at hs) (by omega)
      (fun w m => same w m fun h => by rw [hm] at h; cases h)
    simpa only [hm, Bool.false_eq_true, ite_false] using this
  | true =>
    simp only [ite_true]
    cases h2 : f.v2 with
    | none =>
      have none : f.means.v2 = none := by simp [Found.means, h2]
      have := name_is_new_spec h room (by simp [Find.isStoredElsewhere, none])
        (fun g _ _ hs => by simp [Find.isSameTorrent, none] at hs) (by omega)
        (fun w m => same w m fun _ => none)
      simpa only [hm, ite_true] using this
    | some v2 =>
      have some_ : f.means.v2 = some (bytes v2) := by simp [Found.means, h2]
      simp only
      apply spec_bind (is_another_spec f.stored f.name)
      rintro _ rfl
      have stored : f.means.isStoredElsewhere = f.stored.any fun k => bytes k ≠ bytes f.name := by
        simp only [Find.isStoredElsewhere, hm, some_]
        cases he : f.stored <;> simp [Found.means, he]
      cases hs : f.stored.any fun k => decide (bytes k ≠ bytes f.name) with
      | true =>
        have v := verdict_other (before := before) (f := f.means) (.inl (by rw [stored]; exact hs))
        simp only [ite_true, spec_ok]
        exact ⟨by rw [v]; rfl, h.same v⟩
      | false =>
        simp only [Bool.false_eq_true, ite_false]
        apply spec_bind (name_of_spec batch v2)
        intro known hknown
        apply spec_bind (is_another_spec known f.name)
        rintro _ rfl
        cases ho : known.any fun k => decide (bytes k ≠ bytes f.name) with
        | true =>
          have v : f.means.verdict before = .hasAnotherName := by
            cases known with
            | none => simp at ho
            | some n =>
              obtain ⟨g, hg, hc, gi, gw, gn⟩ := (h.pairs _ _).1 hknown
              have ho : bytes n ≠ bytes f.name := by simpa using ho
              refine verdict_other (.inr ⟨g, hg, hc, ?_, by rw [gn]; exact ho⟩)
              simp [Find.isSameTorrent, hm, gi, some_, gw]
          simp only [ite_true, spec_ok]
          exact ⟨by rw [v]; rfl, h.same v⟩
        | false =>
          simp only [Bool.false_eq_true, ite_false]
          apply spec_bind (alloc.vec.Vec.push_spec batch.full (v2, f.name) (by have := h.room.2; scalar_tac))
          intro full hfull
          have other : ∀ g ∈ before, g.2 ≠ .hasAnotherName → f.means.isSameTorrent g.1 = true →
              g.1.name = f.means.name := by
            intro g hg hc hs
            have hs : f.means.isItsMetadata = true ∧ g.1.isItsMetadata = true ∧ f.means.v2.isSome = true ∧
              f.means.v2 = g.1.v2 := by simpa only [Find.isSameTorrent, decide_eq_true_eq] using hs
            have gp := (h.pairs (bytes v2) g.1.name).2 ⟨g, hg, hc, hs.2.1, by rw [← hs.2.2.2, some_], rfl⟩
            cases known with
            | none => exact absurd gp (hknown _)
            | some n =>
              have ho : bytes n = bytes f.name := by simpa using ho
              rw [h.one _ _ _ gp hknown, ho]; rfl
          have := name_is_new_spec (full := full) h room (by rw [stored]; exact hs) other
            (by have := congrArg List.length hfull; simp at this ⊢; omega)
            (fun w m => by
              simp only [Batch.pairs, hfull, List.map_append, List.mem_append, List.map_cons, List.map_nil,
                List.mem_singleton, hm, some_, Prod.mk.injEq, Option.some.injEq, true_and]
              constructor
              · rintro (h | ⟨rfl, rfl⟩)
                · exact .inl h
                · exact .inr ⟨rfl, rfl⟩
              · rintro (h | ⟨rfl, rfl⟩)
                · exact .inl h
                · exact .inr ⟨rfl, rfl⟩)
          simpa only [hm, ite_true] using this

theorem finds_spec {batch : Batch} (h : batch.Shows before) (finds : List Found)
    (room : before.length + finds.length ≤ Usize.max) :
    batch.finds finds ⦃ vs => vs.length = finds.length ∧
      before ++ (finds.map Found.means).zip (vs.map Verdict.means) =
        (finds.map Found.means).foldl (fun before f => before ++ [(f, f.verdict before)]) before ⦄ := by
  induction finds generalizing batch before with
  | nil => exact (spec_ok _).2 ⟨rfl, by simp⟩
  | cons f later ih =>
    simp only [List.length_cons] at room
    simp only [Batch.finds]
    apply spec_bind (find_spec h (by omega) f)
    rintro ⟨v, batch'⟩ ⟨hv, h'⟩
    simp only at hv h' ⊢
    apply spec_bind (ih h' (by simp only [List.length_append, List.length_singleton]; omega))
    rintro vs ⟨hl, e⟩
    refine (spec_ok _).2 ⟨by simp [hl], ?_⟩
    simp only [List.map_cons, List.zip_cons_cons, List.foldl_cons, ← e, hv]
    simp

/-- **A new batch says about each find what the rule says.** -/
theorem verdicts_spec (finds : List Found) (room : finds.length ≤ Usize.max) :
    verdicts finds ⦃ vs => vs.length = finds.length ∧
      (finds.map Found.means).zip (vs.map Verdict.means) = judge (finds.map Found.means) ⦄ := by
  unfold verdicts
  apply spec_bind empty_spec
  intro batch h
  refine spec_mono (finds_spec h finds (by simpa using room)) fun vs hvs => ⟨hvs.1, ?_⟩
  simpa [judge] using hvs.2

/-! ## Chunks -/

theorem chunk_spec (all first atMost : Usize) : chunks.chunk all first atMost ⦃ c => match c with
    | none => all.val ≤ first.val
    | some c => first.val < all.val ∧ c.first = first ∧ c.rows.val = min (max 1 atMost.val) (all.val - first.val) ⦄ := by
  unfold chunks.chunk
  by_cases h : first ≥ all
  · rw [ite_eq_left h]; exact (spec_ok _).2 (by scalar_tac)
  · rw [ite_eq_right h]
    have lt : first.val < all.val := by scalar_tac
    apply spec_bind (Usize.sub_spec (x := all) (y := first) (by omega))
    rintro left ⟨hleft, _⟩
    by_cases zero : atMost = 0#usize
    · rw [ite_eq_left zero]
      have : atMost.val = 0 := by rw [zero]; rfl
      refine (spec_ok _).2 ⟨lt, rfl, ?_⟩
      show 1 = _
      omega
    · rw [ite_eq_right zero]
      have : atMost.val ≠ 0 := fun e => zero (UScalar.eq_of_val_eq (by rw [e]; rfl))
      by_cases few : left < atMost
      · rw [ite_eq_left few]
        have : left.val < atMost.val := by scalar_tac
        exact (spec_ok _).2 ⟨lt, rfl, by simp only; omega⟩
      · rw [ite_eq_right few]
        have : ¬ left.val < atMost.val := by scalar_tac
        exact (spec_ok _).2 ⟨lt, rfl, by simp only; omega⟩

theorem rows_spec {α : Type} (rows : List α) (all atMost : Usize) (ha : all.val = rows.length) :
    ∀ (asked : Nat) (first : Usize), first.val ≤ rows.length → rows.length - first.val < asked →
      rowsFrom rows all atMost first asked ⦃ cs =>
        cs = Bitmagnet.SavePlan.chunks atMost.val (rows.drop first.val) ⦄ := by
  intro asked
  induction asked with
  | zero => intro first _ h; omega
  | succ asked ih =>
    intro first le lt
    simp only [rowsFrom]
    apply spec_bind (chunk_spec all first atMost)
    intro c hc
    cases c with
    | none =>
      have hc : all.val ≤ first.val := hc
      refine (spec_ok _).2 ?_
      rw [List.drop_eq_nil_of_le (by omega), Bitmagnet.SavePlan.chunks]
    | some c =>
      obtain ⟨h1, h2, h3⟩ := hc
      simp only
      apply spec_bind (Usize.add_spec (x := c.first) (y := c.rows) (by rw [h2]; scalar_tac))
      intro next hnext
      have hnext : next.val = first.val + c.rows.val := by rw [hnext, h2]
      apply spec_bind (ih next (by omega) (by omega))
      rintro later rfl
      refine (spec_ok _).2 ?_
      rw [h2]
      cases hr : rows.drop first.val with
      | nil => have := congrArg List.length hr; simp at this; omega
      | cons x rest =>
        have len : (x :: rest).length = rows.length - first.val := by rw [← hr, List.length_drop]
        rw [Bitmagnet.SavePlan.chunks]
        have e : rows.drop next.val = (x :: rest).drop c.rows.val := by rw [← hr, List.drop_drop, hnext]
        rw [e]
        by_cases big : max 1 atMost.val ≤ all.val - first.val
        · have : c.rows.val = max 1 atMost.val := by omega
          rw [this]
        · rw [List.take_of_length_le (i := c.rows.val) (by omega), List.take_of_length_le (i := max 1 atMost.val) (by omega),
            List.drop_eq_nil_of_le (i := c.rows.val) (by omega), List.drop_eq_nil_of_le (i := max 1 atMost.val) (by omega)]

/-- A name already in the table contributes nothing. Otherwise the first observation wins. -/
theorem selectSources_spec {α : Type} (table : names.Names) (xs : List (Observation α))
    (room : table.length + xs.length ≤ Usize.max) :
    selectSources table xs ⦃ kept => ∀ n : Bitmagnet.SavePlan.Name,
      kept.filter (fun x => decide (n = bytes x.1)) =
        if n ∈ table.val.map bytes then []
        else (xs.filter fun x => decide (n = bytes x.1)).take 1 ⦄ := by
  induction xs generalizing table with
  | nil =>
    simp only [selectSources, spec_ok]
    intro n
    simp
  | cons first later ih =>
    simp only [List.length_cons] at room
    simp only [selectSources]
    apply spec_bind (is_new_spec table first.1 (by omega))
    rintro ⟨fresh, more⟩ ⟨decision, has, bound⟩
    simp only at decision has bound ⊢
    apply spec_bind (ih more (by omega))
    intro kept answer
    apply (spec_ok _).2
    intro n
    specialize answer n
    by_cases same : n = bytes first.1
    · subst n
      have present : bytes first.1 ∈ more.val.map bytes := (has _).2 (Or.inr rfl)
      rw [if_pos present] at answer
      by_cases old : bytes first.1 ∈ table.val.map bytes <;>
        simp [decision, old, List.filter_cons, answer]
    · have unchanged : n ∈ more.val.map bytes ↔ n ∈ table.val.map bytes := by
        rw [has]
        simp [same]
      cases fresh <;> simpa [List.filter_cons, same, unchanged] using answer

theorem firstSources_spec {α : Type} (xs : List (Observation α)) (room : xs.length ≤ Usize.max) :
    firstSources xs ⦃ kept => ∀ n : Bitmagnet.SavePlan.Name,
      kept.filter (fun x => decide (n = bytes x.1)) =
        (xs.filter fun x => decide (n = bytes x.1)).take 1 ⦄ := by
  have none : names.Names.none ⦃ t => t.val = [] ⦄ := (spec_ok _).2 rfl
  unfold firstSources
  apply spec_bind none
  intro t empty
  have size : t.length = t.val.length := rfl
  rw [empty] at size
  apply spec_mono (selectSources_spec t xs (by simpa [size] using room))
  intro kept h n
  simpa [empty] using h n

end bitmagnet_save_plan
