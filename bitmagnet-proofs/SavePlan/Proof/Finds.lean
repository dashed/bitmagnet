module
public import SavePlan.Proof.Code
/-! What the batch of the code keeps, and what it says about each find. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet.SavePlan (Find Before Name Full verdict_cases judge judge_append)

namespace bitmagnet_save_plan

/-- The code asks for this in one function, and the specification has it as one property of a find. -/
theorem is_a_name_of_spec (f : Found) :
    names.is_a_name_of f.name f.v1 f.v2 ⦃ r => r = f.means.isItsMetadata ⦄ := by
  have meant : f.means.isItsMetadata =
      (decide (f.v1.map bytes = some (bytes f.name)) || (f.v2.map bytes).any fun v => decide (v.take 20 = bytes f.name)) := by
    cases h1 : f.v1 <;> cases h2 : f.v2 <;> simp [Find.isItsMetadata, Found.means, h1, h2]
  rw [meant]
  unfold names.is_a_name_of
  cases h1 : f.v1 with
  | none =>
    cases h2 : f.v2 with
    | none => exact (spec_ok _).2 (by simp)
    | some v2 =>
      refine spec_mono (begins_with_spec v2 f.name) fun r hr => ?_
      rw [hr]; simp
  | some v1 =>
    simp only
    apply spec_bind (is_same_spec v1 f.name)
    rintro b rfl
    by_cases e : bytes v1 = bytes f.name
    · simp only [e, decide_true, ite_true, spec_ok]; simp [e]
    · simp only [e, decide_false, Bool.false_eq_true, ite_false]
      cases h2 : f.v2 with
      | none => exact (spec_ok _).2 (by simp [e])
      | some v2 =>
        refine spec_mono (begins_with_spec v2 f.name) fun r hr => ?_
        rw [hr]; simp [e]

theorem has_spec (l : names.Names) (n : Array U8 20#usize) :
    names.Names.has l n ⦃ r => r = decide (bytes n ∈ l.val.map bytes) ⦄ := by
  unfold names.Names.has names.Names.has_loop
  apply loop.spec_decr_nat (fun x => l.length - x.2.val)
    (fun x => x.1 = l ∧ x.2.val ≤ l.length ∧ ∀ j (h : j < l.length), j < x.2.val → bytes l.val[j] ≠ bytes n)
  · rintro ⟨l', i⟩ ⟨rfl, top, so_far⟩
    simp only at top so_far ⊢
    unfold names.Names.has_loop.body
    by_cases more : i < alloc.vec.Vec.len l'
    · have hi : i.val < l'.length := by simpa using more
      simp only [more, ite_true, alloc.vec.Vec.index_slice_index]
      step as ⟨a, ha⟩
      apply spec_bind (is_same_spec a n)
      rintro b rfl
      by_cases e : bytes a = bytes n
      · simp only [e, decide_true, ite_true, spec_ok]
        symm
        rw [decide_eq_true_eq, ← e, ha]
        exact List.mem_map_of_mem (List.getElem_mem _)
      · simp only [e, decide_false, Bool.false_eq_true, ite_false]
        apply spec_bind (Usize.add_spec (x := i) (y := 1#usize) (by scalar_tac))
        intro next hnext
        have hnext : next.val = i.val + 1 := hnext
        refine (spec_ok _).2 ⟨rfl, by simp only; omega, fun j hj below => ?_, by simp only; omega⟩
        rcases Nat.lt_succ_iff_lt_or_eq.1 (by simp only at below; omega : j < i.val + 1) with h | rfl
        · exact so_far j hj h
        · rw [← ha]; exact e
    · have hi : i.val = l'.length := by
        have : ¬ i.val < l'.length := by simpa using more
        omega
      simp only [more, ite_false, spec_ok]
      symm
      rw [decide_eq_false_iff_not]
      intro h
      obtain ⟨x, hx, e⟩ := List.mem_map.1 h
      obtain ⟨j, hj, rfl⟩ := List.getElem_of_mem hx
      have same : l'.length = l'.val.length := rfl
      exact so_far j hj (by omega) e
  · exact ⟨rfl, by simp, fun j _ h => by simp at h⟩

theorem is_new_spec (l : names.Names) (n : Array U8 20#usize) (room : l.length < Usize.max) :
    names.Names.is_new l n ⦃ x => x.1 = decide (bytes n ∉ l.val.map bytes) ∧
      (∀ m, m ∈ x.2.val.map bytes ↔ m ∈ l.val.map bytes ∨ m = bytes n) ∧ x.2.length ≤ l.length + 1 ⦄ := by
  unfold names.Names.is_new
  apply spec_bind (has_spec l n)
  rintro b rfl
  by_cases e : bytes n ∈ l.val.map bytes
  · simp only [e, decide_true, ite_true, spec_ok]
    exact ⟨by simp, fun m => ⟨.inl, fun h => h.elim id fun h => h ▸ e⟩, by omega⟩
  · simp only [e, decide_false, Bool.false_eq_true, ite_false]
    apply spec_bind (alloc.vec.Vec.push_spec l n (by simpa using room))
    intro v hv
    refine (spec_ok _).2 ⟨by simp, fun m => by simp [hv], ?_⟩
    have := congrArg List.length hv
    simp at this ⊢; omega

/-- The pairs of the code, a version 2 with the name that it was found with. -/
def Batch.pairs (batch : Batch) : List (Full × Name) := batch.full.val.map fun x => (bytes x.1, bytes x.2)

theorem name_of_spec (batch : Batch) (v2 : Array U8 32#usize) :
    batch.name_of v2 ⦃ r => match r with
      | none => ∀ n, (bytes v2, n) ∉ batch.pairs
      | some n => (bytes v2, bytes n) ∈ batch.pairs ⦄ := by
  unfold Batch.name_of Batch.name_of_loop
  apply loop.spec_decr_nat (fun i => batch.full.length - i.val)
    (fun i => i.val ≤ batch.full.length ∧ ∀ j (h : j < batch.full.length), j < i.val →
      bytes batch.full.val[j].1 ≠ bytes v2)
  · rintro i ⟨top, so_far⟩
    unfold Batch.name_of_loop.body
    by_cases more : i < alloc.vec.Vec.len batch.full
    · have hi : i.val < batch.full.length := by simpa using more
      simp only [more, ite_true, alloc.vec.Vec.index_slice_index]
      step as ⟨known, found, ha⟩
      apply spec_bind (is_same_full_spec known v2)
      rintro b rfl
      by_cases e : bytes known = bytes v2
      · simp only [e, decide_true, ite_true, spec_ok]
        exact List.mem_map.2 ⟨_, List.getElem_mem hi, by rw [← ha, ← e]⟩
      · simp only [e, decide_false, Bool.false_eq_true, ite_false]
        apply spec_bind (Usize.add_spec (x := i) (y := 1#usize) (by scalar_tac))
        intro next hnext
        have hnext : next.val = i.val + 1 := hnext
        refine (spec_ok _).2 ⟨by omega, fun j hj below => ?_, by omega⟩
        rcases Nat.lt_succ_iff_lt_or_eq.1 (by omega : j < i.val + 1) with h | rfl
        · exact so_far j hj h
        · rw [← ha]; exact e
    · have hi : i.val = batch.full.length := by
        have : ¬ i.val < batch.full.length := by simpa using more
        omega
      simp only [more, ite_false, spec_ok]
      intro n h
      obtain ⟨x, hx, e⟩ := List.mem_map.1 h
      obtain ⟨j, hj, rfl⟩ := List.getElem_of_mem hx
      have same : batch.full.length = batch.full.val.length := rfl
      exact so_far j hj (by omega) (congrArg Prod.fst e)
  · exact ⟨by simp, fun j _ h => by simp at h⟩

theorem is_another_spec (known : Option (Array U8 20#usize)) (n : Array U8 20#usize) :
    is_another known n ⦃ r => r = known.any fun k => bytes k ≠ bytes n ⦄ := by
  unfold is_another
  cases known with
  | none => exact (spec_ok _).2 rfl
  | some k =>
    apply spec_bind (is_same_spec k n)
    rintro b rfl
    exact (spec_ok _).2 (by simp)

/-- What the batch keeps of the finds `before`. -/
structure Batch.Shows (batch : Batch) (before : Before) : Prop where
  names : ∀ n, n ∈ batch.names.val.map bytes ↔ ∃ g ∈ before, g.2 ≠ .hasAnotherName ∧ g.1.name = n
  pairs : ∀ v n, (v, n) ∈ batch.pairs ↔
    ∃ g ∈ before, g.2 ≠ .hasAnotherName ∧ g.1.isItsMetadata = true ∧ g.1.v2 = some v ∧ g.1.name = n
  /-- No version 2 is there under two names. The code looks at the first one only. -/
  one : ∀ v n m, (v, n) ∈ batch.pairs → (v, m) ∈ batch.pairs → n = m
  room : batch.names.length ≤ before.length ∧ batch.full.length ≤ before.length

theorem empty_spec : Batch.empty ⦃ batch => batch.Shows [] ⦄ := by
  have none : names.Names.none ⦃ n => n.val = [] ⦄ := (spec_ok _).2 rfl
  unfold Batch.empty
  apply spec_bind none
  intro n hn
  refine (spec_ok _).2 ⟨fun m => by simp [hn], fun v m => ?_, fun v a b h => ?_, ?_, ?_⟩
  · simp [Batch.pairs]
  · simp [Batch.pairs] at h
  · have : n.length = n.val.length := rfl
    rw [hn] at this; simpa using this
  · simp

/-- The names of the batch after a find that counts. -/
theorem Batch.Shows.add {batch : Batch} {before : Before} {f : Find} (h : batch.Shows before)
    {names : bitmagnet_save_plan.names.Names} {full : alloc.vec.Vec (Array U8 32#usize × Array U8 20#usize)}
    (v : f.verdict before ≠ .hasAnotherName)
    (hn : ∀ m, m ∈ names.val.map bytes ↔ m ∈ batch.names.val.map bytes ∨ m = f.name)
    (hl : names.length ≤ batch.names.length + 1)
    (hp : ∀ w m, (w, m) ∈ ({ names, full } : Batch).pairs ↔
      (w, m) ∈ batch.pairs ∨ f.isItsMetadata = true ∧ f.v2 = some w ∧ f.name = m)
    (hf : full.length ≤ batch.full.length + 1) :
    ({ names, full } : Batch).Shows (before ++ [(f, f.verdict before)]) := by
  have added (P : Find → Prop) : (∃ g ∈ before ++ [(f, f.verdict before)], g.2 ≠ .hasAnotherName ∧ P g.1) ↔
      (∃ g ∈ before, g.2 ≠ .hasAnotherName ∧ P g.1) ∨ P f := by
    constructor
    · rintro ⟨g, hg, hc, hp⟩
      rcases List.mem_append.1 hg with hg | hg
      · exact .inl ⟨g, hg, hc, hp⟩
      · cases List.mem_singleton.1 hg; exact .inr hp
    · rintro (⟨g, hg, h⟩ | h)
      · exact ⟨g, List.mem_append_left _ hg, h⟩
      · exact ⟨_, List.mem_append_right _ (List.mem_singleton.2 rfl), v, h⟩
  have pairs : ∀ w m, (w, m) ∈ ({ names, full } : Batch).pairs ↔ ∃ g ∈ before ++ [(f, f.verdict before)],
      g.2 ≠ .hasAnotherName ∧ g.1.isItsMetadata = true ∧ g.1.v2 = some w ∧ g.1.name = m := fun w m => by
    rw [hp, h.pairs, added fun g => g.isItsMetadata = true ∧ g.v2 = some w ∧ g.name = m]
  /- A second name for the same torrent would have made the find one that has another name. -/
  have new : ∀ w m, (w, m) ∈ batch.pairs → f.isItsMetadata = true → f.v2 = some w → m = f.name := by
    intro w m hm hi hw
    obtain ⟨g, hg, hc, gi, gw, rfl⟩ := (h.pairs w m).1 hm
    rcases verdict_cases f before with ⟨e, _⟩ | ⟨e, _⟩ | ⟨_, _, others⟩
    · exact absurd e v
    · by_contra hne
      have : f.isSameTorrent g.1 = true := by simp [Find.isSameTorrent, hi, gi, hw, gw]
      have verdict : f.verdict before = .hasAnotherName := by
        have counted : g ∈ before.filter fun g => decide (g.2 ≠ .hasAnotherName) :=
          List.mem_filter.2 ⟨hg, decide_eq_true hc⟩
        simp only [Find.verdict]
        rw [ite_eq_left]
        exact .inr (List.any_eq_true.2 ⟨g, counted, decide_eq_true ⟨this, hne⟩⟩)
      exact v verdict
    · have : f.isSameTorrent g.1 = true := by simp [Find.isSameTorrent, hi, gi, hw, gw]
      rw [(others g hg hc).2] at this; cases this
  refine ⟨fun n => ?_, pairs, fun w n m h1 h2 => ?_, ?_, ?_⟩
  · rw [hn, h.names, added fun g => g.name = n]; simp [eq_comm]
  · rcases (hp w n).1 h1 with h1 | ⟨i1, w1, rfl⟩ <;> rcases (hp w m).1 h2 with h2 | ⟨i2, w2, rfl⟩
    · exact h.one w n m h1 h2
    · exact new w n h1 i2 w2
    · exact (new w m h2 i1 w1).symm
    · rfl
  · have := h.room.1; simp only [List.length_append, List.length_singleton]; omega
  · have := h.room.2; simp only [List.length_append, List.length_singleton]; omega

theorem Batch.Shows.same {batch : Batch} {before : Before} {f : Find} (h : batch.Shows before)
    (v : f.verdict before = .hasAnotherName) : batch.Shows (before ++ [(f, f.verdict before)]) := by
  have added (P : Find → Prop) : (∃ g ∈ before ++ [(f, f.verdict before)], g.2 ≠ .hasAnotherName ∧ P g.1) ↔
      ∃ g ∈ before, g.2 ≠ .hasAnotherName ∧ P g.1 := by
    constructor
    · rintro ⟨g, hg, hc, hp⟩
      rcases List.mem_append.1 hg with hg | hg
      · exact ⟨g, hg, hc, hp⟩
      · cases List.mem_singleton.1 hg; exact absurd v hc
    · rintro ⟨g, hg, h⟩; exact ⟨g, List.mem_append_left _ hg, h⟩
  refine ⟨fun n => by rw [h.names, added fun g => g.name = n], fun w n => ?_, h.one, ?_, ?_⟩
  · rw [h.pairs, added fun g => g.isItsMetadata = true ∧ g.v2 = some w ∧ g.name = n]
  · have := h.room.1; simp only [List.length_append, List.length_singleton]; omega
  · have := h.room.2; simp only [List.length_append, List.length_singleton]; omega

end bitmagnet_save_plan
