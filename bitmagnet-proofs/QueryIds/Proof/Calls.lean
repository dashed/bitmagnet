module
public import QueryIds.Proof.Search
/-! Each call of the code gets a reply that is right, and leaves the right slots. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet

namespace bitmagnet_query_ids

variable {N W : Type}
variable (cp : core.marker.Copy N) (eq : core.cmp.PartialEq N N)

variable {last : Nat} {t : QueryIds N W} {l : Queries.Log N W}

theorem Shows.taken (h : Shows last t l) (now : Std.U64) (i : Nat) (hi : i < t.slots.val.length) :
    Queries.Log.isTaken l now.val i ↔ (t.slots.val[i]).shown.isTaken now.val := by
  rw [Queries.Log.isTaken_iff, h.slots i hi]

theorem new_loop_spec (ids : Std.Usize) :
    QueryIds.new_loop ids (alloc.vec.Vec.new (Slot N W)) ⦃ v =>
      v.val.length = ids.val ∧ ∀ s ∈ v.val, s = Slot.Free ⦄ := by
  unfold QueryIds.new_loop
  apply loop.spec_decr_nat (fun v => ids.val - v.val.length)
    (fun v => v.val.length ≤ ids.val ∧ ∀ s ∈ v.val, s = Slot.Free)
  · rintro v ⟨h1, h2⟩
    unfold QueryIds.new_loop.body
    have hlen : (alloc.vec.Vec.len v).val = v.val.length := by simp
    generalize alloc.vec.Vec.len v = i at hlen
    dsimp only
    by_cases more : i < ids
    · have lt : v.val.length < ids.val := by scalar_tac
      simp only [more, ite_true]
      apply spec_bind (alloc.vec.Vec.push_spec v Slot.Free (by scalar_tac))
      intro v' hv
      simp only [spec_ok]
      refine ⟨⟨by simp [hv]; omega, fun s hs => ?_⟩, by simp [hv]; omega⟩
      rw [hv, List.mem_append, List.mem_singleton] at hs
      exact hs.elim (h2 s) id
    · have : ids.val ≤ v.val.length := by scalar_tac
      simp only [more, ite_false, spec_ok]
      exact ⟨by omega, h2⟩
  · simp

/-- At first no ID is in use. -/
theorem new_spec (last : Std.U16) : QueryIds.new W cp eq last ⦃ t => Shows last.val t [] ⦄ := by
  unfold QueryIds.new
  apply spec_bind (UScalar.cast_inBounds_spec .Usize last (by scalar_tac))
  intro i hi
  have small : last.val < 2 ^ 16 := by scalar_tac
  apply spec_bind (UScalar.add_spec (x := i) (y := 1#usize) (by scalar_tac))
  intro ids hids
  have hids : ids.val = last.val + 1 := by rw [hids, hi]; rfl
  apply spec_bind (new_loop_spec ids)
  rintro v ⟨h1, h2⟩
  simp only [spec_ok]
  refine ⟨Queries.Log.sound_nil, small, by simpa [hids] using h1, fun j hj => ?_⟩
  rw [h2 _ (List.getElem_mem hj)]
  rfl

variable [DecidableEq N]

/-- A new query gets an ID that nobody else may have. It gets the one that it would like to have if that is not
taken, and it is refused only if each of them is. -/
theorem open_spec (h : Shows last t l) (now : Std.U64) (asked : N) (way : W) (first : Std.U16) :
    t.open cp eq now asked way first ⦃ x => match x.1 with
      | some k => Queries.Log.allows l last (.open now.val asked way first.val) (.opened k.id.val) ∧
          Shows last x.2 (Queries.Log.after l (.open now.val asked way first.val) (.opened k.id.val))
      | none => Queries.Log.allows l last (.open now.val asked way first.val) .refused ∧ x.2 = t ⦄ := by
  unfold QueryIds.open
  have hlen := h.length
  have small := h.small
  apply spec_bind (UScalar.cast_inBounds_spec .Usize first (by scalar_tac))
  intro f hf
  apply spec_bind (untaken_spec cp eq t now f (fun i => Queries.Log.isTaken l now.val i) (by omega)
    (h.taken now))
  rintro place ⟨h1, h2⟩
  dsimp only
  have hv : (alloc.vec.Vec.len t.slots).val = t.slots.val.length := by simp
  generalize alloc.vec.Vec.len t.slots = n at hv
  by_cases there : place < n
  · have lt : place.val < t.slots.val.length := by scalar_tac
    simp only [there, ite_true]
    apply spec_bind (index_mut_spec _ _ lt)
    rintro ⟨s, back⟩ ⟨-, rfl⟩
    apply spec_bind (UScalar.cast_inBounds_spec .U16 place (by scalar_tac))
    intro id hid
    simp only [spec_ok]
    obtain ⟨free, like⟩ := h1 lt
    have allowed : Queries.Log.allows l last (.open now.val asked way first.val) (.opened id.val) := by
      rw [hid]
      exact ⟨by omega, free, fun h3 h4 => by rw [← hf] at h4 ⊢; exact like (by omega) h4⟩
    refine ⟨allowed, h.set (h.sound.after allowed) (i := place.val) (s := .Waiting asked way)
      (alloc.vec.Vec.set_val_eq _ _ _) fun j => ?_⟩
    rw [Queries.Log.slot_after_open, hid]
    rfl
  · have ge : t.slots.val.length ≤ place.val := by scalar_tac
    simp only [there, ite_false, spec_ok]
    exact ⟨fun i hi => h2 ge i (by omega), trivial⟩

/-- An answer reaches whoever waits only if it is for the open query with this ID, from the node that was asked,
and the first one. -/
theorem answer_spec {eq} (he : Lawful eq) (h : Shows last t l) (now : Std.U64) (id : Std.U16) (node : N) :
    t.answer cp eq now id node ⦃ x =>
      x.1.shown = Queries.Log.meets l now.val id.val node ∧
      Shows last x.2 (Queries.Log.after l (.answer now.val id.val node) x.1.shown) ⦄ := by
  unfold QueryIds.answer
  have hlen := h.length
  apply spec_bind (UScalar.cast_inBounds_spec .Usize id (by scalar_tac))
  intro place hplace
  dsimp only
  have hv : (alloc.vec.Vec.len t.slots).val = t.slots.val.length := by simp
  generalize alloc.vec.Vec.len t.slots = n at hv
  rw [Queries.Log.meets_eq]
  by_cases there : place ≥ n
  · have gt : last < id.val := by scalar_tac
    simp only [there, ite_true, spec_ok, slot_beyond h.sound gt]
    exact ⟨rfl, h⟩
  · have lt : place.val < t.slots.val.length := by scalar_tac
    have hs : (t.slots.val[place.val]).shown = Queries.Log.slot l id.val := by rw [h.slots _ lt, hplace]
    simp only [there, ite_false]
    apply spec_bind (index_mut_spec _ _ lt)
    rintro ⟨s, back⟩ ⟨rfl, rfl⟩
    -- Nothing changes but for the first answer.
    have same : ∀ s : Slot N W, s = t.slots.val[place.val] → ∀ v : alloc.vec.Vec (Slot N W),
        v.val = t.slots.val.set place.val s → Shows last { slots := v } l := by
      intro s e v hv
      refine h.set h.sound hv fun j => ?_
      split
      · rename_i ej; rw [ej, e, h.slots place.val lt]
      · rfl
    simp only [core.mem.replace, uncurry_apply_pair]
    generalize ho : t.slots.val[place.val] = old at hs same
    have inside : ∀ s, place.val < (t.slots.set place s).val.length := fun s => by simpa using lt
    cases old with
    | Free =>
      simp only [spec_ok]
      simp only [Slot.shown] at hs
      rw [← hs]
      exact ⟨rfl, same _ rfl _ (alloc.vec.Vec.set_val_eq _ _ _)⟩
    | Waiting asked way =>
      simp only [Slot.shown] at hs
      apply spec_bind (he asked node)
      rintro b rfl
      by_cases e : asked = node
      · simp only [e, decide_true, ite_true]
        apply spec_bind (index_mut_spec _ _ (inside _))
        rintro ⟨s, back⟩ ⟨-, rfl⟩
        simp only [uncurry_apply_pair, spec_ok]
        have told : Queries.Log.meets l now.val id.val node = .first way := by
          rw [Queries.Log.meets_eq, ← hs]; simp [Queries.Slot.meets, e]
        rw [← hs]
        refine ⟨by simp [Answer.shown, Queries.Slot.meets, e], ?_⟩
        refine h.set (h.sound.after (c := .answer now.val id.val node) (r := .first way) told.symm)
          (i := place.val) (s := .Answered node) (by simp [List.set_set]) fun j => ?_
        rw [Queries.Log.slot_after_first hs.symm, hplace, e]
        rfl
      · simp only [e, decide_false, Bool.false_eq_true, ite_false]
        apply spec_bind (index_mut_spec _ _ (inside _))
        rintro ⟨s, back⟩ ⟨-, rfl⟩
        simp only [uncurry_apply_pair, spec_ok]
        rw [← hs]
        exact ⟨by simp [Answer.shown, Queries.Slot.meets, e], same _ rfl _ (by simp [List.set_set])⟩
    | Answered asked =>
      simp only [Slot.shown] at hs
      apply spec_bind (index_mut_spec _ _ (inside _))
      rintro ⟨s, back⟩ ⟨-, rfl⟩
      apply spec_bind (he asked node)
      rintro b rfl
      rw [← hs]
      by_cases e : asked = node
      · simp only [e, decide_true, ite_true, spec_ok]
        exact ⟨by simp [Answer.shown, Queries.Slot.meets], same _ (by rw [e]) _ (by simp [List.set_set])⟩
      · simp only [e, decide_false, Bool.false_eq_true, ite_false, spec_ok]
        exact ⟨by simp [Answer.shown, Queries.Slot.meets, e], same _ rfl _ (by simp [List.set_set])⟩
    | Resting asked until_ =>
      simp only [Slot.shown] at hs
      apply spec_bind (index_mut_spec _ _ (inside _))
      rintro ⟨s, back⟩ ⟨-, rfl⟩
      rw [← hs]
      by_cases early : now < until_
      · have early' : now.val < until_.val := by scalar_tac
        simp only [early, ite_true]
        apply spec_bind (he asked node)
        rintro b rfl
        by_cases e : asked = node
        · simp only [e, decide_true, ite_true, spec_ok]
          exact ⟨by simp [Answer.shown, Queries.Slot.meets, early'], same _ (by rw [e]) _ (by simp [List.set_set])⟩
        · simp only [e, decide_false, Bool.false_eq_true, ite_false, spec_ok]
          exact ⟨by simp [Answer.shown, Queries.Slot.meets, e], same _ rfl _ (by simp [List.set_set])⟩
      · have late : ¬ now.val < until_.val := by scalar_tac
        simp only [early, ite_false, uncurry_apply_pair, spec_ok]
        exact ⟨by simp [Answer.shown, Queries.Slot.meets, late], same _ rfl _ (by simp [List.set_set])⟩

end bitmagnet_query_ids
