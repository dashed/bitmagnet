module
public import QueryIds.Translated
public import QueryIds.Proof.Slots
/-!
# The code finds an ID that is not taken, if there is one

`Slots.lean` says what a slot has to be after each call. Here the translated functions are shown to make it that.
-/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet

namespace bitmagnet_query_ids

variable {N W : Type}

/-- The slot of the code as one of `Slots.lean`. -/
def Slot.shown : Slot N W → Queries.Slot N W
  | .Free => .free
  | .Waiting asked way => .waiting asked way
  | .Answered asked => .answered asked
  | .Resting asked t => .resting asked t.val

def Answer.shown : Answer N W → Queries.Reply N W
  | .First way => .first way
  | .Second => .second
  | .Late => .late
  | .Mismatch asked => .mismatch asked
  | .Unknown => .unknown

/-- `==` says whether two nodes are the same one. -/
def Lawful [DecidableEq N] (eq : core.cmp.PartialEq N N) : Prop :=
  ∀ a b, eq.eq a b ⦃ r => r = decide (a = b) ⦄

/-- The slots of the code are those of all queries that ever got an ID. There are the IDs from 0 to `last`. -/
structure Shows (last : Nat) (t : QueryIds N W) (l : Queries.Log N W) : Prop where
  sound : Queries.Log.Sound last l
  /-- An ID has two bytes. -/
  small : last < 2 ^ 16
  length : t.slots.val.length = last + 1
  slots : ∀ i (h : i < t.slots.val.length), (t.slots.val[i]).shown = Queries.Log.slot l i

/-! ## One slot -/

theorem index_spec {α : Type} (v : alloc.vec.Vec α) (i : Std.Usize) (h : i.val < v.val.length) :
    alloc.vec.Vec.index (core.slice.index.SliceIndexUsizeSlice α) v i ⦃ x => x = v.val[i.val] ⦄ := by
  rw [alloc.vec.Vec.index_slice_index]
  exact alloc.vec.Vec.index_usize_spec v i h

theorem index_mut_spec {α : Type} (v : alloc.vec.Vec α) (i : Std.Usize) (h : i.val < v.val.length) :
    alloc.vec.Vec.index_mut (core.slice.index.SliceIndexUsizeSlice α) v i
      ⦃ x => x.1 = v.val[i.val] ∧ x.2 = v.set i ⦄ := by
  rw [alloc.vec.Vec.index_mut_slice_index]
  exact alloc.vec.Vec.index_mut_usize_spec v i h

theorem slot_beyond {last : Nat} {l : Queries.Log N W} (h : Queries.Log.Sound last l) {i : Nat} (hi : last < i) :
    Queries.Log.slot l i = .free := by
  unfold Queries.Log.slot
  cases e : Queries.Log.latest l i with
  | none => rfl
  | some q =>
    obtain ⟨hq, rfl⟩ := Queries.Log.latest_mem e
    have := h.ids q hq
    omega

/-- One slot has changed, and it is the right one. -/
theorem Shows.set {last : Nat} {t : QueryIds N W} {l l' : Queries.Log N W} (h : Shows last t l)
    (sound : Queries.Log.Sound last l') {i : Nat} {s : Slot N W} {v : alloc.vec.Vec (Slot N W)}
    (hv : v.val = t.slots.val.set i s)
    (hs : ∀ j, Queries.Log.slot l' j = if j = i then s.shown else Queries.Log.slot l j) :
    Shows last { slots := v } l' := by
  refine ⟨sound, h.small, by simpa [hv] using h.length, fun j hj => ?_⟩
  have hj' : j < t.slots.val.length := by simpa [hv] using hj
  simp only [hv, List.getElem_set, hs]
  by_cases e : i = j
  · simp [e]
  · simp [e, Ne.symm e, h.slots j hj']

variable (cp : core.marker.Copy N) (eq : core.cmp.PartialEq N N)

/-! ## The search -/

theorem has_taken_spec (t : QueryIds N W) (place : Std.Usize) (now : Std.U64)
    (h : place.val < t.slots.val.length) :
    t.has_taken cp eq place now ⦃ b => b = true ↔ (t.slots.val[place.val]).shown.isTaken now.val ⦄ := by
  unfold QueryIds.has_taken
  apply spec_bind (index_spec _ _ h)
  rintro s rfl
  cases t.slots.val[place.val] <;> simp [Slot.shown, Queries.Slot.isTaken]

theorem untaken_loop_spec (t : QueryIds N W) (now : Std.U64) (places start : Std.Usize) (taken : Nat → Prop)
    (hp : places.val = t.slots.val.length) (hs : start.val < places.val)
    (ht : ∀ i (h : i < t.slots.val.length), taken i ↔ (t.slots.val[i]).shown.isTaken now.val) :
    QueryIds.untaken_loop cp eq t.slots now places start places ⦃ r =>
      (0 < r.2.val → r.1.val < places.val ∧ ¬ taken r.1.val ∧ (¬ taken start.val → r.1.val = start.val)) ∧
      (r.2.val = 0 → ∀ i < places.val, taken i) ⦄ := by
  unfold QueryIds.untaken_loop
  -- It has gone up from `start`, or it has begun again at 0 and is on its way to `start`.
  apply loop.spec_decr_nat (fun s => s.2.val) (fun s => s.1.val < places.val ∧
    ((start.val ≤ s.1.val ∧ s.1.val + s.2.val = start.val + places.val ∧
        ∀ i, start.val ≤ i → i < s.1.val → taken i) ∨
      (s.1.val + s.2.val = start.val ∧ (∀ i, start.val ≤ i → i < places.val → taken i) ∧
        ∀ i < s.1.val, taken i)))
  · rintro ⟨place, left⟩ ⟨inside, way⟩
    simp only at inside way ⊢
    unfold QueryIds.untaken_loop.body
    by_cases more : left > 0#usize
    · have some : 0 < left.val := by scalar_tac
      simp only [more, ite_true]
      apply spec_bind (has_taken_spec cp eq { slots := t.slots } place now (by simpa [← hp] using inside))
      intro b hb
      have hb : b = true ↔ taken place.val := hb.trans (ht _ _).symm
      cases b
      · have free : ¬ taken place.val := fun h => by simpa using hb.2 h
        simp only [Bool.false_eq_true, ite_false, spec_ok]
        refine ⟨fun _ => ⟨inside, free, fun h => ?_⟩, fun h => absurd h (by omega)⟩
        rcases way with ⟨w1, w2, w3⟩ | ⟨w1, w2, w3⟩
        · by_contra e
          exact h (w3 _ (Nat.le_refl _) (by omega))
        · exact absurd (w2 _ (Nat.le_refl _) hs) h
      · have this : taken place.val := hb.1 rfl
        simp only [ite_true]
        step as ⟨i, hi⟩
        apply spec_bind (Pₘ := fun p : Std.Usize => p.val = if i.val < places.val then i.val else 0)
        · by_cases e : i < places
          · have : i.val < places.val := by scalar_tac
            simp [e, this]
          · have : ¬ i.val < places.val := by scalar_tac
            simp [e, this]
        intro next hn
        step as ⟨left', hl⟩
        split at hn
        · rename_i e
          refine ⟨by omega, ?_, by omega⟩
          rcases way with ⟨w1, w2, w3⟩ | ⟨w1, w2, w3⟩
          · refine .inl ⟨by omega, by omega, fun j h1 h2 => ?_⟩
            rcases Nat.lt_or_ge j place.val with h3 | h3
            · exact w3 j h1 h3
            · rwa [show j = place.val by omega]
          · refine .inr ⟨by omega, w2, fun j h2 => ?_⟩
            rcases Nat.lt_or_ge j place.val with h3 | h3
            · exact w3 j h3
            · rwa [show j = place.val by omega]
        · rename_i e
          refine ⟨by omega, ?_, by omega⟩
          rcases way with ⟨w1, w2, w3⟩ | ⟨w1, w2, w3⟩
          · refine .inr ⟨by omega, fun j h1 h2 => ?_, fun j h2 => absurd h2 (by omega)⟩
            rcases Nat.lt_or_ge j place.val with h3 | h3
            · exact w3 j h1 h3
            · rwa [show j = place.val by omega]
          · omega
    · have none : left.val = 0 := by scalar_tac
      simp only [more, ite_false, spec_ok]
      refine ⟨fun h => absurd h (by omega), fun _ i hi => ?_⟩
      rcases way with ⟨w1, w2, w3⟩ | ⟨w1, w2, w3⟩
      · omega
      · rcases Nat.lt_or_ge i start.val with h | h
        · exact w3 i (by omega)
        · exact w2 i h hi
  · exact ⟨hs, .inl ⟨Nat.le_refl _, rfl, fun i h1 h2 => absurd h2 (by dsimp only; omega)⟩⟩

theorem untaken_spec (t : QueryIds N W) (now : Std.U64) (first : Std.Usize) (taken : Nat → Prop)
    (some : 0 < t.slots.val.length)
    (ht : ∀ i (h : i < t.slots.val.length), taken i ↔ (t.slots.val[i]).shown.isTaken now.val) :
    t.untaken cp eq now first ⦃ r =>
      (r.val < t.slots.val.length → ¬ taken r.val ∧
        (first.val < t.slots.val.length → ¬ taken first.val → r.val = first.val)) ∧
      (t.slots.val.length ≤ r.val → ∀ i < t.slots.val.length, taken i) ⦄ := by
  unfold QueryIds.untaken
  have hlen : (alloc.vec.Vec.len t.slots).val = t.slots.val.length := by simp
  generalize alloc.vec.Vec.len t.slots = places at hlen
  dsimp only
  apply spec_bind (Pₘ := fun p : Std.Usize => p.val = if first.val < places.val then first.val else 0)
  · by_cases e : first < places
    · have : first.val < places.val := by scalar_tac
      simp [e, this]
    · have : ¬ first.val < places.val := by scalar_tac
      simp [e, this]
  intro start hstart
  apply spec_bind (untaken_loop_spec cp eq t now places start taken hlen (by split at hstart <;> omega) ht)
  rintro ⟨place, left⟩ ⟨h1, h2⟩
  simp only at h1 h2 ⊢
  by_cases more : left > 0#usize
  · obtain ⟨i1, i2, i3⟩ := h1 (by scalar_tac)
    simp only [more, ite_true, uncurry_apply_pair, spec_ok]
    refine ⟨fun _ => ⟨i2, fun h3 h4 => ?_⟩, fun h => absurd h (by omega)⟩
    rw [ite_eq_left_of_eq_true _ _ (by simp [hlen, h3])] at hstart
    rw [← hstart] at h4 ⊢
    exact i3 h4
  · simp only [more, ite_false, uncurry_apply_pair, spec_ok]
    exact ⟨fun h => absurd h (by omega), fun _ i hi => h2 (by scalar_tac) i (by omega)⟩

end bitmagnet_query_ids
