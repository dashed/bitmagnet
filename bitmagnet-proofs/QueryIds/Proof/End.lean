module
public import QueryIds.Proof.Calls
/-! The end of a query. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet

namespace bitmagnet_query_ids

variable {N W : Type}
variable (cp : core.marker.Copy N) (eq : core.cmp.PartialEq N N)

variable [DecidableEq N] {last : Nat} {t : QueryIds N W} {l : Queries.Log N W}

/-- Whoever has the ticket of an open query ends that one and no other. -/
theorem end_spec (h : Shows last t l) {number : Nat} {q : Queries.Query N W}
    (hq : Queries.Log.openOne l number = some q) (k : Ticket) (hk : k.id.val = q.id) (rest : Option Std.U64) :
    t.end cp eq k rest ⦃ t' =>
      Shows last t' (Queries.Log.after l (.finish number (rest.map (·.val))) .ended) ⦄ := by
  unfold QueryIds.end
  have hlen := h.length
  have inside : q.id ≤ last := h.sound.ids q (h.sound.openOne_iff.1 hq).1
  apply spec_bind (UScalar.cast_inBounds_spec .Usize k.id (by scalar_tac))
  intro place hplace
  dsimp only
  have hv : (alloc.vec.Vec.len t.slots).val = t.slots.val.length := by simp
  generalize alloc.vec.Vec.len t.slots = n at hv
  have there : ¬ place ≥ n := by scalar_tac
  have lt : place.val < t.slots.val.length := by omega
  have sound : Queries.Log.Sound last (Queries.Log.after l (.finish number (rest.map (·.val))) .ended) :=
    h.sound.after (by simp [Queries.Log.allows, hq])
  simp only [there, ite_false]
  apply spec_bind (index_mut_spec _ _ lt)
  rintro ⟨s, back⟩ ⟨rfl, rfl⟩
  simp only [core.mem.replace, uncurry_apply_pair]
  have hs := h.slots _ lt
  rw [show Queries.Log.slot l place.val = _ by
    rw [hplace, hk, Queries.Log.slot_of_openOne h.sound hq]] at hs
  have done : ∀ (asked : N) (s : Slot N W), asked = q.node →
      s = (match rest with | none => .Free | some r => .Resting asked r) →
      ∀ v : alloc.vec.Vec (Slot N W), v.val = t.slots.val.set place.val s →
      Shows last { slots := v } (Queries.Log.after l (.finish number (rest.map (·.val))) .ended) := by
    rintro asked s rfl rfl v hv
    refine h.set sound hv fun j => ?_
    rw [Queries.Log.slot_after_ended h.sound hq, hplace, hk]
    cases rest <;> rfl
  generalize t.slots.val[place.val] = old at hs
  have fits : ∀ s, place.val < (t.slots.set place s).val.length := fun s => by simpa using lt
  cases old with
  | Free => split at hs <;> cases hs
  | Resting => split at hs <;> cases hs
  | Waiting asked way =>
    have e : asked = q.node := by split at hs <;> cases hs; rfl
    cases rest <;>
    · simp only [bind_ok, uncurry_apply_pair]
      apply spec_bind (index_mut_spec _ _ (fits _))
      rintro ⟨s, back⟩ ⟨-, rfl⟩
      simp only [uncurry_apply_pair, spec_ok]
      exact done asked _ e rfl _ (by simp [List.set_set])
  | Answered asked =>
    have e : asked = q.node := by split at hs <;> cases hs; rfl
    cases rest <;>
    · simp only [bind_ok, uncurry_apply_pair]
      apply spec_bind (index_mut_spec _ _ (fits _))
      rintro ⟨s, back⟩ ⟨-, rfl⟩
      simp only [uncurry_apply_pair, spec_ok]
      exact done asked _ e rfl _ (by simp [List.set_set])

end bitmagnet_query_ids
