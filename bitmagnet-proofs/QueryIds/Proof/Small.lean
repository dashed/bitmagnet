module
public import QueryIds.Proof.End
public import QueryIds.Proof.Time
public import Mathlib.Data.List.Nodup
/-! What the code says about its slots without changing them. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet

namespace Bitmagnet.Queries

variable {Node Way : Type}

def Slot.isOpen : Slot Node Way → Bool
  | .waiting .. => true
  | .answered _ => true
  | _ => false

namespace Log

variable {last : Nat} {l : Log Node Way}

theorem slot_isOpen (h : Sound last l) (id : Nat) :
    (l.slot id).isOpen = true ↔ ∃ q ∈ l, q.id = id ∧ q.isOpen = true := by
  constructor
  · intro e
    unfold slot at e
    cases hq : l.latest id with
    | none => simp [hq, Slot.isOpen] at e
    | some q =>
      obtain ⟨mem, same⟩ := latest_mem hq
      refine ⟨q, mem, same, ?_⟩
      simp only [hq, Option.map_some, Option.getD_some, Query.slot] at e
      cases ho : q.ended with
      | none => simp [Query.isOpen, ho]
      | some rest => cases rest <;> simp [ho, Slot.ended, Slot.isOpen] at e
  · rintro ⟨q, mem, rfl, ho⟩
    rw [slot_open (h.open_is_latest q mem ho) ho]
    split <;> rfl

/-- As many slots are open as queries. -/
theorem count_slots (h : Sound last l) :
    ((List.range (last + 1)).filter fun i => (l.slot i).isOpen).length = (l.filter (·.isOpen)).length := by
  have nodup : ((l.filter (·.isOpen)).map (·.id)).Nodup := by
    refine List.Nodup.map_on ?_ ((List.Nodup.of_map _ h.nodup).filter _)
    intro p hp q hq e
    simp only [List.mem_filter] at hp hq
    exact h.one_open hp.1 hq.1 hp.2 hq.2 e
  have same : ((List.range (last + 1)).filter fun i => (l.slot i).isOpen).Perm
      ((l.filter (·.isOpen)).map (·.id)) := by
    refine (List.perm_ext_iff_of_nodup (List.nodup_range.filter _) nodup).2 fun i => ?_
    simp only [List.mem_filter, List.mem_range, List.mem_map, slot_isOpen h]
    constructor
    · rintro ⟨_, q, mem, e, ho⟩
      exact ⟨q, ⟨mem, ho⟩, e⟩
    · rintro ⟨q, ⟨mem, ho⟩, e⟩
      have := h.ids q mem
      exact ⟨by omega, q, mem, e, ho⟩
  simpa using same.length_eq

end Log

end Bitmagnet.Queries

namespace bitmagnet_query_ids

variable {N W : Type}
variable (cp : core.marker.Copy N) (eq : core.cmp.PartialEq N N)
variable {last : Nat} {t : QueryIds N W} {l : Queries.Log N W}

theorem is_taken_spec (h : Shows last t l) (now : Std.U64) (id : Std.U16) :
    t.is_taken cp eq now id ⦃ b => b = true ↔ Queries.Log.isTaken l now.val id.val ⦄ := by
  unfold QueryIds.is_taken
  have hlen := h.length
  apply spec_bind (UScalar.cast_inBounds_spec .Usize id (by scalar_tac))
  intro place hplace
  dsimp only
  have hv : (alloc.vec.Vec.len t.slots).val = t.slots.val.length := by simp
  generalize alloc.vec.Vec.len t.slots = n at hv
  by_cases there : place < n
  · have lt : place.val < t.slots.val.length := by scalar_tac
    simp only [there, ite_true]
    apply spec_mono (has_taken_spec cp eq t place now lt)
    intro b hb
    rw [hb, ← h.taken now place.val lt, hplace]
  · have gt : last < id.val := by scalar_tac
    simp only [there, ite_false, spec_ok, Bool.false_eq_true, false_iff]
    rw [Queries.Log.isTaken_iff, slot_beyond h.sound gt]
    exact fun no => no

theorem has_open_spec (h : Shows last t l) (place : Std.Usize) (lt : place.val < t.slots.val.length) :
    t.has_open cp eq place ⦃ b => b = (Queries.Log.slot l place.val).isOpen ⦄ := by
  unfold QueryIds.has_open
  apply spec_bind (index_spec _ _ lt)
  rintro s rfl
  rw [← h.slots place.val lt]
  cases t.slots.val[place.val] <;> simp [Slot.shown, Queries.Slot.isOpen]

theorem is_open_spec (h : Shows last t l) (id : Std.U16) :
    t.is_open cp eq id ⦃ b => b = true ↔ ∃ q ∈ l, q.id = id.val ∧ q.isOpen = true ⦄ := by
  unfold QueryIds.is_open
  have hlen := h.length
  apply spec_bind (UScalar.cast_inBounds_spec .Usize id (by scalar_tac))
  intro place hplace
  dsimp only
  have hv : (alloc.vec.Vec.len t.slots).val = t.slots.val.length := by simp
  generalize alloc.vec.Vec.len t.slots = n at hv
  by_cases there : place < n
  · have lt : place.val < t.slots.val.length := by scalar_tac
    simp only [there, ite_true]
    apply spec_mono (has_open_spec cp eq h place lt)
    rintro b rfl
    rw [hplace, Queries.Log.slot_isOpen h.sound]
  · have gt : last < id.val := by scalar_tac
    simp only [there, ite_false, spec_ok, Bool.false_eq_true, false_iff]
    rintro ⟨q, mem, e, -⟩
    have := h.sound.ids q mem
    omega

theorem count_open_spec (h : Shows last t l) :
    t.count_open cp eq ⦃ n => n.val = (l.filter (·.isOpen)).length ⦄ := by
  unfold QueryIds.count_open QueryIds.count_open_loop
  have hv : (alloc.vec.Vec.len t.slots).val = t.slots.val.length := by simp
  let counted (i : Nat) := ((List.range i).filter fun i => (Queries.Log.slot l i).isOpen).length
  have next (i : Nat) : counted (i + 1) = counted i + if (Queries.Log.slot l i).isOpen then 1 else 0 := by
    simp only [counted, List.range_succ, List.filter_append, List.length_append]
    cases e : (Queries.Log.slot l i).isOpen <;> simp [e]
  have most (i : Nat) : counted i ≤ i := (List.length_filter_le _ _).trans (by simp)
  apply loop.spec_decr_nat (fun s => t.slots.val.length - s.2.val)
    (fun s => s.2.val ≤ t.slots.val.length ∧ s.1.val = counted s.2.val)
  · rintro ⟨n, place⟩ ⟨inside, sum⟩
    simp only at inside sum ⊢
    unfold QueryIds.count_open_loop.body
    generalize alloc.vec.Vec.len t.slots = places at hv
    dsimp only
    have := most place.val
    by_cases more : place < places
    · have lt : place.val < t.slots.val.length := by scalar_tac
      simp only [more, ite_true]
      apply spec_bind (has_open_spec cp eq h place lt)
      intro b hb
      have := next place.val
      rw [← hb] at this
      apply spec_bind (Pₘ := fun m : Std.Usize => m.val = counted (place.val + 1))
      · cases b
        · simp only [Bool.false_eq_true, ite_false, spec_ok] at this ⊢
          omega
        · simp only [ite_true] at this ⊢
          apply spec_mono (UScalar.add_spec (x := n) (y := 1#usize) (by scalar_tac))
          intro m hm
          rw [hm, this, sum]; rfl
      intro m hm
      apply spec_bind (UScalar.add_spec (x := place) (y := 1#usize) (by scalar_tac))
      intro place' hp
      have hp : place'.val = place.val + 1 := by rw [hp]; rfl
      simp only [spec_ok]
      exact ⟨⟨by omega, by rw [hm, hp]⟩, by omega⟩
    · have all : place.val = last + 1 := by have := h.length; scalar_tac
      simp only [more, ite_false, spec_ok]
      rw [sum, all]
      exact Queries.Log.count_slots h.sound
  · exact ⟨by simp, by simp [counted]⟩

end bitmagnet_query_ids
