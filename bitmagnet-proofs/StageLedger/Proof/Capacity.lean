module
public import StageLedger.Proof.Path
/-! An item still in the stage occupies part of one place, even before its batch starts. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet.Stage Bitmagnet.Stage.Stage

namespace bitmagnet_stage_ledger

variable {limit full : Nat} {s : Stage} {c : Call} {calls : List Call}

private def inBatch (bs : List (Nat × Batch)) : Item → Bool
  | .atWork b => decide (b ∈ bs.map Prod.fst)
  | _ => false

private theorem one_more (xs : List Item) (x : Nat × Batch) (bs : List (Nat × Batch)) :
    xs.countP (inBatch (x :: bs)) ≤ xs.count (.atWork x.1) + xs.countP (inBatch bs) := by
  induction xs with
  | nil => simp
  | cons y ys ih =>
    cases y with
    | atWork b =>
      by_cases h : b = x.1
      · subst b
        simp [List.countP_cons, inBatch]
        omega
      · have eq : inBatch (x :: bs) (.atWork b) = inBatch bs (.atWork b) := by simp [inBatch, h]
        simp only [List.countP_cons, eq]
        simp [h]
        omega
    | _ => simp [inBatch, ih]

private theorem at_work (h : Kept limit full calls s) :
    s.items.countP Item.isAtWork ≤ s.batches.length * full := by
  have within (bs : List (Nat × Batch)) : s.items.countP (inBatch bs) ≤ bs.length * full := by
    induction bs with
    | nil =>
      have : inBatch [] = fun _ => false := by funext x; cases x <;> simp [inBatch]
      simp [this]
    | cons x bs ih =>
      rw [List.length_cons, Nat.succ_mul, Nat.add_comm]
      exact Nat.le_trans (one_more _ _ _) (Nat.add_le_add (h.batch _) ih)
  apply Nat.le_trans _ (within s.batches)
  apply List.countP_mono_left
  intro x hx p
  cases x with
  | atWork b =>
    simp only [inBatch, decide_eq_true_eq]
    by_contra hb
    have none : s.batch b = none := lookup_none_iff.2 fun z hz eq => hb (List.mem_map.2 ⟨z, hz, eq⟩)
    have seen := List.count_pos_iff.mpr hx
    rw [h.sound.noItems b none] at seen
    omega
  | _ => cases p

private theorem no_new_batch {b : Nat} (hc : c.batch = some b) :
    (s.step limit full c.step).2.batches.length ≤ s.batches.length := by
  cases c with
  | take | start | taskEnded | nobodySends | isDue | timeIsUp | close => cases hc
  | finish =>
    simp only [Call.step, step]
    split
    · exact Nat.le_refl _
    · exact List.length_filter_le _ _
  | _ =>
    simp only [Call.step, step]
    split <;> first | simp [put] | (split <;> exact Nat.le_refl _)

/-- Filling takes a place too. The full loop can still drain a closed queue, without filling a batch. -/
private theorem room_to_fill (h : Path limit full {} calls s) :
    0 < s.items.count .filling → s.batches.length < limit := by
  induction h with
  | new => simp
  | @task calls s b c _ hc ih =>
    rw [(task_step (limit := limit) (full := full) hc s).1]
    exact fun h => Nat.lt_of_le_of_lt (no_new_batch hc) (ih h)
  | @loop calls s c prev m ih =>
    cases c with
    | find | handOn | leave | pass | act | hasActed | holdBack | goOn | onlyHandsOn | finish => exact m.elim
    | take =>
      cases hc : s.isClosed with
      | true => simpa [Call.step, step, hc] using ih
      | false =>
        have g := m.2.resolve_left (by simp [hc])
        simp [Call.step, step, hc, g.2.1]
    | start => simp [Call.step, step, show s.Starts limit full from m, filling_new]
    | close => simp [Call.step, step, filling_closed]
    | taskEnded => simp only [Call.step, step]; split <;> exact ih
    | nobodySends | isDue | timeIsUp => exact ih

theorem held_in_places (h : Path limit full {} calls s) :
    s.items.count .filling + s.items.countP Item.isAtWork ≤ limit * full := by
  have k := kept h
  have work := at_work k
  by_cases f : 0 < s.items.count .filling
  · have one := Nat.mul_le_mul_right full (room_to_fill h f)
    rw [Nat.succ_mul, Nat.add_comm] at one
    exact Nat.le_trans (Nat.add_le_add k.filling work) one
  · have := Nat.le_trans work (Nat.mul_le_mul_right full k.sound.room)
    omega

end bitmagnet_stage_ledger
