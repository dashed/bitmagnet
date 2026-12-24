module
public import RoutingTree.Translated
public import Aeneas
/-! Arrays of two, which a branch has two of: its children and their counts. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP

namespace bitmagnet_routing_tree

variable {α : Type}

def pair (z o : α) : Array α 2#usize := Array.make 2#usize [z, o]

@[simp] theorem pair_val (z o : α) : (pair z o).val = [z, o] := by simp [pair]

theorem eq_pair (c : Array α 2#usize) : ∃ z o, c = pair z o := by
  have h : c.val.length = 2 := by simp
  match hc : c.val, h with
  | [z, o], _ => exact ⟨z, o, by rw [Std.Array.eq_iff]; simp [hc]⟩

/-- The child that a bit points to. -/
abbrev side (b : Bool) : Usize := core.convert.num.FromUsizeBool.from b

theorem side_val (b : Bool) : (side b).val = if b then 1 else 0 := by
  cases b <;> simp [side, core.convert.num.FromUsizeBool.from]

theorem index_pair (z o : α) (b : Bool) :
    Array.index_usize (pair z o) (side b) = ok (if b then o else z) := by
  unfold Array.index_usize
  rw [Array.getElem?_Usize_eq, side_val]
  cases b <;> simp

theorem index_zero (z o : α) : Array.index_usize (pair z o) 0#usize = ok z := index_pair z o false
theorem index_one (z o : α) : Array.index_usize (pair z o) 1#usize = ok o := index_pair z o true

theorem set_pair (z o x : α) (b : Bool) :
    (pair z o).set (side b) x = if b then pair z x else pair x o := by
  rw [Std.Array.eq_iff]
  rw [Array.set_val_eq, side_val]
  cases b <;> simp

theorem update_pair (z o x : α) (b : Bool) :
    Array.update (pair z o) (side b) x = ok (if b then pair z x else pair x o) := by
  have : Array.update (pair z o) (side b) x = ok ((pair z o).set (side b) x) := by
    have h : (pair z o)[side b]? = some (if b then o else z) := by
      rw [Array.getElem?_Usize_eq, side_val]; cases b <;> simp
    unfold Array.update
    split
    · rename_i h'; rw [h] at h'; contradiction
    · rfl
  rw [this, set_pair]

theorem index_mut_pair (z o : α) (b : Bool) :
    Array.index_mut_usize (pair z o) (side b) =
      ok (if b then o else z, fun x => if b then pair z x else pair x o) := by
  unfold Array.index_mut_usize
  simp only [index_pair, bind_tc_eq, bind_ok]
  congr 2
  funext x
  exact set_pair z o x b

end bitmagnet_routing_tree
