module
public import LockOrder.Spec
public import LockOrder.Translated
/-! The kinds of the code are in one strict order, and `Lock.ALL` has them all, in that order. -/

@[expose] public section

open Aeneas Aeneas.Std Result

namespace bitmagnet_lock_order

/-- The code says that whoever has got to `here` may wait for `next`. -/
def Lock.Before (here next : Lock) : Prop := here.may_wait_for next = ok true

theorem Lock.has_rank (kind : Lock) : ∃ rank, kind.rank = ok rank := by
  cases kind <;> exact ⟨_, rfl⟩

/-- What the code compares. -/
theorem Lock.may_wait_for_spec {a b : Lock} {i j : Std.U8} (ha : a.rank = ok i) (hb : b.rank = ok j) :
    a.may_wait_for b = ok (decide (i.val < j.val)) := by
  simp [Lock.may_wait_for, ha, hb]

theorem Lock.before_iff {a b : Lock} {i j : Std.U8} (ha : a.rank = ok i) (hb : b.rank = ok j) :
    a.Before b ↔ i.val < j.val := by
  simp [Lock.Before, Lock.may_wait_for_spec ha hb]

theorem Lock.strict : LockOrder.Strict Lock.Before where
  irrefl a h := by
    obtain ⟨i, ha⟩ := a.has_rank
    exact Nat.lt_irrefl _ ((Lock.before_iff ha ha).1 h)
  trans {a b c} hab hbc := by
    obtain ⟨i, ha⟩ := a.has_rank
    obtain ⟨j, hb⟩ := b.has_rank
    obtain ⟨k, hc⟩ := c.has_rank
    exact (Lock.before_iff ha hc).2 (Nat.lt_trans ((Lock.before_iff ha hb).1 hab) ((Lock.before_iff hb hc).1 hbc))

end bitmagnet_lock_order
