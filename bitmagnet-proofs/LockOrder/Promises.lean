module
public import LockOrder.Proof.Circle
public import LockOrder.Proof.Rank
import Mathlib.Data.Fintype.Card
import Mathlib.Order.WellFounded
/-!
# Nobody waits in a circle

`bitmagnet_lock_order` is the Rust crate, translated by Aeneas: the kinds of locks, and which may be waited for after
which. `Lock.Before a b` says that the code answers yes to `a.may_wait_for(b)`.

`Reachable` are any number of programs, after any number of steps. `Step`, in `Spec.lean`, is all that is asked of
them, and `bitmagnet_db::Write` is made so that a program can't do anything else. That is not proven.
-/

@[expose] public section

open Aeneas Aeneas.Std Result
open LockOrder (Program Reachable Strict Waits InACircle)

namespace bitmagnet_lock_order

/-- The code always answers. -/
theorem may_wait_for_answers (a b : Lock) : ∃ answer, a.may_wait_for b = ok answer := by
  obtain ⟨_, ha⟩ := a.has_rank
  obtain ⟨_, hb⟩ := b.has_rank
  exact ⟨_, Lock.may_wait_for_spec ha hb⟩

/-- Of two kinds, one comes before the other, and only one. No kind comes before itself. -/
theorem one_comes_first (a b : Lock) :
    (a.Before b ∧ ¬b.Before a ∧ a ≠ b) ∨ (b.Before a ∧ ¬a.Before b ∧ a ≠ b) ∨ (a = b ∧ ¬a.Before b) := by
  have one : a.Before b ∨ b.Before a ∨ a = b := by
    cases a <;> cases b <;> simp [Lock.Before, Lock.may_wait_for, Lock.rank]
  have not {a b : Lock} (h : a.Before b) : ¬b.Before a ∧ a ≠ b :=
    ⟨fun back => Lock.strict.irrefl _ (Lock.strict.trans h back), fun same => Lock.strict.irrefl _ (same ▸ h)⟩
  rcases one with h | h | rfl
  · exact .inl ⟨h, not h⟩
  · exact .inr (.inl ⟨h, (not h).1, (not h).2.symm⟩)
  · exact .inr (.inr ⟨rfl, Lock.strict.irrefl _⟩)

/-- **`Lock::ALL` is the order:** it has every kind, and each one before those that come after it. The models are
compared with this list. -/
theorem all_is_the_order : (∀ kind, kind ∈ Lock.ALL.val) ∧ Lock.ALL.val.Pairwise Lock.Before := by
  unfold Lock.ALL
  refine ⟨fun kind => ?_, ?_⟩
  · cases kind <;> simp [Array.make]
  · simp [Array.make, Lock.Before, Lock.may_wait_for, Lock.rank]

section

variable {Key P : Type} {less : Key → Key → Prop} (keys : Strict less) {s : P → Program Lock Key}
  (h : Reachable Lock.Before less s) (queue : LockOrder.Lock Lock Key → P → Nat)
include keys h

/-- **Nobody ever waits for itself, not even through others.** So PostgreSQL has no deadlock to end among these
programs, and there is none that it can't see either. This holds for any number of programs and of locks, for any
order of the keys, and whoever is first in the queue of a lock. -/
theorem no_circle (p : P) : ¬InACircle queue s p :=
  h.no_circle Lock.strict keys

/-- **Somebody can always go on:** of finitely many programs, there is one that waits for nobody. -/
theorem somebody_waits_for_nobody [Finite P] [Nonempty P] : ∃ p, ∀ q, ¬Waits queue s p q := by
  let behind : P → P → Prop := fun q p => Relation.TransGen (Waits queue s) p q
  have : IsTrans P behind := ⟨fun _ _ _ a b => b.trans a⟩
  have : Std.Irrefl behind := ⟨fun p => no_circle keys h queue p⟩
  obtain ⟨p, _, first⟩ := (Finite.wellFounded_of_trans_of_irrefl behind).has_min Set.univ Set.univ_nonempty
  exact ⟨p, fun q waits => first q trivial (.single waits)⟩

end

/-- What the theorems are about does happen: here one program waits for another one. -/
theorem somebody_can_wait :
    ∃ s : Bool → Program Lock Nat, Reachable Lock.Before (· < ·) s ∧ Waits (fun _ _ => 0) s true false := by
  let want : Program Lock Nat := { place := some Lock.Torrents, asks := [⟨Lock.Torrents, 1⟩] }
  let got : Program Lock Nat := { place := some Lock.Torrents, held := [⟨Lock.Torrents, 1⟩] }
  have ask : LockOrder.Step Lock.Before (· < ·) {} want :=
    LockOrder.Step.ask (p := ({} : Program Lock Nat)) (kind := Lock.Torrents) (keys := [1]) rfl (by simp) (by simp)
  have get : LockOrder.Step Lock.Before (· < ·) want got :=
    LockOrder.Step.get (p := want) (l := ⟨Lock.Torrents, 1⟩) (rest := []) rfl
  have asked : Reachable Lock.Before (· < ·) (fun p : Bool => bif p then ({} : Program Lock Nat) else want) :=
    .step (s := fun _ => {}) false .start ask (by simp)
  have held : Reachable Lock.Before (· < ·) (fun p : Bool => bif p then ({} : Program Lock Nat) else got) :=
    .step false asked get (by simp)
  have both : Reachable Lock.Before (· < ·) (fun p : Bool => bif p then want else got) :=
    .step true held ask (by simp)
  exact ⟨_, both, ⟨Lock.Torrents, 1⟩, rfl, .inl (.head _)⟩

end bitmagnet_lock_order
