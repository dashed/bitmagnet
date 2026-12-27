module
public import Unchanged.Proof.Start
/-!
# Only a torrent that is still what was read is written

`bitmagnet_unchanged` is the Rust crate, translated by Aeneas. `f x ⦃ r => P r ⦄` says that the call `f x`
ends, without a panic and without an overflow, and that its result has the property `P`.

A transaction begins with the torrents that it wants to write, `all`, each with the version that was read. In each
round it locks what it can, reads what is there, and asks `after`. `Reached all hold r` says that such a transaction can
come to the state `r`, whatever others do to the rows in the meantime: `locked` and `current` are any lists.

**What is not said here.** That a row which the transaction says is locked can't be written by others, and that what it
reads is what is there, is up to PostgreSQL. What follows from both is in
`bitmagnet-lean/Bitmagnet/Blocking/Versions.lean`.
-/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet

namespace bitmagnet_unchanged

/-- The states that a transaction can come to. -/
inductive Reached (all : alloc.vec.Vec (RawHash × Version)) (hold : Hold) : Rounds → Prop where
  | begins {r : Rounds} : Rounds.new all hold = ok r → Reached all hold r
  | goes_on {r next : Rounds} {locked current : Slice (RawHash × Version)} :
      Reached all hold r → r.after locked current = ok (.GiveBack next) → Reached all hold next

variable {all : alloc.vec.Vec (RawHash × Version)} {hold : Hold} {r : Rounds}

/-- What a call that ends has as its result has the property that its specification names. -/
private theorem of_spec {α : Type} {f : Result α} {P : α → Prop} {x : α} (h : f ⦃ y => P y ⦄) (is : f = ok x) : P x := by
  rw [is] at h; exact (spec_ok x).1 h

/-- What holds in every state. -/
structure Rounds.Sound (r : Rounds) (all : alloc.vec.Vec (RawHash × Version)) (hold : Hold) : Prop where
  fine : r.Fine
  same : r.hold = hold ∧ r.read = all
  accounts : (r.means.left.map Prod.fst ++ r.changed.val ++ r.gone.val).Perm
    ((Unchanged.once (meaning all.val)).map Prod.fst)
  was_read : r.means.left ⊆ meaning all.val

private theorem sound (h : Reached all hold r) : r.Sound all hold := by
  induction h with
  | begins is =>
    obtain ⟨fine, rfl, rfl, means⟩ := of_spec (new_spec all hold) is
    have c := congrArg Unchanged.Rounds.changed means
    have g := congrArg Unchanged.Rounds.gone means
    simp only [Rounds.means, Unchanged.begin] at c g
    refine ⟨fine, ⟨rfl, rfl⟩, ?_, ?_⟩
    · rw [means, c, g]; simp [Unchanged.begin]
    · rw [means]; exact Unchanged.once_subset _
  | @goes_on r next locked current _ is ih =>
    obtain ⟨means, on⟩ := of_spec (after_spec ih.fine locked current) is
    obtain ⟨fine, h, a⟩ := on next rfl
    refine ⟨fine, ⟨h.trans ih.same.1, a.trans ih.same.2⟩, ?_, ?_⟩
    · have p := Unchanged.all_after (hold := r.hold.means) (r := r.means) (locked := meaning locked.val)
        (now := meaning current.val)
      rw [← means] at p
      exact p.trans ih.accounts
    · refine List.Subset.trans ?_ ih.was_read
      simp only [Next.means, after_eq] at means
      split at means
      · cases means
      · have := congrArg Unchanged.Rounds.left (Unchanged.Next.giveBack.inj means)
        rw [this]; exact List.filter_sublist.subset

/-! ## 1. It is what the specification says -/

/-- The torrents to ask for are those that nothing is decided about. -/
theorem it_asks_for_those_that_are_left (h : Reached all hold r) :
    r.asks ⦃ l => l.val = r.means.left.map Prod.fst ⦄ := asks_spec (sound h).fine

/-- **Every round** gives the answer of the specification, for any locks and any rows. -/
theorem every_round (h : Reached all hold r) (locked current : Slice (RawHash × Version)) :
    r.after locked current ⦃ n =>
      n.means = Unchanged.after hold.means r.means (meaning locked.val) (meaning current.val) ⦄ := by
  have s := sound h
  rw [← s.same.1]
  exact spec_mono (after_spec s.fine locked current) fun n h => h.1

/-! ## 2. Only what was read is written -/

/-- **A torrent that a transaction may write was read with the version that it has now,** and the transaction has
locked it with that version: its own row and those of its contents, and its hint too if it is deleted. -/
theorem only_what_was_read_is_written (h : Reached all hold r) (locked current : Slice (RawHash × Version)) :
    r.after locked current ⦃ n => ∀ held, n = .Keep held → ∀ x ∈ held.unchanged.val,
      ∃ read, (x, read) ∈ meaning all.val ∧ Unchanged.version (meaning current.val) x = some read ∧
        ∃ v, Unchanged.version (meaning locked.val) x = some v ∧ hold.means.Covers v read ⦄ := by
  apply spec_mono (every_round h locked current)
  rintro n means held rfl x hx
  obtain ⟨read, left, now, l⟩ := Unchanged.held_is_what_was_read means.symm hx
  exact ⟨read, (sound h).was_read left, now, l⟩

/-! ## 3. Nothing is lost -/

/-- **In the end each torrent is in one list, once:** it is held, or it had changed, or it is gone. -/
theorem nothing_is_lost (h : Reached all hold r) (locked current : Slice (RawHash × Version)) :
    r.after locked current ⦃ n => ∀ held, n = .Keep held →
      (held.unchanged.val ++ held.changed.val ++ held.gone.val).Nodup ∧
        ∀ x, x ∈ held.unchanged.val ++ held.changed.val ++ held.gone.val ↔ x ∈ all.val.map Prod.fst ⦄ := by
  apply spec_mono (every_round h locked current)
  rintro n means held rfl
  have p := Unchanged.all_after (hold := hold.means) (r := r.means) (locked := meaning locked.val)
    (now := meaning current.val)
  rw [← means] at p
  have p := p.trans (sound h).accounts
  refine ⟨p.symm.nodup (Unchanged.nodup_once _), fun x => (p.mem_iff (a := x)).trans ?_⟩
  rw [Unchanged.mem_once, meaning, List.map_map]; rfl

/-- The same if there was nothing left to ask for. Then nothing is held. -/
theorem nothing_is_lost_without_a_lock (h : Reached all hold r) (none : r.means.left = []) :
    r.none_left ⦃ held => held.unchanged.val = [] ∧ (held.changed.val ++ held.gone.val).Nodup ∧
      ∀ x, x ∈ held.changed.val ++ held.gone.val ↔ x ∈ all.val.map Prod.fst ⦄ := by
  have p := (sound h).accounts
  rw [none] at p
  unfold Rounds.none_left
  refine (spec_ok _).2 ⟨by simp, p.symm.nodup (Unchanged.nodup_once _), fun x => (p.mem_iff (a := x)).trans ?_⟩
  rw [Unchanged.mem_once, meaning, List.map_map]; rfl

/-! ## 4. It ends -/

/-- **Each time that it asks again it is about fewer torrents.** So there are at most as many rounds as torrents,
whatever others do. -/
theorem fewer_each_time (h : Reached all hold r) (locked current : Slice (RawHash × Version)) :
    r.after locked current ⦃ n => ∀ next, n = .GiveBack next →
      next.means.left.length < r.means.left.length ⦄ := by
  apply spec_mono (every_round h locked current)
  rintro n means next rfl
  exact Unchanged.fewer_left means.symm

/-! ## 5. It doesn't refuse too much -/

/-- **If nobody has touched the torrents, all of them are held** after the first round. -/
theorem what_is_fine_goes_through (h : Reached all hold r) (locked current : Slice (RawHash × Version))
    (fine : ∀ x ∈ r.means.left, Unchanged.verdict hold.means x.2 (Unchanged.version (meaning locked.val) x.1)
      (Unchanged.version (meaning current.val) x.1) = .unchanged) :
    r.after locked current ⦃ n => n.means = .keep (r.means.left.map Prod.fst) r.changed.val r.gone.val ⦄ := by
  apply spec_mono (every_round h locked current)
  rintro n means
  rw [means, Unchanged.what_is_fine_goes_through fine]
  rfl

end bitmagnet_unchanged
