module
public import Unchanged.Spec
/-! What follows from the specification, whatever code there is. -/

@[expose] public section

namespace Bitmagnet.Unchanged

variable {Hash Text : Type} [DecidableEq Hash] [DecidableEq Text]
variable {hold : Hold} {r : Rounds Hash Text} {locked now : List (Hash × Version Text)}

theorem verdict_unchanged {read : Version Text} {l n : Option (Version Text)} :
    verdict hold read l n = .unchanged ↔ n = some read ∧ ∃ v, l = some v ∧ hold.Covers v read := by
  cases n with
  | none => simp [verdict]
  | some n => cases l with
    | none => simp [verdict]
    | some l =>
      simp only [verdict]
      split
      · rename_i h; obtain ⟨rfl, h⟩ := h; simp [h]
      · rename_i h
        simp only [reduceCtorEq, false_iff, not_and, Option.some.injEq, exists_eq_left']
        rintro rfl c; exact h ⟨rfl, c⟩

theorem verdict_gone {read : Version Text} {l n : Option (Version Text)} :
    verdict hold read l n = .gone ↔ n = none := by
  cases n with
  | none => simp [verdict]
  | some n => cases l with
    | none => simp [verdict]
    | some l => simp only [verdict]; split <;> simp

/-- A list, sorted by an answer with three values. -/
theorem three_parts {α : Type} (f : α → Found) (l : List α) :
    ((l.filter fun x => f x = .unchanged) ++ (l.filter fun x => f x = .changed) ++
      (l.filter fun x => f x = .gone)).Perm l := by
  induction l with
  | nil => simp
  | cons x l ih =>
    cases h : f x <;> simp only [List.filter_cons, h, decide_true, reduceCtorEq, decide_false, ite_true,
      Bool.false_eq_true, ite_false, List.cons_append]
    · exact ih.cons x
    · rw [List.append_assoc, List.cons_append]
      rw [List.append_assoc] at ih
      exact List.perm_middle.trans (ih.cons x)
    · exact List.perm_middle.trans (ih.cons x)

/-- All torrents that a list of answers is about. -/
def Next.all : Next Hash Text → List Hash
  | .keep unchanged changed gone => unchanged ++ changed ++ gone
  | .giveBack r => r.left.map Prod.fst ++ r.changed ++ r.gone

/-- **Each torrent is in one of the lists, once for each time it was there.** -/
theorem all_after : (after hold r locked now).all.Perm (r.left.map Prod.fst ++ r.changed ++ r.gone) := by
  have parts := (three_parts (fun x : Hash × Version Text =>
    verdict hold x.2 (version locked x.1) (version now x.1)) r.left).map Prod.fst
  simp only [List.map_append] at parts
  classical
  rw [List.perm_iff_count] at parts ⊢
  intro h
  have := parts h
  simp only [List.count_append] at this
  dsimp only [after]
  split
  · rename_i none; simp only [Next.all, List.count_append]
    rw [none] at this; simp only [List.map_nil, List.count_nil] at this; omega
  · simp only [Next.all, List.count_append]; omega

/-- Asking again is about fewer torrents. -/
theorem fewer_left {next : Rounds Hash Text} (again : after hold r locked now = .giveBack next) :
    next.left.length < r.left.length := by
  dsimp only [after] at again
  split at again
  · cases again
  · rename_i some_changed
    cases again
    have parts := (three_parts (fun x : Hash × Version Text =>
      verdict hold x.2 (version locked x.1) (version now x.1)) r.left).length_eq
    simp only [List.length_append] at parts
    have := List.length_pos_iff.2 some_changed
    dsimp only at this ⊢; omega

/-- What a transaction holds in the end is what was read, and is locked. -/
theorem held_is_what_was_read {unchanged changed gone : List Hash}
    (kept : after hold r locked now = .keep unchanged changed gone) {h : Hash} (held : h ∈ unchanged) :
    ∃ read, (h, read) ∈ r.left ∧ version now h = some read ∧ ∃ v, version locked h = some v ∧ hold.Covers v read := by
  dsimp only [after] at kept
  split at kept
  · cases kept
    obtain ⟨⟨h', read⟩, there, rfl⟩ := List.mem_map.1 held
    obtain ⟨there, same⟩ := List.mem_filter.1 there
    obtain ⟨n, l⟩ := verdict_unchanged.1 (of_decide_eq_true same)
    exact ⟨read, there, n, l⟩
  · cases kept

/-- **It doesn't refuse too much.** If nobody has touched the torrents, all of them are held. -/
theorem what_is_fine_goes_through
    (fine : ∀ x ∈ r.left, verdict hold x.2 (version locked x.1) (version now x.1) = .unchanged) :
    after hold r locked now = .keep (r.left.map Prod.fst) r.changed r.gone := by
  have all : (r.left.filter fun x => verdict hold x.2 (version locked x.1) (version now x.1) = .unchanged) = r.left :=
    List.filter_eq_self.2 fun x hx => by simp [fine x hx]
  have none (what : Found) (other : what ≠ .unchanged) :
      (r.left.filter fun x => verdict hold x.2 (version locked x.1) (version now x.1) = what) = [] :=
    List.filter_eq_nil_iff.2 fun x hx => by simp [fine x hx, other.symm]
  simp [after, all, none .changed (by decide), none .gone (by decide)]

end Bitmagnet.Unchanged
