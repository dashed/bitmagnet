module
public import MetadataRules.Proof.Check
/-!
# Metadata is saved exactly if it can be and we want it, and only what Go blocks is blocked

`bitmagnet_metadata_rules` is the Rust crate, translated by Aeneas. `f x ⦃ r => P r ⦄` says that the call `f x` ends,
without a panic and without an overflow, and that its result has the property `P`.

The theorems are about every combination of the facts. That the facts are true of the metadata is not proven here.
-/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open MetadataRules

namespace bitmagnet_metadata_rules

/-- What an answer of `then` means. -/
def Then.asEnd : Then → End
  | .AskAnother => .goesOn
  | .Rest => .rests
  | .Block => .blocked

/-- What becomes of a hash: the metadata is checked, and if it isn't taken, the reason decides. -/
def outcome (f : Facts) : Result End := do
  let answer ← check f
  match answer with
  | .Ok kept =>
    let size ← Kept.impl.size kept
    ok (.saved size.val)
  | .Err reason =>
    let next ← «then» reason
    ok next.asEnd

/-- **Every metadata.** What becomes of a hash is what the specification says, whatever its metadata is. By
`Metadata.has_one_end` it is nothing else. -/
theorem every_metadata_ends_as_it_should (f : Facts) : outcome f ⦃ e => f.metadata.Ends e ⦄ := by
  unfold outcome
  apply spec_bind (check_spec f)
  rintro (kept | reason) h
  · simp only [Kept.impl.size, bind_ok, spec_ok]
    exact h
  · cases reason with
    | Peer => exact h.elim
    | Unreadable why =>
      simp only [«then», bind_ok, spec_ok, Then.asEnd, Metadata.Ends]
      exact fun can => h.2 (can.hash.imp And.left And.left)
    | Odd why =>
      simp only [«then», bind_ok, spec_ok, Then.asEnd, Metadata.Ends]
      exact h.1
    | Unwanted why =>
      simp only [«then», bind_ok, spec_ok, Then.asEnd, Metadata.Ends]
      exact ⟨h.1, h.2.1⟩

/-- **What is saved.** Metadata is saved if and only if it can be saved and we want it. So nothing that breaks a rule
gets in, and nothing that keeps them all is refused. -/
theorem saved_iff (f : Facts) : outcome f ⦃ e =>
    (∃ size, e = .saved size) ↔ f.metadata.CanBeSaved ∧ f.metadata.IsWanted ⦄ := by
  apply spec_mono (every_metadata_ends_as_it_should f)
  intro e h
  cases e <;> simp_all [Metadata.Ends]

/-- **A block is only for what blocks in Go**, and so is every block of a reason that comes from elsewhere. -/
theorem blocked_iff (reason : Reason) : «then» reason ⦃ next =>
    next = .Block ↔ ∃ why, reason = .Unwanted why ⦄ := by
  cases reason <;> simp [«then»]

/-- **Another peer is asked only if we have no metadata**, whatever the reason is. -/
theorem asks_another_iff (reason : Reason) : «then» reason ⦃ next =>
    next = .AskAnother ↔ reason = .Peer ⦄ := by
  cases reason <;> simp [«then»]

/-- A hash is blocked only if its metadata could be saved, and has a short name, is small, or has no proper text. -/
theorem a_blocked_hash_breaks_one_of_the_three_rules (f : Facts) : outcome f ⦃ e => e = .blocked →
    f.metadata.CanBeSaved ∧
      (f.metadata.name < 8 ∨ f.metadata.size < 1024 ∨ ¬ f.metadata.isText) ⦄ := by
  apply spec_mono (every_metadata_ends_as_it_should f)
  rintro e h rfl
  refine ⟨h.1, ?_⟩
  by_contra none
  simp only [not_or, Nat.not_lt, not_not] at none
  exact h.2 ⟨none.1, none.2.1, none.2.2⟩

end bitmagnet_metadata_rules
