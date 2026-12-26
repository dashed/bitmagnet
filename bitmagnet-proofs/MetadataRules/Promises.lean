module
public import MetadataRules.Proof.Lookup
public import MetadataRules.Proof.Ways
/-!
# Metadata is saved exactly if it can be and we want it, and only what Go blocks is blocked

And each peer is asked at most once for it, until one has it.

`bitmagnet_metadata_rules` is the Rust crate, translated by Aeneas. `f x ⦃ r => P r ⦄` says that the call `f x` ends,
without a panic and without an overflow, and that its result has the property `P`.

The theorems are about every combination of the facts. That the facts are true of the metadata is not proven here.

`lookupOf` calls the code as the crawler does: it asks whoever the code names, and says so when the time is up. What the
peers give is an input, and so is `inTime`, the number of peers for which there is time. So the theorems are about any
peers, however long each of them takes.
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
    | Peer | NoRoom => exact h.elim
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
    next = .AskAnother ↔ reason = .Peer ∨ reason = .NoRoom ⦄ := by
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

/-! ## A whole lookup -/

variable {peers : List Answer} {n : Usize} (hn : n.val = peers.length) (inTime : Nat)
include hn

/-- **Every lookup.** Whatever the peers give, a lookup ends, and it goes as the specification says: the peers are asked
in their order, each at most once, until one has the metadata. If the time is up before that, it goes as if there were
only the peers for which there was time. -/
theorem every_lookup_goes_as_it_should :
    lookupOf peers n inTime ⦃ r => Looks ((peers.take inTime).map Answer.gift) r.1 r.2 ⦄ :=
  lookupOf_spec peers n hn inTime

omit hn in
/-- The specification leaves nothing open: whatever the peers give, it allows one way to go, and only one. -/
theorem a_lookup_has_one_way (gifts : List Gift) : ∃! way : List Nat × Close, Looks gifts way.1 way.2 := by
  obtain ⟨asked, close, h⟩ := looks_somehow gifts
  refine ⟨(asked, close), h, fun way h' => ?_⟩
  obtain ⟨a, c⟩ := looks_one_way h' h
  exact Prod.ext a c

/-- **No attempt too many.** The peers that are asked are the first ones, each of them once, and no one is asked when the
time is up. -/
theorem no_peer_is_asked_twice : lookupOf peers n inTime ⦃ r =>
    r.1 = List.range r.1.length ∧ r.1.length ≤ peers.length ∧ r.1.length ≤ inTime ⦄ := by
  apply spec_mono (lookupOf_spec peers n hn inTime)
  rintro ⟨asked, close⟩ h
  cases close with
  | settled e =>
    obtain ⟨before, gift, after, q, _, _, _, rfl⟩ := h
    have := congrArg List.length q
    simp only [List.length_map, List.length_take, List.length_append, List.length_cons] at this
    simp only [List.length_range, true_and]
    omega
  | nobody | noRoom =>
    have e : asked = _ := h.2.2
    simp [e]

/-- **No attempt too few.** If nothing came of it, all peers have been asked for which there was time. It is said if there
was no room for what one of them sent. -/
theorem without_metadata_all_have_been_asked : lookupOf peers n inTime ⦃ r => (∀ e, r.2 ≠ .settled e) →
    r.1.length = min inTime peers.length ∧ (∀ a ∈ peers.take inTime, ¬ a.gift.HasTheHash) ∧
      (r.2 = .noRoom ↔ .tooMuch ∈ peers.take inTime) ⦄ := by
  apply spec_mono (lookupOf_spec peers n hn inTime)
  rintro ⟨asked, close⟩ h over
  cases close with
  | settled e => exact absurd rfl (over e)
  | nobody => exact ⟨by simp [show asked = _ from h.2.2], fun a ha => h.1 _ (List.mem_map_of_mem ha),
      by simpa using fun x => h.2.1 ((too_much_mem _).2 x)⟩
  | noRoom => exact ⟨by simp [show asked = _ from h.2.2], fun a ha => h.1 _ (List.mem_map_of_mem ha),
      by simpa using (too_much_mem _).1 h.2.1⟩

/-- **A torrent that one peer has is saved**, wherever that peer is among those for which there is time, and whatever the
others do, if it keeps the rules. All who have the hash have the same metadata. So neither code that refuses everything
nor code that gives up early could have this theorem. -/
theorem what_one_peer_has_is_saved {f : Facts} (has : .metadata f ∈ peers.take inTime) (can : f.metadata.CanBeSaved)
    (want : f.metadata.IsWanted) (same : ∀ a ∈ peers, a.gift.HasTheHash → a = .metadata f) :
    lookupOf peers n inTime ⦃ r => r.2 = .settled (.saved f.size.val) ⦄ := by
  apply spec_mono (lookupOf_spec peers n hn inTime)
  rintro ⟨asked, close⟩ h
  cases close with
  | settled e =>
    obtain ⟨before, gift, after, q, _, it, x, _⟩ := h
    obtain ⟨a, ha, rfl⟩ := List.mem_map.1 (show gift ∈ (peers.take inTime).map Answer.gift by rw [q]; simp)
    obtain rfl := same a (List.mem_of_mem_take ha) it
    exact congrArg Close.settled (Metadata.has_one_end x ⟨can, want, rfl⟩)
  | nobody | noRoom => exact absurd trivial (h.1 _ (List.mem_map_of_mem has))

/-- **A lookup blocks a hash only for its metadata**: some peer has sent it, it could be saved, and we don't want it. -/
theorem a_lookup_blocks_only_for_the_metadata : lookupOf peers n inTime ⦃ r => r.2 = .settled .blocked →
    ∃ f, .metadata f ∈ peers ∧ f.metadata.CanBeSaved ∧ ¬ f.metadata.IsWanted ⦄ := by
  apply spec_mono (lookupOf_spec peers n hn inTime)
  rintro ⟨asked, close⟩ h rfl
  obtain ⟨before, gift, after, q, _, it, x, _⟩ := h
  obtain ⟨a, ha, rfl⟩ := List.mem_map.1 (show gift ∈ (peers.take inTime).map Answer.gift by rw [q]; simp)
  cases a with
  | nothing | tooMuch => exact it.elim
  | unreadable _ => cases x
  | metadata f => exact ⟨f, List.mem_of_mem_take ha, x⟩

end bitmagnet_metadata_rules
