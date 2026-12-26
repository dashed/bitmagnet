module
public import MetadataRules.Proof.Lookup
public import MetadataRules.Proof.Ways
/-!
# Metadata is saved exactly if it can be and we want it, and only what Go blocks is blocked

And each peer is asked at most once for it, until one has it. One that was busy has not been asked, and gets one more
turn after all others.

`bitmagnet_metadata_rules` is the Rust crate, translated by Aeneas. `f x ⦃ r => P r ⦄` says that the call `f x` ends,
without a panic and without an overflow, and that its result has the property `P`.

The theorems are about every combination of the facts. That the facts are true of the metadata is not proven here.

`lookupOf` calls the code as the crawler does: it asks whoever the code names, and says so when the time is up. What the
peers give in their turns is an input, and so is `inTime`, the number of turns for which there is time. So the theorems
are about any peers, however long each of them takes.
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
    | Peer | NoRoom | Busy => exact h.elim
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
    next = .AskAnother ↔ reason = .Peer ∨ reason = .NoRoom ∨ reason = .Busy ⦄ := by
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

/-- All turns that these peers get as long as none of them has the metadata. -/
abbrev turnsOf (peers : List Answers) : List Turn := turns (peers.map Answers.peer)

variable {peers : List Answers} {n : Usize} (hn : n.val = peers.length) (inTime : Nat)
include hn

/-- **Every lookup.** Whatever the peers give, a lookup ends, and it goes as the specification says: the peers get their
turns in order, then those that were busy get another one, until one has the metadata. If the time is up before that, it
goes as if there were only the turns for which there was time. -/
theorem every_lookup_goes_as_it_should :
    lookupOf peers n inTime ⦃ r => Looks ((turnsOf peers).take inTime) r.1 r.2 ⦄ :=
  lookupOf_spec peers n hn inTime

omit hn in
/-- The specification leaves nothing open: whatever comes of the turns, it allows one way to go, and only one. -/
theorem a_lookup_has_one_way (turns : List Turn) : ∃! way : List Turn × Close, Looks turns way.1 way.2 := by
  obtain ⟨had, close, h⟩ := looks_somehow turns
  refine ⟨(had, close), h, fun way h' => ?_⟩
  obtain ⟨a, c⟩ := looks_one_way h' h
  exact Prod.ext a c

/-- **No attempt too many.** No peer is really asked twice, and no one gets a turn when the time is up. A peer that was
busy has not been asked. -/
theorem no_peer_is_asked_twice : lookupOf peers n inTime ⦃ r =>
    (asked r.1).Nodup ∧ (∀ place ∈ asked r.1, place < peers.length) ∧ r.1.length ≤ inTime ⦄ := by
  apply spec_mono (lookupOf_spec peers n hn inTime)
  intro r h
  obtain ⟨part, short⟩ := h.had_in_time
  refine ⟨(asked_nodup _).sublist ((part.filter _).map _), fun place hp => ?_, short⟩
  obtain ⟨t, ht, rfl⟩ := List.mem_map.1 hp
  obtain ⟨k, at_⟩ := List.mem_iff_getElem?.1 (part.subset (List.mem_of_mem_filter ht))
  obtain ⟨_, e, _⟩ := turns_peer at_
  simpa using (List.getElem?_eq_some_iff.1 e).1

/-- **A peer is put back at most once**, and only if it was busy: it has one first turn and one second turn at most. -/
theorem no_peer_gets_a_third_turn : lookupOf peers n inTime ⦃ r =>
    ((r.1.filter fun t => !t.isSecond).map Turn.place).Nodup ∧ ((r.1.filter fun t => t.isSecond).map Turn.place).Nodup ∧
      ∀ t ∈ r.1, t.isSecond → ∃ peer, peers[t.place]? = some peer ∧ peer.first = .busy ⦄ := by
  apply spec_mono (lookupOf_spec peers n hn inTime)
  intro r h
  obtain ⟨part, _⟩ := h.had_in_time
  refine ⟨?_, ?_, fun t ht second => ?_⟩
  · refine List.Nodup.sublist ((part.filter _).map _) ?_
    rw [first_places]; exact List.nodup_range
  · refine List.Nodup.sublist ((part.filter _).map _) ?_
    rw [second_places]; exact busyPlaces_nodup _
  · have m : t.place ∈ busyPlaces (peers.map Answers.peer) := by
      rw [← second_places]
      exact List.mem_map_of_mem (List.mem_filter.2 ⟨part.subset ht, second⟩)
    obtain ⟨peer, e, busy⟩ := mem_busyPlaces.1 m
    rw [List.getElem?_map, Option.map_eq_some_iff] at e
    obtain ⟨a, e, rfl⟩ := e
    refine ⟨a, e, ?_⟩
    cases h : a.first <;> simp [Answers.peer, h, Answer.gift] at busy ⊢

/-- **No attempt too few.** If nothing came of it, there have been all turns for which there was time. It is said if there
was no room for what a peer sent, and otherwise if one was busy in both of its turns. -/
theorem without_metadata_all_have_had_their_turns : lookupOf peers n inTime ⦃ r => (∀ e, r.2 ≠ .settled e) →
    r.1 = (turnsOf peers).take inTime ∧ (∀ t ∈ r.1, ¬ t.gift.HasTheHash) ∧
      (r.2 = .noRoom ↔ ∃ t ∈ r.1, t.gift = .tooMuch) ∧
      (r.2 = .busy ↔ (∀ t ∈ r.1, t.gift ≠ .tooMuch) ∧ ∃ t ∈ r.1, t.isSecond ∧ t.gift = .busy) ⦄ := by
  apply spec_mono (lookupOf_spec peers n hn inTime)
  rintro ⟨had, close⟩ h over
  cases close with
  | settled e => exact absurd rfl (over e)
  | nobody =>
    obtain ⟨none_, rfl⟩ := h
    refine ⟨rfl, fun t ht => (none_ t ht).1, ?_, ?_⟩
    · simpa using fun t ht => (none_ t ht).2.1
    · simp only [reduceCtorEq, false_iff]
      rintro ⟨_, t, ht, x⟩
      exact (none_ t ht).2.2 x
  | noRoom =>
    obtain ⟨none_, much, rfl⟩ := h
    refine ⟨rfl, none_, by simpa using much, ?_⟩
    simp only [reduceCtorEq, false_iff]
    rintro ⟨free, _⟩
    obtain ⟨t, ht, x⟩ := much
    exact free t ht x
  | busy =>
    obtain ⟨none_, busy, rfl⟩ := h
    refine ⟨rfl, fun t ht => (none_ t ht).1, ?_, ?_⟩
    · simpa using fun t ht => (none_ t ht).2
    · simpa using ⟨fun t ht => (none_ t ht).2, busy⟩

/-- **A torrent that one peer has is saved**, whichever of the turns brings it for which there is time, and whatever the
others do, if it keeps the rules. All who have the hash have the same metadata. So neither code that refuses everything
nor code that gives up early could have this theorem. -/
theorem what_one_peer_has_is_saved {f : Facts} (has : ∃ t ∈ (turnsOf peers).take inTime, t.gift = .metadata f.metadata)
    (can : f.metadata.CanBeSaved) (want : f.metadata.IsWanted)
    (same : ∀ t ∈ turnsOf peers, t.gift.HasTheHash → t.gift = .metadata f.metadata) :
    lookupOf peers n inTime ⦃ r => r.2 = .settled (.saved f.size.val) ⦄ := by
  obtain ⟨t, ht, it⟩ := has
  have hash : t.gift.HasTheHash := by rw [it]; trivial
  apply spec_mono (lookupOf_spec peers n hn inTime)
  rintro ⟨had, close⟩ h
  cases close with
  | settled e =>
    obtain ⟨before, turn, after, q, _, has, x, _⟩ := h
    have m : turn ∈ turnsOf peers := List.mem_of_mem_take (i := inTime) (by rw [q]; simp)
    rw [same turn m has] at x
    exact congrArg Close.settled (Metadata.has_one_end x ⟨can, want, rfl⟩)
  | nobody => exact absurd hash (h.1 t ht).1
  | noRoom => exact absurd hash (h.1 t ht)
  | busy => exact absurd hash (h.1 t ht).1

/-- **A peer that was busy is not lost.** If it has the metadata in its second turn, the torrent is saved, as long as
there is time for two turns of each peer. -/
theorem what_a_busy_peer_has_is_saved {f : Facts} {place : Nat} (it : peers[place]? = some ⟨.busy, .metadata f⟩)
    (can : f.metadata.CanBeSaved) (want : f.metadata.IsWanted) (time : 2 * peers.length ≤ inTime)
    (same : ∀ t ∈ turnsOf peers, t.gift.HasTheHash → t.gift = .metadata f.metadata) :
    lookupOf peers n inTime ⦃ r => r.2 = .settled (.saved f.size.val) ⦄ := by
  refine what_one_peer_has_is_saved hn inTime ?_ can want same
  have there : (peers.map Answers.peer)[place]? = some ⟨.busy, .metadata f.metadata⟩ := by
    rw [List.getElem?_map, it]; rfl
  obtain ⟨j, at_⟩ := List.mem_iff_getElem?.1 (mem_busyPlaces.2 ⟨_, there, rfl⟩)
  obtain ⟨peer, e, _, turn⟩ := turns_second at_
  obtain rfl := Option.some.inj (e.symm.trans there)
  refine ⟨⟨place, .metadata f.metadata, true⟩, ?_, rfl⟩
  rw [List.take_of_length_le]
  · exact List.mem_of_getElem? turn
  · have := busyPlaces_length_le (peers.map Answers.peer)
    rw [turns_length]
    simp only [List.length_map] at this ⊢
    omega

/-- **A lookup blocks a hash only for its metadata**: some peer has sent it, it could be saved, and we don't want it. -/
theorem a_lookup_blocks_only_for_the_metadata : lookupOf peers n inTime ⦃ r => r.2 = .settled .blocked →
    ∃ peer ∈ peers, ∃ f, (peer.first = .metadata f ∨ peer.second = .metadata f) ∧ f.metadata.CanBeSaved ∧
      ¬ f.metadata.IsWanted ⦄ := by
  apply spec_mono (lookupOf_spec peers n hn inTime)
  rintro ⟨had, close⟩ h rfl
  obtain ⟨before, turn, after, q, _, has, x, _⟩ := h
  obtain ⟨k, at_⟩ := List.mem_iff_getElem?.1
    (List.mem_of_mem_take (i := inTime) (show turn ∈ (turnsOf peers).take inTime by rw [q]; simp))
  obtain ⟨p, e, gift⟩ := turns_peer at_
  rw [List.getElem?_map, Option.map_eq_some_iff] at e
  obtain ⟨peer, e, rfl⟩ := e
  have one : ∃ answer, (peer.first = answer ∨ peer.second = answer) ∧ turn.gift = answer.gift := by
    rw [gift]
    cases turn.isSecond
    · exact ⟨_, .inl rfl, rfl⟩
    · exact ⟨_, .inr rfl, rfl⟩
  obtain ⟨answer, from_, g⟩ := one
  rw [g] at has x
  cases answer with
  | nothing | tooMuch | busy => exact has.elim
  | unreadable _ => cases x
  | metadata f => exact ⟨peer, List.mem_of_getElem? e, f, from_, x⟩

end bitmagnet_metadata_rules
