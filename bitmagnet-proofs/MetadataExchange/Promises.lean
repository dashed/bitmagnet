module
public import MetadataExchange.Proof.Exchange
/-!
# Metadata from a peer is the pieces that it sent, in their order, for the torrent that it was asked for

`bitmagnet_metadata_exchange` is the Rust crate, translated by Aeneas. `f x ⦃ r => P r ⦄` says that the call `f x`
ends, without a panic and without an overflow, and that its result has the property `P`.

`exchange` calls the code as the crawler does: with the peer's answer to our greeting, with its offer, and with one
message after the other. All of these are the peer's, so the theorems are about any bytes and any numbers.
-/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open MetadataExchange

namespace bitmagnet_metadata_exchange

variable (hash us : Array U8 20#usize) (said : Array U8 68#usize) (size id : Option I64) (fs : List Frame)

/-- Our greeting is the one of the protocol, with the torrent that we want. -/
theorem we_greet_as_the_protocol_says : (do let asked ← Asked.new hash; asked.hello us) ⦃ r =>
    numbers r.val = hello (numbers hash.val) (numbers us.val) ⦄ := by
  unfold Asked.new
  simp only [bind_ok]
  exact hello_spec { hash := hash } us

/-- **Every exchange.** Whatever a peer sends, no step panics or overflows. Metadata comes out exactly if the
specification has some, and then it is the same. -/
theorem every_exchange : exchange hash said size id fs ⦃ r => r.map (·.bytes.val) =
    result (numbers hash.val) (numbers said.val) (size.map (·.val)) (id.map (·.val)) (fs.map Frame.message) ⦄ :=
  spec_mono (exchange_spec hash said size id fs) fun _ h => h.1

/-- **What is compared with a hash was sent for that hash.** Metadata comes only from a peer that has answered about
the torrent it was asked for, and it goes on with the hash of that torrent. -/
theorem metadata_is_for_the_hash_that_was_asked_for : exchange hash said size id fs ⦃ r =>
    ∀ m, r = some m → m.hash = hash ∧ Answers (numbers hash.val) (numbers said.val) ⦄ := by
  apply spec_mono (exchange_spec hash said size id fs)
  rintro r ⟨h, h'⟩ m rfl
  refine ⟨h' m rfl, ?_⟩
  unfold result at h
  split at h
  · rename_i can; exact can.1
  · simp at h

/-- **The metadata is the pieces, each in its place.** It is as long as the peer has offered, and smaller than 10 MiB.
Cut into pieces again, each of them is what a message has brought under the number of that piece. -/
theorem metadata_is_the_pieces_in_order : exchange hash said size id fs ⦃ r => ∀ m, r = some m →
    ∃ n, Offers (size.map (·.val)) (id.map (·.val)) m.bytes.val.length n ∧
      ∀ i < count m.bytes.val.length, ∃ f ∈ fs, f.message.IsPiece ∧ f.message.piece = (i : Int) ∧
        f.message.bytes = cut m.bytes.val i ⦄ := by
  apply spec_mono (exchange_spec hash said size id fs)
  rintro r ⟨h, _⟩ m rfl
  unfold result at h
  split at h
  · rename_i can
    have offers := can.2.choose_spec
    generalize can.2.choose = s at h offers
    cases e : Arrived.nothing.history s (fs.map Frame.message) with
    | givenUp => rw [e] at h; simp at h
    | waiting _ => rw [e] at h; simp at h
    | complete last =>
      rw [e] at h
      simp only [Option.map_some, Option.some.injEq] at h
      obtain ⟨all, fits, from_⟩ := complete_from (fun _ _ x => by cases x) e
      have len := Arrived.join_length all fits
      rw [← h] at len
      obtain ⟨n, offers⟩ := offers
      rw [len]
      refine ⟨n, offers, fun i hi => ?_⟩
      obtain ⟨b, hb⟩ := Option.isSome_iff_exists.1 (all i hi)
      rcases from_ i b hb with none | ⟨m', hm, h1, h2, h3⟩
      · cases none
      · obtain ⟨f, hf, rfl⟩ := List.mem_map.1 hm
        exact ⟨f, hf, h1, h2, by rw [h3, h, Arrived.cut_join all fits hb]⟩
  · simp at h

/-- **A peer that has the metadata is heard.** If it answers, offers the right size, and sends each piece once, in any
order and with other messages between them, then exactly its metadata comes out. So code that refuses everything
could not have these theorems. -/
theorem a_peer_that_has_the_metadata_is_heard {whole : List U8} {n : Nat}
    (answers : Answers (numbers hash.val) (numbers said.val))
    (offers : Offers (size.map (·.val)) (id.map (·.val)) whole.length n)
    (honest : Honest whole (fs.map Frame.message)) :
    exchange hash said size id fs ⦃ r => ∃ m, r = some m ∧ m.hash = hash ∧ m.bytes.val = whole ⦄ := by
  apply spec_mono (exchange_spec hash said size id fs)
  rintro r ⟨h, h'⟩
  obtain ⟨last, h1, h2⟩ := honest_complete (by rintro rfl; exact absurd offers.some (by simp)) honest
  have can : Answers (numbers hash.val) (numbers said.val) ∧
      ∃ s n, Offers (size.map (·.val)) (id.map (·.val)) s n := ⟨answers, _, _, offers⟩
  have chosen : can.2.choose = whole.length := by
    obtain ⟨_, h⟩ := can.2.choose_spec
    exact offers_one h offers
  unfold result at h
  rw [dite_eq_left can, chosen, h1] at h
  simp only [h2] at h
  cases r with
  | none => simp at h
  | some m => exact ⟨m, rfl, h' m rfl, by simpa using h⟩

/-! ## One message -/

variable {a : Assembly}

/-- A message is taken exactly if the specification takes it. The new state is the one of the specification. -/
theorem every_message (h : Stands a) (header : Header) (bytes : Slice U8) : a.take header bytes ⦃ r => match r with
    | .Err _ => a.arrived.after a.size.val (messageOf header bytes) = none
    | .Ok (.More b) => b.hash = a.hash ∧ b.size = a.size ∧ Stands b ∧
        a.arrived.after a.size.val (messageOf header bytes) = some b.arrived
    | .Ok (.Complete c) => c.hash = a.hash ∧ c.size = a.size ∧ Whole c ∧
        a.arrived.after a.size.val (messageOf header bytes) = some c.arrived ⦄ :=
  take_spec h header bytes

/-- The first state of an offer that was taken is one of those. -/
theorem an_offer_begins_with_nothing (greeted : Greeted) : greeted.offered size id ⦃ r => match r with
    | .Ok (a, n) => Offers (size.map (·.val)) (id.map (·.val)) a.size.val n.val ∧ a.hash = greeted.hash ∧ Stands a ∧
        a.arrived = Arrived.nothing
    | .Err _ => ¬ ∃ s n, Offers (size.map (·.val)) (id.map (·.val)) s n ⦄ := by
  apply spec_mono (offered_spec greeted size id)
  intro r hr
  cases r with
  | Err e => exact hr
  | Ok pair => exact ⟨hr.1, hr.2.1, stands_first hr.1 hr.2.2⟩

/-- **Memory.** All pieces that are kept have together no more bytes than the metadata, which has less than 10 MiB, and
they are fewer than its pieces. -/
theorem never_more_than_the_metadata (h : Stands a) :
    (a.pieces.val.map (·.bytes.val.length)).sum ≤ a.size.val ∧ a.size.val < 10 * 1024 * 1024 ∧
      a.pieces.val.length < count a.size.val := by
  refine ⟨?_, h.small, h.few⟩
  have := good_held h.good
  unfold rowsOf at this
  rwa [List.map_map] at this

/-- **It ends.** From any state: while the code still waits for a piece, the peer has sent fewer pieces than there are.
Messages of another kind are not counted here. The time limit of a request is outside of this code. -/
theorem it_waits_only_while_a_piece_is_missing (h : Stands a) :
    a.feed fs ⦃ r => ∀ b, r = .Ok (.More b) →
      ((fs.map Frame.message).filter fun m => decide m.IsPiece).length < count a.size.val ⦄ := by
  apply spec_mono (feed_spec fs h)
  rintro r hr b rfl
  cases e : a.arrived.history a.size.val (fs.map Frame.message) with
  | givenUp => rw [e] at hr; exact hr.elim
  | complete _ => rw [e] at hr; exact hr.elim
  | waiting last =>
    obtain ⟨h1, h2⟩ := waiting_number (stands_some h) e
    have := number_lt h2
    omega

end bitmagnet_metadata_exchange
