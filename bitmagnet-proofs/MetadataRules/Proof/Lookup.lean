module
public import MetadataRules.Proof.Check
/-!
# A whole lookup

`lookup` is the loop around the code. In Rust it is in the crawler, with the network between two calls. The rest here
follows it from peer to peer.
-/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open MetadataRules

namespace bitmagnet_metadata_rules

/-- What the crawler knows after it has asked a peer. -/
inductive Answer where
  | nothing
  | tooMuch
  | unreadable (why : Unreadable)
  | metadata (facts : Facts)

/-- The same for the specification. -/
def Answer.gift : Answer → Gift
  | .nothing => .nothing
  | .tooMuch => .tooMuch
  | .unreadable _ => .unreadable
  | .metadata f => .metadata f.metadata

/-- What the crawler makes of it. -/
def Answer.judged : Answer → Result (core.result.Result Kept Reason)
  | .nothing => ok (.Err .Peer)
  | .tooMuch => ok (.Err .NoRoom)
  | .unreadable why => ok (.Err (.Unreadable why))
  | .metadata f => check f

/-- What it means if the code says that it is over. -/
def overFor : Reason → Close
  | .Peer => .nobody
  | .NoRoom => .noRoom
  | _ => .settled .rests

/-- Asks as long as the code names a peer. `asked` are the places of those that have been asked, and a place without a
peer is a panic. The time is up after `inTime` peers. It has no bound of its own: that it ends is for the code to see
to. -/
def lookupFrom (peers : List Answer) (inTime : Nat) (asked : List Nat) (next : lookup.Next) :
    Result (List Nat × Close) :=
  match next with
  | .Over reason => ok (asked, overFor reason)
  | .Block _ => ok (asked, .settled .blocked)
  | .Ask turn =>
    if asked.length < inTime then do
      let place ← lookup.Asked.impl.peer turn
      match peers[place.val]? with
      | none => fail .panic
      | some answer =>
        let judged ← answer.judged
        match judged with
        | .Ok kept =>
          let size ← Kept.impl.size kept
          ok (asked ++ [place.val], .settled (.saved size.val))
        | .Err reason =>
          let next ← lookup.Asked.failed turn reason
          lookupFrom peers inTime (asked ++ [place.val]) next
    else do
      let reason ← lookup.Asked.too_late turn
      ok (asked, overFor reason)
partial_fixpoint

/-- The lookup with these peers, whose number is `n`, if there is time for `inTime` of them. -/
def lookupOf (peers : List Answer) (n : Usize) (inTime : Nat) : Result (List Nat × Close) := do
  let next ← lookup.begin n
  lookupFrom peers inTime [] next

def Answer.isTooMuch : Answer → Bool
  | .tooMuch => true
  | _ => false

theorem isTooMuch_iff (a : Answer) : a.isTooMuch = true ↔ .tooMuch = a := by
  cases a <;> simp [Answer.isTooMuch]

/-- What has been seen before the peer at this place is asked. -/
structure Before (peers : List Answer) (place : Nat) (lackedRoom : Bool) : Prop where
  within : place ≤ peers.length
  without : ∀ a ∈ peers.take place, ¬ a.gift.HasTheHash
  room : lackedRoom = true ↔ .tooMuch ∈ peers.take place

/-- What the code has to say if nobody had the metadata. -/
def whyNot : Bool → Reason
  | true => .NoRoom
  | false => .Peer

theorem without_eq (lackedRoom : Bool) : lookup.without_metadata lackedRoom = ok (whyNot lackedRoom) := by
  cases lackedRoom <;> rfl

theorem ask_eq (place n : Usize) (lackedRoom : Bool) : lookup.ask place n lackedRoom = ok (
    if place.val < n.val then .Ask ⟨place, n, lackedRoom⟩ else .Over (whyNot lackedRoom)) := by
  unfold lookup.ask
  by_cases h : place.val < n.val
  · have : place < n := by scalar_tac
    simp [h, this]
  · have : ¬ place < n := by scalar_tac
    simp [h, this, without_eq]

/-- After an answer without the hash, it is the turn of the next place. -/
theorem failed_spec (turn : lookup.Asked) (h : turn.peer.val < turn.peers.val) (room : Bool) :
    lookup.Asked.failed turn (whyNot room) ⦃ next =>
      ∃ place : Usize, place.val = turn.peer.val + 1 ∧
        lookup.ask place turn.peers (turn.lacked_room || room) = ok next ⦄ := by
  obtain ⟨peer, peers, lacked⟩ := turn
  simp only at h
  unfold lookup.Asked.failed
  cases room <;> cases lacked <;> simp only [whyNot, «then», bind_ok, Bool.false_eq_true, ite_true, ite_false] <;>
    (apply spec_bind (Usize.add_spec (x := peer) (y := 1#usize) (by scalar_tac))
     intro place v
     rw [ask_eq, spec_ok]
     exact ⟨place, by simpa using v, by rw [ask_eq]; rfl⟩)

theorem too_much_mem (answers : List Answer) :
    .tooMuch ∈ answers.map Answer.gift ↔ .tooMuch ∈ answers := by
  rw [List.mem_map]
  refine ⟨?_, fun h => ⟨_, h, rfl⟩⟩
  rintro ⟨a, h, e⟩
  cases a <;> simp_all [Answer.gift]

/-- With metadata, the code does what the specification of the metadata says, and names no other peer. -/
theorem settles {peers : List Answer} {place : Nat} {room : Bool} (b : Before peers place room) {answer : Answer}
    (at_ : peers[place]? = some answer) (has : answer.gift.HasTheHash) {e : End} (ends : answer.gift.Ends e) :
    Looks (peers.map Answer.gift) (List.range (place + 1)) (.settled e) := by
  obtain ⟨lt, rfl⟩ := List.getElem?_eq_some_iff.1 at_
  refine ⟨(peers.take place).map Answer.gift, _, (peers.drop (place + 1)).map Answer.gift, ?_, ?_, has, ends, ?_⟩
  · rw [← List.map_cons, ← List.map_append, List.getElem_cons_drop, List.take_append_drop]
  · intro g hg
    obtain ⟨a, ha, rfl⟩ := List.mem_map.1 hg
    exact b.without a ha
  · simp [Nat.min_eq_left lt.le]

theorem Before.next {peers : List Answer} {place : Nat} {room : Bool} (b : Before peers place room)
    {answer : Answer} (at_ : peers[place]? = some answer) (without : ¬ answer.gift.HasTheHash) :
    Before peers (place + 1) (room || answer.isTooMuch) := by
  obtain ⟨lt, e⟩ := List.getElem?_eq_some_iff.1 at_
  have t : peers.take (place + 1) = peers.take place ++ [answer] := by rw [List.take_add_one, at_]; rfl
  refine ⟨lt, ?_, ?_⟩
  · rw [t]
    intro a ha
    rcases List.mem_append.1 ha with h | h
    · exact b.without a h
    · rwa [List.mem_singleton.1 h]
  · rw [t, Bool.or_eq_true, b.room, List.mem_append, List.mem_singleton, isTooMuch_iff]

/-- All peers for which there was time have been asked, and no one had the metadata. -/
theorem nobody_had_it {seen : List Answer} {place : Nat} {room : Bool} (b : Before seen place room)
    (all : place = seen.length) : Looks (seen.map Answer.gift) (List.range place) (overFor (whyNot room)) := by
  subst all
  have none_ : ∀ g ∈ seen.map Answer.gift, ¬ g.HasTheHash := by
    intro g hg
    obtain ⟨a, ha, rfl⟩ := List.mem_map.1 hg
    exact b.without a (by rwa [List.take_length])
  have r := b.room
  rw [List.take_length, ← too_much_mem] at r
  cases room
  · exact ⟨none_, by simpa using r, by rw [List.length_map]⟩
  · exact ⟨none_, r.1 rfl, by rw [List.length_map]⟩

/-- From any peer on, if no one before it had the metadata. The peers for which there is no time make no difference. -/
theorem lookupFrom_spec (peers : List Answer) (n : Usize) (hn : n.val = peers.length) (inTime left : Nat) :
    ∀ (place : Usize) (room : Bool), Before (peers.take inTime) place.val room →
      left + place.val = (peers.take inTime).length →
      (do let next ← lookup.ask place n room; lookupFrom peers inTime (List.range place.val) next) ⦃ r =>
        Looks ((peers.take inTime).map Answer.gift) r.1 r.2 ⦄ := by
  induction left with
  | zero =>
    intro place room b e
    have all : place.val = (peers.take inTime).length := by omega
    by_cases more : place.val < n.val
    · -- There is another peer, and no time for it.
      have late : ¬ (List.range place.val).length < inTime := by
        rw [List.length_take] at all; rw [List.length_range]; omega
      rw [ask_eq, ite_eq_left more, bind_ok, lookupFrom]
      simp only [ite_eq_right late, lookup.Asked.too_late, without_eq, bind_ok, spec_ok]
      exact nobody_had_it b all
    · rw [ask_eq, ite_eq_right more, bind_ok, lookupFrom]
      simp only [spec_ok]
      exact nobody_had_it b all
  | succ left ih =>
    intro place room b e
    have lt : place.val < inTime ∧ place.val < peers.length := by rw [List.length_take] at e; omega
    have at_ := List.getElem?_eq_getElem lt.2
    generalize peers[place.val] = answer at at_
    rw [ask_eq, ite_eq_left (by omega), bind_ok, lookupFrom]
    simp only [List.length_range, lt.1, ite_true, lookup.Asked.impl.peer, bind_ok, at_, ← List.range_succ]
    replace at_ : (peers.take inTime)[place.val]? = some answer := by rwa [List.getElem?_take_of_lt lt.1]
    -- Without the hash it goes on.
    have goes (without : ¬ answer.gift.HasTheHash) :
        (do let next ← lookup.Asked.failed ⟨place, n, room⟩ (whyNot answer.isTooMuch)
            lookupFrom peers inTime (List.range (place.val + 1)) next) ⦃ r =>
          Looks ((peers.take inTime).map Answer.gift) r.1 r.2 ⦄ := by
      apply spec_bind (failed_spec ⟨place, n, room⟩ (by simp only; omega) answer.isTooMuch)
      rintro next ⟨place', v, eq⟩
      simp only at v eq
      have rest := ih place' _ (by rw [v]; exact b.next at_ without) (by omega)
      rwa [eq, bind_ok, v] at rest
    cases answer with
    | nothing =>
      simp only [Answer.judged, bind_ok]
      exact goes (by simp [Answer.gift, Gift.HasTheHash])
    | tooMuch =>
      simp only [Answer.judged, bind_ok]
      exact goes (by simp [Answer.gift, Gift.HasTheHash])
    | unreadable why =>
      simp only [Answer.judged, bind_ok, lookup.Asked.failed, «then»]
      rw [lookupFrom]
      simp only [spec_ok]
      exact settles b at_ trivial rfl
    | metadata f =>
      simp only [Answer.judged]
      apply spec_bind (check_spec f)
      rintro (kept | reason) h
      · simp only [Kept.impl.size, bind_ok, spec_ok]
        exact settles b at_ trivial h
      · cases reason with
        | Peer | NoRoom => exact h.elim
        | Unreadable why =>
          simp only [lookup.Asked.failed, «then», bind_ok]
          rw [lookupFrom]
          simp only [spec_ok]
          exact settles b at_ trivial (show ¬ _ from fun can => h.2 (can.hash.imp And.left And.left))
        | Odd why =>
          simp only [lookup.Asked.failed, «then», bind_ok]
          rw [lookupFrom]
          simp only [spec_ok]
          exact settles b at_ trivial h.1
        | Unwanted why =>
          simp only [lookup.Asked.failed, «then», bind_ok]
          rw [lookupFrom]
          simp only [spec_ok]
          exact settles b at_ trivial ⟨h.1, h.2.1⟩

theorem lookupOf_spec (peers : List Answer) (n : Usize) (hn : n.val = peers.length) (inTime : Nat) :
    lookupOf peers n inTime ⦃ r => Looks ((peers.take inTime).map Answer.gift) r.1 r.2 ⦄ :=
  lookupFrom_spec peers n hn inTime _ 0#usize false ⟨by simp, by simp, by simp⟩ rfl

end bitmagnet_metadata_rules
