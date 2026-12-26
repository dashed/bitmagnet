module
public import MetadataRules.Proof.Check
public import MetadataRules.Proof.Turns
/-!
# A whole lookup

`lookup` is the loop around the code. In Rust it is in the crawler, with the network between two calls. The rest here
follows it from turn to turn.
-/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open MetadataRules

namespace bitmagnet_metadata_rules

/-- What the crawler knows after the turn of a peer. -/
inductive Answer where
  | nothing
  | tooMuch
  | busy
  | unreadable (why : Unreadable)
  | metadata (facts : Facts)

/-- The same for the specification. -/
def Answer.gift : Answer → Gift
  | .nothing => .nothing
  | .tooMuch => .tooMuch
  | .busy => .busy
  | .unreadable _ => .unreadable
  | .metadata f => .metadata f.metadata

/-- What the crawler makes of it. -/
def Answer.judged : Answer → Result (core.result.Result Kept Reason)
  | .nothing => ok (.Err .Peer)
  | .tooMuch => ok (.Err .NoRoom)
  | .busy => ok (.Err .Busy)
  | .unreadable why => ok (.Err (.Unreadable why))
  | .metadata f => check f

/-- What a peer answers in its turn, and in another one. -/
structure Answers where
  first : Answer
  second : Answer

def Answers.peer (a : Answers) : Peer := ⟨a.first.gift, a.second.gift⟩

/-- What it means if the code says that it is over. -/
def overFor : Reason → Close
  | .Peer => .nobody
  | .NoRoom => .noRoom
  | .Busy => .busy
  | _ => .settled .rests

/-- Goes on as long as the code names a peer. `had` are the turns that there have been, and a place without a peer is a
panic. The time is up after `inTime` turns. It has no bound of its own: that it ends is for the code to see to. -/
def lookupFrom (peers : List Answers) (inTime : Nat) (had : List Turn) (next : lookup.Next) :
    Result (List Turn × Close) :=
  match next with
  | .Over reason => ok (had, overFor reason)
  | .Block _ => ok (had, .settled .blocked)
  | .Ask turn =>
    if had.length < inTime then do
      let place ← lookup.Asked.impl.peer turn
      let isSecond ← lookup.Asked.is_second_turn turn
      match peers[place.val]? with
      | none => fail .panic
      | some peer =>
        let answer := if isSecond then peer.second else peer.first
        let judged ← answer.judged
        match judged with
        | .Ok kept =>
          let size ← Kept.impl.size kept
          ok (had ++ [⟨place.val, answer.gift, isSecond⟩], .settled (.saved size.val))
        | .Err reason =>
          let next ← lookup.Asked.failed turn reason
          lookupFrom peers inTime (had ++ [⟨place.val, answer.gift, isSecond⟩]) next
    else do
      let reason ← lookup.Asked.too_late turn
      ok (had, overFor reason)
partial_fixpoint

/-- The lookup with these peers, whose number is `n`, if there is time for `inTime` turns. -/
def lookupOf (peers : List Answers) (n : Usize) (inTime : Nat) : Result (List Turn × Close) := do
  let next ← lookup.begin n
  lookupFrom peers inTime [] next

/-- What the code says of an answer without the hash. -/
def Answer.reason : Answer → Option Reason
  | .nothing => some .Peer
  | .tooMuch => some .NoRoom
  | .busy => some .Busy
  | _ => none

/-- What the code knows after `k` turns, none of which has brought the metadata. -/
structure After (peers : List Peer) (k : Nat) (s : lookup.Turns) : Prop where
  within : k ≤ (turns peers).length
  count : s.peers.val = peers.length
  first : s.first.val = min k peers.length
  second : s.second.val = k - peers.length
  busy : s.busy.val.map (·.val) = busyPlaces (peers.take k)
  without : ∀ t ∈ (turns peers).take k, ¬ t.gift.HasTheHash
  room : s.lacked_room = true ↔ ∃ t ∈ (turns peers).take k, t.gift = .tooMuch
  twice : s.stayed_busy = true ↔ ∃ t ∈ (turns peers).take k, t.isSecond ∧ t.gift = .busy

/-- What the code has to say if nobody had the metadata. -/
def whyNot (s : lookup.Turns) : Reason :=
  if s.lacked_room then .NoRoom else if s.stayed_busy then .Busy else .Peer

theorem without_eq (s : lookup.Turns) : lookup.without_metadata s = ok (whyNot s) := by
  unfold lookup.without_metadata whyNot
  split <;> [rfl; (split <;> rfl)]

/-- In the second round, the places left are those of the busy peers. -/
theorem After.places {peers : List Peer} {k : Nat} {s : lookup.Turns} (a : After peers k s)
    (all : peers.length ≤ k) : s.busy.val.map (·.val) = busyPlaces peers := by
  rw [a.busy, List.take_of_length_le all]

/-- The code names the peer of the next turn, and says whether it's the second one of that peer. -/
theorem next_some {peers : List Peer} {k : Nat} {s : lookup.Turns} (a : After peers k s) {t : Turn}
    (at_ : (turns peers)[k]? = some t) : ∃ place : Usize, place.val = t.place ∧
      decide (s.first = s.peers) = t.isSecond ∧ lookup.next s ⦃ next => next = .Ask ⟨place, s⟩ ⦄ := by
  have hp := a.count
  have hf := a.first
  have hs := a.second
  unfold lookup.next
  by_cases more : k < peers.length
  · have lt : s.first < s.peers := by scalar_tac
    obtain rfl := Option.some.inj ((turns_first (List.getElem?_eq_getElem more)).symm.trans at_)
    refine ⟨s.first, by simp only; omega, ?_, by simp only [lt, ite_true, spec_ok]⟩
    have less : s.first.val < s.peers.val := by scalar_tac
    exact decide_eq_false fun e => Nat.lt_irrefl _ (e ▸ less)
  · have nlt : ¬ s.first < s.peers := by scalar_tac
    have busy := a.places (by omega)
    have blen : s.busy.val.length = (busyPlaces peers).length := by rw [← busy, List.length_map]
    have left : k < (turns peers).length := (List.getElem?_eq_some_iff.1 at_).1
    rw [turns_length] at left
    have lt : s.second.val < s.busy.val.length := by omega
    have lt' : s.second < alloc.vec.Vec.len s.busy := by scalar_tac
    have j : (busyPlaces peers)[k - peers.length]? = some (s.busy.val[s.second.val]).val := by
      rw [← busy, List.getElem?_map, ← hs, List.getElem?_eq_getElem lt]; rfl
    obtain ⟨peer, _, _, e⟩ := turns_second j
    rw [show peers.length + (k - peers.length) = k by omega, at_] at e
    obtain rfl := Option.some.inj e
    refine ⟨s.busy.val[s.second.val], rfl, ?_, ?_⟩
    · refine decide_eq_true ?_
      scalar_tac
    · simp only [nlt, ite_false, lt', ite_true, alloc.vec.Vec.index_slice_index]
      apply spec_bind (alloc.vec.Vec.index_usize_spec s.busy s.second lt)
      rintro _ rfl
      rw [spec_ok]
      rfl

/-- If no turn is left, the code says why there is no metadata. -/
theorem next_none {peers : List Peer} {k : Nat} {s : lookup.Turns} (a : After peers k s)
    (at_ : (turns peers)[k]? = none) : lookup.next s ⦃ next => next = .Over (whyNot s) ⦄ := by
  have hp := a.count
  have hf := a.first
  have hs := a.second
  have over := List.getElem?_eq_none_iff.1 at_
  rw [turns_length] at over
  have nlt : ¬ s.first < s.peers := by scalar_tac
  have busy := a.places (by omega)
  have blen : s.busy.val.length = (busyPlaces peers).length := by rw [← busy, List.length_map]
  have nlt' : ¬ s.second < alloc.vec.Vec.len s.busy := by scalar_tac
  unfold lookup.next
  simp only [nlt, nlt', ite_false, without_eq, bind_ok, spec_ok]

theorem take_succ_exists {turns : List Turn} {k : Nat} {t : Turn} (at_ : turns[k]? = some t) (P : Turn → Prop) :
    (∃ x ∈ turns.take (k + 1), P x) ↔ (∃ x ∈ turns.take k, P x) ∨ P t := by
  rw [List.take_add_one, at_]
  simp [or_and_right, exists_or]

/-- What the code remembers of a turn without the hash. -/
theorem after_spec {peers : List Peer} {k : Nat} {s : lookup.Turns} (a : After peers k s) {t : Turn}
    (at_ : (turns peers)[k]? = some t) {answer : Answer} (gift : t.gift = answer.gift) {reason : Reason}
    (told : answer.reason = some reason) : lookup.after s reason ⦃ s' => After peers (k + 1) s' ⦄ := by
  have hp := a.count
  have hf := a.first
  have hs := a.second
  have within : k + 1 ≤ (turns peers).length := (List.getElem?_eq_some_iff.1 at_).1
  have without : ∀ x ∈ (turns peers).take (k + 1), ¬ x.gift.HasTheHash := by
    rw [List.take_add_one, at_]
    intro x hx
    rcases List.mem_append.1 hx with h | h
    · exact a.without x h
    · rw [show x = t by simpa using h, gift]
      cases answer <;> simp_all [Answer.gift, Answer.reason, Gift.HasTheHash]
  have room := take_succ_exists at_ fun x => x.gift = .tooMuch
  have twice := take_succ_exists at_ fun x => x.isSecond ∧ x.gift = .busy
  rw [← a.room] at room
  rw [← a.twice] at twice
  by_cases more : k < peers.length
  · -- A first turn. Nothing is busy for the second time.
    have lt : s.first < s.peers := by scalar_tac
    have first := turns_first (List.getElem?_eq_getElem more)
    obtain rfl := Option.some.inj (first.symm.trans at_)
    have busy := busyPlaces_take_succ (List.getElem?_eq_getElem more)
    simp only at gift room twice
    rw [← a.busy, gift] at busy
    have short : s.busy.val.length < Usize.max := by
      have := busyPlaces_length_le (peers.take k)
      rw [← a.busy, List.length_map, List.length_take] at this
      scalar_tac
    unfold lookup.after
    cases answer with
    | unreadable _ | metadata _ => simp [Answer.reason] at told
    | nothing | tooMuch =>
      obtain rfl := Option.some.inj told
      simp only [bind_ok, Bool.false_eq_true, ite_false, ite_true, lt]
      apply spec_bind (Usize.add_spec (x := s.first) (y := 1#usize) (by scalar_tac))
      intro i hi
      rw [spec_ok]
      refine ⟨within, hp, by simp only; scalar_tac, by simp only; omega, ?_, without, ?_, ?_⟩
      · simpa [Answer.gift, Gift.isBusy] using busy.symm
      · rw [room]; simp [gift, Answer.gift]
      · rw [twice]; simp
    | busy =>
      obtain rfl := Option.some.inj told
      simp only [bind_ok, Bool.false_eq_true, ite_false, ite_true, lt]
      apply spec_bind (alloc.vec.Vec.push_spec s.busy s.first short)
      intro v hv
      apply spec_bind (Usize.add_spec (x := s.first) (y := 1#usize) (by scalar_tac))
      intro i hi
      rw [spec_ok]
      refine ⟨within, hp, by simp only; scalar_tac, by simp only; omega, ?_, without, ?_, ?_⟩
      · simp only [hv, List.map_append, List.map_cons, List.map_nil]
        rw [busy]
        simp [Answer.gift, Gift.isBusy, hf, Nat.min_eq_left (Nat.le_of_lt more)]
      · rw [room]; simp [gift, Answer.gift]
      · rw [twice]; simp
  · -- A second one.
    have nlt : ¬ s.first < s.peers := by scalar_tac
    have places := a.places (by omega)
    have again : t.isSecond = true := by
      obtain ⟨_, _, e, _⟩ := next_some a at_
      rw [← e, decide_eq_true_eq]; scalar_tac
    have bound : s.second.val < Usize.max := by
      have := busyPlaces_length_le peers
      have len := turns_length peers
      scalar_tac
    unfold lookup.after
    cases answer with
    | unreadable _ | metadata _ => simp [Answer.reason] at told
    | nothing | tooMuch | busy =>
      obtain rfl := Option.some.inj told
      simp only [bind_ok, Bool.false_eq_true, ite_false, ite_true, nlt]
      apply spec_bind (Usize.add_spec (x := s.second) (y := 1#usize) (by scalar_tac))
      intro i hi
      rw [spec_ok]
      refine ⟨within, hp, by simp only; omega, by simp only; scalar_tac, ?_, without, ?_, ?_⟩
      · rw [List.take_of_length_le (by omega)]; exact places
      · rw [room]; simp [gift, Answer.gift]
      · rw [twice]; simp [gift, Answer.gift, again]

/-- With metadata, the code does what the specification of the metadata says, and there is no other turn. -/
theorem settles {peers : List Peer} {k inTime : Nat} {s : lookup.Turns} (a : After peers k s) {t : Turn}
    (at_ : (turns peers)[k]? = some t) (soon : k < inTime) (has : t.gift.HasTheHash) {e : End} (ends : t.gift.Ends e) :
    Looks ((turns peers).take inTime) ((turns peers).take (k + 1)) (.settled e) := by
  have here : ((turns peers).take inTime)[k]? = some t := by rw [List.getElem?_take_of_lt soon, at_]
  obtain ⟨lt, it⟩ := List.getElem?_eq_some_iff.1 here
  refine ⟨(turns peers).take k, t, ((turns peers).take inTime).drop (k + 1), ?_, a.without, has, ends, ?_⟩
  · conv => lhs; rw [← List.take_append_drop k ((turns peers).take inTime), List.drop_eq_getElem_cons lt, it]
    rw [List.take_take, Nat.min_eq_left (Nat.le_of_lt soon)]
  · rw [List.take_add_one, at_]; rfl

/-- All turns are over for which there was time, and none has brought the metadata. -/
theorem nobody_had_it {peers : List Peer} {k inTime : Nat} {s : lookup.Turns} (a : After peers k s)
    (all : k = ((turns peers).take inTime).length) :
    Looks ((turns peers).take inTime) ((turns peers).take k) (overFor (whyNot s)) := by
  have same : (turns peers).take k = (turns peers).take inTime := by
    rw [List.take_eq_take_iff, all, List.length_take]; omega
  have without := a.without
  have room := a.room
  have twice := a.twice
  rw [same] at without room twice ⊢
  cases r : s.lacked_room
  · have free : ∀ t ∈ (turns peers).take inTime, t.gift ≠ .tooMuch := fun t ht x => by
      rw [room.2 ⟨t, ht, x⟩] at r; cases r
    cases b : s.stayed_busy
    · simp only [whyNot, r, b, Bool.false_eq_true, ite_false, overFor]
      exact ⟨fun t ht => ⟨without t ht, free t ht, fun x => by rw [twice.2 ⟨t, ht, x⟩] at b; cases b⟩, rfl⟩
    · simp only [whyNot, r, b, Bool.false_eq_true, ite_false, ite_true, overFor]
      exact ⟨fun t ht => ⟨without t ht, free t ht⟩, twice.1 b, rfl⟩
  · simp only [whyNot, r, ite_true, overFor]
    exact ⟨without, room.1 r, rfl⟩

/-- From any turn on, if none before it has brought the metadata. The turns for which there is no time make no
difference. -/
theorem lookupFrom_spec (peers : List Answers) (inTime left : Nat) :
    ∀ (k : Nat) (s : lookup.Turns), After (peers.map Answers.peer) k s →
      left + k = ((turns (peers.map Answers.peer)).take inTime).length →
      (do let next ← lookup.next s
          lookupFrom peers inTime ((turns (peers.map Answers.peer)).take k) next) ⦃ r =>
        Looks ((turns (peers.map Answers.peer)).take inTime) r.1 r.2 ⦄ := by
  induction left with
  | zero =>
    intro k s a e
    cases at_ : (turns (peers.map Answers.peer))[k]? with
    | none =>
      apply spec_bind (next_none a at_)
      rintro _ rfl
      rw [lookupFrom, spec_ok]
      exact nobody_had_it a (by omega)
    | some t =>
      -- There is another turn, and no time for it.
      obtain ⟨place, _, _, named⟩ := next_some a at_
      have lt := (List.getElem?_eq_some_iff.1 at_).1
      have late : ¬ ((turns (peers.map Answers.peer)).take k).length < inTime := by
        rw [List.length_take] at e ⊢; omega
      apply spec_bind named
      rintro _ rfl
      rw [lookupFrom]
      simp only [late, ite_false, lookup.Asked.too_late, without_eq, bind_ok, spec_ok]
      exact nobody_had_it a (by omega)
  | succ left ih =>
    intro k s a e
    have lt : k < inTime ∧ k < (turns (peers.map Answers.peer)).length := by rw [List.length_take] at e; omega
    have at_ := List.getElem?_eq_getElem lt.2
    generalize (turns (peers.map Answers.peer))[k] = t at at_
    obtain ⟨place, hplace, second, named⟩ := next_some a at_
    have soon : ((turns (peers.map Answers.peer)).take k).length < inTime := by rw [List.length_take]; omega
    obtain ⟨p, hp, gift⟩ := turns_peer at_
    rw [List.getElem?_map, Option.map_eq_some_iff] at hp
    obtain ⟨peer, hp, rfl⟩ := hp
    apply spec_bind named
    rintro _ rfl
    rw [lookupFrom]
    simp only [soon, ite_true, lookup.Asked.impl.peer, lookup.Asked.is_second_turn, bind_ok, second, hplace, hp]
    replace gift : t.gift = (if t.isSecond then peer.second else peer.first).gift := by
      rw [gift]; cases t.isSecond <;> rfl
    generalize (if t.isSecond = true then peer.second else peer.first) = answer at gift ⊢
    have longer : (turns (peers.map Answers.peer)).take k ++ [⟨t.place, answer.gift, t.isSecond⟩] =
        (turns (peers.map Answers.peer)).take (k + 1) := by
      rw [List.take_add_one, at_, ← gift]; rfl
    simp only [longer]
    -- Without the hash it goes on.
    have goes {reason : Reason} (told : answer.reason = some reason) :
        (do let next ← lookup.Asked.failed ⟨place, s⟩ reason
            lookupFrom peers inTime ((turns (peers.map Answers.peer)).take (k + 1)) next) ⦃ r =>
          Looks ((turns (peers.map Answers.peer)).take inTime) r.1 r.2 ⦄ := by
      have another : «then» reason = ok .AskAnother := by
        cases answer <;> simp only [Answer.reason, Option.some.injEq, reduceCtorEq] at told <;> subst told <;> rfl
      simp only [lookup.Asked.failed, another, bind_ok, Std.bind_assoc]
      apply spec_bind (after_spec a at_ gift told)
      intro s' a'
      exact ih (k + 1) s' a' (by omega)
    have settled {e : End} (has : answer.gift.HasTheHash) (ends : answer.gift.Ends e) :=
      settles a at_ lt.1 (e := e) (by rwa [gift]) (by rwa [gift])
    cases answer with
    | nothing | tooMuch | busy =>
      simp only [Answer.judged, bind_ok]
      exact goes rfl
    | unreadable why =>
      simp only [Answer.judged, bind_ok, lookup.Asked.failed, «then»]
      rw [lookupFrom]
      simp only [spec_ok]
      exact settled trivial rfl
    | metadata f =>
      simp only [Answer.judged]
      apply spec_bind (check_spec f)
      rintro (kept | reason) h
      · simp only [Kept.impl.size, bind_ok, spec_ok]
        exact settled trivial h
      · cases reason with
        | Peer | NoRoom | Busy => exact h.elim
        | Unreadable why =>
          simp only [lookup.Asked.failed, «then», bind_ok]
          rw [lookupFrom]
          simp only [spec_ok]
          exact settled trivial (show ¬ _ from fun can => h.2 (can.hash.imp And.left And.left))
        | Odd why =>
          simp only [lookup.Asked.failed, «then», bind_ok]
          rw [lookupFrom]
          simp only [spec_ok]
          exact settled trivial h.1
        | Unwanted why =>
          simp only [lookup.Asked.failed, «then», bind_ok]
          rw [lookupFrom]
          simp only [spec_ok]
          exact settled trivial ⟨h.1, h.2.1⟩

theorem lookupOf_spec (peers : List Answers) (n : Usize) (hn : n.val = peers.length) (inTime : Nat) :
    lookupOf peers n inTime ⦃ r => Looks ((turns (peers.map Answers.peer)).take inTime) r.1 r.2 ⦄ := by
  have start : After (peers.map Answers.peer) 0
      ⟨n, 0#usize, alloc.vec.Vec.new Usize, 0#usize, false, false⟩ := by
    refine ⟨Nat.zero_le _, by simp [hn], by simp, by simp, ?_, by simp, by simp, by simp⟩
    simp [busyPlaces]
  exact lookupFrom_spec peers inTime _ 0 _ start rfl

end bitmagnet_metadata_rules
