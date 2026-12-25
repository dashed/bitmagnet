module
public import MetadataExchange.Proof.Code
public import MetadataExchange.Proof.Greeting
/-! The translated code with one message after the other, from the greeting to the metadata. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open MetadataExchange

namespace bitmagnet_metadata_exchange

/-- A message about metadata as the code gets it: the header, and the bytes behind it. -/
abbrev Frame := Header × Slice U8

def Frame.message (f : Frame) : Message U8 := messageOf f.1 f.2

/-- The code takes one message after the other, until it refuses one or has every piece. -/
def Assembly.feed : Assembly → List Frame → Result (core.result.Result Next Refused)
  | a, [] => ok (.Ok (.More a))
  | a, (header, bytes) :: rest => do
    let r ← a.take header bytes
    match r with
    | .Ok (.More b) => b.feed rest
    | .Ok (.Complete c) => ok (.Ok (.Complete c))
    | .Err e => ok (.Err e)

/-- An answer of the code for a peer of which this has become. -/
def Shows (hash : Array U8 20#usize) (size : Usize) : core.result.Result Next Refused → State U8 → Prop
  | .Err _, .givenUp => True
  | .Ok (.More a), .waiting arrived => a.hash = hash ∧ a.size = size ∧ Stands a ∧ a.arrived = arrived
  | .Ok (.Complete c), .complete arrived => c.hash = hash ∧ c.size = size ∧ Whole c ∧ c.arrived = arrived
  | _, _ => False

theorem stands_some {a : Assembly} (h : Stands a) : ¬ a.arrived.All a.size.val :=
  good_some (by unfold rowsOf; rw [List.length_map]; exact h.few)

theorem whole_all {c : Complete} (h : Whole c) : c.arrived.All c.size.val :=
  (good_all h.good (by unfold rowsOf; rw [List.length_map]; exact h.all)).1

theorem feed_spec : ∀ (fs : List Frame) {a : Assembly}, Stands a →
    a.feed fs ⦃ r => Shows a.hash a.size r (a.arrived.history a.size.val (fs.map Frame.message)) ⦄
  | [], a, h => by
    simp only [Assembly.feed, spec_ok, List.map_nil, Arrived.history]
    exact ⟨rfl, rfl, h, rfl⟩
  | (header, bytes) :: fs, a, h => by
    simp only [Assembly.feed, List.map_cons]
    apply spec_bind (take_spec h header bytes)
    intro r hr
    unfold Arrived.history
    cases r with
    | Err e =>
      simp only at hr
      rw [show Frame.message (header, bytes) = messageOf header bytes from rfl, hr]
      simp only [spec_ok]
      trivial
    | Ok next =>
      cases next with
      | More b =>
        obtain ⟨hash, size, stands, next⟩ := hr
        rw [show Frame.message (header, bytes) = messageOf header bytes from rfl, next]
        simp only
        rw [ite_eq_right (size ▸ stands_some stands), ← hash, ← size]
        exact feed_spec fs stands
      | Complete c =>
        obtain ⟨hash, size, whole, next⟩ := hr
        rw [show Frame.message (header, bytes) = messageOf header bytes from rfl, next]
        simp only
        rw [ite_eq_left (size ▸ whole_all whole)]
        simp only [spec_ok]
        exact ⟨hash, size, whole, rfl⟩

/-- Everything between our greeting and the comparison with the hash. -/
def exchange (hash : Array U8 20#usize) (said : Array U8 68#usize) (size id : Option I64) (fs : List Frame) :
    Result (Option Metadata) := do
  let asked ← Asked.new hash
  let r ← asked.answered said
  match r with
  | .Err _ => ok none
  | .Ok greeted =>
    let r ← greeted.offered size id
    match r with
    | .Err _ => ok none
    | .Ok (a, _) =>
      let r ← a.feed fs
      match r with
      | .Ok (.Complete c) => do
        let m ← c.join
        ok (some m)
      | _ => ok none

/-- What the code hands to the comparison, in the words of the specification. Nothing means that it gave up, or that
it still waits. -/
noncomputable def result (hash said : List Nat) (size id : Option Int) (ms : List (Message U8)) : Option (List U8) :=
  open Classical in
  if h : Answers hash said ∧ ∃ s n, Offers size id s n then
    match Arrived.nothing.history h.2.choose ms with
    | .complete last => some (last.join h.2.choose)
    | _ => none
  else none

theorem offers_one {size id : Option Int} {s n s' n' : Nat} (h : Offers size id s n) (h' : Offers size id s' n') :
    s = s' := by
  have := h.saysSize.symm.trans h'.saysSize
  simp only [Option.some.injEq] at this
  omega

theorem stands_first {a : Assembly} {size id : Option Int} {n : Nat} (h : Offers size id a.size.val n)
    (none : a.pieces.val = []) : Stands a ∧ a.arrived = Arrived.nothing := by
  constructor
  · refine ⟨h.some, h.notTooLarge, ?_, ?_⟩
    · rw [none]; exact good_nil _
    · rw [none]; exact lt_count.2 (by simpa using h.some)
  · unfold Assembly.arrived; rw [none]; rfl

theorem exchange_spec (hash : Array U8 20#usize) (said : Array U8 68#usize) (size id : Option I64)
    (fs : List Frame) :
    exchange hash said size id fs ⦃ r =>
      r.map (·.bytes.val) = result (numbers hash.val) (numbers said.val) (size.map (·.val)) (id.map (·.val))
        (fs.map Frame.message) ∧
      ∀ m, r = some m → m.hash = hash ⦄ := by
  unfold exchange Asked.new
  simp only [bind_ok]
  apply spec_bind (answered_spec { hash := hash } said)
  intro r hr
  cases r with
  | Err e =>
    simp only [spec_ok]
    refine ⟨?_, fun m h => by cases h⟩
    unfold result
    rw [dite_eq_right fun h => hr h.1]; rfl
  | Ok greeted =>
    obtain ⟨answers, same⟩ := hr
    simp only
    apply spec_bind (offered_spec greeted size id)
    intro r hr
    cases r with
    | Err e =>
      simp only [spec_ok]
      refine ⟨?_, fun m h => by cases h⟩
      unfold result
      rw [dite_eq_right fun h => hr h.2]; rfl
    | Ok pair =>
      obtain ⟨a, n⟩ := pair
      obtain ⟨offers, hash', none⟩ := hr
      obtain ⟨stands, nothing⟩ := stands_first offers none
      have can : Answers (numbers hash.val) (numbers said.val) ∧
          ∃ s n, Offers (size.map (·.val)) (id.map (·.val)) s n := ⟨answers, _, _, offers⟩
      have chosen : can.2.choose = a.size.val := by
        obtain ⟨_, h⟩ := can.2.choose_spec
        exact offers_one h offers
      simp only
      apply spec_bind (feed_spec fs stands)
      intro r hr
      rw [nothing] at hr
      unfold result
      rw [dite_eq_left can, chosen]
      generalize Arrived.nothing.history a.size.val (fs.map Frame.message) = state at hr ⊢
      cases r with
      | Err e =>
        cases state with
        | givenUp => simp
        | waiting _ => exact hr.elim
        | complete _ => exact hr.elim
      | Ok next =>
        cases next with
        | More b =>
          cases state with
          | givenUp => exact hr.elim
          | waiting _ => simp
          | complete _ => exact hr.elim
        | Complete c =>
          cases state with
          | givenUp => exact absurd hr (by simp [Shows])
          | waiting _ => exact absurd hr (by simp [Shows])
          | complete last =>
            obtain ⟨h1, h2, whole, h4⟩ := hr
            simp only
            apply spec_bind (join_spec whole)
            intro m hm
            simp only [spec_ok, Option.map_some, Option.some.injEq]
            refine ⟨by rw [hm.2, h4, h2], ?_⟩
            rintro _ rfl
            rw [hm.1, h1, hash', same]

end bitmagnet_metadata_exchange
