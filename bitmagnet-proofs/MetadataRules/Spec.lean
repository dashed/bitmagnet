module
public import Mathlib.Tactic.Common
/-!
# What becomes of a hash whose metadata we have, and whom we ask for it

Written without the code. Metadata is what the rules ask about, with numbers that have no limit. That a size fits into
its column is one of the rules here, not something that is taken for granted.
-/

@[expose] public section

namespace MetadataRules

/-- What the rules ask about metadata that has the hash which was asked for. -/
structure Metadata where
  hasV1 : Prop
  hasV2 : Prop
  /-- The hash is the SHA-1 of the metadata. -/
  isSha1 : Prop
  /-- It is the first part of its SHA-256. -/
  isSha256 : Prop
  /-- The bytes of the name. -/
  name : Nat
  /-- The name and all paths are text that the database takes. -/
  isText : Prop
  /-- The bytes of all files together. -/
  size : Nat
  files : Nat

/-- It can be saved as what it is. The size is a `bigint` there, and the number of files an `integer`. -/
structure Metadata.CanBeSaved (m : Metadata) : Prop where
  /-- The hash is the one that a torrent of this version has. -/
  hash : m.hasV1 ∧ m.isSha1 ∨ m.hasV2 ∧ m.isSha256
  size : m.size < 2 ^ 63
  files : m.files < 2 ^ 31

/-- We want it. These are the three checks of the Go app that block a hash, and there is no other. -/
structure Metadata.IsWanted (m : Metadata) : Prop where
  name : 8 ≤ m.name
  large : 1024 ≤ m.size
  text : m.isText

/-- What can become of the hash. -/
inductive End where
  | saved (size : Nat)
  /-- Not saved, and not for good. -/
  | rests
  /-- Never looked for again. -/
  | blocked
  /-- Another peer is asked. -/
  | goesOn

/-- What has to become of it. Every other peer has the same metadata, so nobody else is asked. -/
def Metadata.Ends (m : Metadata) : End → Prop
  | .saved size => m.CanBeSaved ∧ m.IsWanted ∧ size = m.size
  | .rests => ¬ m.CanBeSaved
  | .blocked => m.CanBeSaved ∧ ¬ m.IsWanted
  | .goesOn => False

/-- Each metadata has an end. -/
theorem Metadata.has_an_end (m : Metadata) : ∃ e, m.Ends e := by
  by_cases can : m.CanBeSaved
  · by_cases want : m.IsWanted
    · exact ⟨.saved m.size, can, want, rfl⟩
    · exact ⟨.blocked, can, want⟩
  · exact ⟨.rests, can⟩

/-- And only one. -/
theorem Metadata.has_one_end {m : Metadata} {e e' : End} (h : m.Ends e) (h' : m.Ends e') : e = e' := by
  cases e <;> cases e' <;> simp_all [Metadata.Ends]

/-- Of each version some metadata is saved: the rules don't refuse everything. -/
theorem some_metadata_is_saved (v1 v2 : Prop) (known : v1 ∨ v2) :
    Metadata.Ends ⟨v1, v2, v1, v2, 8, True, 1024, 1⟩ (.saved 1024) :=
  ⟨⟨known.imp (fun h => ⟨h, h⟩) (fun h => ⟨h, h⟩), by simp, by simp⟩, ⟨by simp, by simp, trivial⟩, rfl⟩

/-! ## A whole lookup

The peers of a hash get their turns one after another, until one of them has the metadata. -/

/-- What comes of the turn of a peer. -/
inductive Gift where
  /-- Nothing that has the hash: it can't be reached, breaks off, or sends something else. -/
  | nothing
  /-- More than there was room for at that time. So nobody knows what it was. -/
  | tooMuch
  /-- Too many others wait for its address, so it was not asked. -/
  | busy
  /-- Bytes that have the hash, and that we can't read. -/
  | unreadable
  | metadata (m : Metadata)

/-- It has the hash. Then every other peer has the same. -/
def Gift.HasTheHash : Gift → Prop
  | .nothing | .tooMuch | .busy => False
  | .unreadable | .metadata _ => True

def Gift.isBusy : Gift → Bool
  | .busy => true
  | _ => false

/-- What becomes of the hash after this gift. -/
def Gift.Ends : Gift → End → Prop
  | .nothing, e | .tooMuch, e | .busy, e => e = .goesOn
  | .unreadable, e => e = .rests
  | .metadata m, e => m.Ends e

/-- What a peer gives in its turn, and what it would give in another one. -/
structure Peer where
  first : Gift
  second : Gift

structure Turn where
  /-- The place of the peer among the others. -/
  place : Nat
  gift : Gift
  /-- It had one before. -/
  isSecond : Bool

/-- All turns that these peers get as long as none of them has the metadata: each has one, in their order. Then those
that were busy have another one, in the same order. -/
def turns (peers : List Peer) : List Turn :=
  peers.zipIdx.map (fun (peer, place) => ⟨place, peer.first, false⟩) ++
    (peers.zipIdx.filter fun (peer, _) => peer.first.isBusy).map fun (peer, place) => ⟨place, peer.second, true⟩

/-- With three peers, of which the first and the last are busy. -/
example (a b c : Gift) : turns [⟨.busy, a⟩, ⟨.nothing, b⟩, ⟨.busy, c⟩] =
    [⟨0, .busy, false⟩, ⟨1, .nothing, false⟩, ⟨2, .busy, false⟩, ⟨0, a, true⟩, ⟨2, c, true⟩] := rfl

/-- How a lookup ends. -/
inductive Close where
  /-- With metadata, and this became of the hash. -/
  | settled (e : End)
  /-- No peer had it. -/
  | nobody
  /-- No peer had it as far as we know, but we had no room for what one of them sent. -/
  | noRoom
  /-- No peer had it as far as we know, but one was busy in both of its turns. There was room for all others. -/
  | busy

/-- A lookup for which these turns are left has taken the turns `had` and has ended like this. -/
def Looks (turns had : List Turn) : Close → Prop
  | .settled e => ∃ before turn after, turns = before ++ turn :: after ∧ (∀ t ∈ before, ¬ t.gift.HasTheHash) ∧
      turn.gift.HasTheHash ∧ turn.gift.Ends e ∧ had = before ++ [turn]
  | .nobody => (∀ t ∈ turns, ¬ t.gift.HasTheHash ∧ t.gift ≠ .tooMuch ∧ ¬ (t.isSecond ∧ t.gift = .busy)) ∧ had = turns
  | .noRoom => (∀ t ∈ turns, ¬ t.gift.HasTheHash) ∧ (∃ t ∈ turns, t.gift = .tooMuch) ∧ had = turns
  | .busy => (∀ t ∈ turns, ¬ t.gift.HasTheHash ∧ t.gift ≠ .tooMuch) ∧ (∃ t ∈ turns, t.isSecond ∧ t.gift = .busy) ∧
      had = turns

/-- The places of the peers that were really asked. -/
def asked (had : List Turn) : List Nat :=
  (had.filter fun t => !t.gift.isBusy).map Turn.place

end MetadataRules
