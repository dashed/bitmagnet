module
/-!
# Metadata in pieces

Written without the code. A torrent's metadata is a list of bytes, cut into pieces of 16 KiB, and a peer sends each
piece in a message of its own. Which messages bring a piece that is wanted, and what has arrived after them, is all
that is said here. That the pieces then are the metadata is proven from it.

Before that, both sides greet each other, and the peer says how large the metadata is.
-/

@[expose] public section

namespace MetadataExchange

variable {α : Type}

/-! ## The greeting -/

/-- How long the name of the protocol is, and the name. -/
def protocol : List Nat := 19 :: "BitTorrent protocol".toList.map Char.toNat

/-- What we say first: that we know the extension protocol and the DHT, which torrent we mean, and who we are. -/
def hello (hash us : List Nat) : List Nat := protocol ++ [0, 0, 0, 0, 0, 0x10, 0, 1] ++ hash ++ us

/-- The answer to it has the same protocol and the same torrent, and its sender knows the extension protocol. All
else in it can be anything. -/
structure Answers (hash said : List Nat) : Prop where
  protocol : said.take 20 = protocol
  extensions : (said.getD 25 0).testBit 4 = true
  hash : (said.drop 28).take 20 = hash

/-! ## The offer -/

/-- Metadata has to be smaller than this. -/
def tooLarge : Nat := 10 * 1024 * 1024

/-- The peer has metadata of `size` bytes, and messages about it get the number `id`. 0 is the number of the message
that says so. -/
structure Offers (saysSize saysId : Option Int) (size id : Nat) : Prop where
  saysSize : saysSize = some (size : Int)
  saysId : saysId = some (id : Int)
  some : 0 < size
  notTooLarge : size < tooLarge
  notZero : 0 < id
  fits : id < 255

/-! ## The pieces -/

/-- The size of each piece but the last one. -/
def pieceSize : Nat := 16 * 1024

/-- Piece `i` of the metadata: what comes after the first `i` pieces, up to 16 KiB of it. -/
def cut (whole : List α) (i : Nat) : List α := (whole.drop (i * pieceSize)).take pieceSize

/-- How long piece `i` of metadata of this size is. There is no such piece if that is 0. -/
def lengthOf (size i : Nat) : Nat := min pieceSize (size - i * pieceSize)

/-- How many pieces there are: the first number that no piece has. -/
def count (size : Nat) : Nat := (size + (pieceSize - 1)) / pieceSize

/-- A message about metadata. The numbers are the peer's, so they can be anything. -/
structure Message (α : Type) where
  kind : Int
  piece : Int
  /-- How large the metadata is, if the message says it. -/
  size : Option Int
  bytes : List α

/-- The peer won't send a piece. -/
def Message.IsRejection (m : Message α) : Prop := m.kind = 2

/-- The message says that it brings a piece. -/
def Message.IsPiece (m : Message α) : Prop := m.kind = 1

instance (m : Message α) : Decidable m.IsPiece := inferInstanceAs (Decidable (m.kind = 1))
instance (m : Message α) : Decidable m.IsRejection := inferInstanceAs (Decidable (m.kind = 2))

/-- What has arrived: the bytes of each piece that is there. -/
abbrev Arrived (α : Type) := Nat → Option (List α)

def Arrived.nothing : Arrived α := fun _ => none

def Arrived.add (arrived : Arrived α) (i : Nat) (bytes : List α) : Arrived α :=
  fun j => if j = i then some bytes else arrived j

/-- The message brings piece `i`, which is still missing, and brings all of it. -/
structure Brings (size : Nat) (arrived : Arrived α) (m : Message α) (i : Nat) : Prop where
  isPiece : m.IsPiece
  sameSize : ∀ said, m.size = some said → said = size
  number : m.piece = i
  exists_ : i < count size
  missing : arrived i = none
  whole : m.bytes.length = lengthOf size i

/-- What there is after a message. Nothing if the peer is given up. -/
noncomputable def Arrived.after (size : Nat) (arrived : Arrived α) (m : Message α) : Option (Arrived α) :=
  open Classical in
  if m.IsRejection then none
  else if ¬ m.IsPiece then some arrived
  else if Brings size arrived m m.piece.toNat then some (arrived.add m.piece.toNat m.bytes)
  else none

/-- Every piece is there. -/
def Arrived.All (size : Nat) (arrived : Arrived α) : Prop := ∀ i < count size, (arrived i).isSome

/-- What has become of a peer after some messages. -/
inductive State (α : Type) where
  | givenUp
  | waiting (arrived : Arrived α)
  | complete (arrived : Arrived α)

/-- One message after the other. Once every piece is there, nothing more is read. -/
noncomputable def Arrived.history (size : Nat) : Arrived α → List (Message α) → State α
  | arrived, [] => .waiting arrived
  | arrived, m :: rest =>
    open Classical in
    match arrived.after size m with
    | none => .givenUp
    | some next => if next.All size then .complete next else next.history size rest

/-- The pieces one after the other. -/
def Arrived.join (size : Nat) (arrived : Arrived α) : List α :=
  (List.range (count size)).flatMap fun i => (arrived i).getD []

end MetadataExchange
