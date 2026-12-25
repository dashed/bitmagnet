module
public import Mathlib.Data.Finset.Card
/-!
# What the routing table of the DHT promises

Written without the code: a finite set of IDs, the rule that says which ID may join it, and a value for each
member. Nothing here mentions a tree, and nothing here is executed. `Promises.lean` proves that the Rust code
does this.
-/

@[expose] public section

namespace Bitmagnet.Dht

/-- The ID of a node, or the hash of a torrent: 20 bytes, read as one number, first byte first. -/
abbrev Id := BitVec 160

/-- How many first bits two IDs share. -/
def shared (a b : Id) : Nat := (a ^^^ b).clz.toNat

/-- The three values that a table is made with. -/
structure Rules where
  /-- The ID of this node. -/
  origin : Id
  /-- How many IDs a bucket takes without further questions. -/
  capacity : Nat
  /-- Whether a full bucket still takes an ID that is close enough to the origin. -/
  splitting : Bool

inductive Answer where
  | rejected | accepted | alreadyExists
deriving DecidableEq, Repr

/-- A finite set of IDs, and something that belongs to each of them. -/
structure Members (V : Type) where
  ids : Finset Id
  value : Id → Option V
  each_has_one : ∀ a, a ∈ ids ↔ (value a).isSome = true

namespace Members

variable {V : Type}

def empty : Members V := ⟨∅, fun _ => none, by simp⟩

/-- `a` with the value `v`, whether `a` was there or not, and all others as they were. -/
def put (M : Members V) (a : Id) (v : V) : Members V :=
  ⟨insert a M.ids, fun x => if x = a then some v else M.value x, fun x => by
    by_cases h : x = a <;> simp [h, M.each_has_one]⟩

/-- All but `a`. -/
def drop (M : Members V) (a : Id) : Members V :=
  ⟨M.ids.erase a, fun x => if x = a then none else M.value x, fun x => by
    by_cases h : x = a <;> simp [h, M.each_has_one]⟩

end Members

namespace Rules

variable (r : Rules)

/-- Kademlia's distance to the origin. -/
def distance (a : Id) : Id := a ^^^ r.origin

/-- IDs that share equally many first bits with the origin are in one bucket. -/
def bucket (a : Id) : Nat := shared a r.origin

def inBucket (S : Finset Id) (b : Nat) : Nat := (S.filter fun x => r.bucket x = b).card

/-- `x` shares more first bits with `a` than every other member does. -/
def Nearest (S : Finset Id) (a x : Id) : Prop := ∀ y ∈ S, y ≠ x → shared y a < shared x a

instance (S : Finset Id) (a x : Id) : Decidable (Nearest S a x) := by unfold Nearest; infer_instance

/-- How many members count as closer to the origin than `a`.

A member does if its distance is smaller, with one exception, which is Go's: the one member that is
nearest to `a`, if there is one, counts if its distance has a 1 wherever that of `a` has one. -/
def closer (S : Finset Id) (a : Id) : Nat :=
  (S.filter fun x =>
    if Nearest S a x then r.distance a &&& r.distance x = r.distance a
    else r.distance x < r.distance a).card

/-- The rule of admission for an ID that is neither the origin nor a member. -/
def HasRoom (S : Finset Id) (a : Id) : Prop :=
  r.inBucket S (r.bucket a) < r.capacity ∨ (r.splitting = true ∧ r.closer S a < r.capacity)

instance (S : Finset Id) (a : Id) : Decidable (r.HasRoom S a) := by unfold HasRoom; infer_instance

/-- A member keeps the value that it has. -/
def put {V : Type} (M : Members V) (a : Id) (v : V) : Answer × Members V :=
  if a = r.origin then (.rejected, M)
  else if a ∈ M.ids then (.alreadyExists, M)
  else if r.HasRoom M.ids a then (.accepted, M.put a v)
  else (.rejected, M)

/-- The order of `closest`, which is Go's. First comes what shares more first bits with the target.
Among those that share equally many, it is what is closer to the origin, not to the target. -/
def Before (target x y : Id) : Prop :=
  shared y target < shared x target ∨
    (shared y target = shared x target ∧ r.distance x < r.distance y)

/-- `l` has the first `limit` members in that order, or all if there are fewer. -/
structure IsClosest (S : Finset Id) (target : Id) (limit : Nat) (l : List Id) : Prop where
  members : ∀ x ∈ l, x ∈ S
  distinct : l.Nodup
  length : l.length = min limit S.card
  ordered : l.Pairwise (r.Before target)
  first : ∀ x ∈ l, ∀ y ∈ S, y ∉ l → r.Before target x y

end Rules

/-- What may be asked of a table that changes it. -/
inductive Step (V : Type) where
  | put (a : Id) (v : V)
  /-- Another value for a member. Nothing happens if it is none. -/
  | change (a : Id) (v : V)
  | drop (a : Id)

/-- `was` is the value that the ID had, or `none` if it was no member. -/
inductive Reply (V : Type) where
  | put (answer : Answer)
  | change (was : Option V)
  | drop (was : Option V)

namespace Rules

variable (r : Rules) {V : Type}

def step (M : Members V) : Step V → Reply V × Members V
  | .put a v => (.put (r.put M a v).1, (r.put M a v).2)
  | .change a v => (.change (M.value a), if a ∈ M.ids then M.put a v else M)
  | .drop a => (.drop (M.value a), M.drop a)

/-- One step after the other, with what each is answered. -/
def run (M : Members V) : List (Step V) → List (Reply V) × Members V
  | [] => ([], M)
  | s :: rest => ((r.step M s).1 :: (run (r.step M s).2 rest).1, (run (r.step M s).2 rest).2)

theorem card_step (M : Members V) (s : Step V) : (r.step M s).2.ids.card ≤ M.ids.card + 1 := by
  cases s with
  | drop a => exact (Finset.card_erase_le).trans (Nat.le_succ _)
  | change a v =>
    simp only [step]
    split
    · exact Finset.card_insert_le _ _
    · exact Nat.le_succ _
  | put a v =>
    simp only [step, put]
    split
    · exact Nat.le_succ _
    split
    · exact Nat.le_succ _
    split
    · exact Finset.card_insert_le _ _
    · exact Nat.le_succ _

end Rules
end Bitmagnet.Dht
