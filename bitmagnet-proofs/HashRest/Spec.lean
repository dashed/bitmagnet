module
public import Mathlib.Data.Finset.Card
public import Mathlib.Data.List.Basic
/-!
# Which hashes rest before their next lookup

Written without the code. What a memory without any limit would know of a hash is `remembered`. The one that there is
has a fixed size and forgets. `Promises.lean` says what it has in common with this one.

A `print` is what tells a hash from others, and time is counted in minutes.
-/

@[expose] public section

namespace HashRest

/-- How a lookup ends. -/
inductive End where
  | found
  /-- Nobody had it, or the time was up. -/
  | failed
  /-- Somebody had it, but it can't be read. -/
  | unreadable
  /-- Too many others waited to ask its peers. -/
  | busy
  /-- The node that has named the hash didn't answer. -/
  | noAnswer
  /-- There was no memory for what the peers sent. -/
  | noRoom
  deriving DecidableEq

/-- What is remembered of a hash. -/
structure Entry where
  /-- How many lookups have failed. 4 stands for more, too. -/
  failures : Nat
  /-- The first minute in which it doesn't rest any more. -/
  over : Nat

/-- For how many minutes a hash rests after a failed lookup, if so many have failed before. -/
def restAfter : Nat → Nat
  | 0 => 60
  | 1 => 120
  | 2 => 240
  | _ => 360

/-- What a hash is without anything that is remembered: no lookup has failed. -/
def failuresOf (known : Option Entry) : Nat := known.elim 0 (·.failures)

/-- Whether the hash is left alone in the minute `now`. Those that are there to compare with never are: `mayRest` is
false for them. -/
def restsAt (mayRest : Bool) (now : Nat) (known : Option Entry) : Bool :=
  mayRest && known.elim false (now < ·.over)

/-- What is remembered after a lookup that ends in the minute `now`. If the hash rests already, the lookup began
before that, and only a find counts. -/
def after (mayRest : Bool) (now : Nat) (known : Option Entry) : End → Option Entry
  | .found => none
  | .failed => if restsAt mayRest now known then known else
      some ⟨min (failuresOf known + 1) 4, now + restAfter (failuresOf known)⟩
  | .unreadable => if restsAt mayRest now known then known else some ⟨4, now + 360⟩
  | .busy => if restsAt mayRest now known then known else some ⟨failuresOf known, now + 10⟩
  | .noAnswer => known
  | .noRoom => known

/-- The end of a lookup. -/
structure Lookup where
  print : Nat
  mayRest : Bool
  minute : Nat
  ended : End

/-- What a memory without any limit knows of a hash after these lookups. -/
def remembered (print : Nat) (lookups : List Lookup) : Option Entry :=
  lookups.foldl (fun known l => if l.print = print then after l.mayRest l.minute known l.ended else known) none

/-- The lookups come in the order in which they end, and none ends after the minute `now`. -/
def InOrder (lookups : List Lookup) (now : Nat) : Prop :=
  lookups.Pairwise (·.minute ≤ ·.minute) ∧ ∀ l ∈ lookups, l.minute ≤ now

/-- How many different hashes there are. -/
def hashes (lookups : List Lookup) : Nat := (lookups.map (·.print)).toFinset.card

/-- After these ends a hash rests. -/
def End.isReason : End → Bool
  | .failed | .unreadable | .busy => true
  | .found | .noAnswer | .noRoom => false

end HashRest
