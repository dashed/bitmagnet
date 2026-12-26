module
/-!
# What becomes of a batch that the crawler has the database save

Written without the code. Here every item is there by itself, and a part of the batch remembers every try that its
items went through. The code has only the numbers of items, a counter and a flag. `Promises.lean` proves that it
does the same.
-/

@[expose] public section

namespace Bitmagnet.SaveTries

/-- What a writer says about one try to save a part. -/
inductive Answer where
  | saved
  /-- Not saved, and the part is not to blame. The next one would fail as well. -/
  | busy
  /-- Not saved: the database refuses something in it. -/
  | rejected
  /-- Not saved: it needs more time or memory than it gets. -/
  | tooMuch
  /-- Not saved, and why says little about the part. -/
  | failed
  /-- All of it is saved, or nothing. -/
  | unknown
deriving DecidableEq, Repr

/-- One try, and whether the database could save something else right after it. That is only looked at
where it matters: it says whether the part can be to blame. -/
structure Try where
  answer : Answer
  canSave : Bool
deriving DecidableEq, Repr

/-- How an item ends. -/
inductive End where
  | saved | rejected | tooSlow | unknown
deriving DecidableEq, Repr

/-- So many failures without a clear reason are the fault of the part. -/
def tries : Nat := 3

/-- Items that are tried together. -/
structure Part (α : Type) where
  items : List α
  /-- All tries so far of these items as a part, the last one first. -/
  past : List Try := []
  /-- All tries of the larger parts that had these items before, the last one first. -/
  before : List Try := []

namespace Part

variable {α : Type} (p : Part α)

/-- Nobody knows whether a try has saved it, alone or with others. Nothing that comes later changes that, except a
try that has. -/
def maybeSaved : Bool := (p.past ++ p.before).any fun t => t.answer = .unknown

/-- The tries that count against it. Those of a larger part don't: another item may have been to blame. -/
def failures : Nat := p.past.countP fun t => t.answer ≠ .busy ∧ t.canSave

inductive Next where
  | again (isBusy : Bool)
  | halve
  | ends (how : End)
deriving DecidableEq, Repr

/-- How an item ends that is not tried any more: not saved, for the reason `why`, or nobody knows. -/
def givenUp (why : End) : Next := .ends (if p.maybeSaved then .unknown else why)

/-- It is to blame, or one of its items is. -/
def blamed : Next := if p.items.length ≤ 1 then p.givenUp .rejected else .halve

/-- What follows for a part from its last try, `now`, which is in its past already. The first line that fits
counts. `twice` says that it makes no difference if an item is saved twice. -/
def next (twice : Bool) (now : Try) : Next :=
  if now.answer = .saved then .ends .saved
  else if p.maybeSaved ∧ ¬twice then .ends .unknown
  else if now.answer = .busy then .again true
  else if now.answer = .rejected then p.blamed
  else if now.answer = .tooMuch ∧ 1 < p.items.length then .halve
  else if ¬now.canSave then .again true
  else if now.answer = .tooMuch then p.givenUp .tooSlow
  else if p.failures < tries then .again false
  else p.blamed

/-- The two halves. Each is a new part, and what was tried before is what its items went through. -/
def halves : List (Part α) :=
  let before := p.past ++ p.before
  let half := p.items.length / 2
  [{ items := p.items.take half, before }, { items := p.items.drop half, before }]

end Part

/-- A batch: what has ended, in that order, and the parts that have not. The first of them is tried. -/
structure Batch (α : Type) where
  ended : List (α × End) := []
  parts : List (Part α)

namespace Batch

variable {α : Type}

def new (items : List α) : Batch α := { parts := [{ items }] }

/-- One more try. After the last part has ended there is none, and nothing changes. -/
def step (twice : Bool) (b : Batch α) (now : Try) : Batch α :=
  match b.parts with
  | [] => b
  | p :: rest =>
    let p := { p with past := now :: p.past }
    match p.next twice now with
    | .again _ => { b with parts := p :: rest }
    | .halve => { b with parts := p.halves ++ rest }
    | .ends how => { ended := b.ended ++ p.items.map (·, how), parts := rest }

def run (twice : Bool) (items : List α) (tries : List Try) : Batch α :=
  tries.foldl (step twice) (new items)

/-! ## What this promises

For every batch, and whatever is said about it. -/

/-- **Each item is there once, in its place:** it has ended, or a part still has it. So none is lost, and
none ends twice. -/
def KeepsEachItem : Prop := ∀ (twice : Bool) (items : List α) (ts : List Try),
  let b := run twice items ts
  b.ended.map (·.1) ++ b.parts.flatMap (·.items) = items

/-- **A part ends as saved exactly if its last try has saved it.** -/
def SavedIsSaved : Prop := ∀ (twice : Bool) (p : Part α) (now : Try),
  p.next twice now = .ends .saved ↔ now.answer = .saved

/-- **What may be saved is never said to be not saved.** -/
def DoubtStays : Prop := ∀ (twice : Bool) (p : Part α) (now : Try), p.maybeSaved →
  p.next twice now ≠ .ends .rejected ∧ p.next twice now ≠ .ends .tooSlow

/-- And there is no doubt without a reason. -/
def DoubtHasAReason : Prop := ∀ (twice : Bool) (p : Part α) (now : Try),
  p.next twice now = .ends .unknown → p.maybeSaved

/-- **What may be saved is not tried again if it makes a difference whether an item is saved twice.** -/
def DoubtEndsIt : Prop := ∀ (p : Part α) (now : Try), p.maybeSaved →
  p.next false now = .ends .saved ∨ p.next false now = .ends .unknown

/-- **One item that can't be saved costs no other:** at most one item at a time ends in another way than saved. That
holds for a part that may be saved as well, unless it makes a difference whether an item is saved twice. -/
def OnlyOneIsGivenUp : Prop := ∀ (twice : Bool) (p : Part α) (now : Try) (how : End),
  p.next twice now = .ends how → how = .saved ∨ how = .unknown ∧ ¬twice ∨ p.items.length ≤ 1

/-- **A database that can't save anything costs nothing:** an item is given up only if the database has refused it, or
could save something else right after the last try. The exception is the same. -/
def NobodyIsBlamedForTheDatabase : Prop := ∀ (twice : Bool) (p : Part α) (now : Try) (how : End),
  p.next twice now = .ends how → how = .saved ∨ how = .unknown ∧ ¬twice ∨ now.answer = .rejected ∨ now.canSave

/-- A busy answer changes nothing, except for a part that may be saved and must not be saved twice. The code counts
such answers nowhere. -/
def BusyOnlyWaits : Prop := ∀ (twice : Bool) (p : Part α) (now : Try), now.answer = .busy →
  (p.maybeSaved → twice) → p.next twice now = .again true

/-- **It ends.** Whoever tries so often, without the busy ones, has nothing left. A database that is busy, or
can't save anything, for ever holds the batch for ever. That is meant so. -/
def Ends : Prop := ∀ (twice : Bool) (items : List α) (ts : List Try),
  tries * (2 * max 1 items.length - 1) ≤ ts.countP (fun t => t.answer ≠ .busy ∧ t.canSave) →
    (run twice items ts).parts = []

/-- If the number of items fits into 64 bits, at most 63 parts wait behind the one that is tried. The code has
room for 65. -/
def FewAreOpen : Prop := ∀ (twice : Bool) (items : List α) (ts : List Try),
  items.length < 2 ^ 64 → (run twice items ts).parts.length ≤ 64

end Batch

end Bitmagnet.SaveTries
