module
public import Mathlib.Data.List.Basic
public import Mathlib.Data.List.Nodup
/-!
# What becomes of the hashes of a batch

Written without the code. A batch is a list of hashes, and a hash may be in it more than once. Two lists come from
others: the hashes that somebody may save, and what the database has. What is said here about a hash depends on these
two as sets, not on their order.
-/

@[expose] public section

namespace Triage

/-- What the database has about the files of a torrent. -/
inductive Files where
  | nothing | single | several
  /-- They were too many to save them. -/
  | tooMany
deriving DecidableEq

/-- What the database has of a torrent. The time is a number of microseconds, and so is the one in `Rules`. -/
structure Row (Hash : Type) where
  hash : Hash
  files : Files
  numberOfFiles : Option Nat
  hasCounts : Bool
  countedAt : Option Int

structure Rules where
  /-- A torrent with up to so many files has them saved. -/
  filesSaved : Nat
  /-- Counts from before this moment are old. -/
  oldBefore : Int

/-- What the database lacks of a hash. -/
inductive Lacks where
  | torrent | files | numberOfFiles | savedFiles | counts | newCounts
deriving DecidableEq

inductive Becomes where
  | goesOn (lacks : Lacks)
  | known
  /-- The database has the torrent under its other hash. -/
  | knownOtherName
deriving DecidableEq

variable {Hash : Type}

namespace Row

/-- The database has as much about the files as it would save now. -/
def HasFiles (rules : Rules) (row : Row Hash) : Prop :=
  match row.files with
  | .nothing => False
  | .single => True
  | .several => row.numberOfFiles ≠ none
  | .tooMany => ∃ n, row.numberOfFiles = some n ∧ rules.filesSaved < n

/-- It has the counts, and they are not old. -/
def HasNewCounts (rules : Rules) (row : Row Hash) : Prop :=
  row.hasCounts = true ∧ ∃ moment, row.countedAt = some moment ∧ rules.oldBefore ≤ moment

/-- What a torrent of the database can lack. Whoever has the torrent knows the counts too, so they come second. -/
def Is (rules : Rules) (row : Row Hash) : Lacks → Prop
  | .torrent => False
  | .files => row.files = .nothing
  | .numberOfFiles => (row.files = .several ∨ row.files = .tooMany) ∧ row.numberOfFiles = none
  | .savedFiles => row.files = .tooMany ∧ ∃ n, row.numberOfFiles = some n ∧ n ≤ rules.filesSaved
  | .counts => row.HasFiles rules ∧ row.hasCounts = false
  | .newCounts => row.HasFiles rules ∧ row.hasCounts = true ∧ ¬ row.HasNewCounts rules

end Row

/-- Only somebody who has the torrent can tell this. Any node can tell the counts. -/
def Lacks.NeedsAPeer (lacks : Lacks) : Prop := lacks ≠ .counts ∧ lacks ≠ .newCounts

/-- What the database has of a hash. If it says more than one thing, the last one counts. -/
def rowOf [DecidableEq Hash] (rows : List (Row Hash)) (hash : Hash) : Option (Row Hash) :=
  (rows.filter (·.hash = hash)).getLast?

/-- What may become of a hash that somebody may save. `underOther` says that the database has its torrent, but under
the other one of its two hashes. That only matters if it has nothing under this one. -/
def Fits (rules : Rules) (row : Option (Row Hash)) (underOther : Prop) : Becomes → Prop
  | .goesOn lacks => match row with
    | none => lacks = .torrent ∧ ¬ underOther
    | some row => row.Is rules lacks
  | .known => ∃ r, row = some r ∧ r.HasFiles rules ∧ r.HasNewCounts rules
  | .knownOtherName => row = none ∧ underOther

/-- The hashes of a batch, each once, with the place where it comes first. -/
def firsts [DecidableEq Hash] (batch : List Hash) : List (Hash × Nat) :=
  batch.zipIdx.filter fun (hash, place) => hash ∉ batch.take place

/-- Those of them that somebody may save. -/
def allowed [DecidableEq Hash] (batch answer : List Hash) : List (Hash × Nat) :=
  (firsts batch).filter (·.1 ∈ answer)

/-- What becomes of one place of a batch. -/
inductive End where
  /-- The same hash stands further ahead. -/
  | double
  /-- Nobody may save it. -/
  | blocked
  | becomes (what : Becomes)

/-- What has to become of a place, from what stands in the batch, which hashes somebody may save (`answer`), what the
database has under these hashes (`rows`), and which of them it has under another one (`others`). -/
def EndsAs [DecidableEq Hash] (batch answer others : List Hash) (rows : List (Row Hash)) (rules : Rules)
    (place : Nat) (hash : Hash) : End → Prop
  | .double => hash ∈ batch.take place
  | .blocked => hash ∉ batch.take place ∧ hash ∉ answer
  | .becomes what => hash ∉ batch.take place ∧ hash ∈ answer ∧ Fits rules (rowOf rows hash) (hash ∈ others) what

end Triage
