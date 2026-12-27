module
/-!
# Which finds of a batch the crawler saves

Written without the code. Each find is judged by looking at all finds before it and what became of them. The
code goes through them once and keeps two lists. `Promises.lean` proves that it says the same.
-/

@[expose] public section

namespace Bitmagnet.SavePlan

/-- The name of a torrent: the hash that the crawler has asked for, 20 bytes. -/
abbrev Name := List UInt8
/-- The whole hash of a version 2, 32 bytes. -/
abbrev Full := List UInt8

/-- A torrent as the crawler has found it. -/
structure Find where
  name : Name
  /-- The hashes of the metadata that came. -/
  v1 : Option Name
  v2 : Option Full
  /-- The name of the torrent with this version 2 in the database, as far as that is known. -/
  stored : Option Name
deriving DecidableEq, Repr

/-- What becomes of a find. -/
inductive Verdict where
  | save
  /-- The database or this batch has the same torrent under another name. -/
  | hasAnotherName
  /-- The batch has had this name before. -/
  | again
  /-- The metadata is not that of the name. -/
  | wrongMetadata
deriving DecidableEq, Repr

/-- Whether the metadata is that of the name. A torrent of version 2 is also known by the first 20 bytes of
its hash. -/
def Find.isItsMetadata (f : Find) : Bool :=
  f.v1 = some f.name ∨ f.v2.any fun v2 => v2.take 20 = f.name

/-- Whether both are the same torrent, as their version 2 says. -/
def Find.isSameTorrent (f g : Find) : Bool :=
  f.isItsMetadata ∧ g.isItsMetadata ∧ f.v2.isSome ∧ f.v2 = g.v2

/-- What the batch had before, and what became of it. -/
abbrev Before := List (Find × Verdict)

/-- The database has the torrent of this metadata under another name. -/
def Find.isStoredElsewhere (f : Find) : Bool :=
  f.isItsMetadata ∧ f.v2.isSome ∧ f.stored.any (· ≠ f.name)

/-- The first line that fits counts. A find that has another name counts for nothing that comes later. -/
def Find.verdict (f : Find) (before : Before) : Verdict :=
  let counts := before.filter fun g => g.2 ≠ .hasAnotherName
  if f.isStoredElsewhere ∨ counts.any (fun g => f.isSameTorrent g.1 ∧ g.1.name ≠ f.name) then .hasAnotherName
  else if counts.any (fun g => g.1.name = f.name) then .again
  else if f.isItsMetadata then .save
  else .wrongMetadata

def judge (finds : List Find) : Before :=
  finds.foldl (fun before f => before ++ [(f, f.verdict before)]) []

/-- The finds of a batch that are saved. -/
def saved (finds : List Find) : List Find := ((judge finds).filter fun g => g.2 = .save).map (·.1)

/-- Attach each occurrence's payload to its own verdict, then keep the named rows in input order. -/
def attached {α : Type} (decisions : Before) (payloads : List α) : List (Name × α) :=
  ((decisions.zip payloads).filter fun x => x.1.2 = .save).map fun x => (x.1.1.name, x.2)

/-- Rows that go into one statement, or torrents that go into one job: at most so many at a time, and at least
one. -/
def chunks {α : Type} (atMost : Nat) : List α → List (List α)
  | [] => []
  | x :: rows => (x :: rows).take (max 1 atMost) :: chunks atMost ((x :: rows).drop (max 1 atMost))
termination_by rows => rows.length
decreasing_by simp only [List.length_drop, List.length_cons]; omega

/-! ## What this promises

For every batch, in any order. -/

/-- **Each find gets one verdict, in its place.** So none is left out without a reason. -/
def EachHasAVerdict : Prop := ∀ finds, (judge finds).map (·.1) = finds

/-- **No torrent is saved twice:** not under one name, and not under two. -/
def NoneTwice : Prop := ∀ finds, (saved finds).Pairwise fun f g => f.name ≠ g.name ∧ ¬f.isSameTorrent g

/-- **What is saved belongs to its name**, and the database doesn't have it under another one. -/
def SavedIsRight : Prop := ∀ finds, ∀ f ∈ saved finds, f.isItsMetadata ∧ ¬f.isStoredElsewhere

/-- **Nothing is lost.** If the metadata of all finds is right, then each of them is saved, or the same name
is, or the same torrent under the name that came first, or the database has it under another name.

If the metadata of a find is wrong, a later one with the same name is left out all the same. What came first
counts, as in Go. The crawler doesn't hand on such metadata. -/
def NothingIsLost : Prop := ∀ finds, (∀ f ∈ finds, f.isItsMetadata) → ∀ f ∈ finds,
  f.isStoredElsewhere ∨ ∃ g ∈ saved finds, g.name = f.name ∨
    ∃ h ∈ finds, h.name = g.name ∧ f.isSameTorrent h

/-- **Each row is in one chunk, in its place**, and none is too large or empty. -/
def ChunksAreRight (α : Type) : Prop := ∀ (atMost : Nat) (rows : List α),
  (chunks atMost rows).flatten = rows ∧ ∀ c ∈ chunks atMost rows, 1 ≤ c.length ∧ c.length ≤ max 1 atMost

/-- A page has a missing name just where the answer supplied none. A name that is present must
itself be from that answer and no greater than any other name for that full hash. -/
def LeastName (rows : List (Full × Name)) (key : Full) : Option Name → Prop
  | none => ∀ n, (key, n) ∉ rows
  | some n => (key, n) ∈ rows ∧ ∀ m, (key, m) ∈ rows → n ≤ m

/-- All the answers remain associated with the same questions in order. -/
def Resolves (asked : List Full) (rows : List (Full × Name)) (answer : List (Full × Option Name)) : Prop :=
  answer.map Prod.fst = asked ∧ ∀ pair ∈ answer, LeastName rows pair.1 pair.2

end Bitmagnet.SavePlan
