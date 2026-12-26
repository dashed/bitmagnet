module
public import Mathlib.Algebra.BigOperators.Ring.Finset
public import Mathlib.Algebra.Order.BigOperators.Group.Finset
public import Mathlib.Algebra.Order.Floor.Div
public import Mathlib.Data.Fintype.BigOperators
/-!
# Stages with a fixed number of places

Written without the code. A run is a list of pieces of work for each stage, with the tick at which each one starts
and the ticks for which it holds its place. That there are never more of them at work than the stage has places is
all that is asked of it. What a number of places can do follows from that, in `Promises.lean`.
-/

@[expose] public section

namespace StagePlaces

variable {n : Nat}

/-- `n` stages: what one place costs, for how many ticks one saved torrent holds places there, with all its pieces of
work together, and the most places that the stage can use, if there is such a number. -/
structure Stages (n : Nat) where
  cost : Fin n → Nat
  held : Fin n → Nat
  most : Fin n → Option Nat

/-- What a split costs. -/
def Stages.price (c : Stages n) (places : Fin n → Nat) : Nat := ∑ i, c.cost i * places i

/-- The splits to choose from: each stage has a place and no more than it can use, and together they cost no more than
the budget. -/
structure Stages.Allows (c : Stages n) (budget : Nat) (places : Fin n → Nat) : Prop where
  one : ∀ i, 1 ≤ places i
  usable : ∀ i, ∀ most ∈ c.most i, places i ≤ most
  within : c.price places ≤ budget

/-- The same stages, if each could use any number of places. -/
def Stages.withoutLimits (c : Stages n) : Stages n := { c with most := fun _ => none }

/-- What one place in each stage costs. -/
def Stages.oneEach (c : Stages n) : Nat := ∑ i, c.cost i

/-- What it costs to save one torrent in each tick. -/
def Stages.perTorrent (c : Stages n) : Nat := ∑ i, c.cost i * c.held i

/-- A piece of work holds one place from the tick `start` on, for `held` ticks. -/
structure Piece where
  torrent : Nat
  start : Nat
  held : Nat

def Piece.isAtWork (p : Piece) (tick : Nat) : Bool := p.start ≤ tick && tick < p.start + p.held

def atWork (pieces : List Piece) (tick : Nat) : Nat := pieces.countP (·.isAtWork tick)

/-- For how many ticks these pieces hold places, all together. -/
def placeTime (pieces : List Piece) : Nat := (pieces.map (·.held)).sum

/-- In these `ticks`, with these `places`, so many torrents are `saved`. A stage may also work on what is never
saved: then the saved ones have cost that too, and `held` is larger. -/
structure IsRun (held places : Fin n → Nat) (saved ticks : Nat) (pieces : Fin n → List Piece) : Prop where
  ends : ∀ i, ∀ p ∈ pieces i, p.start + p.held ≤ ticks
  limit : ∀ i tick, atWork (pieces i) tick ≤ places i
  /-- `held` is the average of this run, or less. -/
  needs : ∀ i, saved * held i ≤ placeTime (pieces i)

/-- A rate limit: in any `period` ticks that follow each other, at most so many pieces of work start. -/
def StartsAtMost (starts period : Nat) (pieces : List Piece) : Prop :=
  ∀ first, pieces.countP (fun p => first ≤ p.start && p.start < first + period) ≤ starts

/-- Each stage begins with a torrent when the stages before it are done with it. -/
def InOrder (pieces : Fin n → List Piece) : Prop :=
  ∀ i j, i < j → ∀ p ∈ pieces i, ∀ q ∈ pieces j, p.torrent = q.torrent → p.start + p.held ≤ q.start

/-- As far as the places go, `saved` torrents in so many `ticks` are possible: `saved / ticks` is no more than
`places i / held i`, for any stage. -/
def Carries (held places : Fin n → Nat) (saved ticks : Nat) : Prop := ∀ i, saved * held i ≤ places i * ticks

/-- `places i / held i ≤ places j / held j`: stage `i` holds up the others at least as much as stage `j`. -/
def IsAsTight (held places : Fin n → Nat) (i j : Fin n) : Prop := places i * held j ≤ places j * held i

/-- As few places as the rate `saved / ticks` needs: `saved * held i / ticks`, rounded up, and at least one. -/
def Stages.needs (c : Stages n) (saved ticks : Nat) (i : Fin n) : Nat :=
  max 1 (saved * c.held i ⌈/⌉ ticks)

end StagePlaces
