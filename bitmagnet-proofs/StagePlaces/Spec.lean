module
public import Mathlib.Algebra.BigOperators.Ring.Finset
public import Mathlib.Algebra.Order.BigOperators.Group.Finset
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

/-- `n` stages: what one place costs, and for how many ticks one saved torrent holds places there, with all its
pieces of work together. -/
structure Stages (n : Nat) where
  cost : Fin n → Nat
  held : Fin n → Nat

/-- What a split costs. -/
def Stages.price (c : Stages n) (places : Fin n → Nat) : Nat := ∑ i, c.cost i * places i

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

/-- Each stage begins with a torrent when the stages before it are done with it. -/
def InOrder (pieces : Fin n → List Piece) : Prop :=
  ∀ i j, i < j → ∀ p ∈ pieces i, ∀ q ∈ pieces j, p.torrent = q.torrent → p.start + p.held ≤ q.start

/-- As far as the places go, `saved` torrents in so many `ticks` are possible: `saved / ticks` is no more than
`places i / held i`, for any stage. -/
def Carries (held places : Fin n → Nat) (saved ticks : Nat) : Prop := ∀ i, saved * held i ≤ places i * ticks

/-- `places i / held i ≤ places j / held j`: stage `i` holds up the others at least as much as stage `j`. -/
def IsAsTight (held places : Fin n → Nat) (i j : Fin n) : Prop := places i * held j ≤ places j * held i

/-- One place for each stage, and what is left of the budget in proportion to `held`, rounded down. -/
def Stages.split (c : Stages n) (budget : Nat) (i : Fin n) : Nat :=
  1 + (budget - c.oneEach) * c.held i / c.perTorrent

end StagePlaces
