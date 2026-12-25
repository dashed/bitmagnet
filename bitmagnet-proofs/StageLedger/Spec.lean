module
/-!
# What the books of a crawler stage promise

Written without the code. Here every item that a stage took, and every result that it found, is there by
itself and has one fate at a time. The code has only numbers. `Promises.lean` proves that they are the true
ones: how many items or results have each fate.
-/

@[expose] public section

namespace Bitmagnet.Stage

/-- Where an item is, or how it left. Batches have numbers, in the order in which they went to work. -/
inductive Item where
  /-- In the batch that fills up. -/
  | filling
  | atWork (batch : Nat)
  | worked | gaveUp | dropped | unsure | failed
deriving DecidableEq, Repr

/-- Where a result is, or how it left. -/
inductive Found where
  | waiting (batch : Nat)
  | handedOn | refused | dropped
deriving DecidableEq, Repr

def Item.isAtWork : Item → Bool
  | .atWork _ => true
  | _ => false

def Found.isWaiting : Found → Bool
  | .waiting _ => true
  | _ => false

/-- How the work on a batch ends. -/
inductive Ending where
  | worked | gaveUp | dropped | panicked
deriving DecidableEq, Repr

/-- The first `n` of those with the fate `a` get the fate `b`. The others stay as they are. -/
def move {α : Type} [DecidableEq α] (a b : α) : Nat → List α → List α
  | _, [] => []
  | 0, l => l
  | n + 1, x :: l => if x = a then b :: move a b n l else x :: move a b (n + 1) l

/-- All of those with the fate `a` get the fate `b`. -/
def moveAll {α : Type} [DecidableEq α] (a b : α) (l : List α) : List α := move a b (l.count a) l

/-- What the place of a batch does. -/
inductive Place where
  | works
  /-- The work waits for a limit that the program has set itself. -/
  | heldBack
  /-- The work is through, and only waits for somebody else to have room. -/
  | handsOn
deriving DecidableEq, Repr

/-- What goes on with a batch at work. -/
structure Batch where
  /-- A side effect about its items runs. -/
  acts : Bool := false
  place : Place := .works
deriving DecidableEq, Repr

/-- A stage. -/
structure Stage where
  /-- Every item that was taken, in that order. -/
  items : List Item := []
  /-- Every result that was found. -/
  results : List Found := []
  /-- The batches at work. Each has one of the stage's places. -/
  batches : List (Nat × Batch) := []
  /-- How many batches have gone to work so far. -/
  started : Nat := 0
  isClosed : Bool := false
  /-- How many items were still in the queue when the stage ended. -/
  queueDropped : Nat := 0
  /-- How many side effects were dropped before they ended. -/
  actsDropped : Nat := 0

/-- What may happen to a stage. A batch is named by its number. -/
inductive Step where
  | take
  | start
  | find (batch : Nat)
  | handOn (batch : Nat) (isTaken : Bool)
  | done (batch : Nat) (items : Nat)
  | act (batch : Nat)
  | hasActed (batch : Nat)
  | holdBack (batch : Nat)
  | goOn (batch : Nat)
  | onlyHandsOn (batch : Nat)
  | finish (batch : Nat) (how : Ending)
  | close
deriving DecidableEq, Repr

namespace Stage

variable (s : Stage)

def batch (b : Nat) : Option Batch := s.batches.lookup b

/-- What goes on with the batch `b` is `x` from now on. -/
def put (b : Nat) (x : Batch) : Stage :=
  { s with batches := s.batches.map fun y => if y.1 = b then (b, x) else y }

/-- What becomes of the items of a batch that are not done when it ends. -/
def fate (acts : Bool) : Ending → Item
  | .panicked => .failed
  | how => if acts then .unsure else match how with
    | .worked => .worked
    | .gaveUp => .gaveUp
    | _ => .dropped

/-- What a step answers, and the stage after it. A stage works on at most `limit` batches at once. A step
that is not possible answers `false` and changes nothing. That is all that can happen to a batch that has
ended, or never was. -/
def step (limit : Nat) : Step → Bool × Stage
  | .take =>
    if s.isClosed then (false, { s with queueDropped := s.queueDropped + 1 })
    else (true, { s with items := s.items ++ [.filling] })
  | .start =>
    if s.isClosed ∨ limit ≤ s.batches.length then (false, s)
    else (true, { s with
      items := moveAll .filling (.atWork s.started) s.items
      batches := (s.started, {}) :: s.batches
      started := s.started + 1 })
  | .find b => match s.batch b with
    | none => (false, s)
    | some _ => (true, { s with results := s.results ++ [.waiting b] })
  | .handOn b isTaken => match s.batch b with
    | none => (false, s)
    | some _ =>
      if s.results.count (.waiting b) = 0 then (false, s)
      else (true, { s with
        results := move (.waiting b) (if isTaken then .handedOn else .refused) 1 s.results })
  | .done b n => match s.batch b with
    | none => (false, s)
    | some _ =>
      if s.items.count (.atWork b) < n then (false, s)
      else (true, { s with items := move (.atWork b) .worked n s.items })
  | .act b => match s.batch b with
    | none => (false, s)
    | some x => (true, s.put b { x with acts := true })
  | .hasActed b => match s.batch b with
    | none => (false, s)
    | some x => (true, s.put b { x with acts := false })
  | .holdBack b => match s.batch b with
    | none => (false, s)
    | some x => (true, s.put b { x with place := if x.place = .works then .heldBack else x.place })
  | .goOn b => match s.batch b with
    | none => (false, s)
    | some x => (true, s.put b { x with place := if x.place = .heldBack then .works else x.place })
  | .onlyHandsOn b => match s.batch b with
    | none => (false, s)
    | some x => (true, s.put b { x with place := .handsOn })
  | .finish b how => match s.batch b with
    | none => (false, s)
    | some x => (true, { s with
        items := moveAll (.atWork b) (fate x.acts how) s.items
        results := moveAll (.waiting b) .dropped s.results
        batches := s.batches.filter fun x => x.1 ≠ b
        actsDropped := s.actsDropped + if x.acts ∧ how ≠ .panicked then 1 else 0 })
  | .close => (true, { s with items := moveAll .filling .dropped s.items, isClosed := true })

/-- One step after the other, with what each is answered. -/
def run (limit : Nat) (s : Stage) : List Step → List Bool × Stage
  | [] => ([], s)
  | x :: rest =>
    let (answer, s) := s.step limit x
    let (answers, s) := run limit s rest
    (answer :: answers, s)

/-- How many items and results have each fate, and how many batches do what. These are the numbers that the
books should show. -/
structure Numbers where
  working : Nat
  heldBack : Nat
  handingOn : Nat
  /-- How many batches are through with their work. -/
  worksEnded : Nat
  taken : Nat
  filling : Nat
  atWork : Nat
  worked : Nat
  gaveUp : Nat
  dropped : Nat
  unsure : Nat
  failed : Nat
  queueDropped : Nat
  found : Nat
  waiting : Nat
  handedOn : Nat
  refused : Nat
  resultsDropped : Nat
  actsDropped : Nat
deriving DecidableEq, Repr

def numbers : Numbers where
  working := s.batches.countP fun x => x.2.place = .works
  heldBack := s.batches.countP fun x => x.2.place = .heldBack
  handingOn := s.batches.countP fun x => x.2.place = .handsOn
  worksEnded := s.started - s.batches.countP fun x => x.2.place ≠ .handsOn
  taken := s.items.length
  filling := s.items.count .filling
  atWork := s.items.countP Item.isAtWork
  worked := s.items.count .worked
  gaveUp := s.items.count .gaveUp
  dropped := s.items.count .dropped
  unsure := s.items.count .unsure
  failed := s.items.count .failed
  queueDropped := s.queueDropped
  found := s.results.length
  waiting := s.results.countP Found.isWaiting
  handedOn := s.results.count .handedOn
  refused := s.results.count .refused
  resultsDropped := s.results.count .dropped
  actsDropped := s.actsDropped

end Stage

end Bitmagnet.Stage
