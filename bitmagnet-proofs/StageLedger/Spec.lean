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
  /-- Something went to the next stage for it. -/
  | wentOn
  /-- It left without that, for this reason. -/
  | left (reason : Nat)
  | gaveUp | dropped | unsure | failed
deriving DecidableEq, Repr

/-- Where a result is, or how it left. -/
inductive Found where
  | waiting (batch : Nat)
  | handedOn | refused | dropped
deriving DecidableEq, Repr

def Item.isAtWork : Item → Bool
  | .atWork _ => true
  | _ => false

/-- Worked on until the end. -/
def Item.isWorked : Item → Bool
  | .wentOn | .left _ => true
  | _ => false

/-- How many reasons there are. The first is 0. -/
def reasons : Nat := 8

/-- It left for a reason that does not exist. -/
def Item.isUnexplained : Item → Bool
  | .left reason => reasons ≤ reason
  | _ => false

def Found.isWaiting : Found → Bool
  | .waiting _ => true
  | _ => false

/-- How the work on a batch ends. -/
inductive Ending where
  | left (reason : Nat)
  | wentOn | gaveUp | dropped | panicked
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
  /-- The tasks that have begun and that the loop has not joined yet. Each has one batch. -/
  tasks : Nat := 0
  /-- The queue is closed and empty. -/
  nobodySends : Bool := false
  /-- The batch that fills up has waited long enough. -/
  isDue : Bool := false
  isTimeUp : Bool := false
  hasPanicked : Bool := false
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
  | leave (batch : Nat) (items : Nat) (reason : Nat)
  | pass (batch : Nat)
  | act (batch : Nat)
  | hasActed (batch : Nat)
  | holdBack (batch : Nat)
  | goOn (batch : Nat)
  | onlyHandsOn (batch : Nat)
  | finish (batch : Nat) (how : Ending)
  /-- The loop has joined the task of a batch that has ended. -/
  | taskEnded (hasPanicked : Bool)
  | nobodySends
  | isDue
  | timeIsUp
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
    | .left reason => .left reason
    | .wentOn => .wentOn
    | .gaveUp => .gaveUp
    | _ => .dropped

/-- Whether the batch that fills up can go to work. It has to have an item, and to wait for no more: it has
`full` of them, it has waited long enough, or nobody sends any more. -/
def IsReady (full : Nat) : Prop :=
  0 < s.items.count .filling ∧ (full ≤ s.items.count .filling ∨ s.isDue = true ∨ s.nobodySends = true)

/-- Nothing has told the stage to end before it is through. -/
def GoesOn : Prop := s.isClosed = false ∧ s.isTimeUp = false ∧ s.hasPanicked = false

/-- Whether the batch that fills up goes to work now. -/
def Starts (limit full : Nat) : Prop := s.GoesOn ∧ s.batches.length < limit ∧ s.IsReady full

instance (full : Nat) : Decidable (s.IsReady full) := inferInstanceAs (Decidable (_ ∧ _))
instance : Decidable s.GoesOn := inferInstanceAs (Decidable (_ ∧ _))
instance (limit full : Nat) : Decidable (s.Starts limit full) := inferInstanceAs (Decidable (_ ∧ _))

/-- What a step answers, and the stage after it. A stage works on at most `limit` batches at once, and
`full` items are a full batch. A step
that is not possible answers `false` and changes nothing. That is all that can happen to a batch that has
ended, or never was. -/
def step (limit full : Nat) : Step → Bool × Stage
  | .take =>
    if s.isClosed then (false, { s with queueDropped := s.queueDropped + 1 })
    else (true, { s with items := s.items ++ [.filling] })
  | .start =>
    if s.Starts limit full then (true, { s with
      items := moveAll .filling (.atWork s.started) s.items
      batches := (s.started, {}) :: s.batches
      started := s.started + 1
      tasks := s.tasks + 1
      isDue := false })
    else (false, s)
  | .find b => match s.batch b with
    | none => (false, s)
    | some _ => (true, { s with results := s.results ++ [.waiting b] })
  | .handOn b isTaken => match s.batch b with
    | none => (false, s)
    | some _ =>
      if s.results.count (.waiting b) = 0 then (false, s)
      else (true, { s with
        results := move (.waiting b) (if isTaken then .handedOn else .refused) 1 s.results })
  | .leave b n reason => match s.batch b with
    | none => (false, s)
    | some _ =>
      if s.items.count (.atWork b) < n ∨ reasons ≤ reason then (false, s)
      else (true, { s with items := move (.atWork b) (.left reason) n s.items })
  | .pass b => match s.batch b with
    | none => (false, s)
    | some _ =>
      if s.items.count (.atWork b) = 0 then (false, s)
      else (true, { s with items := move (.atWork b) .wentOn 1 s.items })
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
  | .taskEnded hasPanicked =>
    -- Each task that is left still has its batch at work.
    if s.tasks ≤ s.batches.length then (false, s)
    else (true, { s with tasks := s.tasks - 1, hasPanicked := s.hasPanicked || hasPanicked })
  | .nobodySends => (true, { s with nobodySends := true })
  | .isDue => (true, { s with isDue := s.isDue || decide (0 < s.items.count .filling) })
  | .timeIsUp => (true, { s with isTimeUp := true })
  | .close => (true, { s with items := moveAll .filling .dropped s.items, isDue := false, isClosed := true })

/-- One step after the other, with what each is answered. -/
def run (limit full : Nat) (s : Stage) : List Step → List Bool × Stage
  | [] => ([], s)
  | x :: rest =>
    let (answer, s) := s.step limit full x
    let (answers, s) := run limit full s rest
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
  wentOn : Nat
  /-- How many left for each reason that exists. -/
  left : Nat → Nat
  unexplained : Nat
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

def numbers : Numbers where
  working := s.batches.countP fun x => x.2.place = .works
  heldBack := s.batches.countP fun x => x.2.place = .heldBack
  handingOn := s.batches.countP fun x => x.2.place = .handsOn
  worksEnded := s.started - s.batches.countP fun x => x.2.place ≠ .handsOn
  taken := s.items.length
  filling := s.items.count .filling
  atWork := s.items.countP Item.isAtWork
  worked := s.items.countP Item.isWorked
  wentOn := s.items.count .wentOn
  left := fun reason => if reason < reasons then s.items.count (.left reason) else 0
  unexplained := s.items.countP Item.isUnexplained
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
