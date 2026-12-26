module
/-!
# What the transaction IDs of queries promise

Written without the code. Here every query that was ever opened is there by itself, with its ID, the node that
was asked, and what became of it. The code only has one slot for each ID. `Promises.lean` proves that it answers
as if it knew all of them.
-/

@[expose] public section

namespace Bitmagnet.Queries

variable {Node Way : Type}

/-- A query that got an ID. -/
structure Query (Node Way : Type) where
  /-- Queries are counted from 0 on, in the order in which they got their ID. -/
  number : Nat
  id : Nat
  /-- The node that is asked. -/
  node : Node
  /-- The way to whoever waits for the answer. -/
  way : Way
  /-- When it got its ID. -/
  opened : Nat
  /-- Whether its answer has come. -/
  isAnswered : Bool := false
  /-- `none` while it is open. After its end there can be a time until which an answer may still come. -/
  ended : Option (Option Nat) := none

namespace Query

def isOpen (q : Query Node Way) : Bool := q.ended.isNone

/-- Nobody else may have its ID now: it is open, or an answer to it can still come. -/
def keepsId (q : Query Node Way) (now : Nat) : Prop :=
  match q.ended with
  | none => True
  | some none => False
  | some (some t) => now < t

end Query

/-- All queries that ever got an ID, the last one first. -/
abbrev Log (Node Way : Type) := List (Query Node Way)

/-- What is called. -/
inductive Call (Node Way : Type) where
  /-- A new query. `first` is the ID that it would like to have. -/
  | open (now : Nat) (node : Node) (way : Way) (first : Nat)
  /-- An answer with this ID has come from this node. -/
  | answer (now : Nat) (id : Nat) (node : Node)
  /-- The query with this number ends. -/
  | finish (number : Nat) (rest : Option Nat)

/-- What the caller is told. -/
inductive Reply (Node Way : Type) where
  | opened (id : Nat)
  /-- There is no ID for it. -/
  | refused
  /-- The answer goes this way. -/
  | first (way : Way)
  | second
  | late
  | mismatch (asked : Node)
  | unknown
  /-- The query has ended. -/
  | ended
  /-- It had ended before, or never was. -/
  | nothing

namespace Log

variable (l : Log Node Way)

/-- The last query that got this ID. -/
def latest (id : Nat) : Option (Query Node Way) := l.find? fun q => q.id = id

/-- Whether nobody may get this ID now. -/
def isTaken (now id : Nat) : Prop := ∃ q, l.latest id = some q ∧ q.keepsId now

/-- The open query with this number. -/
def openOne (number : Nat) : Option (Query Node Way) := l.find? fun q => q.number = number ∧ q.isOpen

/-- What an answer is told. Of the queries that had its ID only the last one counts. -/
def meets [DecidableEq Node] (now id : Nat) (node : Node) : Reply Node Way :=
  match l.latest id with
  | none => .unknown
  | some q => match q.ended with
    | none =>
      if q.node ≠ node then .mismatch q.node
      else if q.isAnswered then .second
      else .first q.way
    | some none => .unknown
    | some (some t) => if now < t ∧ q.node = node then .late else .unknown

/-- Which replies are right. There are the IDs from 0 to `last`. -/
def allows [DecidableEq Node] (last : Nat) : Call Node Way → Reply Node Way → Prop
  | .open now _ _ first, .opened id =>
    id ≤ last ∧ ¬ l.isTaken now id ∧ (first ≤ last → ¬ l.isTaken now first → id = first)
  | .open now _ _ _, .refused => ∀ id ≤ last, l.isTaken now id
  | .open .., _ => False
  | .answer now id node, r => r = l.meets now id node
  | .finish number _, r => r = match l.openOne number with
    | some _ => .ended
    | none => .nothing

/-- The queries after a call that was told this. -/
def after [DecidableEq Node] : Call Node Way → Reply Node Way → Log Node Way
  | .open now node way _, .opened id =>
    { number := l.length, id, node, way, opened := now } :: l
  | .answer _ id _, .first _ => l.map fun q => if q.id = id ∧ q.isOpen then { q with isAnswered := true } else q
  | .finish number rest, .ended =>
    l.map fun q => if q.number = number then { q with ended := some rest } else q
  | _, _ => l

/-- Whether these replies are right for these calls, one after the other. -/
def allowsAll [DecidableEq Node] (last : Nat) (l : Log Node Way) : List (Call Node Way) → List (Reply Node Way) → Prop
  | [], [] => True
  | c :: cs, r :: rs => l.allows last c r ∧ allowsAll last (l.after c r) cs rs
  | _, _ => False

/-- The queries after all of them. -/
def afterAll [DecidableEq Node] (l : Log Node Way) : List (Call Node Way) → List (Reply Node Way) → Log Node Way
  | c :: cs, r :: rs => afterAll (l.after c r) cs rs
  | _, _ => l

end Log

end Bitmagnet.Queries
