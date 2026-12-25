module
/-!
# Programs that wait for each other's locks

Written without the code. There are any number of programs, and each takes locks, holds them and gives them up. All
that is asked of them is in `Step`: when a program may ask for what. That they never wait for each other in a circle
follows from it, in `Promises.lean`.

Nothing here says when a lock is granted. A lock may be got while somebody else has it, as with locks that go
together. So there are more histories here than in PostgreSQL, and what holds for all of them holds there.
-/

@[expose] public section

namespace LockOrder

variable {Kind Key P : Type}

/-- Nothing comes before itself, and what comes before something also comes before all that follows it. -/
structure Strict {α : Type} (before : α → α → Prop) : Prop where
  irrefl : ∀ a, ¬before a a
  trans : ∀ {a b c}, before a b → before b c → before a c

/-- A row, for example: its table, and its key there. -/
structure Lock (Kind Key : Type) where
  kind : Kind
  key : Key

/-- What a program holds and wants, on all its connections together. -/
structure Program (Kind Key : Type) where
  held : List (Lock Kind Key) := []
  /-- How far it has got in the order of the kinds. `none` is the beginning. -/
  place : Option Kind := none
  /-- What the statement that runs now will still ask for, in this order. It asks for the first one now. -/
  asks : List (Lock Kind Key) := []

/-- What it asks for now. -/
def Program.next (p : Program Kind Key) : Option (Lock Kind Key) := p.asks.head?

/-- `l` is of the kind `at`, or of one that comes before. -/
def Lock.UpTo (before : Kind → Kind → Prop) (l : Lock Kind Key) (here : Kind) : Prop :=
  l.kind = here ∨ before l.kind here

/-- What a program may do. `before` is the order of the kinds, and `less` that of the keys. -/
inductive Step (before : Kind → Kind → Prop) (less : Key → Key → Prop) :
    Program Kind Key → Program Kind Key → Prop where
  /-- It runs a statement that asks for locks of one kind, sorted by their keys. The kind comes after its place. -/
  | ask {p : Program Kind Key} {kind : Kind} {keys : List Key} (idle : p.asks = [])
      (later : ∀ here, p.place = some here → before here kind) (sorted : keys.Pairwise less) :
      Step before less p { p with place := some kind, asks := keys.map (⟨kind, ·⟩) }
  /-- It gets what it asks for. -/
  | get {p : Program Kind Key} {l : Lock Kind Key} {rest : List (Lock Kind Key)} (asks : p.asks = l :: rest) :
      Step before less p { p with held := l :: p.held, asks := rest }
  /-- What it asks for is no longer there, or somebody has it and the statement leaves it out. -/
  | leaveOut {p : Program Kind Key} {l : Lock Kind Key} {rest : List (Lock Kind Key)} (asks : p.asks = l :: rest) :
      Step before less p { p with asks := rest }
  /-- It takes a lock without waiting for it, of any kind. That counts as held: its place is no earlier afterwards. -/
  | take {p : Program Kind Key} {l : Lock Kind Key} {place : Kind} (idle : p.asks = [])
      (forward : ∀ here, p.place = some here → here = place ∨ before here place) (counts : l.UpTo before place) :
      Step before less p { p with held := l :: p.held, place := some place }
  /-- It gives up locks, all of them or some: at a commit, a rollback, a rollback to a savepoint, or because a second
  transaction beside the first is over. Its place may go back as far as what it still holds. -/
  | giveUp {p : Program Kind Key} {held : List (Lock Kind Key)} {place : Option Kind}
      (fewer : ∀ l ∈ held, l ∈ p.held) (counts : ∀ l ∈ held, ∃ here, place = some here ∧ l.UpTo before here) :
      Step before less p { held, place, asks := [] }

/-- The programs, after any number of steps of any of them. They begin with nothing. -/
inductive Reachable (before : Kind → Kind → Prop) (less : Key → Key → Prop) : (P → Program Kind Key) → Prop where
  | start : Reachable before less fun _ => {}
  | step {s s' : P → Program Kind Key} (p : P) (h : Reachable before less s) (one : Step before less (s p) (s' p))
      (others : ∀ q, q ≠ p → s' q = s q) : Reachable before less s'

/-- `p` waits for `q`: it asks for what `q` holds, or for what `q` asks for too, and `q` is ahead of it in the queue.
`queue` says where each one stands, for each lock. -/
def Waits (queue : Lock Kind Key → P → Nat) (s : P → Program Kind Key) (p q : P) : Prop :=
  ∃ l, (s p).next = some l ∧ (l ∈ (s q).held ∨ (s q).next = some l ∧ queue l q < queue l p)

/-- `p` waits for somebody who waits for somebody, and so on, who waits for `p`. -/
def InACircle (queue : Lock Kind Key → P → Nat) (s : P → Program Kind Key) (p : P) : Prop :=
  Relation.TransGen (Waits queue s) p p

end LockOrder
