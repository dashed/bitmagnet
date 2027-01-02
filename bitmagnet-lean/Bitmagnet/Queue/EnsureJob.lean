/-!
# A job reads each change

`ensure_process_torrent_jobs` of migration 45, beside any number of other calls, workers and cleanups. The
README says which step here is which statement, what this takes from PostgreSQL, and what it leaves out.
-/

namespace Bitmagnet.Queue.EnsureJob

variable {P : Type}

abbrev Tx := Nat
abbrev RowId := Nat

/-! ## The function -/

/-- `max_copies` and `max_rounds`, which are 100 and 1,000. The second is above 0. -/
structure Limits where
  copies : Nat
  rounds : Nat

/-- What the function and the workers keep to. The theorems are about `Rules` as they are here. Each
one can be switched off, to show what it is for. -/
structure Rules where
  /-- A job that is active is not enough: the function looks whether one waits. -/
  looks : Bool := true
  /-- It locks the one that waits. -/
  locks : Bool := true
  /-- The lock stays until the transaction ends. -/
  holds : Bool := true
  /-- A worker reads the torrents after it has claimed the job. -/
  claimsFirst : Bool := true
  /-- A worker that calls before it has settled its job says which one that is. -/
  names : Bool := true

/-- Why the function raises an error: SQLSTATE 53400, or QJ001. -/
inductive Refusal where
  | copies | rounds
  deriving DecidableEq, Repr

/-- The state of a waiting job. The worker takes due jobs in order of pending before retry,
then priority and run_after. The retry count records how many tries it has used. -/
structure Turn where
  isPending : Bool
  retries : Nat
  runAfter : Nat
  priority : Int
  deriving DecidableEq

/-- What a call wants: a job for this payload. With `dueNow`, one that has its turn as early as a new one.
`claimed` names a job that doesn't count as one that waits. Migration 45 names that row by
fingerprint while the caller still holds it active. Active fingerprints are unique. -/
structure Ask (P : Type) where
  payload : P
  runAfter : Nat
  priority : Int
  dueNow : Bool
  claimed : Option RowId

/-- The turn of a new job. -/
def Ask.turn (ask : Ask P) : Turn := ⟨true, 0, ask.runAfter, ask.priority⟩

/-- What `due_now` makes of a job that waits: like a new one, and never later than it was. -/
def Ask.pulls (ask : Ask P) (old : Turn) : Turn :=
  ⟨true, 0, min old.runAfter ask.runAfter, min old.priority ask.priority⟩

/-- It goes no later than a new one would. -/
def Ask.IsMetBy (ask : Ask P) (turn : Turn) : Prop :=
  turn.isPending = true ∧ turn.retries = 0 ∧ turn.runAfter ≤ ask.runAfter ∧ turn.priority ≤ ask.priority

/-- Where a call is. -/
inductive At (P : Type) where
  /-- Before `INSERT .. ON CONFLICT DO NOTHING` of this number, after this many looks. -/
  | inserts (ask : Ask P) (number round : Nat)
  /-- Before the statement that looks for a job that waits. -/
  | looks (ask : Ask P) (round : Nat)
  /-- In that statement. Its snapshot had the rows in `left`, which it has not come to yet, and
  `lowest` is the lowest number that was free in it. -/
  | visits (ask : Ask P) (round : Nat) (left : List RowId) (lowest : Option Nat)
  | returned
  | raised (why : Refusal)

structure Call (P : Type) where
  /-- All that its transaction has asked for, in this call and in those before. -/
  asked : List (Ask P)
  todo : List (Ask P)
  here : At P

def Call.next (call : Call P) : Call P :=
  match call.todo with
  | [] => { call with here := .returned }
  | p :: rest => { call with todo := rest, here := .inserts p 1 0 }

/-- A call for these, by a transaction that has asked for the others before. -/
def Call.start (before asks : List (Ask P)) : Call P := Call.next ⟨before ++ asks, asks, .returned⟩

def Call.afterInsert (rules : Rules) (call : Call P) (p : Ask P) (round : Nat) (found : Bool) : Call P :=
  if found || !rules.looks then call.next else { call with here := .looks p round }

def Call.afterLook (limits : Limits) (call : Call P) (p : Ask P) (round : Nat) (oneWaits : Bool)
    (lowest : Option Nat) : Call P :=
  if oneWaits then call.next else
  match lowest with
  | none => { call with here := .raised .copies }
  | some n =>
    if round + 1 < limits.rounds then { call with here := .inserts p n (round + 1) }
    else { call with here := .raised .rounds }

/-! ## The database, and everybody else -/

/-- How a worker settles a job. One for a `retry` stays active, with another turn. -/
inductive End where
  | processed | failed | retry (next : Turn)
  deriving DecidableEq

/-- A row of `queue_jobs`, in its newest committed version. Its fingerprint is the pair of payload
and number. `pending` and `retry` are `active`. -/
structure Row (P : Type) where
  payload : P
  number : Nat
  active : Bool

structure World (P : Type) where
  rows : RowId → Option (Row P)
  /-- Their turns, in the same version, and those of the rows in `added`. -/
  turn : RowId → Turn
  /-- Rows that an open transaction has inserted. Only it sees them. -/
  added : RowId → Option (Tx × P × Nat)
  /-- `FOR UPDATE`, by the worker that runs the job. -/
  claim : RowId → Option Tx
  /-- How that worker has settled the job. It is not committed yet. -/
  marked : RowId → Option End
  /-- `FOR SHARE`, by calls that found the job waiting. -/
  share : RowId → List Tx
  /-- `FOR UPDATE`, by a call with `due_now` that found the job waiting, and the turn that it gave it. That
  is not committed yet. -/
  pulled : RowId → Option (Tx × Turn)
  /-- The torrents of a job as a worker has read them: the transactions that had committed by then. -/
  read : Tx → RowId → Option (List Tx)
  calls : Tx → Option (Call P)
  committed : List Tx

def put {β : Type} (f : Nat → β) (a : Nat) (b : β) : Nat → β := fun x => if x = a then b else f x

/-- Its worker has ended it, and not committed yet. -/
def World.isEnded (w : World P) (j : RowId) : Prop :=
  w.marked j = some .processed ∨ w.marked j = some .failed

instance (w : World P) (j : RowId) : Decidable (w.isEnded j) :=
  inferInstanceAs (Decidable (_ ∨ _))

/-- Who has given it a turn that is not committed yet. -/
def World.puller (w : World P) (j : RowId) : Option Tx := (w.pulled j).map (·.1)

/-- Its turn in its newest version, committed or not. -/
def World.newest (w : World P) (j : RowId) : Turn :=
  match w.pulled j, w.marked j with
  | some (_, turn), _ => turn
  | none, some (.retry next) => next
  | none, _ => w.turn j

/-- Active in what a statement of `t` sees: committed rows, but for those that `t` itself has ended,
and rows that `t` has added. -/
def World.sees (w : World P) (t : Tx) (j : RowId) (p : P) (n : Nat) : Prop :=
  (w.rows j = some ⟨p, n, true⟩ ∧ ¬ (w.claim j = some t ∧ w.isEnded j)) ∨ w.added j = some (t, p, n)

/-- What `t` has asked for so far. -/
def World.asked (w : World P) (t : Tx) : List (Ask P) := ((w.calls t).map (·.asked)).getD []

/-- Another transaction has it `FOR UPDATE`: it runs the job, or has given it another turn. -/
def World.isHeld (w : World P) (t : Tx) (j : RowId) : Prop :=
  ∃ u, u ≠ t ∧ (w.claim j = some u ∨ w.puller j = some u)

/-- Active, and no worker has it. So whoever claims it does that from now on. -/
def World.waits (w : World P) (j : RowId) (p : P) : Prop :=
  (∃ n, w.rows j = some ⟨p, n, true⟩) ∧ w.claim j = none

/-- The end of a transaction lets go of its locks and drops what only it saw. -/
def World.without (w : World P) (t : Tx) : World P := { w with
  added := fun j => match w.added j with
    | some row => if row.1 = t then none else some row
    | none => none
  claim := fun j => if w.claim j = some t then none else w.claim j
  marked := fun j => if w.claim j = some t then none else w.marked j
  share := fun j => (w.share j).filter (· ≠ t)
  pulled := fun j => if w.puller j = some t then none else w.pulled j
  calls := put w.calls t none }

/-- A commit makes all that a transaction did visible at one moment, and lets go of its locks. -/
def World.commit (w : World P) (t : Tx) : World P := { w.without t with
  rows := fun j => match w.added j with
    | some row => if row.1 = t then some ⟨row.2.1, row.2.2, true⟩ else w.rows j
    | none => if w.claim j = some t ∧ w.isEnded j
      then (w.rows j).map fun row => { row with active := false } else w.rows j
  turn := fun j => if w.claim j = some t ∨ w.puller j = some t then w.newest j else w.turn j
  committed := t :: w.committed }

/-- One statement, or a part of the look. -/
inductive Event where
  | claims (t : Tx) (j : RowId)
  | reads (t : Tx) (j : RowId) (seen : List Tx)
  | marks (t : Tx) (j : RowId) (how : End)
  | asks (t : Tx)
  | adds (t : Tx) (j : RowId)
  | isRefused (t : Tx)
  | looks (t : Tx)
  | locks (t : Tx) (j : RowId)
  | pulls (t : Tx) (j : RowId)
  | passes (t : Tx) (j : RowId)
  | seesNone (t : Tx)
  | drops (t : Tx) (j : RowId)
  | commits (t : Tx)
  | rollsBack (t : Tx)
  | cleans (j : RowId)

def Event.tx : Event → Option Tx
  | claims t _ | reads t _ _ | marks t _ _ | asks t | adds t _ | isRefused t | looks t | locks t _
  | pulls t _ | passes t _ | seesNone t | drops t _ | commits t | rollsBack t => some t
  | cleans _ => none

/-- What each statement does, and when it can. -/
inductive Move (limits : Limits) (rules : Rules) (w : World P) : Event → World P → Prop where
  /-- `FOR UPDATE SKIP LOCKED`: the row is active in its newest version, and nobody else has a lock on
  it. A transaction that has called the function claims nothing more. -/
  | claims {t j} (active : ∃ p n, w.rows j = some ⟨p, n, true⟩) (free : w.claim j = none)
      (unshared : ∀ u ∈ w.share j, u = t) (unpulled : w.pulled j = none) (noCall : w.calls t = none) :
      Move limits rules w (.claims t j) { w with
        claim := put w.claim j (some t)
        read := if rules.claimsFirst then put w.read t (put (w.read t) j none) else w.read }
  /-- The statements that read the torrents see what had committed when they started. -/
  | reads {t j} (mine : rules.claimsFirst = true → w.claim j = some t) :
      Move limits rules w (.reads t j w.committed)
        { w with read := put w.read t (put (w.read t) j (some w.committed)) }
  /-- Only the worker that has claimed a job settles it, and as `processed` only if it has read. -/
  | marks {t j how} (mine : w.claim j = some t) (first : w.marked j = none)
      (hasRead : how = .processed → w.read t j ≠ none) :
      Move limits rules w (.marks t j how) { w with marked := put w.marked j (some how) }
  /-- A call, the first of its transaction or another one. Of these jobs, the transaction has settled each one
  that it has claimed itself, or it names it. -/
  | asks {t asks} (done : ∀ call, w.calls t = some call → call.here = .returned)
      (settled : rules.names = true → ∀ j p n, p ∈ asks → w.rows j = some ⟨p.payload, n, true⟩ →
        w.claim j = some t → w.marked j ≠ none ∨ p.claimed = some j) :
      Move limits rules w (.asks t) { w with calls := put w.calls t (some (Call.start (w.asked t) asks)) }
  /-- The insert, if nobody has an active job with this name. The ID of the new row is a new one, so the call
  can't have named it. -/
  | adds {t j n call p round} (called : w.calls t = some call) (here : call.here = .inserts p n round)
      (new : w.rows j = none ∧ w.added j = none) (unnamed : p.claimed ≠ some j)
      (noRow : ∀ i, w.rows i = some ⟨p.payload, n, true⟩ → w.claim i = some t ∧ w.isEnded i)
      (noneAdded : ∀ i u, w.added i ≠ some (u, p.payload, n)) :
      Move limits rules w (.adds t j) { w with
        added := put w.added j (some (t, p.payload, n))
        turn := put w.turn j p.turn
        calls := put w.calls t (some (call.afterInsert rules p round true)) }
  /-- The insert, if there is one. While another open transaction has added or settled one, or has given
  it another turn, the insert waits, so it has no step. -/
  | isRefused {t n call p round} (called : w.calls t = some call)
      (here : call.here = .inserts p n round)
      (taken : ∃ i, w.sees t i p.payload n ∧ (w.isHeld t i → w.marked i = none ∧ w.pulled i = none)) :
      Move limits rules w (.isRefused t)
        { w with calls := put w.calls t (some (call.afterInsert rules p round false)) }
  /-- The look begins: its snapshot. -/
  | looks {t left lowest call p round} (called : w.calls t = some call)
      (here : call.here = .looks p round)
      (snapshot : ∀ i, i ∈ left ↔ ∃ n, 1 ≤ n ∧ n ≤ limits.copies ∧ w.sees t i p.payload n)
      (isLowest : match lowest with
        | some n => 1 ≤ n ∧ n ≤ limits.copies ∧ (¬ ∃ i, w.sees t i p.payload n) ∧
            ∀ m, 1 ≤ m → m < n → ∃ i, w.sees t i p.payload m
        | none => ∀ m, 1 ≤ m → m ≤ limits.copies → ∃ i, w.sees t i p.payload m) :
      Move limits rules w (.looks t)
        { w with calls := put w.calls t (some { call with here := .visits p round left lowest }) }
  /-- `FOR SHARE SKIP LOCKED` gets a row that no other transaction has, and that is active in its newest
  version, whatever the snapshot had. It doesn't notice a lock of its own transaction. That is why a worker names
  its job. -/
  | locks {t j left lowest call p round} (called : w.calls t = some call)
      (here : call.here = .visits p round left lowest)
      (only : p.dueNow = false) (visited : j ∈ left) (active : ∃ n, w.sees t j p.payload n)
      (free : ¬ w.isHeld t j) (other : p.claimed ≠ some j) :
      Move limits rules w (.locks t j) { w with
        share := if rules.locks then put w.share j (t :: w.share j) else w.share
        calls := put w.calls t (some (call.afterLook limits p round true lowest)) }
  /-- With `due_now` it is `FOR UPDATE SKIP LOCKED`, which nobody else may share, and the update. -/
  | pulls {t j left lowest call p round} (called : w.calls t = some call)
      (here : call.here = .visits p round left lowest)
      (dueNow : p.dueNow = true) (visited : j ∈ left) (active : ∃ n, w.sees t j p.payload n)
      (free : ¬ w.isHeld t j) (unshared : ∀ u ∈ w.share j, u = t) (other : p.claimed ≠ some j) :
      Move limits rules w (.pulls t j) { w with
        pulled := put w.pulled j (some (t, p.pulls (w.newest j)))
        calls := put w.calls t (some (call.afterLook limits p round true lowest)) }
  /-- It passes over the others, one by one, in any order. -/
  | passes {t j left lowest call p round} (called : w.calls t = some call)
      (here : call.here = .visits p round left lowest)
      (visited : j ∈ left) (why : w.isHeld t j ∨ (p.dueNow = true ∧ ∃ u ∈ w.share j, u ≠ t) ∨
        (¬ ∃ n, w.sees t j p.payload n) ∨ p.claimed = some j) :
      Move limits rules w (.passes t j) { w with
        calls := put w.calls t (some { call with here := .visits p round (left.erase j) lowest }) }
  | seesNone {t lowest call p round} (called : w.calls t = some call)
      (here : call.here = .visits p round [] lowest) :
      Move limits rules w (.seesNone t)
        { w with calls := put w.calls t (some (call.afterLook limits p round false lowest)) }
  /-- No statement does this. It is here for what would happen without the rule. -/
  | drops {t j} (broken : rules.holds = false) :
      Move limits rules w (.drops t j)
        { w with share := put w.share j ((w.share j).filter (· ≠ t)) }
  /-- After an error in the function there is only the way back. -/
  | commits {t} (done : ∀ call, w.calls t = some call → call.here = .returned) :
      Move limits rules w (.commits t) (w.commit t)
  | rollsBack {t} : Move limits rules w (.rollsBack t) (w.without t)
  /-- The cleanup of old jobs deletes only rows that have ended. -/
  | cleans {j p n} (ended : w.rows j = some ⟨p, n, false⟩) :
      Move limits rules w (.cleans j) { w with rows := put w.rows j none }

/-- A transaction that has committed does nothing more. -/
def Step (limits : Limits) (rules : Rules) (w : World P) (event : Event) (w' : World P) : Prop :=
  (∀ t, event.tx = some t → t ∉ w.committed) ∧ Move limits rules w event w'

inductive Run (limits : Limits) (rules : Rules) : World P → List Event → World P → Prop where
  | nil {w} : Run limits rules w [] w
  | cons {w w' w'' event events} : Step limits rules w event w' → Run limits rules w' events w'' →
      Run limits rules w (event :: events) w''

/-- Any table, and nobody at work. -/
structure World.IsIdle (w : World P) : Prop where
  added : ∀ j, w.added j = none
  claim : ∀ j, w.claim j = none
  marked : ∀ j, w.marked j = none
  share : ∀ j, w.share j = []
  pulled : ∀ j, w.pulled j = none
  read : ∀ t j, w.read t j = none
  calls : ∀ t, w.calls t = none
  committed : w.committed = []

/-! ## Coverage -/

/-- Once a call has committed, each payload that it asked for has a job that waits, and it isn't the one that the
call has named. At any later
moment that job still waits, or a claim from after the commit has it, or such a claim has ended it:
as `processed` after it read what this transaction has committed, or as `failed`.

If it asked with `due_now`, the job has its turn no later than a new one would, and keeps such a turn until a
claim from after the commit has had it. -/
def Covers (P : Type) (limits : Limits) (rules : Rules) : Prop :=
  ∀ (w₀ w₁ w₂ w₃ : World P) (before after : List Event) (t : Tx) (call : Call P) (p : Ask P),
    w₀.IsIdle → Run limits rules w₀ before w₁ → Step limits rules w₁ (.commits t) w₂ →
    Run limits rules w₂ after w₃ → w₁.calls t = some call → p ∈ call.asked →
    ∃ j, w₂.waits j p.payload ∧ p.claimed ≠ some j ∧ (p.dueNow = true → p.IsMetBy (w₂.turn j)) ∧
      ((w₃.waits j p.payload ∧
          (p.dueNow = true → p.IsMetBy (w₃.turn j) ∨ ∃ u, .claims u j ∈ after)) ∨
        (∃ u, w₃.claim j = some u ∧ .claims u j ∈ after) ∨
        (∃ u seen, t ∈ seen ∧
          [.claims u j, .reads u j seen, .marks u j .processed, .commits u].Sublist after) ∨
        (∃ u, [.claims u j, .marks u j .failed, .commits u].Sublist after))

/-! ### Before the commit -/

private theorem put_same {β : Type} (f : Nat → β) (a : Nat) (b : β) : put f a b a = b := by simp [put]

private theorem put_other {β : Type} (f : Nat → β) {a x : Nat} (b : β) (ne : x ≠ a) :
    put f a b x = f x := by simp [put, ne]

/-- This turn is one for a new job, and no later than that one. -/
def Turn.IsBefore (turn old : Turn) : Prop :=
  turn.isPending = true ∧ turn.retries = 0 ∧ turn.runAfter ≤ old.runAfter ∧ turn.priority ≤ old.priority

private theorem Ask.IsMetBy.sooner {ask : Ask P} {old turn : Turn} (met : ask.IsMetBy old)
    (before : turn.IsBefore old) : ask.IsMetBy turn :=
  ⟨before.1, before.2.1, Nat.le_trans before.2.2.1 met.2.2.1, Int.le_trans before.2.2.2 met.2.2.2⟩

private theorem Ask.pulls_isBefore (ask : Ask P) (old : Turn) : (ask.pulls old).IsBefore old :=
  ⟨rfl, rfl, Nat.min_le_left _ _, Int.min_le_left _ _⟩

private theorem Ask.pulls_isMet (ask : Ask P) (old : Turn) : ask.IsMetBy (ask.pulls old) :=
  ⟨rfl, rfl, Nat.min_le_right _ _, Int.min_le_right _ _⟩

private theorem Ask.turn_isMet (ask : Ask P) : ask.IsMetBy ask.turn :=
  ⟨rfl, rfl, Nat.le_refl _, Int.le_refl _⟩

/-- The transaction has a job for this payload that nobody else can claim before it commits. If the call
asked with `due_now`, the job has its turn by then. It isn't the job that the call has named. -/
private def Has (w : World P) (t : Tx) (p : Ask P) (j : RowId) : Prop :=
  ((∃ n, w.added j = some (t, p.payload, n)) ∨
    ((∃ n, w.rows j = some ⟨p.payload, n, true⟩) ∧ (t ∈ w.share j ∨ w.puller j = some t) ∧
      (w.claim j = none ∨ (w.claim j = some t ∧ ∃ next, w.marked j = some (.retry next))))) ∧
  (p.dueNow = true → p.IsMetBy (w.newest j) ∧ (w.added j ≠ none ∨ w.puller j = some t)) ∧
  p.claimed ≠ some j

/-- What a call has done so far: for each payload, it has a job, or it comes to it later. -/
private def Done (w : World P) (t : Tx) (call : Call P) : Prop :=
  match call.here with
  | .raised _ => True
  | .returned => ∀ p ∈ call.asked, ∃ j, Has w t p j
  | .inserts q _ _ | .looks q _ | .visits q _ _ _ =>
    q ∈ call.asked ∧ (∀ p ∈ call.todo, p ∈ call.asked) ∧
      ∀ p ∈ call.asked, p ∈ call.todo ∨ p = q ∨ ∃ j, Has w t p j

private structure Sound (w : World P) : Prop where
  claimed : ∀ j u, w.claim j = some u → ∃ p n, w.rows j = some ⟨p, n, true⟩
  added : ∀ j, w.added j ≠ none → w.rows j = none
  marked : ∀ j, w.marked j ≠ none → w.claim j ≠ none
  pulled : ∀ j u turn, w.pulled j = some (u, turn) →
    (∃ p n, w.added j = some (u, p, n)) ∨
      ((∃ p n, w.rows j = some ⟨p, n, true⟩) ∧ (w.claim j = none ∨ w.claim j = some u) ∧
        (w.claim j = none → turn.IsBefore (w.turn j)))
  settled : ∀ t call, w.calls t = some call → ∀ j p n, p ∈ call.asked →
    w.rows j = some ⟨p.payload, n, true⟩ → w.claim j = some t → w.marked j ≠ none ∨ p.claimed = some j
  done : ∀ t call, w.calls t = some call → Done w t call

private theorem puller_iff {w : World P} {j : RowId} {t : Tx} :
    w.puller j = some t ↔ ∃ turn, w.pulled j = some (t, turn) := by
  unfold World.puller
  cases w.pulled j with
  | none => simp
  | some a =>
    obtain ⟨u, turn⟩ := a
    constructor
    · intro is
      simp only [Option.map_some, Option.some.injEq] at is
      exact ⟨turn, by rw [is]⟩
    · rintro ⟨_, is⟩
      simp only [Option.some.injEq, Prod.mk.injEq] at is
      simp [is.1]

private theorem newest_congr {w w' : World P} {j : RowId} (pulled : w'.pulled j = w.pulled j)
    (marked : w'.marked j = w.marked j) (turn : w'.turn j = w.turn j) : w'.newest j = w.newest j := by
  unfold World.newest
  rw [pulled, marked, turn]

/-- Nobody else has a lock on what a transaction has added. -/
private theorem Sound.ofAdded {w : World P} (sound : Sound w) {j : RowId} {t : Tx} {p : P} {n : Nat}
    (eq : w.added j = some (t, p, n)) :
    w.rows j = none ∧ w.claim j = none ∧ w.marked j = none ∧ ∀ u, w.puller j = some u → u = t := by
  have rows := sound.added j (by simp [eq])
  have claim : w.claim j = none := by
    cases claim : w.claim j with
    | none => rfl
    | some u =>
      have ⟨q, m, row⟩ := sound.claimed j u claim
      simp [rows] at row
  refine ⟨rows, claim, ?_, fun u is => ?_⟩
  · cases marked : w.marked j with
    | none => rfl
    | some e => exact absurd claim (sound.marked j (by simp [marked]))
  · obtain ⟨turn, is⟩ := puller_iff.mp is
    rcases sound.pulled j u turn is with ⟨q, m, h⟩ | ⟨⟨q, m, h⟩, _⟩
    · simp only [eq, Option.some.injEq, Prod.mk.injEq] at h
      exact h.1.symm
    · simp [rows] at h

/-- Of a job that no worker has, the newest turn is no later than the committed one. -/
private theorem Sound.newest {w : World P} (sound : Sound w) {j : RowId} {p : P} {n : Nat}
    (row : w.rows j = some ⟨p, n, true⟩) (free : w.claim j = none) :
    (w.newest j).runAfter ≤ (w.turn j).runAfter ∧ (w.newest j).priority ≤ (w.turn j).priority := by
  have marked : w.marked j = none := by
    cases marked : w.marked j with
    | none => rfl
    | some e => exact absurd free (sound.marked j (by simp [marked]))
  unfold World.newest
  cases pulled : w.pulled j with
  | none => simp [marked]
  | some a =>
    obtain ⟨u, turn⟩ := a
    rcases sound.pulled j u turn pulled with ⟨q, m, h⟩ | ⟨_, _, before⟩
    · simp [sound.added j (by simp [h])] at row
    · exact (before free).2.2

private theorem Has.claim {w : World P} {t : Tx} {p : Ask P} {j : RowId} (has : Has w t p j)
    (sound : Sound w) :
    w.claim j = none ∨ (w.claim j = some t ∧ ∃ next, w.marked j = some (.retry next)) := by
  rcases has.1 with ⟨n, eq⟩ | ⟨_, _, free⟩
  · exact .inl (sound.ofAdded eq).2.1
  · exact free

private theorem Has.added {w : World P} {t : Tx} {p : Ask P} {j : RowId} (has : Has w t p j)
    (sound : Sound w) : ∀ row, w.added j = some row → row.1 = t := by
  intro row eq
  rcases has.1 with ⟨n, eq'⟩ | ⟨⟨n, row'⟩, _⟩
  · simp only [eq, Option.some.injEq] at eq'
    simp [eq']
  · simp [sound.added j (by simp [eq])] at row'

/-- It has the job for as long as nobody touches it. -/
private theorem Has.same {w w' : World P} {t : Tx} {p : Ask P} {j : RowId} (has : Has w t p j)
    (added : w'.added j = w.added j) (rows : w'.rows j = w.rows j)
    (share : t ∈ w.share j → t ∈ w'.share j) (claim : w'.claim j = w.claim j)
    (marked : w'.marked j = w.marked j)
    (own : w.added j ≠ none ∨ w.puller j = some t →
      w'.pulled j = w.pulled j ∧ w'.turn j = w.turn j) : Has w' t p j := by
  have puller : w.puller j = some t → w'.puller j = some t := fun h => by
    obtain ⟨turn, is⟩ := puller_iff.mp h
    exact puller_iff.mpr ⟨turn, (own (.inr h)).1.trans is⟩
  refine ⟨?_, fun due => ?_, has.2.2⟩
  · rcases has.1 with ⟨n, h⟩ | ⟨row, lock, free⟩
    · exact .inl ⟨n, added.trans h⟩
    · exact .inr ⟨by rwa [rows], lock.imp share puller, by rwa [claim, marked]⟩
  · have ⟨met, mine⟩ := has.2.1 due
    refine ⟨?_, mine.imp (fun h => by rwa [added]) puller⟩
    rw [newest_congr (own mine).1 marked (own mine).2]
    exact met

private theorem Done.mono {w w' : World P} {t : Tx} {call : Call P} (done : Done w t call)
    (has : ∀ p j, Has w t p j → ∃ j, Has w' t p j) : Done w' t call := by
  unfold Done at *
  split at done
  · trivial
  · exact fun p mem => (done p mem).elim fun j h => has p j h
  all_goals
    refine ⟨done.1, done.2.1, fun p mem => ?_⟩
    rcases done.2.2 p mem with h | h | ⟨j, h⟩
    · exact .inl h
    · exact .inr (.inl h)
    · exact .inr (.inr (has p j h))

/-- To the next payload, once there is a job for this one. -/
private theorem Done.next {w : World P} {t : Tx} {call : Call P}
    (sub : ∀ p ∈ call.todo, p ∈ call.asked)
    (rest : ∀ p ∈ call.asked, p ∈ call.todo ∨ ∃ j, Has w t p j) : Done w t call.next := by
  unfold Call.next
  split
  · rename_i nil
    simp only [Done]
    intro p mem
    exact (rest p mem).resolve_left (by simp [nil])
  · rename_i q todo eq
    simp only [Done]
    refine ⟨sub q (by simp [eq]), fun p mem => sub p (by simp [eq, mem]), fun p mem => ?_⟩
    rcases rest p mem with h | h
    · rw [eq, List.mem_cons] at h
      rcases h with rfl | h
      · exact .inr (.inl rfl)
      · exact .inl h
    · exact .inr (.inr h)

private theorem asked_next (call : Call P) : call.next.asked = call.asked := by
  unfold Call.next; split <;> rfl

private theorem asked_afterInsert (rules : Rules) (call : Call P) (p : Ask P) (round : Nat) (found : Bool) :
    (call.afterInsert rules p round found).asked = call.asked := by
  unfold Call.afterInsert; split <;> simp [asked_next]

private theorem asked_afterLook (limits : Limits) (call : Call P) (p : Ask P) (round : Nat) (waits : Bool)
    (lowest : Option Nat) : (call.afterLook limits p round waits lowest).asked = call.asked := by
  unfold Call.afterLook; repeat' split
  all_goals simp [asked_next]

/-- Only the call of `t` has changed, and still asks for the same. -/
private theorem Sound.withCall {w : World P} (sound : Sound w) {t : Tx} {call call' : Call P}
    (called : w.calls t = some call) (asked : call'.asked = call.asked) (done : Done w t call') :
    Sound { w with calls := put w.calls t (some call') } where
  claimed := sound.claimed
  added := sound.added
  marked := sound.marked
  pulled := sound.pulled
  settled u c is := by
    by_cases eq : u = t
    · subst eq
      simp only [put_same, Option.some.injEq] at is
      subst is
      rw [asked]
      exact sound.settled u call called
    · exact sound.settled u c (by simpa [put, eq] using is)
  done u c is := by
    by_cases eq : u = t
    · subst eq
      simp only [put_same, Option.some.injEq] at is
      exact is ▸ done
    · exact sound.done u c (by simpa [put, eq] using is)

private theorem without_calls {w : World P} {t u : Tx} {call : Call P}
    (is : (w.without t).calls u = some call) : u ≠ t ∧ w.calls u = some call := by
  by_cases eq : u = t
  · simp [World.without, put, eq] at is
  · exact ⟨eq, by simpa [World.without, put, eq] using is⟩

private theorem Has.without {w : World P} {t u : Tx} {p : Ask P} {j : RowId} (sound : Sound w)
    (ne : u ≠ t) (has : Has w u p j) : Has (w.without t) u p j := by
  have claim : w.claim j ≠ some t := by
    rcases has.claim sound with h | ⟨h, _⟩ <;> simp [h, ne]
  refine has.same ?_ rfl ?_ ?_ ?_ fun own => ⟨?_, rfl⟩
  · simp only [World.without]
    split
    · rename_i row eq
      rw [ite_eq_right (by simp [has.added sound row eq, ne]), eq]
    · rename_i eq
      exact eq.symm
  · simp +contextual [World.without, ne]
  · simp [World.without, claim]
  · simp [World.without, claim]
  · have : w.puller j ≠ some t := by
      rcases own with h | h
      · obtain ⟨⟨v, q, n⟩, eq⟩ := Option.ne_none_iff_exists'.mp h
        intro is
        exact ne ((has.added sound _ eq).symm.trans ((sound.ofAdded eq).2.2.2 t is).symm)
      · simp [h, ne]
    simp [World.without, this]

private theorem Sound.without {w : World P} (sound : Sound w) (t : Tx) : Sound (w.without t) where
  claimed j u is := by
    simp only [World.without] at is
    split at is
    · simp at is
    · exact sound.claimed j u is
  added j is := by
    refine sound.added j fun none => is ?_
    simp [World.without, none]
  marked j is := by
    simp only [World.without] at is ⊢
    split at is
    · simp at is
    · rename_i other
      rw [ite_eq_right other]
      exact sound.marked j is
  pulled j u turn is := by
    simp only [World.without] at is
    split at is
    · simp at is
    · rename_i other
      have ne : u ≠ t := fun eq => other (puller_iff.mpr ⟨turn, eq ▸ is⟩)
      rcases sound.pulled j u turn is with ⟨p, n, h⟩ | ⟨row, free, before⟩
      · exact .inl ⟨p, n, by simp [World.without, h, ne]⟩
      · have claim : w.claim j ≠ some t := by
          rcases free with h | h <;> simp [h, ne]
        have same : (w.without t).claim j = w.claim j := by simp [World.without, claim]
        exact .inr ⟨row, by rwa [same], by rwa [same]⟩
  settled u call is j p n mem row mine := by
    have ⟨ne, is⟩ := without_calls is
    simp only [World.without] at mine row ⊢
    split at mine
    · simp at mine
    · rename_i other
      rw [ite_eq_right other]
      exact sound.settled u call is j p n mem row mine
  done u call is := by
    have ⟨ne, is⟩ := without_calls is
    exact (sound.done u call is).mono fun p j has => ⟨j, has.without sound ne⟩

/-- A commit changes no row that another transaction relies on. -/
private theorem commit_rows {w : World P} {t : Tx} {j : RowId}
    (others : w.claim j ≠ some t ∨ ¬ w.isEnded j) (notNew : ∀ row, w.added j = some row → row.1 ≠ t) :
    (w.commit t).rows j = w.rows j := by
  simp only [World.commit]
  split
  · rename_i row eq
    rw [ite_eq_right (notNew row eq)]
  · rw [ite_eq_right]
    rcases others with h | h
    · exact fun both => h both.1
    · exact fun both => h both.2

private theorem commit_turn {w : World P} {t : Tx} {j : RowId} (claim : w.claim j ≠ some t)
    (puller : w.puller j ≠ some t) : (w.commit t).turn j = w.turn j := by
  simp [World.commit, claim, puller]

private theorem Has.commit {w : World P} {t u : Tx} {p : Ask P} {j : RowId} (sound : Sound w)
    (ne : u ≠ t) (has : Has w u p j) : Has (w.commit t) u p j := by
  have claim : w.claim j ≠ some t := by
    rcases has.claim sound with h | ⟨h, _⟩ <;> simp [h, ne]
  have old := has.without (t := t) sound ne
  refine old.same rfl ?_ id rfl rfl fun own => ⟨rfl, ?_⟩
  · exact commit_rows (.inl claim) fun row eq => by simp [has.added sound row eq, ne]
  · refine commit_turn claim fun is => ?_
    rcases own with h | h
    · have old : w.added j ≠ none := fun eq => h (by simp [World.without, eq])
      obtain ⟨⟨v, q, n⟩, eq⟩ := Option.ne_none_iff_exists'.mp old
      exact ne ((has.added sound _ eq).symm.trans ((sound.ofAdded eq).2.2.2 t is).symm)
    · obtain ⟨turn, eq⟩ := puller_iff.mp h
      simp [World.without, is] at eq

private theorem Sound.commit {w : World P} (sound : Sound w) (t : Tx) : Sound (w.commit t) := by
  have base := sound.without t
  have noneAdded : ∀ {j row}, w.rows j = some row → w.added j = none := fun {j row} eq => by
    cases is : w.added j with
    | none => rfl
    | some a => simp [sound.added j (by simp [is])] at eq
  refine ⟨fun j u is => ?_, fun j is => ?_, base.marked, fun j u turn is => ?_,
    fun u call is j p n mem row mine => ?_, fun u call is => ?_⟩
  · have ⟨p, n, row⟩ := base.claimed j u is
    have : w.claim j ≠ some t := by
      intro eq
      simp [World.commit, World.without, eq] at is
    refine ⟨p, n, ?_⟩
    rw [commit_rows (.inl this) (by simp [noneAdded row])]
    exact row
  · have old : w.added j ≠ none := fun none => is (by simp [World.commit, World.without, none])
    have := sound.added j old
    rw [commit_rows _ fun row eq same => is (by simp [World.commit, World.without, eq, same])]
    · exact this
    · refine .inl fun eq => ?_
      have ⟨p, n, row⟩ := sound.claimed j t eq
      simp [this] at row
  · have ⟨old, ne⟩ : w.pulled j = some (u, turn) ∧ w.puller j ≠ some t := by
      simp only [World.commit, World.without] at is
      split at is
      · simp at is
      · exact ⟨is, by assumption⟩
    rcases base.pulled j u turn is with h | ⟨⟨p, n, row⟩, free, before⟩
    · exact .inl h
    · have claim : w.claim j ≠ some t := by
        intro eq
        rcases sound.pulled j u turn old with ⟨_, _, h⟩ | ⟨_, h | h, _⟩
        · simp [(sound.ofAdded h).2.1] at eq
        · simp [h] at eq
        · exact ne (puller_iff.mpr ⟨turn, by rw [old, ← Option.some.inj (h.symm.trans eq)]⟩)
      refine .inr ⟨⟨p, n, ?_⟩, free, ?_⟩
      · rw [commit_rows (.inl claim) (by simp [noneAdded row])]
        exact row
      · rw [commit_turn claim ne]
        exact before
  · have ⟨ne, is'⟩ := without_calls (w := w) is
    have mine' : (w.without t).claim j = some u := mine
    have other : w.claim j ≠ some t := by
      intro eq
      simp [World.without, eq] at mine'
    have claimed : w.claim j = some u := by simpa [World.without, other] using mine'
    have ⟨p', n', row'⟩ := sound.claimed j u claimed
    rw [commit_rows (.inl other) (by simp [noneAdded row'])] at row
    exact base.settled u call is j p n mem row mine
  · have ⟨ne, is'⟩ := without_calls (w := w) is
    exact (sound.done u call is').mono fun p j has => ⟨j, has.commit sound ne⟩

/-- What a look finds, and nobody else has: a job that the call can count on. -/
private theorem Sound.found {w : World P} (sound : Sound w) {t : Tx} {call : Call P} {p : Ask P}
    {j : RowId} (called : w.calls t = some call) (asked : p ∈ call.asked)
    (active : ∃ n, w.sees t j p.payload n) (free : ¬ w.isHeld t j) (other : p.claimed ≠ some j) :
    (∃ n, w.added j = some (t, p.payload, n)) ∨
      ((∃ n, w.rows j = some ⟨p.payload, n, true⟩) ∧
        (w.claim j = none ∨ (w.claim j = some t ∧ ∃ next, w.marked j = some (.retry next)))) := by
  obtain ⟨n, ⟨row, own⟩ | h⟩ := active
  · refine .inr ⟨⟨n, row⟩, ?_⟩
    cases claim : w.claim j with
    | none => exact .inl rfl
    | some u =>
      have : u = t := Classical.byContradiction fun ne => free ⟨u, ne, .inl claim⟩
      subst this
      have marked := (sound.settled u call called j p n asked row claim).resolve_right other
      refine .inr ⟨rfl, ?_⟩
      cases how : w.marked j with
      | none => exact absurd how marked
      | some e => cases e <;> simp_all [World.isEnded]
  · exact .inl ⟨n, h⟩

private theorem Sound.step {limits : Limits} {w w' : World P} {event : Event} (sound : Sound w)
    (step : Step limits {} w event w') : Sound w' := by
  have move := step.2
  clear step
  cases move with
  | claims active free unshared unpulled noCall =>
    rename_i t j
    refine ⟨fun i u is => ?_, sound.added, fun i is => ?_, fun i u turn is => ?_,
      fun u call is i p n mem row mine => ?_, fun u call is => ?_⟩
    · by_cases eq : i = j
      · exact eq ▸ active
      · exact sound.claimed i u (by simpa [put, eq] using is)
    · by_cases eq : i = j
      · simp [put, eq]
      · simpa [put, eq] using sound.marked i is
    · have ne : i ≠ j := by
        rintro rfl
        simp [unpulled] at is
      simpa [put, ne] using sound.pulled i u turn is
    · by_cases eq : i = j
      · subst eq
        simp only [put_same, Option.some.injEq] at mine
        subst mine
        simp [noCall] at is
      · exact sound.settled u call is i p n mem row (by simpa [put, eq] using mine)
    · refine (sound.done u call is).mono fun p i has => ⟨i, ?_⟩
      have ne : i ≠ j := by
        rintro rfl
        rcases has.1 with ⟨n, h⟩ | ⟨_, mem | mem, _⟩
        · obtain ⟨q, m, row⟩ := active
          simp [(sound.ofAdded h).1] at row
        · have := unshared u mem
          subst this
          simp [noCall] at is
        · simp [World.puller, unpulled] at mem
      exact has.same rfl rfl id (by simp [put, ne]) rfl fun _ => ⟨rfl, rfl⟩
  | reads mine =>
    exact ⟨sound.claimed, sound.added, sound.marked, sound.pulled, sound.settled, fun u call is =>
      (sound.done u call is).mono fun p i has => ⟨i, has⟩⟩
  | marks mine first hasRead =>
    rename_i t j how
    refine ⟨sound.claimed, sound.added, fun i is => ?_, sound.pulled, fun u call is i p n mem row mine' => ?_,
      fun u call is => ?_⟩
    · by_cases eq : i = j
      · simp [eq, mine]
      · exact sound.marked i (by simpa [put, eq] using is)
    · by_cases eq : i = j
      · exact .inl (by simp [put, eq])
      · simpa [put, eq] using sound.settled u call is i p n mem row mine'
    · refine (sound.done u call is).mono fun p i has => ⟨i, ?_⟩
      have ne : i ≠ j := by
        rintro rfl
        rcases has.claim sound with h | ⟨_, next, h⟩
        · simp [h] at mine
        · simp [first] at h
      exact has.same rfl rfl id rfl (by simp [put, ne]) fun _ => ⟨rfl, rfl⟩
  | asks done settled =>
    rename_i t asks
    refine ⟨sound.claimed, sound.added, sound.marked, sound.pulled, fun u call is => ?_, fun u call is => ?_⟩
    · by_cases eq : u = t
      · subst eq
        simp only [put_same, Option.some.injEq] at is
        subst is
        intro i p n mem
        rw [Call.start, asked_next, List.mem_append] at mem
        rcases mem with mem | mem
        · cases called : w.calls u with
          | none => simp [World.asked, called] at mem
          | some call => exact sound.settled u call called i p n (by simpa [World.asked, called] using mem)
        · exact settled rfl i p n mem
      · exact sound.settled u call (by simpa [put, eq] using is)
    · by_cases eq : u = t
      · subst eq
        simp only [put_same, Option.some.injEq] at is
        subst is
        refine Done.next (fun _ mem => List.mem_append_right _ mem) fun p mem => ?_
        rcases List.mem_append.mp mem with mem | mem
        · cases called : w.calls u with
          | none => simp [World.asked, called] at mem
          | some call =>
            have before := sound.done u call called
            simp only [Done, done call called] at before
            exact .inr (before p (by simpa [World.asked, called] using mem))
        · exact .inl mem
      · exact sound.done u call (by simpa [put, eq] using is)
  | adds called here new unnamed noRow noneAdded =>
    rename_i t j n call p round
    have unpulled : w.pulled j = none := by
      cases is : w.pulled j with
      | none => rfl
      | some a =>
        obtain ⟨u, turn⟩ := a
        rcases sound.pulled j u turn is with ⟨_, _, h⟩ | ⟨⟨_, _, h⟩, _⟩
        · simp [new.2] at h
        · simp [new.1] at h
    have unmarked : w.marked j = none := by
      cases is : w.marked j with
      | none => rfl
      | some e =>
        obtain ⟨u, claim⟩ := Option.ne_none_iff_exists'.mp (sound.marked j (by simp [is]))
        have ⟨_, _, row⟩ := sound.claimed j u claim
        simp [new.1] at row
    have keep : ∀ u q i, Has w u q i →
        Has { w with added := put w.added j (some (t, p.payload, n)), turn := put w.turn j p.turn } u q i := by
      intro u q i has
      have ne : i ≠ j := by
        rintro rfl
        rcases has.1 with ⟨m, h⟩ | ⟨⟨m, h⟩, _⟩
        · simp [new.2] at h
        · simp [new.1] at h
      exact has.same (by simp [put, ne]) rfl id rfl rfl fun _ => ⟨rfl, by simp [put, ne]⟩
    have base : Sound { w with added := put w.added j (some (t, p.payload, n)), turn := put w.turn j p.turn } := by
      refine ⟨sound.claimed, fun i is => ?_, sound.marked, fun i u turn is => ?_, sound.settled,
        fun u c is => (sound.done u c is).mono fun q i has => ⟨i, keep u q i has⟩⟩
      · by_cases eq : i = j
        · exact eq ▸ new.1
        · exact sound.added i (by simpa [put, eq] using is)
      · have ne : i ≠ j := by
          rintro rfl
          simp [unpulled] at is
        simpa [put, ne] using sound.pulled i u turn is
    refine base.withCall called (asked_afterInsert ..) ?_
    have done := sound.done t call called
    simp only [Done, here] at done
    simp only [Call.afterInsert, Bool.true_or, ite_true]
    refine Done.next done.2.1 fun q mem => ?_
    rcases done.2.2 q mem with h | rfl | ⟨i, h⟩
    · exact .inl h
    · refine .inr ⟨j, .inl ⟨n, by simp [put]⟩, fun _ => ⟨?_, .inl (by simp [put])⟩, unnamed⟩
      have : World.newest { w with
          added := put w.added j (some (t, q.payload, n)), turn := put w.turn j q.turn } j = q.turn := by
        simp [World.newest, unpulled, unmarked, put]
      rw [this]
      exact q.turn_isMet
    · exact .inr ⟨i, keep t q i h⟩
  | isRefused called here taken =>
    refine sound.withCall called (asked_afterInsert ..) ?_
    have done := sound.done _ _ called
    simp only [Done, here] at done
    simpa [Call.afterInsert, Done] using done
  | looks called here snapshot isLowest =>
    refine sound.withCall called rfl ?_
    have done := sound.done _ _ called
    simp only [Done, here] at done
    simpa [Done] using done
  | locks called here only visited active free other =>
    rename_i t j left lowest call p round
    have keep : ∀ u q i, Has w u q i → Has { w with share := put w.share j (t :: w.share j) } u q i := by
      intro u q i has
      refine has.same rfl rfl (fun mem => ?_) rfl rfl fun _ => ⟨rfl, rfl⟩
      by_cases eq : i = j
      · subst eq; simp [put, mem]
      · simpa [put, eq] using mem
    have base : Sound { w with share := put w.share j (t :: w.share j) } :=
      ⟨sound.claimed, sound.added, sound.marked, sound.pulled, sound.settled,
        fun u c is => (sound.done u c is).mono fun q i has => ⟨i, keep u q i has⟩⟩
    refine base.withCall called (asked_afterLook ..) ?_
    have done := sound.done t call called
    simp only [Done, here] at done
    simp only [Call.afterLook, ite_true]
    refine Done.next done.2.1 fun q mem => ?_
    rcases done.2.2 q mem with h | rfl | ⟨i, h⟩
    · exact .inl h
    · refine .inr ⟨j, ?_, by simp [only], other⟩
      rcases sound.found called done.1 active free other with h | ⟨row, claim⟩
      · exact .inl h
      · exact .inr ⟨row, .inl (by simp [put]), claim⟩
    · exact .inr ⟨i, keep t q i h⟩
  | pulls called here dueNow visited active free unshared other =>
    rename_i t j left lowest call p round
    have done := sound.done t call called
    simp only [Done, here] at done
    have found := sound.found called done.1 active free other
    have newest : World.newest { w with pulled := put w.pulled j (some (t, p.pulls (w.newest j))) } j =
        p.pulls (w.newest j) := by simp [World.newest, put]
    have puller : World.puller { w with pulled := put w.pulled j (some (t, p.pulls (w.newest j))) } j = some t := by
      simp [World.puller, put]
    have keep : ∀ u q i, Has w u q i →
        Has { w with pulled := put w.pulled j (some (t, p.pulls (w.newest j))) } u q i := by
      intro u q i has
      by_cases eq : i = j
      · subst eq
        have : u = t := by
          rcases has.1 with ⟨n, h⟩ | ⟨_, h | h, _⟩
          · rcases found with ⟨m, h'⟩ | ⟨⟨m, row⟩, _⟩
            · simp only [h, Option.some.injEq, Prod.mk.injEq] at h'
              exact h'.1
            · simp [(sound.ofAdded h).1] at row
          · exact unshared u h
          · exact Classical.byContradiction fun ne => free ⟨u, ne, .inr h⟩
        subst this
        refine ⟨has.1.imp_right fun h => ⟨h.1, .inr puller, h.2.2⟩, fun due => ⟨?_, .inr puller⟩, has.2.2⟩
        rw [newest]
        exact (has.2.1 due).1.sooner (p.pulls_isBefore _)
      · refine has.same rfl rfl id rfl rfl fun _ => ⟨by simp [put, eq], rfl⟩
    have base : Sound { w with pulled := put w.pulled j (some (t, p.pulls (w.newest j))) } := by
      refine ⟨sound.claimed, sound.added, sound.marked, fun i u turn is => ?_, sound.settled,
        fun u c is => (sound.done u c is).mono fun q i has => ⟨i, keep u q i has⟩⟩
      by_cases eq : i = j
      · subst eq
        simp only [put_same, Option.some.injEq, Prod.mk.injEq] at is
        obtain ⟨rfl, rfl⟩ := is
        rcases found with ⟨n, h⟩ | ⟨⟨n, row⟩, claim⟩
        · exact .inl ⟨_, n, h⟩
        · refine .inr ⟨⟨_, n, row⟩, claim.imp_right (·.1), fun none => ?_⟩
          have old := sound.newest row none
          have new := p.pulls_isBefore (w.newest i)
          exact ⟨rfl, rfl, Nat.le_trans new.2.2.1 old.1, Int.le_trans new.2.2.2 old.2⟩
      · exact sound.pulled i u turn (by simpa [put, eq] using is)
    refine base.withCall called (asked_afterLook ..) ?_
    simp only [Call.afterLook, ite_true]
    refine Done.next done.2.1 fun q mem => ?_
    rcases done.2.2 q mem with h | rfl | ⟨i, h⟩
    · exact .inl h
    · refine .inr ⟨j, found.imp_right fun h => ⟨h.1, .inr puller, h.2⟩, fun _ => ⟨?_, .inr puller⟩, other⟩
      have := q.pulls_isMet (w.newest j)
      rwa [← newest] at this
    · exact .inr ⟨i, keep t q i h⟩
  | passes called here visited why =>
    refine sound.withCall called rfl ?_
    have done := sound.done _ _ called
    simp only [Done, here] at done
    simpa [Done] using done
  | seesNone called here =>
    refine sound.withCall called (asked_afterLook ..) ?_
    have done := sound.done _ _ called
    simp only [Done, here] at done
    unfold Call.afterLook
    simp only [Bool.false_eq_true, ite_false]
    split
    · simp [Done]
    · split
      · simpa [Done] using done
      · simp [Done]
  | drops broken => simp at broken
  | commits done => exact sound.commit _
  | rollsBack => exact sound.without _
  | cleans ended =>
    rename_i j p n
    have other : ∀ i q m, w.rows i = some ⟨q, m, true⟩ → i ≠ j := by
      rintro i q m row rfl
      simp [ended] at row
    refine ⟨fun i u is => ?_, fun i is => ?_, sound.marked, fun i u turn is => ?_,
      fun u call is i q m mem row mine => ?_, fun u call is => ?_⟩
    · have ⟨q, m, row⟩ := sound.claimed i u is
      exact ⟨q, m, by simpa [put, other i q m row] using row⟩
    · by_cases eq : i = j
      · simp [put, eq]
      · simpa [put, eq] using sound.added i is
    · rcases sound.pulled i u turn is with h | ⟨⟨q, m, row⟩, h⟩
      · exact .inl h
      · exact .inr ⟨⟨q, m, by simpa [put, other i q m row] using row⟩, h⟩
    · by_cases eq : i = j
      · simp [put, eq] at row
      · exact sound.settled u call is i q m mem (by simpa [put, eq] using row) mine
    · refine (sound.done u call is).mono fun q i has => ⟨i, ?_⟩
      have ne : i ≠ j := by
        rintro rfl
        rcases has.1 with ⟨m, h⟩ | ⟨⟨m, row⟩, _⟩
        · simp [(sound.ofAdded h).1] at ended
        · simp [ended] at row
      exact has.same rfl (by simp [put, ne]) id rfl rfl fun _ => ⟨rfl, rfl⟩

private theorem Sound.run {limits : Limits} {w w' : World P} {events : List Event} (sound : Sound w)
    (run : Run limits {} w events w') : Sound w' := by
  induction run with
  | nil => exact sound
  | cons step _ ih => exact ih (sound.step step)

private theorem World.IsIdle.sound {w : World P} (idle : w.IsIdle) : Sound w where
  claimed j u is := by simp [idle.claim] at is
  added j is := absurd (idle.added j) is
  marked j is := absurd (idle.marked j) is
  pulled j u turn is := by simp [idle.pulled] at is
  settled t call is := by simp [idle.calls] at is
  done t call is := by simp [idle.calls] at is

/-! ### After the commit -/

/-- What has become of a job, by the events since the commit of `t`. -/
private def Fate (w : World P) (t : Tx) (p : Ask P) (j : RowId) (events : List Event) : Prop :=
  (w.waits j p.payload ∧ (p.dueNow = true → p.IsMetBy (w.turn j) ∨ ∃ u, .claims u j ∈ events)) ∨
  (∃ u, w.claim j = some u ∧ (∃ n, w.rows j = some ⟨p.payload, n, true⟩) ∧ [.claims u j].Sublist events ∧
    (∀ seen, w.read u j = some seen →
      t ∈ seen ∧ [.claims u j, .reads u j seen].Sublist events) ∧
    (w.marked j = some .processed → ∃ seen, t ∈ seen ∧
      [.claims u j, .reads u j seen, .marks u j .processed].Sublist events) ∧
    (w.marked j = some .failed → [.claims u j, .marks u j .failed].Sublist events)) ∨
  (∃ u seen, t ∈ seen ∧
    [.claims u j, .reads u j seen, .marks u j .processed, .commits u].Sublist events) ∨
  (∃ u, [.claims u j, .marks u j .failed, .commits u].Sublist events)

private structure After (w : World P) (t : Tx) (p : Ask P) (j : RowId) (events : List Event) : Prop where
  sound : Sound w
  seen : t ∈ w.committed
  fate : Fate w t p j events

private theorem Fate.later {w w' : World P} {t : Tx} {p : Ask P} {j : RowId} {events : List Event}
    (event : Event) (fate : Fate w t p j events)
    (rows : ∀ n, w.rows j = some ⟨p.payload, n, true⟩ → w'.rows j = some ⟨p.payload, n, true⟩)
    (turn : w.waits j p.payload → p.IsMetBy (w.turn j) → p.IsMetBy (w'.turn j))
    (claim : w'.claim j = w.claim j) (marked : w'.marked j = w.marked j)
    (read : ∀ u, w.claim j = some u → w'.read u j = w.read u j) :
    Fate w' t p j (events ++ [event]) := by
  have more : ∀ {some : List Event}, some.Sublist events → some.Sublist (events ++ [event]) :=
    fun sub => sub.trans (List.sublist_append_left _ _)
  rcases fate with ⟨⟨⟨n, row⟩, free⟩, due⟩ | ⟨u, mine, ⟨n, row⟩, claims, reads, processed, failed⟩ |
    ⟨u, seen, mem, sub⟩ | ⟨u, sub⟩
  · exact .inl ⟨⟨⟨n, rows n row⟩, claim.trans free⟩, fun is =>
      (due is).imp (turn ⟨⟨n, row⟩, free⟩) fun ⟨u, mem⟩ => ⟨u, by simp [mem]⟩⟩
  · refine .inr (.inl ⟨u, claim.trans mine, ⟨n, rows n row⟩, more claims, fun seen is => ?_,
      fun is => ?_, fun is => ?_⟩)
    · have := reads seen (read u mine ▸ is)
      exact ⟨this.1, more this.2⟩
    · have ⟨seen, mem, sub⟩ := processed (marked ▸ is)
      exact ⟨seen, mem, more sub⟩
    · exact more (failed (marked ▸ is))
  · exact .inr (.inr (.inl ⟨u, seen, mem, more sub⟩))
  · exact .inr (.inr (.inr ⟨u, more sub⟩))

private theorem After.step {limits : Limits} {w w' : World P} {t : Tx} {p : Ask P} {j : RowId}
    {events : List Event} {event : Event} (after : After w t p j events)
    (step : Step limits {} w event w') : After w' t p j (events ++ [event]) := by
  have sound' := after.sound.step step
  have move := step.2
  clear step
  obtain ⟨sound, isSeen, fate⟩ := after
  have more : ∀ {some : List Event}, some.Sublist events → some.Sublist (events ++ [event]) :=
    fun sub => sub.trans (List.sublist_append_left _ _)
  have last : ∀ {some : List Event}, some.Sublist events → (some ++ [event]).Sublist (events ++ [event]) :=
    fun sub => sub.append (List.Sublist.refl _)
  -- What only moves calls and share locks doesn't matter here.
  cases move with
  | claims active free unshared unpulled noCall =>
    rename_i u i
    refine ⟨sound', isSeen, ?_⟩
    · by_cases eq : i = j
      · subst eq
        rcases fate with ⟨⟨⟨n, row⟩, _⟩, _⟩ | ⟨v, mine, _⟩ | ⟨v, seen, mem, sub⟩ | ⟨v, sub⟩
        · have unmarked : w.marked i = none := by
            cases eq : w.marked i with
            | none => rfl
            | some e => exact absurd free (sound.marked i (by simp [eq]))
          refine .inr (.inl ⟨u, by simp [put], ⟨n, row⟩, ?_, ?_, ?_, ?_⟩)
          · simp
          · simp [put]
          · simp [unmarked]
          · simp [unmarked]
        · simp [free] at mine
        · exact .inr (.inr (.inl ⟨v, seen, mem, more sub⟩))
        · exact .inr (.inr (.inr ⟨v, more sub⟩))
      · refine fate.later _ (fun _ h => h) (fun _ h => h) (by simp [put, Ne.symm eq]) rfl fun v _ => ?_
        by_cases same : v = u
        · simp [put, same, Ne.symm eq]
        · simp [put, same]
  | reads mine =>
    rename_i u i
    have mine := mine rfl
    refine ⟨sound', isSeen, ?_⟩
    by_cases eq : i = j
    · subst eq
      rcases fate with ⟨⟨_, free⟩, _⟩ | ⟨v, mine', row, claims, reads, processed, failed⟩ |
        ⟨v, seen, mem, sub⟩ | ⟨v, sub⟩
      · simp [free] at mine
      · have : v = u := by simpa [mine] using mine'.symm
        subst this
        refine .inr (.inl ⟨v, mine, row, more claims, fun seen is => ?_, fun is => ?_, fun is => ?_⟩)
        · simp only [put_same, Option.some.injEq] at is
          subst is
          exact ⟨isSeen, last claims⟩
        · have ⟨seen, mem, sub⟩ := processed is
          exact ⟨seen, mem, more sub⟩
        · exact more (failed is)
      · exact .inr (.inr (.inl ⟨v, seen, mem, more sub⟩))
      · exact .inr (.inr (.inr ⟨v, more sub⟩))
    · refine fate.later _ (fun _ h => h) (fun _ h => h) rfl rfl fun v _ => ?_
      by_cases same : v = u
      · simp [put, same, Ne.symm eq]
      · simp [put, same]
  | marks mine first hasRead =>
    rename_i u i how
    refine ⟨sound', isSeen, ?_⟩
    · by_cases eq : i = j
      · subst eq
        rcases fate with ⟨⟨_, free⟩, _⟩ | ⟨v, mine', row, claims, reads, processed, failed⟩ |
          ⟨v, seen, mem, sub⟩ | ⟨v, sub⟩
        · simp [free] at mine
        · have : v = u := by simpa [mine] using mine'.symm
          subst this
          refine .inr (.inl ⟨v, mine, row, more claims, fun seen is => ?_, fun is => ?_, fun is => ?_⟩)
          · have := reads seen is
            exact ⟨this.1, more this.2⟩
          · simp only [put_same, Option.some.injEq] at is
            subst is
            cases read : w.read v i with
            | none => exact absurd read (hasRead rfl)
            | some seen => exact ⟨seen, (reads seen read).1, last (reads seen read).2⟩
          · simp only [put_same, Option.some.injEq] at is
            subst is
            exact last claims
        · exact .inr (.inr (.inl ⟨v, seen, mem, more sub⟩))
        · exact .inr (.inr (.inr ⟨v, more sub⟩))
      · exact fate.later _ (fun _ h => h) (fun _ h => h) rfl (by simp [put, Ne.symm eq]) fun _ _ => rfl
  | asks | isRefused | looks | pulls | passes | seesNone =>
    exact ⟨sound', isSeen, fate.later _ (fun _ h => h) (fun _ h => h) rfl rfl fun _ _ => rfl⟩
  | adds called here new unnamed noRow noneAdded =>
    rename_i i _ _ _ _
    refine ⟨sound', isSeen, fate.later _ (fun _ h => h) (fun ⟨⟨n, row⟩, _⟩ h => ?_) rfl rfl fun _ _ => rfl⟩
    have ne : j ≠ i := by
      rintro rfl
      simp [new.1] at row
    simpa [put, ne] using h
  | locks =>
    exact ⟨sound', isSeen, fate.later _ (fun _ h => h) (fun _ h => h) rfl rfl fun _ _ => rfl⟩
  | drops broken => simp at broken
  | commits done =>
    rename_i u
    refine ⟨sound', by simp [World.commit, isSeen], ?_⟩
    · have noneAdded : ∀ n, w.rows j = some ⟨p.payload, n, true⟩ → w.added j = none := fun n row => by
        cases eq : w.added j with
        | none => rfl
        | some a => simp [sound.added j (by simp [eq])] at row
      by_cases eq : w.claim j = some u
      · rcases fate with ⟨⟨_, free⟩, _⟩ | ⟨v, mine, ⟨n, row⟩, claims, reads, processed, failed⟩ |
          ⟨v, seen, mem, sub⟩ | ⟨v, sub⟩
        · simp [free] at eq
        · have : v = u := by simpa [eq] using mine.symm
          subst this
          by_cases ended : w.isEnded j
          · rcases ended with how | how
            · have ⟨seen, mem, sub⟩ := processed how
              exact .inr (.inr (.inl ⟨v, seen, mem, last sub⟩))
            · exact .inr (.inr (.inr ⟨v, last (failed how)⟩))
          · refine .inl ⟨⟨⟨n, ?_⟩, by simp [World.commit, World.without, mine]⟩, fun _ =>
              .inr ⟨v, by simp [List.singleton_sublist.mp claims]⟩⟩
            rw [commit_rows (.inr ended) (by simp [noneAdded n row])]
            exact row
        · exact .inr (.inr (.inl ⟨v, seen, mem, more sub⟩))
        · exact .inr (.inr (.inr ⟨v, more sub⟩))
      · refine fate.later _ (fun n row => ?_) (fun ⟨⟨n, row⟩, free⟩ met => ?_) ?_ ?_ fun _ _ => rfl
        · rw [commit_rows (.inl eq) (by simp [noneAdded n row])]
          exact row
        · by_cases mine : w.puller j = some u
          · obtain ⟨turn, is⟩ := puller_iff.mp mine
            have : (w.commit u).turn j = turn := by simp [World.commit, World.newest, mine, is]
            rw [this]
            rcases sound.pulled j u turn is with ⟨_, _, h⟩ | ⟨_, _, before⟩
            · simp [noneAdded n row] at h
            · exact met.sooner (before free)
          · rwa [commit_turn eq mine]
        · simp [World.commit, World.without, eq]
        · simp [World.commit, World.without, eq]
  | rollsBack =>
    rename_i u
    refine ⟨sound', isSeen, ?_⟩
    · by_cases eq : w.claim j = some u
      · rcases fate with ⟨⟨_, free⟩, _⟩ | ⟨v, mine, row, claims, _⟩ | ⟨v, seen, mem, sub⟩ | ⟨v, sub⟩
        · simp [free] at eq
        · exact .inl ⟨⟨row, by simp [World.without, eq]⟩, fun _ =>
            .inr ⟨v, by simp [List.singleton_sublist.mp claims]⟩⟩
        · exact .inr (.inr (.inl ⟨v, seen, mem, more sub⟩))
        · exact .inr (.inr (.inr ⟨v, more sub⟩))
      · exact fate.later _ (fun _ h => h) (fun _ h => h) (by simp [World.without, eq]) (by simp [World.without, eq])
          fun _ _ => rfl
  | cleans ended =>
    rename_i i q m
    refine ⟨sound', isSeen, fate.later _ (fun n row => ?_) (fun _ h => h) rfl rfl fun _ _ => rfl⟩
    have ne : j ≠ i := by
      rintro rfl
      simp [ended] at row
    simpa [put, ne] using row

private theorem After.run {limits : Limits} {w w' : World P} {t : Tx} {p : Ask P} {j : RowId}
    {before events : List Event} (after : After w t p j before)
    (run : Run limits {} w events w') : After w' t p j (before ++ events) := by
  induction run generalizing before with
  | nil => simpa using after
  | cons step _ ih => simpa using ih (after.step step)

/-- The function and the workers, as they are, cover each payload of each call. -/
theorem a_job_reads_what_was_committed (P : Type) (limits : Limits) : Covers P limits {} := by
  intro w₀ w₁ w₂ w₃ before after t call p idle first commit rest called asked
  have sound := idle.sound.run first
  have sound₂ := sound.step commit
  have ⟨_, move⟩ := commit
  cases move with | commits returned =>
  have done := sound.done t call called
  simp only [Done, returned call called] at done
  have ⟨j, has⟩ := done p asked
  have waits : (w₁.commit t).waits j p.payload := by
    rcases has.1 with ⟨n, eq⟩ | ⟨⟨n, row⟩, _, free⟩
    · exact ⟨⟨n, by simp [World.commit, eq]⟩, by simp [World.commit, World.without, (sound.ofAdded eq).2.1]⟩
    · have noneAdded : w₁.added j = none := by
        cases eq : w₁.added j with
        | none => rfl
        | some a => simp [sound.added j (by simp [eq])] at row
      rcases free with free | ⟨mine, _, retry⟩
      · refine ⟨⟨n, ?_⟩, by simp [World.commit, World.without, free]⟩
        rw [commit_rows (.inl (by simp [free])) (by simp [noneAdded])]
        exact row
      · refine ⟨⟨n, ?_⟩, by simp [World.commit, World.without, mine]⟩
        rw [commit_rows (.inr (by simp [World.isEnded, retry])) (by simp [noneAdded])]
        exact row
  have met : p.dueNow = true → p.IsMetBy ((w₁.commit t).turn j) := fun due => by
    have ⟨met, own⟩ := has.2.1 due
    have : (w₁.commit t).turn j = w₁.newest j := by
      by_cases puller : w₁.puller j = some t
      · simp [World.commit, puller]
      · have ⟨⟨u, q, n⟩, eq⟩ := Option.ne_none_iff_exists'.mp (own.resolve_right puller)
        have same : u = t := has.added sound _ eq
        subst same
        have ⟨_, claim, marked, own⟩ := sound.ofAdded eq
        have : w₁.pulled j = none := by
          cases is : w₁.pulled j with
          | none => rfl
          | some a =>
            have by_a : w₁.puller j = some a.1 := puller_iff.mpr ⟨a.2, is⟩
            exact absurd (own _ by_a ▸ by_a) puller
        rw [commit_turn (by simp [claim]) puller]
        simp [World.newest, this, marked]
    rwa [this]
  have start : After (w₁.commit t) t p j [] :=
    ⟨sound₂, by simp [World.commit], .inl ⟨waits, fun due => .inl (met due)⟩⟩
  refine ⟨j, waits, has.2.2, met, ?_⟩
  rcases (start.run rest).fate with h | ⟨u, mine, _, claims, _⟩ | h | h
  · exact .inl (by simpa using h)
  · exact .inr (.inl ⟨u, mine, by simpa using claims⟩)
  · exact .inr (.inr (.inl (by simpa using h)))
  · exact .inr (.inr (.inr (by simpa using h)))

/-! ### It says something: calls do commit -/

/-- An empty queue. -/
private def World.empty : World P :=
  ⟨fun _ => none, fun _ => ⟨true, 0, 0, 0⟩, fun _ => none, fun _ => none, fun _ => none, fun _ => [],
    fun _ => none, fun _ _ => none, fun _ => none, []⟩

private theorem World.empty_isIdle : (World.empty : World P).IsIdle :=
  ⟨fun _ => rfl, fun _ => rfl, fun _ => rfl, fun _ => rfl, fun _ => rfl, fun _ _ => rfl, fun _ => rfl, rfl⟩

/-- A call for this payload commits, and before that `how` is true. -/
def Commits (limits : Limits) (p : Ask P) (how : Tx → List Event → World P → Prop) : Prop :=
  ∃ (w₀ w₁ w₂ : World P) (before : List Event) (t : Tx) (call : Call P),
    w₀.IsIdle ∧ Run limits {} w₀ before w₁ ∧ Step limits {} w₁ (.commits t) w₂ ∧
    w₁.calls t = some call ∧ p ∈ call.asked ∧ how t before w₁

/-- A queue in which number 1 waits for this turn, in row 10. -/
private def oneWaits (p : P) (turn : Turn := ⟨true, 0, 0, 0⟩) : World P :=
  { World.empty with rows := put (fun _ => none) 10 (some ⟨p, 1, true⟩), turn := fun _ => turn }

private theorem oneWaits_isIdle (p : P) (turn : Turn) : (oneWaits p turn).IsIdle :=
  ⟨fun _ => rfl, fun _ => rfl, fun _ => rfl, fun _ => rfl, fun _ => rfl, fun _ _ => rfl, fun _ => rfl, rfl⟩

/-- In these worlds nobody but the transactions 2 and 3 is at work, and 3 has called nothing. -/
local macro "idle" : tactic => `(tactic|
  simp [Event.tx, World.commit, World.without, World.puller, oneWaits, World.empty, put])

private theorem nobody {w : World P} {event : Event} (none : w.committed = []) :
    ∀ t, event.tx = some t → t ∉ w.committed := by simp [none]

/-- What a look of transaction 2 sees in it: row 10, and that number 2 is free. -/
private theorem look {limits : Limits} {rules : Rules} {w : World P} {p : Ask P} {call : Call P}
    (copies : 1 < limits.copies) (called : w.calls 2 = some call) (here : call.here = .looks p 0)
    (rows : w.rows = (oneWaits p.payload).rows) (added : w.added = fun _ => none)
    (goesOn : ¬ (w.claim 10 = some 2 ∧ w.isEnded 10)) :
    Move limits rules w (.looks 2)
      { w with calls := put w.calls 2 (some { call with here := .visits p 0 [10] (some 2) }) } := by
  have sees : ∀ i n, w.sees 2 i p.payload n ↔ i = 10 ∧ n = 1 := by
    intro i n
    simp only [World.sees, rows, added, oneWaits, put, reduceCtorEq, or_false]
    by_cases eq : i = 10
    · subst eq
      simp only [eq_comm, Option.some.injEq, Row.mk.injEq, true_and, and_true, ite_true]
      exact ⟨fun h => h.1, fun h => ⟨h, fun both => goesOn ⟨both.1.symm, both.2⟩⟩⟩
    · simp [eq]
  refine .looks (lowest := some 2) called here (fun i => ?_) ⟨by omega, by omega, ?_, fun m low high => ?_⟩
  · simp only [List.mem_singleton, sees]
    exact ⟨fun eq => ⟨1, by omega, by omega, eq, rfl⟩, fun ⟨_, _, _, eq, _⟩ => eq⟩
  · simp [sees]
  · exact ⟨10, (sees 10 m).mpr ⟨rfl, by omega⟩⟩

/-- An ID that this call hasn't named. -/
private def Ask.newId (p : Ask P) : RowId := (p.claimed.getD 0) + 11

private theorem Ask.newId_unnamed (p : Ask P) : p.claimed ≠ some p.newId := by
  unfold Ask.newId
  cases p.claimed <;> simp

theorem a_call_adds_the_job (limits : Limits) (p : Ask P) :
    Commits limits p fun t _ w => ∃ j, w.added j = some (t, p.payload, 1) := by
  refine ⟨.empty, _, _, [.asks 1, .adds 1 p.newId], 1, _, World.empty_isIdle,
    .cons ⟨by simp [World.empty], .asks (asks := [p]) (by simp [World.empty]) (by simp [World.empty])⟩
      (.cons ⟨by simp [World.empty], .adds rfl rfl ⟨rfl, rfl⟩ p.newId_unnamed (by simp [World.empty])
        (by simp [World.empty])⟩ .nil),
    ⟨by simp [World.empty], .commits ?_⟩, rfl, ?_, p.newId, put_same ..⟩
  · intro call is
    simp only [put_same, Option.some.injEq] at is
    exact is ▸ rfl
  · exact List.mem_singleton.mpr rfl

theorem a_call_locks_a_job_that_waits (limits : Limits) (copies : 1 < limits.copies) (p : Ask P)
    (only : p.dueNow = false) (other : p.claimed = none) :
    Commits limits p fun t before w =>
      (∃ j, .locks t j ∈ before ∧ w.waits j p.payload ∧ t ∈ w.share j) ∧ ∀ j, .adds t j ∉ before := by
  refine ⟨oneWaits p.payload, _, _, [.asks 2, .isRefused 2, .looks 2, .locks 2 10], 2, _, oneWaits_isIdle _ _,
    .cons ⟨nobody rfl, .asks (asks := [p]) (by idle) (by simp [oneWaits, World.empty])⟩
      (.cons ⟨nobody rfl, .isRefused rfl rfl ⟨10, .inl ⟨rfl, by simp [oneWaits, World.empty]⟩, fun _ => ⟨rfl, rfl⟩⟩⟩
        (.cons ⟨nobody rfl, look copies rfl rfl rfl rfl (by simp [oneWaits, World.empty])⟩
          (.cons ⟨nobody rfl, .locks rfl rfl only (List.mem_singleton.mpr rfl)
            ⟨1, .inl ⟨rfl, by simp [oneWaits, World.empty]⟩⟩
            (by simp [World.isHeld, World.puller, oneWaits, World.empty]) (by simp [other])⟩ .nil))),
    ⟨nobody rfl, .commits ?_⟩, rfl, List.mem_singleton.mpr rfl,
    ⟨10, by simp, ⟨⟨1, rfl⟩, rfl⟩, List.mem_singleton.mpr rfl⟩, by simp⟩
  intro call is
  simp only [put_same, Option.some.injEq] at is
  exact is ▸ rfl

/-- With `due_now` it adds none either, and gives the job that waits its turn, whatever turn it had. -/
theorem a_call_pulls_a_job_that_waits (limits : Limits) (copies : 1 < limits.copies) (p : Ask P)
    (dueNow : p.dueNow = true) (other : p.claimed = none) (old : Turn) :
    Commits limits p fun t before w =>
      (∃ j, .pulls t j ∈ before ∧ w.waits j p.payload ∧ w.turn j = old ∧
        w.pulled j = some (t, p.pulls old)) ∧ ∀ j, .adds t j ∉ before := by
  refine ⟨oneWaits p.payload old, _, _, [.asks 2, .isRefused 2, .looks 2, .pulls 2 10], 2, _,
    oneWaits_isIdle _ _,
    .cons ⟨nobody rfl, .asks (asks := [p]) (by idle) (by simp [oneWaits, World.empty])⟩
      (.cons ⟨nobody rfl, .isRefused rfl rfl ⟨10, .inl ⟨rfl, by simp [oneWaits, World.empty]⟩, fun _ => ⟨rfl, rfl⟩⟩⟩
        (.cons ⟨nobody rfl, look copies rfl rfl rfl rfl (by simp [oneWaits, World.empty])⟩
          (.cons ⟨nobody rfl, .pulls rfl rfl dueNow (List.mem_singleton.mpr rfl)
            ⟨1, .inl ⟨rfl, by simp [oneWaits, World.empty]⟩⟩
            (by simp [World.isHeld, World.puller, oneWaits, World.empty])
            (by simp [oneWaits, World.empty]) (by simp [other])⟩ .nil))),
    ⟨nobody rfl, .commits ?_⟩, rfl, List.mem_singleton.mpr rfl,
    ⟨10, by simp, ⟨⟨1, rfl⟩, rfl⟩, rfl, rfl⟩, by simp⟩
  intro call is
  simp only [put_same, Option.some.injEq] at is
  exact is ▸ rfl

theorem a_call_adds_a_copy (limits : Limits) (copies : 1 < limits.copies) (rounds : 1 < limits.rounds)
    (p : Ask P) :
    Commits limits p fun t _ w => (∃ j, w.added j = some (t, p.payload, 2)) ∧
      ∃ i u, w.rows i = some ⟨p.payload, 1, true⟩ ∧ w.claim i = some u := by
  refine ⟨oneWaits p.payload, _, _,
    [.claims 3 10, .asks 2, .isRefused 2, .looks 2, .passes 2 10, .seesNone 2, .adds 2 p.newId], 2, _,
    oneWaits_isIdle _ _,
    .cons ⟨nobody rfl, .claims ⟨p.payload, 1, rfl⟩ rfl (by simp [oneWaits, World.empty]) rfl rfl⟩
      (.cons ⟨nobody rfl, .asks (asks := [p]) (by idle) (by simp [oneWaits, World.empty, put])⟩
        (.cons ⟨nobody rfl, .isRefused rfl rfl ⟨10, .inl ⟨rfl, by simp [oneWaits, World.empty, put]⟩, fun _ => ⟨rfl, rfl⟩⟩⟩
          (.cons ⟨nobody rfl, look copies rfl rfl rfl rfl (by simp [put])⟩
            (.cons ⟨nobody rfl, .passes rfl rfl (List.mem_singleton.mpr rfl) (.inl ⟨3, by decide, .inl rfl⟩)⟩
              (.cons ⟨nobody rfl, .seesNone rfl rfl⟩
                (.cons ⟨nobody rfl, .adds (p := p) (n := 2) (round := 1) rfl
                  (by simp [Call.afterLook, rounds]) ⟨?_, rfl⟩ p.newId_unnamed ?_
                  (by simp [oneWaits, World.empty])⟩
                  .nil)))))),
    ⟨nobody rfl, .commits ?_⟩, rfl, ?_, ⟨p.newId, put_same ..⟩, 10, 3, rfl, rfl⟩
  · have : p.newId ≠ 10 := Nat.ne_of_gt (Nat.lt_of_lt_of_le (by decide) (Nat.le_add_left 11 _))
    simp [oneWaits, World.empty, put, this]
  · intro i row
    by_cases eq : i = 10 <;> simp [oneWaits, World.empty, put, eq] at row
  · intro call is
    simp only [put_same, Option.some.injEq] at is
    subst is
    simp [Call.afterInsert, Call.afterLook, rounds, Call.start, Call.next]
  · simp [Call.afterInsert, Call.afterLook, rounds, Call.start, Call.next]

/-- A worker that puts back its own job names it, and settles it last. The new job is a copy. -/
theorem a_worker_names_its_job_and_adds_a_copy (limits : Limits) (copies : 1 < limits.copies)
    (rounds : 1 < limits.rounds) (payload : P) :
    ∃ p : Ask P, p.payload = payload ∧ Commits limits p fun t before w =>
      ∃ i j, p.claimed = some i ∧ w.rows i = some ⟨p.payload, 1, true⟩ ∧ w.claim i = some t ∧
        w.added j = some (t, p.payload, 2) ∧
        [.claims t i, .reads t i [], .asks t, .adds t j, .marks t i .processed].Sublist before := by
  let p : Ask P := ⟨payload, 0, 0, false, some 10⟩
  refine ⟨p, rfl, oneWaits payload, _, _,
    [.claims 2 10, .reads 2 10 [], .asks 2, .isRefused 2, .looks 2, .passes 2 10, .seesNone 2, .adds 2 11,
      .marks 2 10 .processed], 2, _, oneWaits_isIdle _ _,
    .cons ⟨nobody rfl, .claims ⟨payload, 1, rfl⟩ rfl (by simp [oneWaits, World.empty]) rfl rfl⟩
      (.cons ⟨nobody rfl, .reads fun _ => by simp [put]⟩
        (.cons ⟨nobody rfl, .asks (asks := [p]) (by idle) ?_⟩
          (.cons ⟨nobody rfl, .isRefused rfl rfl
              ⟨10, .inl ⟨rfl, by simp [World.isEnded, oneWaits, World.empty]⟩, fun _ => ⟨rfl, rfl⟩⟩⟩
            (.cons ⟨nobody rfl, look copies rfl rfl rfl rfl (by simp [World.isEnded, oneWaits, World.empty])⟩
              (.cons ⟨nobody rfl, .passes rfl rfl (List.mem_singleton.mpr rfl) (.inr (.inr (.inr rfl)))⟩
                (.cons ⟨nobody rfl, .seesNone rfl rfl⟩
                  (.cons ⟨nobody rfl, .adds (p := p) (n := 2) (round := 1) rfl
                    (by simp [Call.afterLook, rounds]) ⟨rfl, rfl⟩ (by simp [p]) ?_
                    (by simp [oneWaits, World.empty])⟩
                    (.cons ⟨nobody rfl, .marks (by simp [put]) rfl (by simp [put])⟩ .nil)))))))),
    ⟨nobody rfl, .commits ?_⟩, rfl, ?_, 10, 11, rfl, rfl, by simp [put], rfl, ?_⟩
  · intro _ i q n mem row _
    obtain rfl := List.mem_singleton.mp mem
    by_cases eq : i = 10
    · exact .inr (by simp [p, eq])
    · simp [oneWaits, World.empty, put, eq] at row
  · intro i row
    by_cases eq : i = 10 <;> simp [oneWaits, World.empty, put, eq] at row
  · intro call is
    simp only [put_same, Option.some.injEq] at is
    subst is
    simp [Call.afterInsert, Call.afterLook, rounds, Call.start, Call.next]
  · simp [Call.afterInsert, Call.afterLook, rounds, Call.start, Call.next]
  · exact .cons_cons _ (.cons_cons _ (.cons_cons _ (.cons _ (.cons _ (.cons _ (.cons _
      (.cons_cons _ (.cons_cons _ .slnil))))))))

/-! ### What each rule is for -/

/-- A change that nobody reads: a call for `p` commits, and in the end no job for `p` is active, no
worker is at work, no job has failed, and whoever has read torrents did it before the commit. -/
def Loses (limits : Limits) (rules : Rules) (p : P) : Prop :=
  ∃ (w₀ w₁ w₂ w₃ : World P) (before after : List Event) (t : Tx) (call : Call P),
    w₀.IsIdle ∧ Run limits rules w₀ before w₁ ∧ Step limits rules w₁ (.commits t) w₂ ∧
    Run limits rules w₂ after w₃ ∧ w₁.calls t = some call ∧ (∃ ask ∈ call.asked, ask.payload = p) ∧
    (∀ j, w₃.claim j = none ∧ ∀ n, w₃.rows j ≠ some ⟨p, n, true⟩) ∧
    ∀ event ∈ before ++ after, (∀ u j seen, event = .reads u j seen → t ∉ seen) ∧
      ∀ u j, event ≠ .marks u j .failed

/-- `Covers` rules that out. -/
theorem covers_loses_nothing {limits : Limits} {rules : Rules} (covers : Covers P limits rules)
    (p : P) : ¬ Loses limits rules p := by
  rintro ⟨w₀, w₁, w₂, w₃, before, after, t, call, idle, first, commit, rest, called, ⟨ask, asked, rfl⟩,
    nothing, all⟩
  have ⟨j, _, _, _, fate⟩ := covers w₀ w₁ w₂ w₃ before after t call ask idle first commit rest called asked
  rcases fate with ⟨⟨⟨n, row⟩, _⟩, _⟩ | ⟨u, mine, _⟩ | ⟨u, seen, mem, sub⟩ | ⟨u, sub⟩
  · exact (nothing j).2 n row
  · simp [(nothing j).1] at mine
  · exact (all _ (List.mem_append_right _ (sub.subset (by simp)))).1 u j seen rfl mem
  · exact (all _ (List.mem_append_right _ (sub.subset (by simp)))).2 u j rfl

/-- The call has returned, so the transaction can commit. -/
local macro "returned" : tactic => `(tactic| (
  intro call is
  simp only [put_same, Option.some.injEq] at is
  exact is ▸ rfl))

/-- Closes the goals about the end of the runs below: which rows are left, and who read what. -/
local macro "finish" : tactic => `(tactic| (
  refine ⟨fun j => ⟨?_, fun n => ?_⟩, ?_⟩
  · by_cases eq : j = 10 <;> simp [World.commit, World.without, oneWaits, World.empty, put, eq]
  · by_cases eq : j = 10 <;>
      simp [World.commit, World.without, World.isEnded, oneWaits, World.empty, put, eq]
  · simp only [List.cons_append, List.nil_append, List.forall_mem_cons, Event.reads.injEq,
      reduceCtorEq, false_implies, implies_true, ne_eq, not_false_eq_true, and_true, true_and]
    exact ⟨fun _ _ _ is => is.2.2 ▸ List.not_mem_nil, fun _ _ => nofun,
      fun _ is => absurd is List.not_mem_nil⟩))

/-- What the crawler asks for: the job has to be there, and not to be due. -/
private def crawlers (p : P) : Ask P := ⟨p, 0, 0, false, none⟩

/-- (a) If any active job is enough, also one that runs, as with `ON CONFLICT DO NOTHING` alone: the
worker has read the torrents before the change. -/
theorem without_a_look_a_change_is_lost (limits : Limits) (p : P) :
    Loses limits { looks := false } p := by
  refine ⟨oneWaits p, _, _, _, [.claims 3 10, .reads 3 10 [], .asks 2, .isRefused 2],
    [.marks 3 10 .processed, .commits 3], 2, _, oneWaits_isIdle _ _,
    .cons ⟨nobody rfl, .claims ⟨p, 1, rfl⟩ rfl (by idle) rfl rfl⟩
      (.cons ⟨nobody rfl, .reads fun _ => rfl⟩
        (.cons ⟨nobody rfl, .asks (asks := [crawlers p]) (by idle) (by idle)⟩
          (.cons ⟨nobody rfl, .isRefused rfl rfl ⟨10, .inl ⟨rfl, by idle⟩, fun _ => ⟨rfl, rfl⟩⟩⟩ .nil))),
    ⟨nobody rfl, .commits (by returned)⟩,
    .cons ⟨by idle, .marks rfl rfl (by idle)⟩ (.cons ⟨by idle, .commits (by idle)⟩ .nil),
    rfl, ⟨_, List.mem_singleton.mpr rfl, rfl⟩, ?_⟩
  finish

/-- (b) If the lock ends before the transaction does: a worker claims the job in between, and reads
the torrents before the commit. -/
theorem without_the_lock_until_the_end_a_change_is_lost (limits : Limits)
    (copies : 1 < limits.copies) (p : P) : Loses limits { holds := false } p := by
  refine ⟨oneWaits p, _, _, _,
    [.asks 2, .isRefused 2, .looks 2, .locks 2 10, .drops 2 10, .claims 3 10, .reads 3 10 []],
    [.marks 3 10 .processed, .commits 3], 2, _, oneWaits_isIdle _ _,
    .cons ⟨nobody rfl, .asks (asks := [crawlers p]) (by idle) (by idle)⟩
      (.cons ⟨nobody rfl, .isRefused rfl rfl ⟨10, .inl ⟨rfl, by idle⟩, fun _ => ⟨rfl, rfl⟩⟩⟩
        (.cons ⟨nobody rfl, look copies rfl rfl rfl rfl (by idle)⟩
          (.cons ⟨nobody rfl, .locks rfl rfl rfl (List.mem_singleton.mpr rfl) ⟨1, .inl ⟨rfl, by idle⟩⟩
            (by simp [World.isHeld, World.puller, oneWaits, World.empty]) (by simp [crawlers])⟩
            (.cons ⟨nobody rfl, .drops rfl⟩
              (.cons ⟨nobody rfl, .claims ⟨p, 1, rfl⟩ rfl (by idle) rfl rfl⟩
                (.cons ⟨nobody rfl, .reads fun _ => rfl⟩ .nil)))))),
    ⟨nobody rfl, .commits (by returned)⟩,
    .cons ⟨by idle, .marks rfl rfl (by idle)⟩ (.cons ⟨by idle, .commits (by idle)⟩ .nil),
    rfl, ⟨_, List.mem_singleton.mpr rfl, rfl⟩, ?_⟩
  finish

/-- (c) If the look sees that a job waits and doesn't lock it: the same. -/
theorem without_a_lock_a_change_is_lost (limits : Limits) (copies : 1 < limits.copies) (p : P) :
    Loses limits { locks := false } p := by
  refine ⟨oneWaits p, _, _, _,
    [.asks 2, .isRefused 2, .looks 2, .locks 2 10, .claims 3 10, .reads 3 10 []],
    [.marks 3 10 .processed, .commits 3], 2, _, oneWaits_isIdle _ _,
    .cons ⟨nobody rfl, .asks (asks := [crawlers p]) (by idle) (by idle)⟩
      (.cons ⟨nobody rfl, .isRefused rfl rfl ⟨10, .inl ⟨rfl, by idle⟩, fun _ => ⟨rfl, rfl⟩⟩⟩
        (.cons ⟨nobody rfl, look copies rfl rfl rfl rfl (by idle)⟩
          (.cons ⟨nobody rfl, .locks rfl rfl rfl (List.mem_singleton.mpr rfl) ⟨1, .inl ⟨rfl, by idle⟩⟩
            (by simp [World.isHeld, World.puller, oneWaits, World.empty]) (by simp [crawlers])⟩
            (.cons ⟨nobody rfl, .claims ⟨p, 1, rfl⟩ rfl (by idle) rfl rfl⟩
              (.cons ⟨nobody rfl, .reads fun _ => rfl⟩ .nil))))),
    ⟨nobody rfl, .commits (by returned)⟩,
    .cons ⟨by idle, .marks rfl rfl (by idle)⟩ (.cons ⟨by idle, .commits (by idle)⟩ .nil),
    rfl, ⟨_, List.mem_singleton.mpr rfl, rfl⟩, ?_⟩
  finish

/-- (d) If a worker reads the torrents and claims the job after that: it gets the lock when the
transaction has committed, and has read them before. The same goes for a worker that reads with a
snapshot from before its claim. -/
theorem without_a_claim_first_a_change_is_lost (limits : Limits) (copies : 1 < limits.copies) (p : P) :
    Loses limits { claimsFirst := false } p := by
  refine ⟨oneWaits p, _, _, _,
    [.reads 3 10 [], .asks 2, .isRefused 2, .looks 2, .locks 2 10],
    [.claims 3 10, .marks 3 10 .processed, .commits 3], 2, _, oneWaits_isIdle _ _,
    .cons ⟨nobody rfl, .reads (by simp)⟩
      (.cons ⟨nobody rfl, .asks (asks := [crawlers p]) (by idle) (by idle)⟩
        (.cons ⟨nobody rfl, .isRefused rfl rfl ⟨10, .inl ⟨rfl, by idle⟩, fun _ => ⟨rfl, rfl⟩⟩⟩
          (.cons ⟨nobody rfl, look copies rfl rfl rfl rfl (by idle)⟩
            (.cons ⟨nobody rfl, .locks rfl rfl rfl (List.mem_singleton.mpr rfl) ⟨1, .inl ⟨rfl, by idle⟩⟩
              (by simp [World.isHeld, World.puller, oneWaits, World.empty]) (by simp [crawlers])⟩ .nil)))),
    ⟨nobody rfl, .commits (by returned)⟩,
    .cons ⟨by idle, .claims ⟨p, 1, by simp [World.commit, World.isEnded, oneWaits, World.empty, put]⟩
        (by idle) (by idle) (by idle) (by idle)⟩
      (.cons ⟨by idle, .marks (by idle) (by idle) (by idle)⟩
        (.cons ⟨by idle, .commits (by idle)⟩ .nil)),
    rfl, ⟨_, List.mem_singleton.mpr rfl, rfl⟩, ?_⟩
  finish

/-- (e) If a worker asks for its own job before it has settled it, and doesn't say that it is its own: the look
finds it, because a transaction doesn't notice its own lock. The worker ends the job, and nobody does what it
put back. -/
theorem without_the_name_a_change_is_lost (limits : Limits) (copies : 1 < limits.copies) (p : P) :
    Loses limits { names := false } p := by
  refine ⟨oneWaits p, _, _, _,
    [.claims 2 10, .reads 2 10 [], .asks 2, .isRefused 2, .looks 2, .locks 2 10, .marks 2 10 .processed], [],
    2, _, oneWaits_isIdle _ _,
    .cons ⟨nobody rfl, .claims ⟨p, 1, rfl⟩ rfl (by idle) rfl rfl⟩
      (.cons ⟨nobody rfl, .reads fun _ => by simp [put]⟩
        (.cons ⟨nobody rfl, .asks (asks := [crawlers p]) (by idle) (by simp)⟩
          (.cons ⟨nobody rfl, .isRefused rfl rfl
              ⟨10, .inl ⟨rfl, by simp [World.isEnded, oneWaits, World.empty]⟩, fun _ => ⟨rfl, rfl⟩⟩⟩
            (.cons ⟨nobody rfl, look copies rfl rfl rfl rfl (by simp [World.isEnded, oneWaits, World.empty])⟩
              (.cons ⟨nobody rfl, .locks rfl rfl rfl (List.mem_singleton.mpr rfl)
                  ⟨1, .inl ⟨rfl, by simp [World.isEnded, oneWaits, World.empty]⟩⟩
                  (by simp [World.isHeld, World.puller, oneWaits, World.empty, put]) (by simp [crawlers])⟩
                (.cons ⟨nobody rfl, .marks (by simp [put]) rfl (by simp [put])⟩ .nil)))))),
    ⟨nobody rfl, .commits (by returned)⟩, .nil,
    rfl, ⟨_, List.mem_singleton.mpr rfl, rfl⟩, ?_⟩
  finish

/-! ## When a job gets another turn -/

/-- `u` has called with `due_now` for the payload of this job. -/
private def AskedFor (w : World P) (j : RowId) (u : Tx) : Prop :=
  ∃ call ask, w.calls u = some call ∧ ask ∈ call.asked ∧ ask.dueNow = true ∧
    ((∃ n, w.rows j = some ⟨ask.payload, n, true⟩) ∨ ∃ n, w.added j = some (u, ask.payload, n))

private theorem AskedFor.put {w w' : World P} {j : RowId} {u t : Tx} {call' : Call P} (is : AskedFor w j u)
    (sub : ∀ call, w.calls t = some call → ∀ ask ∈ call.asked, ask ∈ call'.asked)
    (calls : w'.calls = put w.calls t (some call')) (rows : w'.rows j = w.rows j)
    (added : w'.added j = w.added j) : AskedFor w' j u := by
  obtain ⟨call, ask, called, mem, due, job⟩ := is
  by_cases same : u = t
  · subst same
    exact ⟨call', ask, by simp [calls, put_same], sub call called ask mem, due, by rwa [rows, added]⟩
  · exact ⟨call, ask, by simpa [calls, EnsureJob.put, same] using called, mem, due, by rwa [rows, added]⟩

private theorem without_puller {w : World P} {t u : Tx} {j : RowId} (is : (w.without t).puller j = some u) :
    u ≠ t ∧ w.puller j = some u := by
  by_cases mine : w.puller j = some t
  · have : (w.without t).pulled j = none := by simp [World.without, mine]
    simp [World.puller, this] at is
  · have : (w.without t).pulled j = w.pulled j := by simp [World.without, mine]
    have is : w.puller j = some u := by simpa [World.puller, this] using is
    exact ⟨fun eq => mine (eq ▸ is), is⟩

/-- Whoever has given a job another turn has asked for it with `due_now`. -/
private theorem askedFor_step {limits : Limits} {w w' : World P} {event : Event} (sound : Sound w)
    (step : Step limits {} w event w') (all : ∀ j u, w.puller j = some u → AskedFor w j u) :
    ∀ j u, w'.puller j = some u → AskedFor w' j u := by
  have move := step.2
  clear step
  -- Most steps change the call of their own transaction at most, and it still asks for the same.
  have same : ∀ {t : Tx} {call new : Call P}, w.calls t = some call → new.asked = call.asked →
      ∀ call, w.calls t = some call → ∀ ask ∈ call.asked, ask ∈ new.asked := by
    intro t call new called eq call' called' ask mem
    obtain rfl : call = call' := by simpa [called] using called'
    exact eq ▸ mem
  cases move with
  | claims | reads | marks => exact all
  | drops broken => simp at broken
  | asks =>
    refine fun j u is => (all j u is).put (fun call called ask mem => ?_) rfl rfl rfl
    simp only [Call.start, asked_next, World.asked, called, Option.map_some, Option.getD_some]
    exact List.mem_append_left _ mem
  | adds called here new unnamed =>
    rename_i i _ _ _ _ _ _
    intro j u is
    have ne : j ≠ i := by
      rintro rfl
      obtain ⟨turn, is⟩ := puller_iff.mp is
      rcases sound.pulled j u turn is with ⟨_, _, h⟩ | ⟨⟨_, _, h⟩, _⟩
      · simp [new.2] at h
      · simp [new.1] at h
    exact (all j u is).put (same called (asked_afterInsert ..)) rfl rfl (by simp [put, ne])
  | isRefused called here =>
    exact fun j u is => (all j u is).put (same called (asked_afterInsert ..)) rfl rfl rfl
  | looks called here | passes called here =>
    refine fun j u is => (all j u is).put ?_ rfl rfl rfl
    exact same called rfl
  | locks called here | seesNone called here =>
    exact fun j u is => (all j u is).put (same called (asked_afterLook ..)) rfl rfl rfl
  | pulls called here dueNow visited active free unshared other =>
    rename_i t i _ _ call p _
    intro j u is
    by_cases eq : j = i
    · subst eq
      obtain rfl : t = u := by simpa [World.puller, put_same] using is
      have mem : p ∈ call.asked := by
        have done := sound.done t call called
        simp only [Done, here] at done
        exact done.1
      refine ⟨_, p, put_same .., by rwa [asked_afterLook], dueNow, ?_⟩
      obtain ⟨n, ⟨row, _⟩ | row⟩ := active
      · exact .inl ⟨n, row⟩
      · exact .inr ⟨n, row⟩
    · exact (all j u (by simpa [World.puller, put, eq] using is)).put (same called (asked_afterLook ..)) rfl rfl rfl
  | rollsBack =>
    rename_i t
    intro j u is
    have ⟨ne, is⟩ := without_puller is
    obtain ⟨call, ask, called, mem, due, job⟩ := all j u is
    refine ⟨call, ask, by simpa [World.without, put, ne] using called, mem, due, job.imp id ?_⟩
    exact fun ⟨n, h⟩ => ⟨n, by simp [World.without, h, ne]⟩
  | commits =>
    rename_i t _
    intro j u is
    have ⟨ne, is⟩ := without_puller (w := w) is
    obtain ⟨call, ask, called, mem, due, job⟩ := all j u is
    refine ⟨call, ask, by simpa [World.commit, World.without, put, ne] using called, mem, due, ?_⟩
    obtain ⟨turn, pulled⟩ := puller_iff.mp is
    rcases job with ⟨n, row⟩ | ⟨n, h⟩
    · refine .inl ⟨n, ?_⟩
      rw [commit_rows, row]
      · refine .inl fun mine => ?_
        rcases sound.pulled j u turn pulled with ⟨_, _, h⟩ | ⟨_, h | h, _⟩
        · simp [(sound.ofAdded h).1] at row
        · simp [h] at mine
        · exact ne (Option.some.inj (h.symm.trans mine))
      · exact fun a eq => by simp [sound.added j (by simp [eq])] at row
    · exact .inr ⟨n, by simp [World.commit, World.without, h, ne]⟩
  | cleans ended =>
    rename_i i _ _
    intro j u is
    obtain ⟨call, ask, called, mem, due, job⟩ := all j u is
    refine ⟨call, ask, called, mem, due, job.imp (fun ⟨n, h⟩ => ⟨n, ?_⟩) id⟩
    have ne : j ≠ i := by
      rintro rfl
      simp [ended] at h
    simpa [put, ne] using h

/-- Two things give a job that is there another turn: its worker that puts it back (`retry`), and a call with
`due_now` for its payload. A call without it changes no turn, so a job that failed waits for as long as its
worker said. And unless its worker has it, a job never has to wait for longer than before. -/
theorem only_a_retry_or_due_now_moves_a_job {limits : Limits} {w₀ w w' : World P} {events : List Event}
    {event : Event} {j : RowId} {row : Row P} (idle : w₀.IsIdle) (run : Run limits {} w₀ events w)
    (step : Step limits {} w event w') (there : w.rows j = some row) (moved : w'.turn j ≠ w.turn j) :
    ∃ t, event = .commits t ∧
      ((w.claim j = some t ∧ ∃ next, w.marked j = some (.retry next)) ∨
        ((w.claim j = none → (w'.turn j).IsBefore (w.turn j)) ∧
          ∃ call ask, w.calls t = some call ∧ ask ∈ call.asked ∧ ask.dueNow = true ∧
            ask.payload = row.payload)) := by
  have sound := idle.sound.run run
  have all : ∀ {w v : World P} {events : List Event}, Run limits {} w events v → Sound w →
      (∀ j u, w.puller j = some u → AskedFor w j u) → ∀ j u, v.puller j = some u → AskedFor v j u := by
    intro w v events run
    induction run with
    | nil => exact fun _ all => all
    | cons step _ ih => exact fun sound all => ih (sound.step step) (askedFor_step sound step all)
  have asked := all run idle.sound fun j u is => by simp [World.puller, idle.pulled] at is
  have move := step.2
  clear step all run
  cases move with
  | adds called here new unnamed =>
    rename_i i _ _ _ _ _ _
    have ne : j ≠ i := by
      rintro rfl
      simp [new.1] at there
    exact absurd (by simp [put, ne]) moved
  | commits =>
    rename_i t _
    refine ⟨t, rfl, ?_⟩
    have mine : w.claim j = some t ∨ w.puller j = some t := Classical.byContradiction fun none =>
      moved (commit_turn (fun h => none (.inl h)) fun h => none (.inr h))
    have eq : (w.commit t).turn j = w.newest j := by simp only [World.commit, ite_eq_left mine]
    rw [eq] at moved ⊢
    cases pulled : w.pulled j with
    | some a =>
      obtain ⟨u, turn⟩ := a
      have puller : w.puller j = some u := puller_iff.mpr ⟨turn, pulled⟩
      have ⟨free, before⟩ : (w.claim j = none ∨ w.claim j = some u) ∧
          (w.claim j = none → turn.IsBefore (w.turn j)) := by
        rcases sound.pulled j u turn pulled with ⟨_, _, h⟩ | ⟨_, h⟩
        · simp [sound.added j (by simp [h])] at there
        · exact h
      obtain rfl : u = t := by
        rcases mine with h | h
        · rcases free with h' | h'
          · simp [h] at h'
          · exact Option.some.inj (h'.symm.trans h)
        · exact Option.some.inj (puller.symm.trans h)
      obtain ⟨call, ask, called, mem, due, job⟩ := asked j u puller
      refine .inr ⟨by simpa [World.newest, pulled] using before, call, ask, called, mem, due, ?_⟩
      rcases job with ⟨n, h⟩ | ⟨n, h⟩
      · simp only [there, Option.some.injEq] at h
        simp [h]
      · simp [sound.added j (by simp [h])] at there
    | none =>
      have claimed := mine.resolve_right (by simp [World.puller, pulled])
      refine .inl ⟨claimed, ?_⟩
      cases marked : w.marked j with
      | none => simp [World.newest, pulled, marked] at moved
      | some e => cases e <;> simp [World.newest, pulled, marked] at moved ⊢
  | _ => exact absurd rfl moved

/-! ## A call that nobody disturbs -/

section Alone

variable [DecidableEq P]

/-- An active job, and whether it counts as one that runs, so that a look passes over it: another transaction has
it, or it is the one that the call names. -/
structure Job (P : Type) where
  payload : P
  number : Nat
  runs : Bool
  turn : Turn

def isActive (jobs : List (Job P)) (p : P) (n : Nat) : Bool :=
  jobs.any fun job => job.payload = p ∧ job.number = n

/-- Whether a look for this payload can count on the job. -/
def Job.waits (limits : Limits) (p : P) (job : Job P) : Bool :=
  job.payload = p ∧ 1 ≤ job.number ∧ job.number ≤ limits.copies ∧ job.runs = false

/-- The number that a call adds for one payload, if it adds one. -/
def choose (limits : Limits) (jobs : List (Job P)) (p : P) : Except Refusal (Option Nat) :=
  if !isActive jobs p 1 then .ok (some 1)
  else if jobs.any (·.waits limits p) then .ok none
  else match (List.range' 1 limits.copies).find? fun n => !isActive jobs p n with
    | none => .error .copies
    | some n => if 1 < limits.rounds then .ok (some n) else .error .rounds

/-- `due_now` gives a turn to the one that is due first, of those that wait. If two are due first at the same
moment, PostgreSQL takes one of them, and this takes both. -/
def pull (limits : Limits) (ask : Ask P) (jobs : List (Job P)) : List (Job P) :=
  jobs.map fun job =>
    if job.waits limits ask.payload ∧
        ∀ other ∈ jobs, other.waits limits ask.payload → job.turn.runAfter ≤ other.turn.runAfter
    then { job with turn := ask.pulls job.turn } else job

/-- What a call adds, payload by payload, if nobody else does anything meanwhile, and the active jobs
afterwards. -/
def alone (limits : Limits) (jobs : List (Job P)) :
    List (Ask P) → Except Refusal (List (P × Nat) × List (Job P))
  | [] => .ok ([], jobs)
  | p :: rest => match choose limits jobs p.payload with
    | .error why => .error why
    | .ok none => alone limits (if p.dueNow then pull limits p jobs else jobs) rest
    | .ok (some n) => match alone limits (⟨p.payload, n, false, p.turn⟩ :: jobs) rest with
      | .error why => .error why
      | .ok (added, after) => .ok ((p.payload, n) :: added, after)

/-- There is such a job, whatever its turn. -/
private def Listed (jobs : List (Job P)) (p : P) (n : Nat) (runs : Bool) : Prop :=
  ∃ turn, ⟨p, n, runs, turn⟩ ∈ jobs

omit [DecidableEq P] in
private theorem listed_cons {jobs : List (Job P)} {p q : P} {n m : Nat} {b c : Bool} {turn : Turn} :
    Listed (⟨p, n, b, turn⟩ :: jobs) q m c ↔ (q = p ∧ m = n ∧ c = b) ∨ Listed jobs q m c := by
  simp only [Listed, List.mem_cons, Job.mk.injEq]
  constructor
  · rintro ⟨turn', ⟨h, h', h'', _⟩ | mem⟩
    · exact .inl ⟨h, h', h''⟩
    · exact .inr ⟨turn', mem⟩
  · rintro (⟨h, h', h''⟩ | ⟨turn', mem⟩)
    · exact ⟨turn, .inl ⟨h, h', h'', rfl⟩⟩
    · exact ⟨turn', .inr mem⟩

private theorem listed_pull {limits : Limits} {ask : Ask P} {jobs : List (Job P)} {p : P} {n : Nat}
    {b : Bool} : Listed (pull limits ask jobs) p n b ↔ Listed jobs p n b := by
  simp only [Listed, pull, List.mem_map]
  constructor
  · rintro ⟨turn, job, mem, eq⟩
    split at eq
    · cases eq
      exact ⟨_, mem⟩
    · exact ⟨turn, eq ▸ mem⟩
  · rintro ⟨turn, mem⟩
    by_cases first : (⟨p, n, b, turn⟩ : Job P).waits limits ask.payload ∧
        ∀ other ∈ jobs, other.waits limits ask.payload → turn.runAfter ≤ other.turn.runAfter
    · exact ⟨ask.pulls turn, _, mem, by rw [ite_eq_left first]⟩
    · exact ⟨turn, _, mem, by rw [ite_eq_right first]⟩

private theorem isActive_iff {jobs : List (Job P)} {p : P} {n : Nat} :
    isActive jobs p n = true ↔ ∃ b, Listed jobs p n b := by
  simp only [isActive, List.any_eq_true, decide_eq_true_eq]
  constructor
  · rintro ⟨⟨q, m, b, turn⟩, mem, rfl, rfl⟩
    exact ⟨b, turn, mem⟩
  · rintro ⟨b, turn, mem⟩
    exact ⟨_, mem, rfl, rfl⟩

private theorem choose_first {limits : Limits} {jobs : List (Job P)} {p : P}
    (free : ¬ ∃ b, Listed jobs p 1 b) : choose limits jobs p = .ok (some 1) := by
  have : isActive jobs p 1 = false := by rwa [← Bool.not_eq_true, isActive_iff]
  simp [choose, this]

private theorem choose_waits {limits : Limits} {jobs : List (Job P)} {p : P} {n : Nat}
    (first : ∃ b, Listed jobs p 1 b) (low : 1 ≤ n) (high : n ≤ limits.copies)
    (waits : Listed jobs p n false) : choose limits jobs p = .ok none := by
  have : (jobs.any (·.waits limits p)) = true := by
    obtain ⟨turn, mem⟩ := waits
    exact List.any_eq_true.mpr ⟨_, mem, by simp [Job.waits, low, high]⟩
  rw [choose, isActive_iff.mpr first, this]
  rfl

private theorem choose_runs {limits : Limits} {jobs : List (Job P)} {p : P}
    (first : ∃ b, Listed jobs p 1 b)
    (run : ∀ n, 1 ≤ n → n ≤ limits.copies → ¬ Listed jobs p n false) :
    choose limits jobs p = match (List.range' 1 limits.copies).find? fun n => !isActive jobs p n with
      | none => .error .copies
      | some n => if 1 < limits.rounds then .ok (some n) else .error .rounds := by
  have : (jobs.any (·.waits limits p)) = false := by
    simp only [List.any_eq_false, Job.waits, decide_eq_true_eq]
    rintro ⟨q, n, b, turn⟩ mem ⟨rfl, low, high, rfl⟩
    exact run n low high ⟨turn, mem⟩
  rw [choose, isActive_iff.mpr first, this]
  rfl

/-- What the function sees, as a list of jobs. `due` is whether the call can ask with `due_now`, and `named` the
job that it names. -/
private structure Table (w : World P) (t : Tx) (due : Bool) (named : Option RowId) (jobs : List (Job P))
    (added : List (P × Nat)) : Prop where
  own : ∀ j, w.claim j = some t → named = some j ∧ w.marked j = none
  named : ∀ j, named = some j → w.claim j ≠ none
  jobs : ∀ p n b, Listed jobs p n b ↔
    (∃ j, w.rows j = some ⟨p, n, true⟩ ∧ (b = true ↔ w.claim j ≠ none)) ∨
      (b = false ∧ ∃ j, w.added j = some (t, p, n) ∧ w.claim j = none)
  mine : ∀ j row, w.added j = some row → row.1 = t ∧ w.claim j = none
  added : ∀ p n, (p, n) ∈ added ↔ ∃ j, w.added j = some (t, p, n)
  claimed : ∀ j, w.rows j = none → w.claim j = none
  shared : due = true → ∀ j, ∀ u ∈ w.share j, u = t
  pulled : ∀ j u, w.puller j = some u → u = t

omit [DecidableEq P] in
private theorem Table.sees {w : World P} {t : Tx} {due : Bool} {named : Option RowId} {jobs : List (Job P)}
    {added : List (P × Nat)} (table : Table w t due named jobs added) (p : P) (n : Nat) :
    (∃ j, w.sees t j p n) ↔ ∃ b, Listed jobs p n b := by
  constructor
  · rintro ⟨j, ⟨row, _⟩ | row⟩
    · by_cases claim : w.claim j = none
      · exact ⟨false, (table.jobs ..).mpr (.inl ⟨j, row, by simp [claim]⟩)⟩
      · exact ⟨true, (table.jobs ..).mpr (.inl ⟨j, row, by simp [claim]⟩)⟩
    · exact ⟨false, (table.jobs ..).mpr (.inr ⟨rfl, j, row, (table.mine j _ row).2⟩)⟩
  · rintro ⟨b, mem⟩
    rcases (table.jobs ..).mp mem with ⟨j, row, _⟩ | ⟨_, j, row, _⟩
    · exact ⟨j, .inl ⟨row, fun h => by simp [World.isEnded, (table.own j h.1).2] at h⟩⟩
    · exact ⟨j, .inr row⟩

omit [DecidableEq P] in
/-- One that `t` sees, that nobody else holds and that isn't named is on the list as a job that waits, and the
other way round. -/
private theorem Table.waits {w : World P} {t : Tx} {due : Bool} {named : Option RowId} {jobs : List (Job P)}
    {added : List (P × Nat)} (table : Table w t due named jobs added) (p : P) (n : Nat) :
    Listed jobs p n false ↔ ∃ j, w.sees t j p n ∧ ¬ w.isHeld t j ∧ named ≠ some j := by
  have free : ∀ {j}, w.claim j = none → ¬ w.isHeld t j := fun claim ⟨u, ne, h⟩ =>
    h.elim (by simp [claim]) fun h => ne (table.pulled _ u h)
  have other : ∀ {j}, w.claim j = none → named ≠ some j := fun claim is => table.named _ is claim
  rw [table.jobs]
  constructor
  · rintro (⟨j, row, claim⟩ | ⟨_, j, row, claim⟩)
    · have claim : w.claim j = none := by simpa using claim
      exact ⟨j, .inl ⟨row, by simp [claim]⟩, free claim, other claim⟩
    · exact ⟨j, .inr row, free claim, other claim⟩
  · rintro ⟨j, sees, free, unnamed⟩
    have claim : w.claim j = none := by
      cases claim : w.claim j with
      | none => rfl
      | some u => exact absurd ⟨u, fun eq => unnamed (table.own j (eq ▸ claim)).1, .inl claim⟩ free
    rcases sees with ⟨row, _⟩ | row
    · exact .inl ⟨j, row, by simp [claim]⟩
    · exact .inr ⟨rfl, j, row, claim⟩

/-- The rest of a call's work, after what it has added. -/
private def rest (limits : Limits) (jobs : List (Job P)) (added : List (P × Nat)) (todo : List (Ask P)) :
    Except Refusal (List (P × Nat) × List (Job P)) :=
  match alone limits jobs todo with
  | .error why => .error why
  | .ok (more, after) => .ok (added ++ more, after)

/-- How far a call has come with `whole`, the outcome that `alone` gives. -/
private def Goes (limits : Limits) (w : World P) (t : Tx) (due : Bool) (named : Option RowId) (jobs : List (Job P))
    (added : List (P × Nat)) (whole : Except Refusal (List (P × Nat) × List (Job P))) (call : Call P) :
    Prop :=
  match call.here with
  | .inserts p n round => whole = rest limits jobs added (p :: call.todo) ∧
      (∀ q ∈ p :: call.todo, (q.dueNow = true → due = true) ∧ q.claimed = named) ∧
      ((n = 1 ∧ round = 0) ∨
        (round = 1 ∧ choose limits jobs p.payload = .ok (some n) ∧ ¬ ∃ b, Listed jobs p.payload n b))
  | .looks p round => whole = rest limits jobs added (p :: call.todo) ∧
      (∀ q ∈ p :: call.todo, (q.dueNow = true → due = true) ∧ q.claimed = named) ∧ round = 0 ∧ ∃ b, Listed jobs p.payload 1 b
  | .visits p round left lowest => whole = rest limits jobs added (p :: call.todo) ∧
      (∀ q ∈ p :: call.todo, (q.dueNow = true → due = true) ∧ q.claimed = named) ∧ round = 0 ∧
      (∃ b, Listed jobs p.payload 1 b) ∧
      (∀ i, i ∈ left → ∃ n, 1 ≤ n ∧ n ≤ limits.copies ∧ w.sees t i p.payload n) ∧
      (∀ i n, 1 ≤ n → n ≤ limits.copies → w.sees t i p.payload n → i ∈ left ∨ w.isHeld t i ∨ named = some i) ∧
      lowest = (List.range' 1 limits.copies).find? fun n => !isActive jobs p.payload n
  | .returned => whole = .ok (added, jobs)
  | .raised why => whole = .error why

private theorem Goes.next {limits : Limits} {w : World P} {t : Tx} {due : Bool} {named : Option RowId} {jobs : List (Job P)}
    {added : List (P × Nat)} {whole : Except Refusal (List (P × Nat) × List (Job P))} {call : Call P}
    (eq : whole = rest limits jobs added call.todo)
    (only : ∀ q ∈ call.todo, (q.dueNow = true → due = true) ∧ q.claimed = named) :
    Goes limits w t due named jobs added whole call.next := by
  unfold Call.next
  split
  · rename_i nil
    simpa [Goes, nil, rest, alone] using eq
  · rename_i cons
    exact ⟨cons ▸ eq, cons ▸ only, .inl ⟨rfl, rfl⟩⟩

private theorem rest_none {limits : Limits} {jobs : List (Job P)} {added : List (P × Nat)} {p : Ask P}
    {todo : List (Ask P)} (chosen : choose limits jobs p.payload = .ok none) :
    rest limits jobs added (p :: todo) =
      rest limits (if p.dueNow then pull limits p jobs else jobs) added todo := by
  simp [rest, alone, chosen]

private theorem rest_some {limits : Limits} {jobs : List (Job P)} {added : List (P × Nat)} {p : Ask P}
    {n : Nat} {todo : List (Ask P)} (chosen : choose limits jobs p.payload = .ok (some n)) :
    rest limits jobs added (p :: todo) =
      rest limits (⟨p.payload, n, false, p.turn⟩ :: jobs) (added ++ [(p.payload, n)]) todo := by
  simp only [rest, alone, chosen]
  cases alone limits (⟨p.payload, n, false, p.turn⟩ :: jobs) todo <;> simp

private theorem rest_error {limits : Limits} {jobs : List (Job P)} {added : List (P × Nat)} {p : Ask P}
    {why : Refusal} {todo : List (Ask P)} (chosen : choose limits jobs p.payload = .error why) :
    rest limits jobs added (p :: todo) = .error why := by
  simp [rest, alone, chosen]

/-- The look finds the lowest number that is free. -/
private theorem lowest_eq {limits : Limits} {w : World P} {t : Tx} {due : Bool} {named : Option RowId} {jobs : List (Job P)}
    {added : List (P × Nat)} (table : Table w t due named jobs added) {p : P} {lowest : Option Nat}
    (isLowest : match lowest with
      | some n => 1 ≤ n ∧ n ≤ limits.copies ∧ (¬ ∃ i, w.sees t i p n) ∧
          ∀ m, 1 ≤ m → m < n → ∃ i, w.sees t i p m
      | none => ∀ m, 1 ≤ m → m ≤ limits.copies → ∃ i, w.sees t i p m) :
    lowest = (List.range' 1 limits.copies).find? fun n => !isActive jobs p n := by
  symm
  cases lowest with
  | none =>
    simp only [List.find?_eq_none, List.mem_range'_1, Bool.not_eq_true']
    intro n range
    have := isLowest n (by omega) (by omega)
    rw [table.sees, ← isActive_iff] at this
    simp [this]
  | some n =>
    obtain ⟨low, high, free, lower⟩ := isLowest
    rw [table.sees, ← isActive_iff] at free
    rw [List.find?_range'_eq_some]
    refine ⟨by simpa using free, by simp [List.mem_range'_1]; omega, fun m low' less => ?_⟩
    have := lower m low' less
    rw [table.sees, ← isActive_iff] at this
    simp [this]

private theorem Goes.step {limits : Limits} {w w' : World P} {t : Tx} {due : Bool} {named : Option RowId} {jobs : List (Job P)}
    {added : List (P × Nat)} {whole : Except Refusal (List (P × Nat) × List (Job P))} {call : Call P} {event : Event}
    (table : Table w t due named jobs added) (called : w.calls t = some call)
    (goes : Goes limits w t due named jobs added whole call) (step : Step limits {} w event w')
    (mine : event.tx = some t)
    (open_ : event ≠ .asks t ∧ event ≠ .commits t ∧ event ≠ .rollsBack t ∧ ∀ j how, event ≠ .marks t j how) :
    ∃ jobs' added' call', Table w' t due named jobs' added' ∧ w'.calls t = some call' ∧
      Goes limits w' t due named jobs' added' whole call' := by
  have move := step.2
  clear step
  cases move with
  | claims active free unshared unpulled noCall =>
    cases mine
    simp [called] at noCall
  | reads own =>
    cases mine
    refine ⟨jobs, added, call, ⟨table.own, table.named, table.jobs, table.mine, table.added, table.claimed,
      table.shared, table.pulled⟩, called, goes⟩
  | marks own =>
    cases mine
    exact absurd rfl (open_.2.2.2 _ _)
  | asks =>
    cases mine
    exact absurd rfl open_.1
  | adds called' here new unnamed noRow noneAdded =>
    rename_i u j n call' p round
    cases mine
    obtain rfl : call = call' := by simpa [called] using called'
    simp only [Goes, here] at goes
    obtain ⟨eq, only, how⟩ := goes
    have free : ¬ ∃ b, Listed jobs p.payload n b := by
      rw [← table.sees]
      rintro ⟨i, ⟨row, _⟩ | row⟩
      · have ⟨mine, ended⟩ := noRow i row
        simp [World.isEnded, (table.own i mine).2] at ended
      · exact noneAdded i t row
    have chosen : choose limits jobs p.payload = .ok (some n) := by
      rcases how with ⟨rfl, _⟩ | ⟨_, chosen, _⟩
      · exact choose_first free
      · exact chosen
    have noClaim := table.claimed j new.1
    refine ⟨⟨p.payload, n, false, p.turn⟩ :: jobs, added ++ [(p.payload, n)], _, ?_, put_same .., ?_⟩
    · have adds : ∀ q m, (∃ i, put w.added j (some (t, p.payload, n)) i = some (t, q, m)) ↔
          (q = p.payload ∧ m = n) ∨ ∃ i, w.added i = some (t, q, m) := by
        intro q m
        constructor
        · rintro ⟨i, is⟩
          by_cases same : i = j
          · simp only [same, put_same, Option.some.injEq, Prod.mk.injEq, true_and] at is
            exact .inl ⟨is.1.symm, is.2.symm⟩
          · exact .inr ⟨i, by simpa [put, same] using is⟩
        · rintro (⟨rfl, rfl⟩ | ⟨i, is⟩)
          · exact ⟨j, put_same ..⟩
          · refine ⟨i, ?_⟩
            have same : i ≠ j := by
              rintro rfl
              simp [new.2] at is
            simpa [put, same] using is
      have mine : ∀ i row, put w.added j (some (t, p.payload, n)) i = some row →
          row.1 = t ∧ w.claim i = none := by
        intro i row is
        by_cases same : i = j
        · simp only [same, put_same, Option.some.injEq] at is
          exact ⟨is ▸ rfl, same ▸ noClaim⟩
        · exact table.mine i row (by simpa [put, same] using is)
      refine ⟨table.own, table.named, fun q m b => ?_, mine, fun q m => ?_, table.claimed, table.shared, table.pulled⟩
      · have both : ∀ added : RowId → Option (Tx × P × Nat),
            (∀ i row, added i = some row → row.1 = t ∧ w.claim i = none) →
            ((∃ i, added i = some (t, q, m) ∧ w.claim i = none) ↔ ∃ i, added i = some (t, q, m)) :=
          fun added mine => ⟨fun ⟨i, is, _⟩ => ⟨i, is⟩, fun ⟨i, is⟩ => ⟨i, is, (mine i _ is).2⟩⟩
        simp only [listed_cons, table.jobs, both _ table.mine, both _ mine, adds]
        constructor
        · rintro (⟨rfl, rfl, rfl⟩ | h | ⟨rfl, h⟩)
          · exact .inr ⟨rfl, .inl ⟨rfl, rfl⟩⟩
          · exact .inl h
          · exact .inr ⟨rfl, .inr h⟩
        · rintro (h | ⟨rfl, ⟨rfl, rfl⟩ | h⟩)
          · exact .inr (.inl h)
          · exact .inl ⟨rfl, rfl, rfl⟩
          · exact .inr (.inr ⟨rfl, h⟩)
      · simp only [List.mem_append, List.mem_singleton, Prod.mk.injEq, table.added, adds]
        exact Or.comm
    · simp only [Call.afterInsert, Bool.true_or, ite_true]
      exact Goes.next (eq.trans (rest_some chosen)) fun q mem => only q (List.mem_cons_of_mem _ mem)
  | isRefused called' here taken =>
    rename_i u n call' p round
    cases mine
    obtain rfl : call = call' := by simpa [called] using called'
    simp only [Goes, here] at goes
    obtain ⟨eq, only, how⟩ := goes
    obtain ⟨i, sees, _⟩ := taken
    have ⟨b, mem⟩ := (table.sees p.payload n).mp ⟨i, sees⟩
    refine ⟨jobs, added, _, ⟨table.own, table.named, table.jobs, table.mine, table.added, table.claimed, table.shared, table.pulled⟩,
      put_same .., ?_⟩
    rcases how with ⟨rfl, rfl⟩ | ⟨_, _, free⟩
    · exact ⟨eq, only, rfl, b, mem⟩
    · exact absurd ⟨b, mem⟩ free
  | looks called' here snapshot isLowest =>
    rename_i u left lowest call' p round
    cases mine
    obtain rfl : call = call' := by simpa [called] using called'
    simp only [Goes, here] at goes
    obtain ⟨eq, only, zero, first⟩ := goes
    exact ⟨jobs, added, _, ⟨table.own, table.named, table.jobs, table.mine, table.added, table.claimed, table.shared, table.pulled⟩,
      put_same ..,
      eq, only, zero, first, fun i mem => (snapshot i).mp mem,
      fun i n low high sees => .inl ((snapshot i).mpr ⟨n, low, high, sees⟩), lowest_eq table isLowest⟩
  | locks called' here plain visited active free other =>
    rename_i u j left lowest call' p round
    cases mine
    obtain rfl : call = call' := by simpa [called] using called'
    simp only [Goes, here] at goes
    obtain ⟨eq, only, zero, first, inLeft, _, _⟩ := goes
    have ⟨n, low, high, sees⟩ := inLeft j visited
    rw [(only p (List.mem_cons_self ..)).2] at other
    have chosen := choose_waits first low high ((table.waits p.payload n).mpr ⟨j, sees, free, other⟩)
    refine ⟨jobs, added, _, ⟨table.own, table.named, table.jobs, table.mine, table.added, table.claimed, fun due i u mem => ?_,
      table.pulled⟩, put_same .., ?_⟩
    · by_cases same : i = j
      · simp only [same, put_same, ite_true, List.mem_cons] at mem
        exact mem.elim id (table.shared due j u)
      · exact table.shared due i u (by simpa [put, same] using mem)
    simp only [Call.afterLook, ite_true]
    refine Goes.next (eq.trans ((rest_none chosen).trans ?_)) fun q mem => only q (List.mem_cons_of_mem _ mem)
    simp [plain]
  | pulls called' here dueNow visited active free unshared other =>
    rename_i u j left lowest call' p round
    cases mine
    obtain rfl : call = call' := by simpa [called] using called'
    simp only [Goes, here] at goes
    obtain ⟨eq, only, zero, first, inLeft, _, _⟩ := goes
    have ⟨n, low, high, sees⟩ := inLeft j visited
    rw [(only p (List.mem_cons_self ..)).2] at other
    have chosen := choose_waits first low high ((table.waits p.payload n).mpr ⟨j, sees, free, other⟩)
    refine ⟨pull limits p jobs, added, _, ⟨table.own, table.named, fun q m b => listed_pull.trans (table.jobs q m b), table.mine,
      table.added, table.claimed, table.shared, fun i u is => ?_⟩, put_same .., ?_⟩
    · by_cases same : i = j
      · simp only [World.puller, same, put_same, Option.map_some, Option.some.injEq] at is
        exact is.symm
      · exact table.pulled i u (by simpa [World.puller, put, same] using is)
    simp only [Call.afterLook, ite_true]
    refine Goes.next (eq.trans ((rest_none chosen).trans ?_)) fun q mem => only q (List.mem_cons_of_mem _ mem)
    simp [dueNow]
  | passes called' here visited why =>
    rename_i u j left lowest call' p round
    cases mine
    obtain rfl : call = call' := by simpa [called] using called'
    simp only [Goes, here] at goes
    obtain ⟨eq, only, zero, first, inLeft, others, isLowest⟩ := goes
    refine ⟨jobs, added, _, ⟨table.own, table.named, table.jobs, table.mine, table.added, table.claimed, table.shared, table.pulled⟩,
      put_same ..,
      eq, only, zero, first, fun i mem => inLeft i (List.mem_of_mem_erase mem), fun i n low high sees => ?_,
      isLowest⟩
    rcases others i n low high sees with mem | held
    · by_cases same : i = j
      · subst same
        rcases why with held | ⟨dueNow, u, mem, ne⟩ | none | named
        · exact .inr (.inl held)
        · exact absurd (table.shared ((only p (List.mem_cons_self ..)).1 dueNow) i u mem) ne
        · exact absurd ⟨n, sees⟩ none
        · exact .inr (.inr ((only p (List.mem_cons_self ..)).2 ▸ named))
      · exact .inl ((List.mem_erase_of_ne same).mpr mem)
    · exact .inr held
  | seesNone called' here =>
    rename_i u lowest call' p round
    cases mine
    obtain rfl : call = call' := by simpa [called] using called'
    simp only [Goes, here] at goes
    obtain ⟨eq, only, zero, first, _, others, isLowest⟩ := goes
    subst zero
    have run : ∀ n, 1 ≤ n → n ≤ limits.copies → ¬ Listed jobs p.payload n false := by
      intro n low high mem
      have ⟨j, sees, free, other⟩ := (table.waits p.payload n).mp mem
      exact ((others j n low high sees).resolve_left List.not_mem_nil).elim free other
    have chosen := choose_runs first run
    rw [← isLowest] at chosen
    refine ⟨jobs, added, _, ⟨table.own, table.named, table.jobs, table.mine, table.added, table.claimed, table.shared, table.pulled⟩,
      put_same .., ?_⟩
    simp only [Call.afterLook, Bool.false_eq_true, ite_false]
    cases lowest with
    | none => exact eq.trans (rest_error chosen)
    | some n =>
      have free : ¬ ∃ b, Listed jobs p.payload n b := by
        have := List.find?_some isLowest.symm
        rwa [Bool.not_eq_true', ← Bool.not_eq_true, isActive_iff] at this
      simp only [Nat.zero_add] at *
      split
      · rename_i enough
        simp only [enough, ite_true] at chosen
        exact ⟨eq, only, .inr ⟨rfl, chosen, free⟩⟩
      · rename_i enough
        simp only [enough, ite_false] at chosen
        exact eq.trans (rest_error chosen)
  | drops broken => simp at broken
  | commits =>
    cases mine
    exact absurd rfl open_.2.1
  | rollsBack =>
    cases mine
    exact absurd rfl open_.2.2.1
  | cleans => cases mine

/-- A call adds exactly the jobs that `alone` says, or fails as it says, if nobody else does anything
until it is done: `jobs` are the active jobs, and no open transaction has added one or given one another
turn. Its own transaction has claimed no job, or the one that the call names, and has not settled it. If the call
asks with `due_now`, no other call has one of them `FOR SHARE` either.

This is about which jobs there are, and not about their turns: `alone` pulls the one that is due first, and a
look here may come to them in any order. -/
theorem a_call_alone {limits : Limits} {w₀ w w' : World P} {t : Tx} {asked : List (Ask P)} {call : Call P}
    {jobs : List (Job P)} {before events : List Event} {named : Option RowId} (idle : w₀.IsIdle)
    (first : Run limits {} w₀ before w) (start : w.calls t = some (Call.start [] asked))
    (names : ∀ ask ∈ asked, ask.claimed = named)
    (own : ∀ j, w.claim j = some t → named = some j ∧ w.marked j = none)
    (isClaimed : ∀ j, named = some j → w.claim j ≠ none)
    (noneAdded : ∀ j, w.added j = none) (nonePulled : ∀ j, w.pulled j = none)
    (shared : ∀ ask ∈ asked, ask.dueNow = true → ∀ j, ∀ u ∈ w.share j, u = t)
    (table : ∀ p n runs, (∃ turn, ⟨p, n, runs, turn⟩ ∈ jobs) ↔
      ∃ j, w.rows j = some ⟨p, n, true⟩ ∧ (runs = true ↔ w.claim j ≠ none))
    (run : Run limits {} w events w')
    (nobodyElse : ∀ e ∈ events, e.tx = some t ∧ e ≠ .asks t ∧ e ≠ .commits t ∧ e ≠ .rollsBack t ∧
      ∀ j how, e ≠ .marks t j how)
    (called : w'.calls t = some call) :
    (call.here = .returned → ∃ added after, alone limits jobs asked = .ok (added, after) ∧
      ∀ p n, (p, n) ∈ added ↔ ∃ j, w'.added j = some (t, p, n)) ∧
    ∀ why, call.here = .raised why → alone limits jobs asked = .error why := by
  have begins : Goes limits w t (asked.any (·.dueNow)) named jobs [] (alone limits jobs asked) (Call.start [] asked) := by
    refine Goes.next ?_ fun q mem => ⟨fun is => List.any_eq_true.mpr ⟨q, mem, is⟩, names q mem⟩
    simp only [rest, List.nil_append]
    cases alone limits jobs asked <;> rfl
  have table₀ : Table w t (asked.any (·.dueNow)) named jobs [] := by
    refine ⟨own, isClaimed, by simpa [noneAdded, Listed] using table, by simp [noneAdded], by simp [noneAdded],
      fun j none => ?_, fun is => ?_, by simp [World.puller, nonePulled]⟩
    rotate_left
    · have ⟨ask, mem, dueNow⟩ := List.any_eq_true.mp is
      exact shared ask mem dueNow
    cases claim : w.claim j with
    | none => rfl
    | some u =>
      have ⟨p, n, row⟩ := (idle.sound.run first).claimed j u claim
      simp [none] at row
  generalize alone limits jobs asked = whole at *
  generalize asked.any (·.dueNow) = due at *
  suffices ∃ jobs' added' call', Table w' t due named jobs' added' ∧ w'.calls t = some call' ∧
      Goes limits w' t due named jobs' added' whole call' by
    obtain ⟨jobs', added', call', table', called', goes⟩ := this
    obtain rfl : call = call' := by simpa [called] using called'
    refine ⟨fun here => ⟨added', jobs', ?_, table'.added⟩, fun why here => ?_⟩
    · simpa [Goes, here] using goes
    · simpa [Goes, here] using goes
  clear names isClaimed noneAdded own nonePulled shared table called first
  generalize Call.start [] asked = call₀ at *
  generalize ([] : List (P × Nat)) = added₀ at *
  induction run generalizing jobs added₀ call₀ with
  | nil => exact ⟨jobs, added₀, call₀, table₀, start, begins⟩
  | cons step _ ih =>
    have mine := nobodyElse _ (List.mem_cons_self ..)
    have ⟨jobs', added', call', table', start', goes⟩ := begins.step table₀ start step mine.1 mine.2
    exact ih (fun e mem => nobodyElse e (List.mem_cons_of_mem _ mem)) _ start' _ (by assumption)
      (by assumption)

end Alone

/-! ## When a call adds a copy -/

private theorem Run.snoc {limits : Limits} {rules : Rules} {w w' w'' : World P} {events : List Event}
    {event : Event} (run : Run limits rules w events w') (step : Step limits rules w' event w'') :
    Run limits rules w (events ++ [event]) w'' := by
  induction run with
  | nil => exact .cons step .nil
  | cons first _ ih => exact .cons first (ih step)

/-- A look at `p` by `t` among these events saw all numbers below `lowest`, and has passed over each
job that it saw, but for those in `left`. -/
def HasLooked (limits : Limits) (w₀ : World P) (events : List Event) (t : Tx) (p : P)
    (left : List RowId) (lowest : Option Nat) : Prop :=
  ∃ earlier look later, events = earlier ++ .looks t :: later ∧ Run limits {} w₀ earlier look ∧
    (∀ n, lowest = some n → ∀ m, 1 ≤ m → m < n → ∃ i, look.sees t i p m) ∧
    ∀ i m, 1 ≤ m → m ≤ limits.copies → look.sees t i p m → i ∈ left ∨ .passes t i ∈ later

private theorem HasLooked.later {limits : Limits} {w₀ : World P} {events : List Event} {t : Tx} {p : P}
    {left : List RowId} {lowest : Option Nat} (looked : HasLooked limits w₀ events t p left lowest)
    (event : Event) : HasLooked limits w₀ (events ++ [event]) t p left lowest := by
  obtain ⟨earlier, look, later, rfl, run, lower, all⟩ := looked
  refine ⟨earlier, look, later ++ [event], by simp, run, lower, fun i m low high sees => ?_⟩
  exact (all i m low high sees).imp_right (List.mem_append_left _)

private def Looked (limits : Limits) (w₀ : World P) (events : List Event) (t : Tx) (call : Call P) :
    Prop :=
  match call.here with
  | .inserts p n _ => 1 < n → HasLooked limits w₀ events t p.payload [] (some n)
  | .visits p _ left lowest => HasLooked limits w₀ events t p.payload left lowest
  | _ => True

private theorem Looked.later {limits : Limits} {w₀ : World P} {events : List Event} {t : Tx}
    {call : Call P} (looked : Looked limits w₀ events t call) (event : Event) :
    Looked limits w₀ (events ++ [event]) t call := by
  unfold Looked at *
  split
  · exact fun second => HasLooked.later (by simp_all) event
  · exact HasLooked.later (by simp_all) event
  · trivial

private theorem Looked.next (limits : Limits) (w₀ : World P) (events : List Event) (t : Tx)
    (call : Call P) : Looked limits w₀ events t call.next := by
  unfold Call.next
  split
  · trivial
  · exact fun second => absurd second (by decide)

private theorem looked_step {limits : Limits} {w₀ w w' : World P} {events : List Event} {event : Event}
    (run : Run limits {} w₀ events w) (step : Step limits {} w event w')
    (looked : ∀ t call, w.calls t = some call → Looked limits w₀ events t call) :
    ∀ t call, w'.calls t = some call → Looked limits w₀ (events ++ [event]) t call := by
  have move := step.2
  clear step
  -- Every step changes the call of its own transaction at most.
  have only : ∀ {u : Tx} {new : Call P}, Looked limits w₀ (events ++ [event]) u new →
      ∀ t call, put w.calls u (some new) t = some call →
        Looked limits w₀ (events ++ [event]) t call := by
    intro u new is t call called
    by_cases same : t = u
    · simp only [same, put_same, Option.some.injEq] at called
      exact same ▸ called ▸ is
    · exact (looked t call (by simpa [put, same] using called)).later _
  have gone : ∀ u t call, (w.without u).calls t = some call →
      Looked limits w₀ (events ++ [event]) t call :=
    fun u t call called => (looked t call (without_calls called).2).later _
  cases move with
  | claims | reads | marks | cleans => exact fun t call called => (looked t call called).later _
  | drops broken => simp at broken
  | commits => exact gone _
  | rollsBack => exact gone _
  | asks => exact only (Looked.next ..)
  | adds => exact only (by simpa [Call.afterInsert] using Looked.next ..)
  | isRefused => exact only (by simp [Call.afterInsert, Looked])
  | locks | pulls => exact only (by simpa [Call.afterLook] using Looked.next ..)
  | looks called here snapshot isLowest =>
    refine only ⟨events, w, [], rfl, run, fun n eq m low less => ?_, fun i m low high sees =>
      .inl ((snapshot i).mpr ⟨m, low, high, sees⟩)⟩
    subst eq
    exact isLowest.2.2.2 m low less
  | passes called here visited why =>
    rename_i j _ _ _ _ _
    have before := looked _ _ called
    simp only [Looked, here] at before
    obtain ⟨earlier, look, later, rfl, run, lower, all⟩ := before
    refine only ⟨earlier, look, later ++ [_], by simp; rfl, run, lower, fun i m low high sees => ?_⟩
    rcases all i m low high sees with mem | mem
    · by_cases same : i = j
      · exact .inr (by simp [same])
      · exact .inl ((List.mem_erase_of_ne same).mpr mem)
    · exact .inr (List.mem_append_left _ mem)
  | seesNone called here =>
    have before := looked _ _ called
    simp only [Looked, here] at before
    refine only ?_
    unfold Call.afterLook
    simp only [Bool.false_eq_true, ite_false]
    split
    · trivial
    · split
      · exact fun _ => before.later _
      · trivial

/-- A call adds a second job for a payload only after a look that saw all lower numbers active, and
passed over every job that it saw. It passes over a job only while another transaction runs it or has given it
another turn, when it has ended, or if the call names it. With `due_now`, also while another call has it
`FOR SHARE`. -/
theorem a_copy_is_added_beside_jobs_that_run {limits : Limits} {w₀ w₁ w₂ : World P}
    {before : List Event} {t : Tx} {j : RowId} {p : P} {n : Nat} (idle : w₀.IsIdle)
    (first : Run limits {} w₀ before w₁) (add : Step limits {} w₁ (.adds t j) w₂)
    (copy : w₂.added j = some (t, p, n)) (second : 1 < n) :
    HasLooked limits w₀ before t p [] (some n) := by
  have all : ∀ {events rest : List Event} {w w' : World P}, Run limits {} w₀ events w →
      (∀ t call, w.calls t = some call → Looked limits w₀ events t call) → Run limits {} w rest w' →
      ∀ t call, w'.calls t = some call → Looked limits w₀ (events ++ rest) t call := by
    intro events rest w w' run looked more
    induction more generalizing events with
    | nil => simpa using looked
    | cons step _ ih => simpa using ih (run.snoc step) (looked_step run step looked)
  have looked := all .nil (fun t call called => by simp [idle.calls] at called) first
  have move := add.2
  cases move with | adds called here =>
  have := looked t _ called
  simp only [put_same, Option.some.injEq, Prod.mk.injEq, true_and] at copy
  obtain ⟨rfl, rfl⟩ := copy
  simp only [Looked, here, List.nil_append] at this
  exact this second

/-! ## What is not true -/

private theorem World.ext {w v : World P} (rows : w.rows = v.rows) (turn : w.turn = v.turn)
    (added : w.added = v.added) (claim : w.claim = v.claim) (marked : w.marked = v.marked)
    (share : w.share = v.share) (pulled : w.pulled = v.pulled) (read : w.read = v.read) (calls : w.calls = v.calls) (committed : w.committed = v.committed) :
    w = v := by
  cases w; cases v; simp_all

/-- A run in which `ok` holds after each step. -/
inductive Along (limits : Limits) (ok : World P → Prop) : World P → List Event → World P → Prop where
  | nil {w} : Along limits ok w [] w
  | cons {w w' w'' event events} : Step limits {} w event w' → ok w' → Along limits ok w' events w'' →
      Along limits ok w (event :: events) w''

/-- At most one job runs. -/
def OneRuns (w : World P) : Prop := ∀ i j, w.claim i ≠ none → w.claim j ≠ none → i = j

private theorem Along.append {limits : Limits} {ok : World P → Prop} {w w' w'' : World P}
    {first second : List Event} (one : Along limits ok w first w') (two : Along limits ok w' second w'') :
    Along limits ok w (first ++ second) w'' := by
  induction one with
  | nil => exact two
  | cons step is _ ih => exact .cons step is (ih two)

private theorem Along.run {limits : Limits} {ok : World P → Prop} {w w' : World P}
    {events : List Event} (along : Along limits ok w events w') : Run limits {} w events w' := by
  induction along with
  | nil => exact .nil
  | cons step _ _ ih => exact .cons step ih

private theorem Along.to {limits : Limits} {ok : World P → Prop} {w w' v w'' : World P}
    {event : Event} {events : List Event} (rest : Along limits ok v events w'')
    (step : Step limits {} w event w') (eq : w' = v) (is : ok v) :
    Along limits ok w (event :: events) w'' :=
  .cons step (eq ▸ is) (eq ▸ rest)

/-- `omega` doesn't look through the names of these types. -/
local macro "counting" : tactic => `(tactic| (try dsimp only [RowId, Tx] at *) <;> omega)

/-- Only this call is open, and nobody runs a job. -/
private def calling (rows : RowId → Option (Row P)) (turn : RowId → Turn) (done : List Tx) (t : Tx)
    (call : Option (Call P)) : World P :=
  { World.empty with rows, turn, committed := done, calls := put (fun _ => none) t call }

private theorem calling_calls {rows : RowId → Option (Row P)} {turn : RowId → Turn} {done : List Tx} {t : Tx}
    {call : Option (Call P)} : (calling rows turn done t call).calls t = call := by
  simp [calling, put]

/-- One step of the only call. -/
private theorem calling_put {rows : RowId → Option (Row P)} {turn : RowId → Turn} {done : List Tx} {t : Tx}
    {call call' : Option (Call P)} :
    { calling rows turn done t call with calls := put (calling rows turn done t call).calls t call' } =
      calling rows turn done t call' := by
  apply World.ext <;> try rfl
  funext u
  by_cases same : u = t <;> simp [calling, put, same]

private theorem calling_oneRuns {rows : RowId → Option (Row P)} {turn : RowId → Turn} {done : List Tx} {t : Tx}
    {call : Option (Call P)} : OneRuns (calling rows turn done t call) :=
  fun _ _ is => absurd rfl is

/-- Rows 0, 1, 2 and so on have the numbers 1, 2, 3 and so on, up to `count`. -/
private def copies (p : P) (count : Nat) : RowId → Option (Row P) :=
  fun j => if j < count then some ⟨p, j + 1, true⟩ else none

private def turns (turn : Turn) (count : Nat) : RowId → Turn :=
  fun j => if j < count then turn else ⟨true, 0, 0, 0⟩

/-- The worker claims each job when the look comes to it, and gives it back when the look has passed. -/
private theorem passes_all {limits : Limits} (p : Ask P) (count : Nat) (done : List Tx) (t : Tx)
    (asked todo : List (Ask P)) (lowest : Option Nat) (fresh : t ∉ done) (worker : 0 ∉ done) (ne : t ≠ 0)
    (left : List RowId) (all : ∀ j ∈ left, j < count) :
    ∃ events, Along limits OneRuns
      (calling (copies p.payload count) (turns p.turn count) done t (some ⟨asked, todo, .visits p 0 left lowest⟩)) events
      (calling (copies p.payload count) (turns p.turn count) done t (some ⟨asked, todo, .visits p 0 [] lowest⟩)) := by
  induction left with
  | nil => exact ⟨[], .nil⟩
  | cons j left ih =>
    have ⟨events, rest⟩ := ih fun i mem => all i (List.mem_cons_of_mem _ mem)
    have row : copies p.payload count j = some ⟨p.payload, j + 1, true⟩ := by simp [copies, all j (List.mem_cons_self ..)]
    refine ⟨.claims 0 j :: .passes t j :: .rollsBack 0 :: events, ?_⟩
    refine .cons ⟨by simpa [Event.tx, calling] using worker,
      .claims ⟨p.payload, j + 1, row⟩ rfl (by simp [calling, World.empty]) rfl ?_⟩ ?_ ?_
    · simp [calling, put, Ne.symm ne]
    · intro i k; by_cases i = j <;> by_cases k = j <;> simp_all [calling, World.empty, put]
    refine .cons ⟨by simpa [Event.tx, calling] using fresh,
      .passes (call := ⟨asked, todo, .visits p 0 (j :: left) lowest⟩) (by simp [calling, put]) rfl
        (List.mem_cons_self ..) (.inl ⟨0, Ne.symm ne, .inl (by simp [put])⟩)⟩ ?_ ?_
    · intro i k; by_cases i = j <;> by_cases k = j <;> simp_all [calling, World.empty, put]
    refine rest.to ⟨by simpa [Event.tx, calling] using worker, .rollsBack⟩ ?_ calling_oneRuns
    apply World.ext
    · rfl
    · rfl
    · rfl
    · funext x
      by_cases same : x = j <;> simp [World.without, calling, World.empty, put, same]
    · funext x
      by_cases same : x = j <;> simp [World.without, calling, World.empty, put, same]
    · rfl
    · rfl
    · funext u x
      by_cases same : u = 0 <;> simp [World.without, calling, World.empty, put, same]
    · funext u
      by_cases same : u = t <;> simp [World.without, calling, World.empty, put, same, ne]
    · rfl

/-- From the call up to the end of its look, which found no job that waits. -/
private theorem finds_none {limits : Limits} (p : Ask P) (count : Nat) (some_ : 0 < count)
    (allowed : count ≤ limits.copies) (done : List Tx) (t : Tx) (fresh : t ∉ done) (worker : 0 ∉ done)
    (ne : t ≠ 0) :
    ∃ events, Along limits OneRuns { World.empty with
        rows := copies p.payload count, turn := turns p.turn count, committed := done } events
      (calling (copies p.payload count) (turns p.turn count) done t (some (Call.afterLook limits
        ⟨[p], [], .visits p 0 [] (if count < limits.copies then some (count + 1) else none)⟩ p 0 false
        (if count < limits.copies then some (count + 1) else none)))) := by
  have sees : ∀ call i n, (calling (copies p.payload count) (turns p.turn count) done t call).sees t i p.payload n ↔ i < count ∧ n = i + 1 := by
    intro call i n
    by_cases less : i < count <;> simp [World.sees, calling, World.empty, copies, less, eq_comm]
  have ⟨events, all⟩ := passes_all (limits := limits) p count done t [p] []
    (if count < limits.copies then some (count + 1) else none) fresh worker ne (List.range count)
    fun j mem => List.mem_range.mp mem
  refine ⟨.asks t :: .isRefused t :: .looks t :: (events ++ [.seesNone t]), ?_⟩
  have last : Along limits OneRuns (calling (copies p.payload count) (turns p.turn count) done t (some ⟨[p], [],
      .visits p 0 [] (if count < limits.copies then some (count + 1) else none)⟩)) [.seesNone t] _ :=
    Along.nil.to ⟨by simpa [Event.tx, calling] using fresh, .seesNone calling_calls rfl⟩
      calling_put calling_oneRuns
  refine Along.to (v := calling (copies p.payload count) (turns p.turn count) done t (some ⟨[p], [], .inserts p 1 0⟩)) ?_
    ⟨by simpa [Event.tx] using fresh, .asks (asks := [p]) (by idle) (by simp [World.empty])⟩ rfl
    calling_oneRuns
  refine Along.to (v := calling (copies p.payload count) (turns p.turn count) done t (some ⟨[p], [], .looks p 0⟩)) ?_
    ⟨by simpa [Event.tx, calling] using fresh, .isRefused calling_calls rfl
      ⟨0, (sees ..).mpr ⟨some_, rfl⟩, fun _ => ⟨rfl, rfl⟩⟩⟩
    calling_put calling_oneRuns
  refine (all.append last).to ⟨by simpa [Event.tx, calling] using fresh, .looks calling_calls rfl
      (fun i => ?_) ?_⟩ calling_put calling_oneRuns
  · simp only [List.mem_range, sees]
    exact ⟨fun less => ⟨i + 1, by counting, by counting, less, rfl⟩, fun ⟨_, _, _, less, _⟩ => less⟩
  · simp only [sees]
    by_cases more : count < limits.copies
    · simp only [more, ite_true]
      exact ⟨by counting, by counting, fun ⟨i, less, eq⟩ => by counting,
        fun m low high => ⟨m - 1, by counting, by counting⟩⟩
    · simp only [more, ite_false]
      exact fun m low high => ⟨m - 1, by counting, by counting⟩

/-- As many as we like, up to the limit, with no two of them running at the same time. -/
private theorem all_copies {limits : Limits} (rounds : 1 < limits.rounds) (p : Ask P)
    (unnamed : p.claimed = none) (count : Nat)
    (allowed : count ≤ limits.copies) :
    ∃ events done, (∀ t ∈ done, 1 ≤ t ∧ t ≤ count) ∧ Along limits OneRuns World.empty events
      { World.empty with
        rows := copies p.payload count, turn := turns p.turn count, committed := done } := by
  induction count with
  | zero => exact ⟨[], [], by simp, by
      have : copies p.payload 0 = fun _ => none := by funext j; simp [copies]
      have : turns p.turn 0 = fun _ => ⟨true, 0, 0, 0⟩ := by funext j; simp [turns]
      simp only [*]; exact .nil⟩
  | succ count ih =>
    have ⟨events, done, bound, run⟩ := ih (by counting)
    have fresh : count + 1 ∉ done := fun mem => by have := bound _ mem; counting
    have worker : 0 ∉ done := fun mem => by have := bound _ mem; counting
    have next : ∀ call : Call P, call.here = .inserts p (count + 1) (if count = 0 then 0 else 1) →
        call.todo = [] → ∃ last, Along limits OneRuns
          (calling (copies p.payload count) (turns p.turn count) done (count + 1) (some call)) last
          { World.empty with
            rows := copies p.payload (count + 1), turn := turns p.turn (count + 1), committed := (count + 1) :: done } := by
      intro call here nil
      refine ⟨[.adds (count + 1) count, .commits (count + 1)], ?_⟩
      refine .cons ⟨by simpa [Event.tx, calling] using fresh,
        .adds calling_calls here ⟨by simp [calling, copies], rfl⟩ (by simp [unnamed]) ?_
          (by simp [calling, World.empty])⟩
        (fun _ _ is => absurd rfl is) ?_
      · intro i row
        simp only [calling, copies, Option.ite_none_right_eq_some, Option.some.injEq, Row.mk.injEq,
          true_and] at row
        counting
      refine Along.nil.to ⟨by simpa [Event.tx, calling] using fresh, .commits ?_⟩ ?_
        fun _ _ is => absurd rfl is
      · intro call' is
        simp only [put_same, Option.some.injEq] at is
        subst is
        simp [Call.afterInsert, Call.next, nil]
      · apply World.ext
        · funext x
          by_cases same : x = count
          · simp [World.commit, World.without, calling, World.empty, put, copies, same]
          · have : x < count + 1 ↔ x < count := by counting
            simp [World.commit, World.without, calling, World.empty, put, copies, same, this]
        · funext x
          have : x ≠ count → (x < count + 1 ↔ x < count) := fun _ => by counting
          by_cases same : x = count <;>
            simp [World.commit, World.puller, calling, World.empty, put, turns, same, this]
        · funext x
          by_cases same : x = count <;>
            simp [World.commit, World.without, calling, World.empty, put, same]
        all_goals try rfl
        funext u
        by_cases same : u = count + 1 <;>
          simp [World.commit, World.without, calling, World.empty, put, same]
    have bound' : ∀ t ∈ (count + 1) :: done, 1 ≤ t ∧ t ≤ count + 1 := by
      intro t mem
      rcases List.mem_cons.mp mem with rfl | mem
      · counting
      · have := bound t mem
        counting
    by_cases first : count = 0
    · subst first
      have ⟨last, adds⟩ := next ⟨[p], [], .inserts p 1 0⟩ rfl rfl
      refine ⟨events ++ .asks 1 :: last, _, bound', run.append (.to adds ?_ rfl calling_oneRuns)⟩
      exact ⟨by simpa [Event.tx] using fresh, .asks (asks := [p]) (by idle) (by simp [World.empty])⟩
    · have ⟨look, looks⟩ := finds_none (limits := limits) p count (by counting) (by counting) done
        (count + 1) fresh worker (by counting)
      have more : count < limits.copies := by counting
      simp only [Call.afterLook, more, ite_true, Bool.false_eq_true, ite_false, Nat.zero_add,
        rounds] at looks
      have ⟨last, adds⟩ := next ⟨[p], [], .inserts p (count + 1) 1⟩ (by simp [first]) rfl
      exact ⟨events ++ (look ++ last), _, bound', run.append (looks.append adds)⟩

/-- Neither the number of a copy nor the limit says anything about how many jobs run. A call can
raise the error at the limit though no two jobs have ever run at the same time: it is enough that a
worker claims each job just when the look comes to it, and gives it back. With `due_now` it is the same. -/
theorem known_limit_one_worker_is_enough_to_reach_the_limit (limits : Limits)
    (some_ : 0 < limits.copies) (rounds : 1 < limits.rounds) (p : Ask P) (unnamed : p.claimed = none) :
    ∃ (events : List Event) (w : World P) (t : Tx) (call : Call P),
      Along limits OneRuns World.empty events w ∧ w.calls t = some call ∧
      call.here = .raised .copies ∧ ∀ n, 1 ≤ n → n ≤ limits.copies →
        ∃ j, w.waits j p.payload ∧ w.rows j = some ⟨p.payload, n, true⟩ := by
  have ⟨events, done, bound, run⟩ := all_copies rounds p unnamed limits.copies (Nat.le_refl _)
  have ⟨last, looks⟩ := finds_none (limits := limits) p limits.copies some_ (Nat.le_refl _) done
    (limits.copies + 1) (fun mem => by have := bound _ mem; counting)
    (fun mem => by have := bound _ mem; counting) (by counting)
  refine ⟨_, _, limits.copies + 1, _, run.append looks, calling_calls, ?_, fun n low high => ?_⟩
  · simp [Call.afterLook]
  · have row : copies p.payload limits.copies (n - 1) = some ⟨p.payload, n, true⟩ := by
      have less : n - 1 < limits.copies := by counting
      have eq : n - 1 + 1 = n := by counting
      simp only [copies, less, ite_true, eq]
    exact ⟨n - 1, ⟨⟨n, row⟩, rfl⟩, row⟩

/-- Number 1 is added without a look, also if a copy waits. So more than one job for a payload can
wait, and all of them read the same torrents. -/
theorem known_limit_number_one_is_added_beside_a_copy_that_waits (limits : Limits)
    (two : 1 < limits.copies) (rounds : 1 < limits.rounds) (p : Ask P) (unnamed : p.claimed = none) :
    ∃ (events : List Event) (w : World P) (i j : RowId),
      Along limits OneRuns World.empty events w ∧ i ≠ j ∧ w.waits i p.payload ∧ w.waits j p.payload := by
  have ⟨events, done, bound, run⟩ := all_copies (limits := limits) rounds p unnamed 2 two
  have worker : 3 ∉ done := fun mem => by have := bound _ mem; counting
  have fresh : 4 ∉ done := fun mem => by have := bound _ mem; counting
  -- The worker ends the job with number 1. Number 2 waits.
  let left : RowId → Option (Row P) := put (copies p.payload 2) 0 (some ⟨p.payload, 1, false⟩)
  have ends : Along limits OneRuns { World.empty with
        rows := copies p.payload 2, turn := turns p.turn 2, committed := done }
      [.claims 3 0, .marks 3 0 .failed, .commits 3] (calling left (turns p.turn 2) (3 :: done) 4 none) := by
    have one : ∀ marked, OneRuns { World.empty with
        rows := copies p.payload 2, turn := turns p.turn 2, committed := done, claim := put (fun _ => none) 0 (some 3), marked } := by
      intro marked i k
      by_cases h : i = 0 <;> by_cases h' : k = 0 <;> simp [put, h, h']
    refine .to (v := { World.empty with
        rows := copies p.payload 2, turn := turns p.turn 2, committed := done, claim := put (fun _ => none) 0 (some 3) })
      (.to (v := { World.empty with
          rows := copies p.payload 2, turn := turns p.turn 2, committed := done, claim := put (fun _ => none) 0 (some 3)
          marked := put (fun _ => none) 0 (some .failed) })
        (.to .nil ⟨by simpa [Event.tx] using worker, .commits (by simp [World.empty])⟩ ?_ calling_oneRuns)
        ⟨by simpa [Event.tx] using worker, .marks rfl rfl (by simp)⟩ rfl (one _))
      ⟨by simpa [Event.tx] using worker, .claims ⟨p.payload, 1, rfl⟩ rfl (by simp [World.empty]) rfl rfl⟩ ?_ (one _)
    · apply World.ext <;> try rfl
      all_goals
        funext x
        by_cases same : x = 0 <;> simp [World.commit, World.without, World.isEnded, World.newest,
          World.puller, World.empty, calling, put, left, copies, same]
    · apply World.ext <;> try rfl
      funext u x
      by_cases same : u = 3 <;> simp [World.empty, put, same]
  -- So a call adds number 1 again.
  let all : RowId → Option (Row P) := put left 2 (some ⟨p.payload, 1, true⟩)
  let turned : RowId → Turn := put (turns p.turn 2) 2 p.turn
  have adds : Along limits OneRuns (calling left (turns p.turn 2) (3 :: done) 4 none) [.asks 4, .adds 4 2, .commits 4]
      (calling all turned (4 :: 3 :: done) 4 none) := by
    have new : ∀ t, some 4 = some t → t ∉ 3 :: done := by simpa using fresh
    refine .to (v := calling left (turns p.turn 2) (3 :: done) 4 (some ⟨[p], [], .inserts p 1 0⟩))
      (.cons ⟨new, .adds calling_calls rfl ⟨by simp [calling, left, put, copies], rfl⟩ (by simp [unnamed]) ?_
          (by simp [calling, World.empty])⟩ (fun _ _ is => absurd rfl is)
        (.to .nil ⟨new, .commits ?_⟩ ?_ calling_oneRuns))
      ⟨new, .asks (asks := [p]) (by simp [calling, put]) (by simp [calling, World.empty])⟩ calling_put
      calling_oneRuns
    · intro i row
      by_cases h : i = 0 <;> simp [calling, left, put, copies, h] at row
    · returned
    · apply World.ext <;> try rfl
      · funext x
        by_cases same : x = 2 <;> simp [World.commit, World.without, World.empty, calling, put, all, same]
      · funext x
        by_cases same : x = 2 <;> simp [World.commit, World.without, World.empty, calling, put, same]
      · funext u
        by_cases same : u = 4 <;> simp [World.commit, World.without, World.empty, calling, put, same]
  refine ⟨_, _, 1, 2, run.append (ends.append adds), by decide, ⟨⟨2, ?_⟩, rfl⟩, ⟨⟨1, ?_⟩, rfl⟩⟩
  all_goals simp [calling, all, left, put, copies]

/-! ## Limits, refusal, rollback, running rows, and normal-vs-due-now races -/

/-- A call that hits either limit (`copies` or `rounds`) cannot commit; rolling back is always
enabled, preserves committed rows and turns, and discards every uncommitted row, lock and turn
update of that transaction. -/
theorem a_refused_call_cannot_commit_and_rollback_leaves_queue_unchanged
    (limits : Limits) (w : World P) (t : Tx) (call : Call P) (why : Refusal)
    (open_ : t ∉ w.committed) (called : w.calls t = some call) (raised : call.here = .raised why) :
    (¬ ∃ w', Step limits {} w (.commits t) w') ∧
    Step limits {} w (.rollsBack t) (w.without t) ∧
    (w.without t).rows = w.rows ∧
    (w.without t).turn = w.turn ∧
    (∀ j p n, (w.without t).added j ≠ some (t, p, n)) ∧
    (∀ j, t ∉ (w.without t).share j) ∧
    (∀ j, (w.without t).puller j ≠ some t) ∧
    (w.without t).calls t = none := by
  refine ⟨?_, ⟨by simpa [Event.tx] using open_, .rollsBack⟩, rfl, rfl, ?_, ?_, ?_, ?_⟩
  · rintro ⟨w', _, move⟩
    cases move with
    | commits done =>
      have h := done call called
      rw [raised] at h
      cases h
  · intro j p n
    simp only [World.without]
    cases w.added j with
    | none => simp
    | some row =>
      by_cases same : row.1 = t
      · simp [same]
      · simp only [same, ite_false, ne_eq, Option.some.injEq]
        intro eq
        exact same (congrArg Prod.fst eq)
  · intro j
    simp [World.without]
  · intro j
    unfold World.puller
    simp only [World.without]
    split
    · simp
    · rename_i ne
      exact ne
  · simp [World.without, put]

/-- A job claimed by another worker (or named by the caller itself) can never be the waiting job
that covers a committed call: a distinct waiting job must exist at commit, meeting `due_now` when
requested. -/
theorem a_running_job_alone_cannot_cover_a_call (limits : Limits)
    (w₀ w₁ w₂ : World P) (before : List Event) (t : Tx) (call : Call P) (p : Ask P)
    (idle : w₀.IsIdle) (first : Run limits {} w₀ before w₁)
    (commit : Step limits {} w₁ (.commits t) w₂)
    (called : w₁.calls t = some call) (asked : p ∈ call.asked) :
    ∃ j, w₂.waits j p.payload ∧ p.claimed ≠ some j ∧
      (p.dueNow = true → p.IsMetBy (w₂.turn j)) ∧
      (∀ i u, u ≠ t → w₁.claim i = some u → j ≠ i) := by
  have ⟨j, waits, unnamed, due, _⟩ :=
    a_job_reads_what_was_committed P limits w₀ w₁ w₂ w₂ before [] t call p idle first commit .nil called asked
  refine ⟨j, waits, unnamed, due, ?_⟩
  rintro i u ne claimed rfl
  have ⟨_, move⟩ := commit
  cases move with
  | commits _ =>
    have still : (w₁.commit t).claim j = some u := by
      simp [World.commit, World.without, claimed, ne]
    have free := waits.2
    rw [still] at free
    cases free

/-- `due_now` resets status to `pending` and retries to `0` while keeping any earlier `runAfter` or
better `priority`; an ordinary call (`dueNow = false`) that reuses a waiting job leaves every job's
turn untouched. -/
theorem due_now_pull_preserves_earlier_time_and_better_priority [DecidableEq P]
    (limits : Limits) (ask : Ask P) (old : Turn) (jobs : List (Job P)) :
    (ask.pulls old).isPending = true ∧
    (ask.pulls old).retries = 0 ∧
    (ask.pulls old).runAfter = min old.runAfter ask.runAfter ∧
    (ask.pulls old).priority = min old.priority ask.priority ∧
    ask.IsMetBy (ask.pulls old) ∧
    (ask.pulls old).IsBefore old ∧
    (ask.dueNow = false → choose limits jobs ask.payload = .ok none →
      alone limits jobs [ask] = .ok ([], jobs)) := by
  refine ⟨rfl, rfl, rfl, rfl, ask.pulls_isMet old, ask.pulls_isBefore old, ?_⟩
  intro normal reused
  simp [alone, reused, normal]

private theorem Run.end_eq {limits : Limits} {rules : Rules} {w v : World P} (eq : w = v) :
    Run limits rules w [] v := eq ▸ .nil

/-- A normal producer (`dueNow = false`) racing a user request (`dueNow = true`) on a waiting retry
job: the producer locks row 10 `FOR SHARE`, so the user request passes over it and adds copy 2 with
a due pending turn. After both commit, row 10 keeps its original retry turn and copy 2 waits with
the user's turn met. -/
theorem a_normal_producer_racing_a_due_now_request (limits : Limits)
    (copies : 1 < limits.copies) (rounds : 1 < limits.rounds)
    (payload : P) (old : Turn) (prodRunAfter userRunAfter : Nat) (prodPrio userPrio : Int) :
    ∃ (events : List Event) (w : World P),
      Run limits {} (oneWaits payload old) events w ∧
      w.waits 10 payload ∧ w.turn 10 = old ∧
      w.waits 11 payload ∧ w.rows 11 = some ⟨payload, 2, true⟩ ∧
      (Ask.mk payload userRunAfter userPrio true none).IsMetBy (w.turn 11) := by
  let prod : Ask P := ⟨payload, prodRunAfter, prodPrio, false, none⟩
  let user : Ask P := ⟨payload, userRunAfter, userPrio, true, none⟩
  have look3 : ∀ (w : World P) (call : Call P),
      w.calls 3 = some call → call.here = .looks user 0 →
      w.rows = (oneWaits payload old).rows → (w.added = fun _ => none) →
      w.claim 10 = none →
      Move limits {} w (.looks 3)
        { w with calls := put w.calls 3 (some { call with here := .visits user 0 [10] (some 2) }) } := by
    intro w call called here rows added claim10
    have sees : ∀ i n, w.sees 3 i user.payload n ↔ i = 10 ∧ n = 1 := by
      intro i n
      simp only [World.sees, rows, added, oneWaits, put, reduceCtorEq, or_false]
      by_cases eq : i = 10
      · subst eq
        simp [user, claim10, eq_comm]
      · simp [eq]
    refine .looks (lowest := some 2) called here (fun i => ?_) ⟨by omega, by omega, ?_, fun m low high => ?_⟩
    · simp only [List.mem_singleton, sees]
      exact ⟨fun eq => ⟨1, by omega, by omega, eq, rfl⟩, fun ⟨_, _, _, eq, _⟩ => eq⟩
    · simp [sees]
    · exact ⟨10, (sees 10 m).mpr ⟨rfl, by omega⟩⟩
  let w_final : World P :=
    { World.empty with
      rows := put (oneWaits payload old).rows 11 (some ⟨payload, 2, true⟩)
      turn := put (oneWaits payload old).turn 11 user.turn
      committed := [2, 3] }
  have hrun : Run limits {} (oneWaits payload old)
      [.asks 2, .isRefused 2, .looks 2, .locks 2 10,
       .asks 3, .isRefused 3, .looks 3, .passes 3 10, .seesNone 3, .adds 3 11,
       .commits 3, .commits 2]
      w_final := by
    refine .cons ⟨nobody rfl, .asks (asks := [prod]) (by idle) (by simp [oneWaits, World.empty])⟩
      (.cons ⟨nobody rfl, .isRefused (call := ⟨[prod], [], .inserts prod 1 0⟩) rfl rfl
        ⟨10, .inl ⟨rfl, by simp [oneWaits, World.empty]⟩, fun _ => ⟨rfl, rfl⟩⟩⟩
        (.cons ⟨nobody rfl, look copies rfl rfl rfl rfl (by simp [oneWaits, World.empty])⟩
          (.cons ⟨nobody rfl, .locks rfl rfl rfl (List.mem_singleton.mpr rfl)
            ⟨1, .inl ⟨rfl, by simp [oneWaits, World.empty]⟩⟩
            (by simp [World.isHeld, World.puller, oneWaits, World.empty]) (by simp [prod])⟩
            (.cons ⟨nobody rfl, .asks (asks := [user]) (by simp [oneWaits, World.empty, put]) (by simp [oneWaits, World.empty])⟩
              (.cons ⟨nobody rfl, .isRefused (call := ⟨[user], [], .inserts user 1 0⟩)
                (by simp [put, Call.start, Call.next, World.asked, oneWaits, World.empty]) rfl
                ⟨10, .inl ⟨rfl, by simp [oneWaits, World.empty]⟩, fun _ => ⟨rfl, rfl⟩⟩⟩
                (.cons ⟨nobody rfl, look3 _ ⟨[user], [], .looks user 0⟩ (by simp [put, Call.afterInsert]) rfl rfl rfl rfl⟩
                  (.cons ⟨nobody rfl, .passes (call := ⟨[user], [], .visits user 0 [10] (some 2)⟩) (by simp [put]) rfl
                    (List.mem_singleton.mpr rfl)
                    (.inr (.inl ⟨rfl, 2, by simp [oneWaits, World.empty, put], by decide⟩))⟩
                    (.cons ⟨nobody rfl, .seesNone (call := ⟨[user], [], .visits user 0 [] (some 2)⟩) (by simp [put]) rfl⟩
                      (.cons ⟨nobody rfl, .adds (call := ⟨[user], [], .inserts user 2 1⟩) (p := user) (n := 2) (round := 1)
                        (by simp [put, Call.afterLook, rounds]) rfl ⟨by simp [oneWaits, World.empty, put], rfl⟩
                        (by simp [user])
                        (fun i row => by by_cases eq : i = 10 <;> simp [oneWaits, World.empty, put, eq] at row)
                        (by simp [oneWaits, World.empty])⟩
                        (.cons ⟨nobody rfl, .commits ?_⟩
                          (.cons ⟨by simp [Event.tx, World.commit, oneWaits, World.empty], .commits ?_⟩ ?_)))))))))))
    · intro call is
      simp only [put_same, Option.some.injEq] at is
      subst is
      simp [Call.afterInsert, Call.next]
    · intro call is
      simp [World.commit, World.without, put] at is
      subst is
      rfl
    · apply Run.end_eq
      apply World.ext
      · funext x
        by_cases h11 : x = 11 <;>
          simp [w_final, World.commit, World.without, oneWaits, World.empty, put, h11, user]
      · funext x
        by_cases h11 : x = 11 <;>
          simp [w_final, World.commit, World.without, World.puller, oneWaits, World.empty, put, h11]
      · funext x
        by_cases h11 : x = 11 <;>
          simp [w_final, World.commit, World.without, oneWaits, World.empty, put, h11]
      · funext x
        simp [w_final, World.commit, World.without, oneWaits, World.empty]
      · funext x
        simp [w_final, World.commit, World.without, oneWaits, World.empty]
      · funext x
        by_cases h10 : x = 10 <;>
          simp [w_final, World.commit, World.without, oneWaits, World.empty, put, h10]
      · funext x
        simp [w_final, World.commit, World.without, World.puller, oneWaits, World.empty]
      · rfl
      · funext x
        by_cases h2 : x = 2
        · simp [w_final, World.commit, World.without, oneWaits, World.empty, put, h2]
        · by_cases h3 : x = 3 <;>
            simp [w_final, World.commit, World.without, oneWaits, World.empty, put, h2, h3]
      · rfl
  refine ⟨_, w_final, hrun, ?_, ?_, ?_, ?_, ?_⟩
  · exact ⟨⟨1, by simp [w_final, oneWaits, put]⟩, rfl⟩
  · simp [w_final, oneWaits, put]
  · exact ⟨⟨2, by simp [w_final, put]⟩, rfl⟩
  · simp [w_final, put]
  · simpa [w_final, put] using user.turn_isMet

/-- Helper state for reaching the round limit: row 0 holds copy 1 claimed by worker 0,
while transaction 2 is at `call`. -/
private def roundState (p : P) (turn : RowId → Turn) (done : List Tx) (call : Option (Call P)) :
    World P :=
  { World.empty with
    rows := put (fun _ => none) 0 (some ⟨p, 1, true⟩)
    turn := turn
    claim := put (fun _ => none) 0 (some 0)
    calls := put (fun _ => none) 2 call
    committed := done }

private theorem Run.append {limits : Limits} {rules : Rules} {w w' w'' : World P}
    {first second : List Event} (one : Run limits rules w first w')
    (two : Run limits rules w' second w'') : Run limits rules w (first ++ second) w'' := by
  induction one with
  | nil => exact two
  | cons step _ ih => exact .cons step (ih two)

private theorem round_look {limits : Limits} {p : Ask P} {round : Nat}
    {t : Tx} {call : Call P} {w : World P} (copies : 1 < limits.copies)
    (called : w.calls t = some call) (here : call.here = .looks p round)
    (rows : w.rows = put (fun _ => none) 0 (some ⟨p.payload, 1, true⟩))
    (added : w.added = fun _ => none) (notEnded : ¬ (w.claim 0 = some t ∧ w.isEnded 0)) :
    Move limits {} w (.looks t)
      { w with calls := put w.calls t (some { call with here := .visits p round [0] (some 2) }) } := by
  have sees : ∀ i n, w.sees t i p.payload n ↔ i = 0 ∧ n = 1 := by
    intro i n
    simp only [World.sees, rows, added, reduceCtorEq, or_false]
    by_cases eq : i = 0
    · subst eq
      simp only [put_same, Option.some.injEq, Row.mk.injEq, true_and, and_true, eq_comm]
      exact ⟨fun h => h.1, fun h => ⟨h, fun both => notEnded ⟨both.1.symm, both.2⟩⟩⟩
    · simp [put, eq]
  refine .looks (lowest := some 2) called here (fun i => ?_) ⟨by omega, by omega, ?_, fun m low high => ?_⟩
  · simp only [List.mem_singleton, sees]
    exact ⟨fun eq => ⟨1, by omega, by omega, eq, rfl⟩, fun ⟨_, _, _, eq, _⟩ => eq⟩
  · simp [sees]
  · exact ⟨0, (sees 0 m).mpr ⟨rfl, by omega⟩⟩

/-- One contention round that advances transaction 2 from round `r` to round `r + 1` (or raises
`.rounds` when `r + 1 = limits.rounds`) while preserving the single claimed row 0. -/
private theorem round_advance {limits : Limits} (copies : 1 < limits.copies)
    (rounds : 1 < limits.rounds) (p : Ask P) (unnamed : p.claimed = none)
    (r : Nat) (turn : RowId → Turn) (done : List Tx)
    (fresh : ∀ x ∈ done, x ≠ 0 ∧ x ≠ 2 ∧ x < 2 * r + 4) :
    ∃ (events : List Event) (turn' : RowId → Turn) (done' : List Tx),
      (∀ x ∈ done', x ≠ 0 ∧ x ≠ 2 ∧ x < 2 * (r + 1) + 4) ∧
      Run limits {}
        (roundState p.payload turn done (some ⟨[p], [], .inserts p 2 (r + 1)⟩))
        events
        (roundState p.payload turn' done'
          (some (Call.afterLook limits ⟨[p], [], .visits p (r + 1) [] (some 2)⟩ p (r + 1) false (some 2)))) := by
  let u : Tx := 2 * r + 4
  let v : Tx := 2 * r + 5
  have hu : u ∉ done := fun mem => by have := (fresh u mem).2.2; counting
  have hv : v ∉ u :: done := by
    simp only [List.mem_cons, not_or]
    exact ⟨by counting, fun mem => by have := (fresh v mem).2.2; counting⟩
  have h2 : 2 ∉ u :: done := by
    simp only [List.mem_cons, not_or]
    exact ⟨by counting, fun mem => (fresh 2 mem).2.1 rfl⟩
  have h2v : 2 ∉ v :: u :: done := by
    simp only [List.mem_cons, not_or]
    exact ⟨by counting, by simpa [List.mem_cons, not_or] using h2⟩
  have hu2 : u ≠ 2 := by counting
  have hv2 : v ≠ 2 := by counting
  have hv0 : v ≠ 0 := by counting
  have hu0 : u ≠ 0 := by counting
  -- Contender `u` adds row 1 as copy 2 and commits.
  let w_u_added : World P :=
    { roundState p.payload turn done (some ⟨[p], [], .inserts p 2 (r + 1)⟩) with
      rows := put (put (fun _ => none) 0 (some ⟨p.payload, 1, true⟩)) 1 (some ⟨p.payload, 2, true⟩)
      turn := put turn 1 p.turn
      committed := u :: done }
  have step_u : Run limits {}
      (roundState p.payload turn done (some ⟨[p], [], .inserts p 2 (r + 1)⟩))
      [.asks u, .isRefused u, .looks u, .passes u 0, .seesNone u, .adds u 1, .commits u]
      w_u_added := by
    refine .cons ⟨by simpa [Event.tx, roundState] using hu,
        .asks (asks := [p]) (by simp [roundState, put, hu2]) (by simp [roundState, put])⟩
      (.cons ⟨by simpa [Event.tx, roundState] using hu,
          .isRefused (call := ⟨[p], [], .inserts p 1 0⟩) (by simp [put, Call.start, Call.next, World.asked, roundState, hu2]) rfl
            ⟨0, .inl ⟨by simp [roundState, put], by simp [roundState, put]⟩,
             fun _ => ⟨by simp [roundState, World.empty], by simp [roundState, World.empty]⟩⟩⟩
        (.cons ⟨by simpa [Event.tx, roundState] using hu,
            round_look (call := ⟨[p], [], .looks p 0⟩) copies (by simp [put, Call.afterInsert]) rfl rfl rfl (by simp [roundState, put])⟩
          (.cons ⟨by simpa [Event.tx, roundState] using hu,
              .passes (call := ⟨[p], [], .visits p 0 [0] (some 2)⟩) (by simp [put]) rfl (List.mem_singleton.mpr rfl)
                (.inl ⟨0, hu0.symm, .inl (by simp [roundState, put])⟩)⟩
            (.cons ⟨by simpa [Event.tx, roundState] using hu,
                .seesNone (call := ⟨[p], [], .visits p 0 [] (some 2)⟩) (by simp [put]) rfl⟩
              (.cons ⟨by simpa [Event.tx, roundState] using hu,
                  .adds (call := ⟨[p], [], .inserts p 2 1⟩) (p := p) (n := 2) (round := 1)
                    (by simp [put, Call.afterLook, rounds]) rfl
                    ⟨by simp [roundState, put], by simp [roundState, World.empty]⟩
                    (by simp [unnamed])
                    (fun i row => by by_cases eq : i = 0 <;> simp [roundState, put, eq] at row)
                    (by simp [roundState, World.empty])⟩
                (.cons ⟨by simpa [Event.tx, roundState] using hu, .commits ?_⟩ ?_))))))
    · intro call is
      simp only [put_same, Option.some.injEq] at is
      subst is
      simp [Call.afterInsert, Call.next]
    · apply Run.end_eq
      apply World.ext
      · funext x
        by_cases h1 : x = 1
        · simp [w_u_added, World.commit, World.without, roundState, World.empty, put, h1]
        · simp [w_u_added, World.commit, World.without, World.isEnded, roundState, World.empty, put, h1]
      · funext x
        by_cases h1 : x = 1 <;>
          simp [w_u_added, World.commit, World.without, World.puller, roundState, World.empty, put, h1]
      · funext x
        by_cases h1 : x = 1 <;>
          simp [w_u_added, World.commit, World.without, roundState, World.empty, put, h1]
      · funext x
        by_cases h0 : x = 0 <;>
          simp [w_u_added, World.commit, World.without, roundState, World.empty, put, h0, hu0.symm]
      · funext x
        simp [w_u_added, World.commit, World.without, roundState, World.empty, put]
      · rfl
      · rfl
      · rfl
      · funext x
        by_cases hxu : x = u
        · simp [w_u_added, World.commit, World.without, roundState, World.empty, put, hxu, hu2]
        · by_cases hx2 : x = 2 <;>
            simp [w_u_added, World.commit, World.without, roundState, World.empty, put, hxu, hx2, hu2.symm]
      · rfl
  -- Tx 2 is refused on copy 2, then worker `v` claims row 1, fails it, commits, and cleanup deletes row 1.
  let w_cleaned : World P :=
    roundState p.payload (put turn 1 p.turn) (v :: u :: done) (some ⟨[p], [], .looks p (r + 1)⟩)
  have step_refuse_and_clean : Run limits {} w_u_added
      [.isRefused 2, .claims v 1, .marks v 1 .failed, .commits v, .cleans 1] w_cleaned := by
    refine .cons ⟨by simpa [Event.tx, w_u_added] using h2,
        .isRefused (call := ⟨[p], [], .inserts p 2 (r + 1)⟩) (by simp [w_u_added, roundState, put]) rfl
          ⟨1, .inl ⟨by simp [w_u_added, put], by simp [w_u_added, roundState, put]⟩,
           fun _ => ⟨by simp [w_u_added, roundState, World.empty], by simp [w_u_added, roundState, World.empty]⟩⟩⟩
      (.cons ⟨by simpa [Event.tx, w_u_added] using hv,
          .claims ⟨p.payload, 2, by simp [w_u_added, put]⟩
            (by simp [w_u_added, roundState, put])
            (by simp [w_u_added, roundState, World.empty])
            (by simp [w_u_added, roundState, World.empty])
            (by simp [w_u_added, roundState, put, hv2])⟩
        (.cons ⟨by simpa [Event.tx, w_u_added] using hv,
            .marks (by simp [put]) (by simp [w_u_added, roundState, World.empty]) (by simp)⟩
          (.cons ⟨by simpa [Event.tx, w_u_added] using hv,
              .commits (by intro c is; simp [w_u_added, roundState, put, hv2] at is)⟩
            (.cons ⟨by simp [Event.tx],
                .cleans (j := 1) (p := p.payload) (n := 2)
                  (by simp [World.commit, World.without, World.isEnded, w_u_added, roundState, World.empty, put])⟩ ?_))))
    apply Run.end_eq
    apply World.ext
    · funext x
      by_cases h1 : x = 1
      · simp [w_cleaned, roundState, put, h1]
      · by_cases h0 : x = 0 <;>
          simp [w_cleaned, roundState, World.commit, World.without, World.isEnded, w_u_added, World.empty, put, h1, h0]
    · funext x
      by_cases h1 : x = 1 <;>
        simp [w_cleaned, roundState, World.commit, World.without, World.newest, World.puller, w_u_added, World.empty, put, h1]
    · rfl
    · funext x
      by_cases h1 : x = 1
      · simp [w_cleaned, roundState, World.commit, World.without, w_u_added, put, h1]
      · by_cases h0 : x = 0 <;>
          simp [w_cleaned, roundState, World.commit, World.without, w_u_added, put, h1, h0, hv0.symm]
    · funext x
      by_cases h1 : x = 1 <;>
        simp [w_cleaned, roundState, World.commit, World.without, w_u_added, World.empty, put, h1]
    · rfl
    · rfl
    · funext a b
      by_cases ha : a = v <;>
        simp [w_cleaned, roundState, World.commit, World.without, w_u_added, World.empty, put, ha]
    · funext x
      by_cases hxv : x = v
      · simp [w_cleaned, roundState, World.commit, World.without, w_u_added, put, hxv, hv2]
      · by_cases hx2 : x = 2 <;>
          simp [w_cleaned, roundState, World.commit, World.without, w_u_added, put, hxv, hx2, hv2.symm, Call.afterInsert]
    · rfl
  -- Tx 2 looks (seeing only row 0 claimed by worker 0), passes row 0, and seesNone.
  have step_look : Run limits {} w_cleaned [.looks 2, .passes 2 0, .seesNone 2]
      (roundState p.payload (put turn 1 p.turn) (v :: u :: done)
        (some (Call.afterLook limits ⟨[p], [], .visits p (r + 1) [] (some 2)⟩ p (r + 1) false (some 2)))) := by
    refine .cons ⟨by simpa [Event.tx, w_cleaned, roundState] using h2v,
        round_look (call := ⟨[p], [], .looks p (r + 1)⟩) copies (by simp [w_cleaned, roundState, put]) rfl rfl rfl
          (by simp [w_cleaned, roundState, put])⟩
      (.cons ⟨by simpa [Event.tx, w_cleaned, roundState] using h2v,
          .passes (call := ⟨[p], [], .visits p (r + 1) [0] (some 2)⟩) (by simp [put]) rfl (List.mem_singleton.mpr rfl)
            (.inl ⟨0, by decide, .inl (by simp [w_cleaned, roundState, put])⟩)⟩
        (.cons ⟨by simpa [Event.tx, w_cleaned, roundState] using h2v,
            .seesNone (call := ⟨[p], [], .visits p (r + 1) [] (some 2)⟩) (by simp [put]) rfl⟩ ?_))
    apply Run.end_eq
    apply World.ext <;> try rfl
    funext x
    by_cases hx2 : x = 2 <;> simp [w_cleaned, roundState, put, hx2]
  refine ⟨_, put turn 1 p.turn, v :: u :: done, ?_,
    step_u.append (step_refuse_and_clean.append step_look)⟩
  intro x mem
  simp only [List.mem_cons] at mem
  rcases mem with rfl | rfl | mem
  · exact ⟨by counting, by counting, by counting⟩
  · exact ⟨by counting, by counting, by counting⟩
  · have h := fresh x mem
    exact ⟨h.1, h.2.1, by counting⟩

/-- Any positive round limit (including the production limit of 1,000 rounds beside 100 copies)
is reachable from an empty queue: the call ends in `.raised .rounds` and cannot commit. -/
theorem a_call_reaches_the_round_limit (limits : Limits)
    (copies : 1 < limits.copies) (rounds : 0 < limits.rounds)
    (p : Ask P) (unnamed : p.claimed = none) :
    ∃ (events : List Event) (w : World P) (t : Tx) (call : Call P),
      Run limits {} World.empty events w ∧ t ∉ w.committed ∧
      w.calls t = some call ∧ call.here = .raised .rounds ∧
      (¬ ∃ w', Step limits {} w (.commits t) w') := by
  -- Start from empty: tx 1 adds row 0 (copy 1) and commits, worker 0 claims row 0,
  -- and tx 2 completes round 0 (isRefused -> looks -> passes 0 -> seesNone).
  let w_base : World P := roundState p.payload (put (fun _ => ⟨true, 0, 0, 0⟩) 0 p.turn) [1] none
  have setup : Run limits {} World.empty [.asks 1, .adds 1 0, .commits 1, .claims 0 0] w_base := by
    refine .cons ⟨by simp [Event.tx, World.empty], .asks (asks := [p]) (by simp [World.empty]) (by simp [World.empty])⟩
      (.cons ⟨by simp [Event.tx, World.empty],
          .adds (call := ⟨[p], [], .inserts p 1 0⟩) (p := p) (n := 1) (round := 0)
            (by simp [put, Call.start, Call.next, World.asked, World.empty]) rfl ⟨rfl, rfl⟩
            (by simp [unnamed]) (by simp [World.empty]) (by simp [World.empty])⟩
        (.cons ⟨by simp [Event.tx, World.empty], .commits ?_⟩
          (.cons ⟨by simp [Event.tx, World.commit, World.empty],
              .claims ⟨p.payload, 1, by simp [World.commit, World.empty, put]⟩
                (by simp [World.commit, World.without, World.empty])
                (by simp [World.commit, World.without, World.empty])
                (by simp [World.commit, World.without, World.puller, World.empty])
                (by simp [World.commit, World.without, World.empty, put])⟩ ?_)))
    · intro c is
      simp only [put_same, Option.some.injEq] at is
      subst is
      simp [Call.afterInsert, Call.next]
    · apply Run.end_eq
      apply World.ext
      · funext x; by_cases h0 : x = 0 <;> simp [w_base, roundState, World.commit, World.without, World.empty, put, h0]
      · funext x; by_cases h0 : x = 0 <;> simp [w_base, roundState, World.commit, World.without, World.puller, World.empty, put, h0]
      · funext x; by_cases h0 : x = 0 <;> simp [w_base, roundState, World.commit, World.without, World.empty, put, h0]
      · rfl
      · rfl
      · rfl
      · rfl
      · funext a b; by_cases ha : a = 0 <;> simp [w_base, roundState, World.commit, World.without, World.empty, put, ha]
      · funext x; by_cases hx1 : x = 1 <;> simp [w_base, roundState, World.commit, World.without, World.empty, put, hx1]
      · rfl
  have round0 : Run limits {} w_base [.asks 2, .isRefused 2, .looks 2, .passes 2 0, .seesNone 2]
      (roundState p.payload (put (fun _ => ⟨true, 0, 0, 0⟩) 0 p.turn) [1]
        (some (Call.afterLook limits ⟨[p], [], .visits p 0 [] (some 2)⟩ p 0 false (some 2)))) := by
    refine .cons ⟨by simp [Event.tx, w_base, roundState],
        .asks (asks := [p]) (by simp [w_base, roundState, put]) (by simp [w_base, roundState, put])⟩
      (.cons ⟨by simp [Event.tx, w_base, roundState],
          .isRefused (call := ⟨[p], [], .inserts p 1 0⟩)
            (by simp [put, Call.start, Call.next, World.asked, w_base, roundState]) rfl
            ⟨0, .inl ⟨by simp [w_base, roundState, put], by simp [w_base, roundState, put]⟩,
             fun _ => ⟨by simp [w_base, roundState, World.empty], by simp [w_base, roundState, World.empty]⟩⟩⟩
        (.cons ⟨by simp [Event.tx, w_base, roundState],
            round_look (call := ⟨[p], [], .looks p 0⟩) copies (by simp [put, Call.afterInsert]) rfl rfl rfl
              (by simp [w_base, roundState, put])⟩
          (.cons ⟨by simp [Event.tx, w_base, roundState],
              .passes (call := ⟨[p], [], .visits p 0 [0] (some 2)⟩) (by simp [put]) rfl (List.mem_singleton.mpr rfl)
                (.inl ⟨0, by decide, .inl (by simp [w_base, roundState, put])⟩)⟩
            (.cons ⟨by simp [Event.tx, w_base, roundState],
                .seesNone (call := ⟨[p], [], .visits p 0 [] (some 2)⟩) (by simp [put]) rfl⟩ ?_))))
    apply Run.end_eq
    apply World.ext <;> try rfl
    funext x; by_cases hx2 : x = 2 <;> simp [w_base, roundState, put, hx2]
  by_cases h1 : limits.rounds = 1
  · let w_end := roundState p.payload (put (fun _ => ⟨true, 0, 0, 0⟩) 0 p.turn) [1]
      (some (Call.afterLook limits ⟨[p], [], .visits p 0 [] (some 2)⟩ p 0 false (some 2)))
    have hraised : (Call.afterLook limits ⟨[p], [], .visits p 0 [] (some 2)⟩ p 0 false (some 2)).here = .raised .rounds := by
      simp [Call.afterLook, h1]
    refine ⟨_, w_end, 2, _, setup.append round0, by simp [w_end, roundState],
      by simp [w_end, roundState, put], hraised, ?_⟩
    exact (a_refused_call_cannot_commit_and_rollback_leaves_queue_unchanged limits w_end 2 _ .rounds
      (by simp [w_end, roundState]) (by simp [w_end, roundState, put]) hraised).1
  · have hgt : 1 < limits.rounds := by omega
    -- Induction: for any k with k + 1 < limits.rounds, reach round k + 1.
    have reach : ∀ k, k + 1 < limits.rounds →
        ∃ (events : List Event) (turn : RowId → Turn) (done : List Tx),
          (∀ x ∈ done, x ≠ 0 ∧ x ≠ 2 ∧ x < 2 * k + 4) ∧
          Run limits {} World.empty events
            (roundState p.payload turn done (some ⟨[p], [], .inserts p 2 (k + 1)⟩)) := by
      intro k hk
      induction k with
      | zero =>
        refine ⟨[.asks 1, .adds 1 0, .commits 1, .claims 0 0] ++
                [.asks 2, .isRefused 2, .looks 2, .passes 2 0, .seesNone 2],
                put (fun _ => ⟨true, 0, 0, 0⟩) 0 p.turn, [1], ?_, ?_⟩
        · intro x mem
          obtain rfl := List.mem_singleton.mp mem
          exact ⟨by decide, by decide, by decide⟩
        · have hstep := setup.append round0
          simpa [Call.afterLook, hgt] using hstep
      | succ k ih =>
        have hk' : k + 1 < limits.rounds := by omega
        obtain ⟨ev, turn, done, fresh, run_k⟩ := ih hk'
        obtain ⟨ev', turn', done', fresh', adv⟩ :=
          round_advance copies hgt p unnamed k turn done fresh
        have hlt : k + 1 + 1 < limits.rounds := by omega
        refine ⟨ev ++ ev', turn', done', fresh', run_k.append ?_⟩
        simpa [Call.afterLook, hlt] using adv
    obtain ⟨ev, turn, done, fresh, run_last⟩ := reach (limits.rounds - 2) (by omega)
    obtain ⟨ev', turn', done', fresh', adv⟩ :=
      round_advance copies hgt p unnamed (limits.rounds - 2) turn done fresh
    let w_end := roundState p.payload turn' done'
      (some (Call.afterLook limits ⟨[p], [], .visits p (limits.rounds - 2 + 1) [] (some 2)⟩
        p (limits.rounds - 2 + 1) false (some 2)))
    have hnot : ¬ (limits.rounds - 2 + 1 + 1 < limits.rounds) := by omega
    have hraised : (Call.afterLook limits ⟨[p], [], .visits p (limits.rounds - 2 + 1) [] (some 2)⟩
        p (limits.rounds - 2 + 1) false (some 2)).here = .raised .rounds := by
      simp [Call.afterLook, hnot]
    have hopen : 2 ∉ w_end.committed := fun mem => (fresh' 2 mem).2.1 rfl
    refine ⟨ev ++ ev', w_end, 2, _, run_last.append adv, hopen,
      by simp [w_end, roundState, put], hraised, ?_⟩
    exact (a_refused_call_cannot_commit_and_rollback_leaves_queue_unchanged limits w_end 2 _ .rounds
      hopen (by simp [w_end, roundState, put]) hraised).1

end Bitmagnet.Queue.EnsureJob
