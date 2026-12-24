/-!
# A job reads each change

`ensure_process_torrent_jobs` of migration 38, beside any number of other calls, workers and cleanups. The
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

/-- Why the function raises an error: SQLSTATE 53400, or QJ001. -/
inductive Refusal where
  | copies | rounds
  deriving DecidableEq, Repr

/-- Where a call is. -/
inductive At (P : Type) where
  /-- Before `INSERT .. ON CONFLICT DO NOTHING` of this number, after this many looks. -/
  | inserts (payload : P) (number round : Nat)
  /-- Before the statement that looks for a job that waits. -/
  | looks (payload : P) (round : Nat)
  /-- In that statement. Its snapshot had the rows in `left`, which it has not come to yet, and
  `lowest` is the lowest number that was free in it. -/
  | visits (payload : P) (round : Nat) (left : List RowId) (lowest : Option Nat)
  | returned
  | raised (why : Refusal)

structure Call (P : Type) where
  /-- All that its transaction has asked for, in this call and in those before. -/
  asked : List P
  todo : List P
  here : At P

def Call.next (call : Call P) : Call P :=
  match call.todo with
  | [] => { call with here := .returned }
  | p :: rest => { call with todo := rest, here := .inserts p 1 0 }

/-- A call for these, by a transaction that has asked for the others before. -/
def Call.start (before payloads : List P) : Call P := Call.next ⟨before ++ payloads, payloads, .returned⟩

def Call.afterInsert (rules : Rules) (call : Call P) (p : P) (round : Nat) (found : Bool) : Call P :=
  if found || !rules.looks then call.next else { call with here := .looks p round }

def Call.afterLook (limits : Limits) (call : Call P) (p : P) (round : Nat) (oneWaits : Bool)
    (lowest : Option Nat) : Call P :=
  if oneWaits then call.next else
  match lowest with
  | none => { call with here := .raised .copies }
  | some n =>
    if round + 1 < limits.rounds then { call with here := .inserts p n (round + 1) }
    else { call with here := .raised .rounds }

/-! ## The database, and everybody else -/

/-- How a worker settles a job. One for a `retry` stays active. -/
inductive End where
  | processed | failed | retry
  deriving DecidableEq

/-- A row of `queue_jobs`, in its newest committed version. Its fingerprint is the pair of payload
and number. `pending` and `retry` are `active`. -/
structure Row (P : Type) where
  payload : P
  number : Nat
  active : Bool

structure World (P : Type) where
  rows : RowId → Option (Row P)
  /-- Rows that an open transaction has inserted. Only it sees them. -/
  added : RowId → Option (Tx × P × Nat)
  /-- `FOR UPDATE`, by the worker that runs the job. -/
  claim : RowId → Option Tx
  /-- How that worker has settled the job. It is not committed yet. -/
  marked : RowId → Option End
  /-- `FOR SHARE`, by calls that found the job waiting. -/
  share : RowId → List Tx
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

/-- Active in what a statement of `t` sees: committed rows, but for those that `t` itself has ended,
and rows that `t` has added. -/
def World.sees (w : World P) (t : Tx) (j : RowId) (p : P) (n : Nat) : Prop :=
  (w.rows j = some ⟨p, n, true⟩ ∧ ¬ (w.claim j = some t ∧ w.isEnded j)) ∨ w.added j = some (t, p, n)

/-- What `t` has asked for so far. -/
def World.asked (w : World P) (t : Tx) : List P := ((w.calls t).map (·.asked)).getD []

/-- Another transaction runs it. -/
def World.isHeld (w : World P) (t : Tx) (j : RowId) : Prop := ∃ u, u ≠ t ∧ w.claim j = some u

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
  calls := put w.calls t none }

/-- A commit makes all that a transaction did visible at one moment, and lets go of its locks. -/
def World.commit (w : World P) (t : Tx) : World P := { w.without t with
  rows := fun j => match w.added j with
    | some row => if row.1 = t then some ⟨row.2.1, row.2.2, true⟩ else w.rows j
    | none => if w.claim j = some t ∧ w.isEnded j
      then (w.rows j).map fun row => { row with active := false } else w.rows j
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
  | passes (t : Tx) (j : RowId)
  | seesNone (t : Tx)
  | drops (t : Tx) (j : RowId)
  | commits (t : Tx)
  | rollsBack (t : Tx)
  | cleans (j : RowId)

def Event.tx : Event → Option Tx
  | claims t _ | reads t _ _ | marks t _ _ | asks t | adds t _ | isRefused t | looks t | locks t _
  | passes t _ | seesNone t | drops t _ | commits t | rollsBack t => some t
  | cleans _ => none

/-- What each statement does, and when it can. -/
inductive Move (limits : Limits) (rules : Rules) (w : World P) : Event → World P → Prop where
  /-- `FOR UPDATE SKIP LOCKED`: the row is active in its newest version, and nobody else has a lock on
  it. A transaction that has called the function claims nothing more. -/
  | claims {t j} (active : ∃ p n, w.rows j = some ⟨p, n, true⟩) (free : w.claim j = none)
      (unshared : ∀ u ∈ w.share j, u = t) (noCall : w.calls t = none) :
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
  /-- A call, the first of its transaction or another one. The transaction has settled each of these
  jobs that it has claimed itself. -/
  | asks {t payloads} (done : ∀ call, w.calls t = some call → call.here = .returned)
      (settled : ∀ j p n, p ∈ payloads → w.rows j = some ⟨p, n, true⟩ → w.claim j = some t →
        w.marked j ≠ none) :
      Move limits rules w (.asks t) { w with calls := put w.calls t (some (Call.start (w.asked t) payloads)) }
  /-- The insert, if nobody has an active job with this name. -/
  | adds {t j n call p round} (called : w.calls t = some call) (here : call.here = .inserts p n round)
      (new : w.rows j = none ∧ w.added j = none)
      (noRow : ∀ i, w.rows i = some ⟨p, n, true⟩ → w.claim i = some t ∧ w.isEnded i)
      (noneAdded : ∀ i u, w.added i ≠ some (u, p, n)) :
      Move limits rules w (.adds t j) { w with
        added := put w.added j (some (t, p, n))
        calls := put w.calls t (some (call.afterInsert rules p round true)) }
  /-- The insert, if there is one. While another open transaction has added or settled one, the
  insert waits, so it has no step. -/
  | isRefused {t n call p round} (called : w.calls t = some call)
      (here : call.here = .inserts p n round)
      (taken : ∃ i, w.sees t i p n ∧ (w.isHeld t i → w.marked i = none)) :
      Move limits rules w (.isRefused t)
        { w with calls := put w.calls t (some (call.afterInsert rules p round false)) }
  /-- The look begins: its snapshot. -/
  | looks {t left lowest call p round} (called : w.calls t = some call)
      (here : call.here = .looks p round)
      (snapshot : ∀ i, i ∈ left ↔ ∃ n, 1 ≤ n ∧ n ≤ limits.copies ∧ w.sees t i p n)
      (isLowest : match lowest with
        | some n => 1 ≤ n ∧ n ≤ limits.copies ∧ (¬ ∃ i, w.sees t i p n) ∧
            ∀ m, 1 ≤ m → m < n → ∃ i, w.sees t i p m
        | none => ∀ m, 1 ≤ m → m ≤ limits.copies → ∃ i, w.sees t i p m) :
      Move limits rules w (.looks t)
        { w with calls := put w.calls t (some { call with here := .visits p round left lowest }) }
  /-- `FOR SHARE SKIP LOCKED` gets a row that no worker has, and that is active in its newest version,
  whatever the snapshot had. -/
  | locks {t j left lowest call p round} (called : w.calls t = some call)
      (here : call.here = .visits p round left lowest)
      (visited : j ∈ left) (active : ∃ n, w.sees t j p n) (free : ¬ w.isHeld t j) :
      Move limits rules w (.locks t j) { w with
        share := if rules.locks then put w.share j (t :: w.share j) else w.share
        calls := put w.calls t (some (call.afterLook limits p round true lowest)) }
  /-- It passes over the others, one by one, in any order. -/
  | passes {t j left lowest call p round} (called : w.calls t = some call)
      (here : call.here = .visits p round left lowest)
      (visited : j ∈ left) (why : w.isHeld t j ∨ ¬ ∃ n, w.sees t j p n) :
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
  read : ∀ t j, w.read t j = none
  calls : ∀ t, w.calls t = none
  committed : w.committed = []

/-! ## Coverage -/

/-- Once a call has committed, each payload that it asked for has a job that waits. At any later
moment that job still waits, or a claim from after the commit has it, or such a claim has ended it:
as `processed` after it read what this transaction has committed, or as `failed`. -/
def Covers (P : Type) (limits : Limits) (rules : Rules) : Prop :=
  ∀ (w₀ w₁ w₂ w₃ : World P) (before after : List Event) (t : Tx) (call : Call P) (p : P),
    w₀.IsIdle → Run limits rules w₀ before w₁ → Step limits rules w₁ (.commits t) w₂ →
    Run limits rules w₂ after w₃ → w₁.calls t = some call → p ∈ call.asked →
    ∃ j, w₂.waits j p ∧
      (w₃.waits j p ∨
        (∃ u, w₃.claim j = some u ∧ .claims u j ∈ after) ∨
        (∃ u seen, t ∈ seen ∧
          [.claims u j, .reads u j seen, .marks u j .processed, .commits u].Sublist after) ∨
        (∃ u, [.claims u j, .marks u j .failed, .commits u].Sublist after))

/-! ### Before the commit -/

private theorem put_same {β : Type} (f : Nat → β) (a : Nat) (b : β) : put f a b a = b := by simp [put]

private theorem put_other {β : Type} (f : Nat → β) {a x : Nat} (b : β) (ne : x ≠ a) :
    put f a b x = f x := by simp [put, ne]

/-- The transaction has a job for this payload that nobody else can claim before it commits. -/
private def Has (w : World P) (t : Tx) (p : P) (j : RowId) : Prop :=
  (∃ n, w.added j = some (t, p, n)) ∨
  ((∃ n, w.rows j = some ⟨p, n, true⟩) ∧ t ∈ w.share j ∧
    (w.claim j = none ∨ (w.claim j = some t ∧ w.marked j = some .retry)))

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
  settled : ∀ t call, w.calls t = some call → ∀ j p n, p ∈ call.asked →
    w.rows j = some ⟨p, n, true⟩ → w.claim j = some t → w.marked j ≠ none
  done : ∀ t call, w.calls t = some call → Done w t call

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

private theorem asked_afterInsert (rules : Rules) (call : Call P) (p : P) (round : Nat) (found : Bool) :
    (call.afterInsert rules p round found).asked = call.asked := by
  unfold Call.afterInsert; split <;> simp [asked_next]

private theorem asked_afterLook (limits : Limits) (call : Call P) (p : P) (round : Nat) (waits : Bool)
    (lowest : Option Nat) : (call.afterLook limits p round waits lowest).asked = call.asked := by
  unfold Call.afterLook; repeat' split
  all_goals simp [asked_next]

/-- Only the call of `t` has changed, and still asks for the same. -/
private theorem Sound.withCall {w : World P} (sound : Sound w) {t : Tx} {call call' : Call P}
    (called : w.calls t = some call) (asked : call'.asked = call.asked) (done : Done w t call') :
    Sound { w with calls := put w.calls t (some call') } where
  claimed := sound.claimed
  added := sound.added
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

private theorem Has.without {w : World P} {t u : Tx} {p : P} {j : RowId} (ne : u ≠ t)
    (has : Has w u p j) : Has (w.without t) u p j := by
  rcases has with ⟨n, eq⟩ | ⟨row, mem, free⟩
  · exact .inl ⟨n, by simp [World.without, eq, ne]⟩
  · refine .inr ⟨row, by simp [World.without, mem, ne], ?_⟩
    rcases free with free | ⟨mine, retry⟩
    · exact .inl (by simp [World.without, free])
    · exact .inr (by simp [World.without, mine, retry, ne])

private theorem Sound.without {w : World P} (sound : Sound w) (t : Tx) : Sound (w.without t) where
  claimed j u is := by
    simp only [World.without] at is
    split at is
    · simp at is
    · exact sound.claimed j u is
  added j is := by
    refine sound.added j fun none => is ?_
    simp [World.without, none]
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
    exact (sound.done u call is).mono fun p j has => ⟨j, has.without ne⟩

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

private theorem Sound.commit {w : World P} (sound : Sound w) (t : Tx) : Sound (w.commit t) := by
  have base := sound.without t
  refine ⟨fun j u is => ?_, fun j is => ?_, fun u call is j p n mem row mine => ?_, fun u call is => ?_⟩
  · have ⟨p, n, row⟩ := base.claimed j u is
    have : w.claim j ≠ some t := by
      intro eq
      simp [World.commit, World.without, eq] at is
    refine ⟨p, n, ?_⟩
    rw [commit_rows (.inl this) fun row' eq => ?_]
    · exact row
    · have := sound.added j (by simp [eq])
      simp [World.without, this] at row
  · have old : w.added j ≠ none := fun none => is (by simp [World.commit, World.without, none])
    have := sound.added j old
    rw [commit_rows _ fun row eq same => is (by simp [World.commit, World.without, eq, same])]
    · exact this
    · refine .inl fun eq => ?_
      have ⟨p, n, row⟩ := sound.claimed j t eq
      simp [this] at row
  · have ⟨ne, is'⟩ := without_calls (w := w) is
    have mine' : (w.without t).claim j = some u := mine
    have other : w.claim j ≠ some t := by
      intro eq
      simp [World.without, eq] at mine'
    have claimed : w.claim j = some u := by simpa [World.without, other] using mine'
    have ⟨p', n', row'⟩ := sound.claimed j u claimed
    have noneAdded : w.added j = none := by
      cases eq : w.added j with
      | none => rfl
      | some a => simp [sound.added j (by simp [eq])] at row'
    rw [commit_rows (.inl other) (by simp [noneAdded])] at row
    exact base.settled u call is j p n mem row mine
  · have ⟨ne, is'⟩ := without_calls (w := w) is
    refine (sound.done u call is').mono fun p j has => ⟨j, ?_⟩
    have has' := has.without (t := t) ne
    rcases has with ⟨n, eq⟩ | ⟨⟨n, row⟩, mem, free⟩
    · exact .inl ⟨n, by simp [World.commit, World.without, eq, ne]⟩
    · rcases has' with ⟨n', eq⟩ | ⟨_, mem', free'⟩
      · exact .inl ⟨n', eq⟩
      · refine .inr ⟨⟨n, ?_⟩, mem', free'⟩
        rw [commit_rows]
        · exact row
        · rcases free with free | ⟨mine, _⟩
          · exact .inl (by simp [free])
          · exact .inl (by simpa [mine] using ne)
        · intro a eq
          simp [sound.added j (by simp [eq])] at row

private theorem Sound.step {limits : Limits} {w w' : World P} {event : Event} (sound : Sound w)
    (step : Step limits {} w event w') : Sound w' := by
  have move := step.2
  clear step
  cases move with
  | claims active free unshared noCall =>
    rename_i t j
    refine ⟨fun i u is => ?_, sound.added, fun u call is i p n mem row mine => ?_, fun u call is => ?_⟩
    · by_cases eq : i = j
      · exact eq ▸ active
      · exact sound.claimed i u (by simpa [put, eq] using is)
    · by_cases eq : i = j
      · subst eq
        simp only [put_same, Option.some.injEq] at mine
        subst mine
        simp [noCall] at is
      · exact sound.settled u call is i p n mem row (by simpa [put, eq] using mine)
    · refine (sound.done u call is).mono fun p i has => ⟨i, ?_⟩
      rcases has with h | ⟨row, mem, h⟩
      · exact .inl h
      · have ne : i ≠ j := by
          rintro rfl
          have := unshared u mem
          subst this
          simp [noCall] at is
        exact .inr ⟨row, mem, by simpa [put, ne] using h⟩
  | reads mine =>
    exact ⟨sound.claimed, sound.added, sound.settled, fun u call is =>
      (sound.done u call is).mono fun p i has => ⟨i, has⟩⟩
  | marks mine first hasRead =>
    rename_i t j how
    refine ⟨sound.claimed, sound.added, fun u call is i p n mem row mine' => ?_, fun u call is => ?_⟩
    · by_cases eq : i = j
      · simp [put, eq]
      · simpa [put, eq] using sound.settled u call is i p n mem row mine'
    · refine (sound.done u call is).mono fun p i has => ⟨i, ?_⟩
      rcases has with h | ⟨row, mem, h⟩
      · exact .inl h
      · refine .inr ⟨row, mem, ?_⟩
        rcases h with h | ⟨h, retry⟩
        · exact .inl h
        · have ne : i ≠ j := by
            rintro rfl
            simp [first] at retry
          exact .inr ⟨h, by simpa [put, ne] using retry⟩
  | asks done settled =>
    rename_i t payloads
    refine ⟨sound.claimed, sound.added, fun u call is => ?_, fun u call is => ?_⟩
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
        · exact settled i p n mem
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
  | adds called here new noRow noneAdded =>
    rename_i t j n call p round
    have keep : ∀ u q i, Has w u q i →
        Has { w with added := put w.added j (some (t, p, n)) } u q i := by
      intro u q i has
      rcases has with ⟨m, h⟩ | h
      · have ne : i ≠ j := by
          rintro rfl
          simp [new.2] at h
        exact .inl ⟨m, by simpa [put, ne] using h⟩
      · exact .inr h
    have base : Sound { w with added := put w.added j (some (t, p, n)) } :=
      ⟨sound.claimed, fun i is => by
        by_cases eq : i = j
        · exact eq ▸ new.1
        · exact sound.added i (by simpa [put, eq] using is),
      sound.settled, fun u c is => (sound.done u c is).mono fun q i has => ⟨i, keep u q i has⟩⟩
    refine base.withCall called (asked_afterInsert ..) ?_
    have done := sound.done t call called
    simp only [Done, here] at done
    simp only [Call.afterInsert, Bool.true_or, ite_true]
    refine Done.next done.2.1 fun q mem => ?_
    rcases done.2.2 q mem with h | rfl | ⟨i, h⟩
    · exact .inl h
    · exact .inr ⟨j, .inl ⟨n, by simp [put]⟩⟩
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
  | locks called here visited active free =>
    rename_i t j left lowest call p round
    have keep : ∀ u q i, Has w u q i →
        Has { w with share := put w.share j (t :: w.share j) } u q i := by
      intro u q i has
      rcases has with h | ⟨row, mem, h⟩
      · exact .inl h
      · refine .inr ⟨row, ?_, h⟩
        by_cases eq : i = j
        · subst eq; simp [put, mem]
        · simpa [put, eq] using mem
    have base : Sound { w with share := put w.share j (t :: w.share j) } :=
      ⟨sound.claimed, sound.added, sound.settled,
        fun u c is => (sound.done u c is).mono fun q i has => ⟨i, keep u q i has⟩⟩
    refine base.withCall called (asked_afterLook ..) ?_
    have done := sound.done t call called
    simp only [Done, here] at done
    simp only [Call.afterLook, ite_true]
    refine Done.next done.2.1 fun q mem => ?_
    rcases done.2.2 q mem with h | rfl | ⟨i, h⟩
    · exact .inl h
    · refine .inr ⟨j, ?_⟩
      obtain ⟨n, ⟨row, own⟩ | h⟩ := active
      · refine .inr ⟨⟨n, row⟩, by simp [put], ?_⟩
        cases claim : w.claim j with
        | none => exact .inl rfl
        | some u =>
          have : u = t := Classical.byContradiction fun ne => free ⟨u, ne, claim⟩
          subst this
          have marked := sound.settled u call called j q n mem row claim
          refine .inr ⟨rfl, ?_⟩
          cases how : w.marked j with
          | none => exact absurd how marked
          | some e => cases e <;> simp_all [World.isEnded]
      · exact .inl ⟨n, h⟩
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
    refine ⟨fun i u is => ?_, fun i is => ?_, fun u call is i q m mem row mine => ?_, fun u call is => ?_⟩
    · have ⟨q, m, row⟩ := sound.claimed i u is
      exact ⟨q, m, by simpa [put, other i q m row] using row⟩
    · by_cases eq : i = j
      · simp [put, eq]
      · simpa [put, eq] using sound.added i is
    · by_cases eq : i = j
      · simp [put, eq] at row
      · exact sound.settled u call is i q m mem (by simpa [put, eq] using row) mine
    · refine (sound.done u call is).mono fun q i has => ⟨i, ?_⟩
      rcases has with h | ⟨⟨m, row⟩, h⟩
      · exact .inl h
      · exact .inr ⟨⟨m, by simpa [put, other i q m row] using row⟩, h⟩

private theorem Sound.run {limits : Limits} {w w' : World P} {events : List Event} (sound : Sound w)
    (run : Run limits {} w events w') : Sound w' := by
  induction run with
  | nil => exact sound
  | cons step _ ih => exact ih (sound.step step)

private theorem World.IsIdle.sound {w : World P} (idle : w.IsIdle) : Sound w where
  claimed j u is := by simp [idle.claim] at is
  added j is := absurd (idle.added j) is
  settled t call is := by simp [idle.calls] at is
  done t call is := by simp [idle.calls] at is

/-! ### After the commit -/

/-- What has become of a job, by the events since the commit of `t`. -/
private def Fate (w : World P) (t : Tx) (p : P) (j : RowId) (events : List Event) : Prop :=
  w.waits j p ∨
  (∃ u, w.claim j = some u ∧ (∃ n, w.rows j = some ⟨p, n, true⟩) ∧ [.claims u j].Sublist events ∧
    (∀ seen, w.read u j = some seen →
      t ∈ seen ∧ [.claims u j, .reads u j seen].Sublist events) ∧
    (w.marked j = some .processed → ∃ seen, t ∈ seen ∧
      [.claims u j, .reads u j seen, .marks u j .processed].Sublist events) ∧
    (w.marked j = some .failed → [.claims u j, .marks u j .failed].Sublist events)) ∨
  (∃ u seen, t ∈ seen ∧
    [.claims u j, .reads u j seen, .marks u j .processed, .commits u].Sublist events) ∨
  (∃ u, [.claims u j, .marks u j .failed, .commits u].Sublist events)

/-- A mark goes with its claim. -/
private def Marked (w : World P) : Prop := ∀ i, w.marked i ≠ none → w.claim i ≠ none

private theorem Marked.step {limits : Limits} {rules : Rules} {w w' : World P} {event : Event}
    (marked : Marked w) (step : Step limits rules w event w') : Marked w' := by
  have move := step.2
  clear step
  have gone : ∀ u, Marked (w.without u) := fun u k is => by
    by_cases eq : w.claim k = some u
    · simp [World.without, eq] at is
    · simp only [World.without, ite_eq_right eq] at is ⊢
      exact marked k is
  cases move with
  | claims active free unshared noCall =>
    rename_i u i
    intro k is
    by_cases eq : k = i
    · simp [put, eq]
    · simpa [put, eq] using marked k is
  | marks mine first hasRead =>
    rename_i u i how
    intro k is
    by_cases eq : k = i
    · simp [eq, mine]
    · exact marked k (by simpa [put, eq] using is)
  | commits done => exact gone _
  | rollsBack => exact gone _
  | _ => exact marked

private theorem Marked.run {limits : Limits} {rules : Rules} {w w' : World P} {events : List Event}
    (marked : Marked w) (run : Run limits rules w events w') : Marked w' := by
  induction run with
  | nil => exact marked
  | cons step _ ih => exact ih (marked.step step)

private structure After (w : World P) (t : Tx) (p : P) (j : RowId) (events : List Event) : Prop where
  sound : Sound w
  marked : Marked w
  seen : t ∈ w.committed
  fate : Fate w t p j events

private theorem Fate.later {w w' : World P} {t : Tx} {p : P} {j : RowId} {events : List Event}
    (event : Event) (fate : Fate w t p j events)
    (rows : ∀ n, w.rows j = some ⟨p, n, true⟩ → w'.rows j = some ⟨p, n, true⟩)
    (claim : w'.claim j = w.claim j) (marked : w'.marked j = w.marked j)
    (read : ∀ u, w.claim j = some u → w'.read u j = w.read u j) :
    Fate w' t p j (events ++ [event]) := by
  have more : ∀ {some : List Event}, some.Sublist events → some.Sublist (events ++ [event]) :=
    fun sub => sub.trans (List.sublist_append_left _ _)
  rcases fate with ⟨⟨n, row⟩, free⟩ | ⟨u, mine, ⟨n, row⟩, claims, reads, processed, failed⟩ |
    ⟨u, seen, mem, sub⟩ | ⟨u, sub⟩
  · exact .inl ⟨⟨n, rows n row⟩, claim.trans free⟩
  · refine .inr (.inl ⟨u, claim.trans mine, ⟨n, rows n row⟩, more claims, fun seen is => ?_,
      fun is => ?_, fun is => ?_⟩)
    · have := reads seen (read u mine ▸ is)
      exact ⟨this.1, more this.2⟩
    · have ⟨seen, mem, sub⟩ := processed (marked ▸ is)
      exact ⟨seen, mem, more sub⟩
    · exact more (failed (marked ▸ is))
  · exact .inr (.inr (.inl ⟨u, seen, mem, more sub⟩))
  · exact .inr (.inr (.inr ⟨u, more sub⟩))

private theorem After.step {limits : Limits} {w w' : World P} {t : Tx} {p : P} {j : RowId}
    {events : List Event} {event : Event} (after : After w t p j events)
    (step : Step limits {} w event w') : After w' t p j (events ++ [event]) := by
  have sound' := after.sound.step step
  have marked' := after.marked.step step
  have move := step.2
  clear step
  obtain ⟨sound, isMarked, isSeen, fate⟩ := after
  have more : ∀ {some : List Event}, some.Sublist events → some.Sublist (events ++ [event]) :=
    fun sub => sub.trans (List.sublist_append_left _ _)
  have last : ∀ {some : List Event}, some.Sublist events → (some ++ [event]).Sublist (events ++ [event]) :=
    fun sub => sub.append (List.Sublist.refl _)
  -- What only moves calls and share locks doesn't matter here.
  cases move with
  | claims active free unshared noCall =>
    rename_i u i
    refine ⟨sound', marked', isSeen, ?_⟩
    · by_cases eq : i = j
      · subst eq
        rcases fate with ⟨⟨n, row⟩, _⟩ | ⟨v, mine, _⟩ | ⟨v, seen, mem, sub⟩ | ⟨v, sub⟩
        · have unmarked : w.marked i = none := by
            cases eq : w.marked i with
            | none => rfl
            | some e => exact absurd free (isMarked i (by simp [eq]))
          refine .inr (.inl ⟨u, by simp [put], ⟨n, row⟩, ?_, ?_, ?_, ?_⟩)
          · simp
          · simp [put]
          · simp [unmarked]
          · simp [unmarked]
        · simp [free] at mine
        · exact .inr (.inr (.inl ⟨v, seen, mem, more sub⟩))
        · exact .inr (.inr (.inr ⟨v, more sub⟩))
      · refine fate.later _ (fun _ h => h) (by simp [put, Ne.symm eq]) rfl fun v _ => ?_
        by_cases same : v = u
        · simp [put, same, Ne.symm eq]
        · simp [put, same]
  | reads mine =>
    rename_i u i
    have mine := mine rfl
    refine ⟨sound', marked', isSeen, ?_⟩
    by_cases eq : i = j
    · subst eq
      rcases fate with ⟨_, free⟩ | ⟨v, mine', row, claims, reads, processed, failed⟩ |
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
    · refine fate.later _ (fun _ h => h) rfl rfl fun v _ => ?_
      by_cases same : v = u
      · simp [put, same, Ne.symm eq]
      · simp [put, same]
  | marks mine first hasRead =>
    rename_i u i how
    refine ⟨sound', marked', isSeen, ?_⟩
    · by_cases eq : i = j
      · subst eq
        rcases fate with ⟨_, free⟩ | ⟨v, mine', row, claims, reads, processed, failed⟩ |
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
      · exact fate.later _ (fun _ h => h) rfl (by simp [put, Ne.symm eq]) fun _ _ => rfl
  | asks | adds | isRefused | looks | passes | seesNone =>
    exact ⟨sound', marked', isSeen, fate.later _ (fun _ h => h) rfl rfl fun _ _ => rfl⟩
  | locks =>
    exact ⟨sound', marked', isSeen, fate.later _ (fun _ h => h) rfl rfl fun _ _ => rfl⟩
  | drops broken => simp at broken
  | commits done =>
    rename_i u
    refine ⟨sound', marked', by simp [World.commit, isSeen], ?_⟩
    · have noneAdded : ∀ n, w.rows j = some ⟨p, n, true⟩ → w.added j = none := fun n row => by
        cases eq : w.added j with
        | none => rfl
        | some a => simp [sound.added j (by simp [eq])] at row
      by_cases eq : w.claim j = some u
      · rcases fate with ⟨_, free⟩ | ⟨v, mine, ⟨n, row⟩, claims, reads, processed, failed⟩ |
          ⟨v, seen, mem, sub⟩ | ⟨v, sub⟩
        · simp [free] at eq
        · have : v = u := by simpa [eq] using mine.symm
          subst this
          by_cases ended : w.isEnded j
          · rcases ended with how | how
            · have ⟨seen, mem, sub⟩ := processed how
              exact .inr (.inr (.inl ⟨v, seen, mem, last sub⟩))
            · exact .inr (.inr (.inr ⟨v, last (failed how)⟩))
          · refine .inl ⟨⟨n, ?_⟩, by simp [World.commit, World.without, mine]⟩
            rw [commit_rows (.inr ended) (by simp [noneAdded n row])]
            exact row
        · exact .inr (.inr (.inl ⟨v, seen, mem, more sub⟩))
        · exact .inr (.inr (.inr ⟨v, more sub⟩))
      · refine fate.later _ (fun n row => ?_) ?_ ?_ fun _ _ => rfl
        · rw [commit_rows (.inl eq) (by simp [noneAdded n row])]
          exact row
        · simp [World.commit, World.without, eq]
        · simp [World.commit, World.without, eq]
  | rollsBack =>
    rename_i u
    refine ⟨sound', marked', isSeen, ?_⟩
    · by_cases eq : w.claim j = some u
      · rcases fate with ⟨_, free⟩ | ⟨v, mine, row, _⟩ | ⟨v, seen, mem, sub⟩ | ⟨v, sub⟩
        · simp [free] at eq
        · exact .inl ⟨row, by simp [World.without, eq]⟩
        · exact .inr (.inr (.inl ⟨v, seen, mem, more sub⟩))
        · exact .inr (.inr (.inr ⟨v, more sub⟩))
      · exact fate.later _ (fun _ h => h) (by simp [World.without, eq]) (by simp [World.without, eq])
          fun _ _ => rfl
  | cleans ended =>
    rename_i i q m
    refine ⟨sound', marked', isSeen, fate.later _ (fun n row => ?_) rfl rfl fun _ _ => rfl⟩
    have ne : j ≠ i := by
      rintro rfl
      simp [ended] at row
    simpa [put, ne] using row

private theorem After.run {limits : Limits} {w w' : World P} {t : Tx} {p : P} {j : RowId}
    {before events : List Event} (after : After w t p j before)
    (run : Run limits {} w events w') : After w' t p j (before ++ events) := by
  induction run generalizing before with
  | nil => simpa using after
  | cons step _ ih => simpa using ih (after.step step)

/-- The function and the workers, as they are, cover each payload of each call. -/
theorem a_job_reads_what_was_committed (P : Type) (limits : Limits) : Covers P limits {} := by
  intro w₀ w₁ w₂ w₃ before after t call p idle first commit rest called asked
  have sound := idle.sound.run first
  have marked : Marked w₁ := Marked.run (fun i is => absurd (idle.marked i) is) first
  have sound₂ := sound.step commit
  have marked₂ := marked.step commit
  have ⟨_, move⟩ := commit
  cases move with | commits returned =>
  have done := sound.done t call called
  simp only [Done, returned call called] at done
  have ⟨j, has⟩ := done p asked
  have waits : (w₁.commit t).waits j p := by
    rcases has with ⟨n, eq⟩ | ⟨⟨n, row⟩, mem, free⟩
    · have noClaim : w₁.claim j = none := by
        cases claim : w₁.claim j with
        | none => rfl
        | some u =>
          have ⟨q, m, row⟩ := sound.claimed j u claim
          simp [sound.added j (by simp [eq])] at row
      exact ⟨⟨n, by simp [World.commit, eq]⟩, by simp [World.commit, World.without, noClaim]⟩
    · have noneAdded : w₁.added j = none := by
        cases eq : w₁.added j with
        | none => rfl
        | some a => simp [sound.added j (by simp [eq])] at row
      rcases free with free | ⟨mine, retry⟩
      · refine ⟨⟨n, ?_⟩, by simp [World.commit, World.without, free]⟩
        rw [commit_rows (.inl (by simp [free])) (by simp [noneAdded])]
        exact row
      · refine ⟨⟨n, ?_⟩, by simp [World.commit, World.without, mine]⟩
        rw [commit_rows (.inr (by simp [World.isEnded, retry])) (by simp [noneAdded])]
        exact row
  have start : After (w₁.commit t) t p j [] :=
    ⟨sound₂, marked₂, by simp [World.commit], .inl waits⟩
  refine ⟨j, waits, ?_⟩
  rcases (start.run rest).fate with h | ⟨u, mine, _, claims, _⟩ | h | h
  · exact .inl h
  · exact .inr (.inl ⟨u, mine, by simpa using claims⟩)
  · exact .inr (.inr (.inl (by simpa using h)))
  · exact .inr (.inr (.inr (by simpa using h)))

/-! ### It says something: calls do commit -/

/-- An empty queue. -/
private def World.empty : World P :=
  ⟨fun _ => none, fun _ => none, fun _ => none, fun _ => none, fun _ => [], fun _ _ => none,
    fun _ => none, []⟩

private theorem World.empty_isIdle : (World.empty : World P).IsIdle :=
  ⟨fun _ => rfl, fun _ => rfl, fun _ => rfl, fun _ => rfl, fun _ _ => rfl, fun _ => rfl, rfl⟩

/-- A call for this payload commits, and before that `how` is true. -/
def Commits (limits : Limits) (p : P) (how : Tx → List Event → World P → Prop) : Prop :=
  ∃ (w₀ w₁ w₂ : World P) (before : List Event) (t : Tx) (call : Call P),
    w₀.IsIdle ∧ Run limits {} w₀ before w₁ ∧ Step limits {} w₁ (.commits t) w₂ ∧
    w₁.calls t = some call ∧ p ∈ call.asked ∧ how t before w₁

/-- A queue in which number 1 waits, in row 10. -/
private def oneWaits (p : P) : World P :=
  { World.empty with rows := put (fun _ => none) 10 (some ⟨p, 1, true⟩) }

private theorem oneWaits_isIdle (p : P) : (oneWaits p).IsIdle :=
  ⟨fun _ => rfl, fun _ => rfl, fun _ => rfl, fun _ => rfl, fun _ _ => rfl, fun _ => rfl, rfl⟩

/-- In these worlds nobody but the transactions 2 and 3 is at work, and 3 has called nothing. -/
local macro "idle" : tactic => `(tactic|
  simp [Event.tx, World.commit, World.without, oneWaits, World.empty, put])

private theorem nobody {w : World P} {event : Event} (none : w.committed = []) :
    ∀ t, event.tx = some t → t ∉ w.committed := by simp [none]

/-- What a look of transaction 2 sees in it: row 10, and that number 2 is free. -/
private theorem look {limits : Limits} {rules : Rules} {w : World P} {p : P} {call : Call P}
    (copies : 1 < limits.copies) (called : w.calls 2 = some call) (here : call.here = .looks p 0)
    (rows : w.rows = (oneWaits p).rows) (added : w.added = fun _ => none)
    (claim : w.claim 10 ≠ some 2) :
    Move limits rules w (.looks 2)
      { w with calls := put w.calls 2 (some { call with here := .visits p 0 [10] (some 2) }) } := by
  have sees : ∀ i n, w.sees 2 i p n ↔ i = 10 ∧ n = 1 := by
    intro i n
    simp only [World.sees, rows, added, oneWaits, put, reduceCtorEq, or_false]
    by_cases eq : i = 10
    · subst eq
      simp [claim, eq_comm]
    · simp [eq]
  refine .looks (lowest := some 2) called here (fun i => ?_) ⟨by omega, by omega, ?_, fun m low high => ?_⟩
  · simp only [List.mem_singleton, sees]
    exact ⟨fun eq => ⟨1, by omega, by omega, eq, rfl⟩, fun ⟨_, _, _, eq, _⟩ => eq⟩
  · simp [sees]
  · exact ⟨10, (sees 10 m).mpr ⟨rfl, by omega⟩⟩

theorem a_call_adds_the_job (limits : Limits) (p : P) :
    Commits limits p fun t _ w => ∃ j, w.added j = some (t, p, 1) := by
  refine ⟨.empty, _, _, [.asks 1, .adds 1 10], 1, _, World.empty_isIdle,
    .cons ⟨by simp [World.empty], .asks (payloads := [p]) (by simp [World.empty]) (by simp [World.empty])⟩
      (.cons ⟨by simp [World.empty], .adds rfl rfl ⟨rfl, rfl⟩ (by simp [World.empty])
        (by simp [World.empty])⟩ .nil),
    ⟨by simp [World.empty], .commits ?_⟩, rfl, ?_, 10, rfl⟩
  · intro call is
    simp only [put_same, Option.some.injEq] at is
    exact is ▸ rfl
  · exact List.mem_singleton.mpr rfl

theorem a_call_locks_a_job_that_waits (limits : Limits) (copies : 1 < limits.copies) (p : P) :
    Commits limits p fun t before w =>
      (∃ j, .locks t j ∈ before ∧ w.waits j p ∧ t ∈ w.share j) ∧ ∀ j, .adds t j ∉ before := by
  refine ⟨oneWaits p, _, _, [.asks 2, .isRefused 2, .looks 2, .locks 2 10], 2, _, oneWaits_isIdle p,
    .cons ⟨nobody rfl, .asks (payloads := [p]) (by idle) (by simp [oneWaits, World.empty])⟩
      (.cons ⟨nobody rfl, .isRefused rfl rfl ⟨10, .inl ⟨rfl, by simp [oneWaits, World.empty]⟩, fun _ => rfl⟩⟩
        (.cons ⟨nobody rfl, look copies rfl rfl rfl rfl (by simp [oneWaits, World.empty])⟩
          (.cons ⟨nobody rfl, .locks rfl rfl (List.mem_singleton.mpr rfl)
            ⟨1, .inl ⟨rfl, by simp [oneWaits, World.empty]⟩⟩
            (by simp [World.isHeld, oneWaits, World.empty])⟩ .nil))),
    ⟨nobody rfl, .commits ?_⟩, rfl, List.mem_singleton.mpr rfl,
    ⟨10, by simp, ⟨⟨1, rfl⟩, rfl⟩, List.mem_singleton.mpr rfl⟩, by simp⟩
  intro call is
  simp only [put_same, Option.some.injEq] at is
  exact is ▸ rfl

theorem a_call_adds_a_copy (limits : Limits) (copies : 1 < limits.copies) (rounds : 1 < limits.rounds)
    (p : P) :
    Commits limits p fun t _ w => (∃ j, w.added j = some (t, p, 2)) ∧
      ∃ i u, w.rows i = some ⟨p, 1, true⟩ ∧ w.claim i = some u := by
  refine ⟨oneWaits p, _, _,
    [.claims 3 10, .asks 2, .isRefused 2, .looks 2, .passes 2 10, .seesNone 2, .adds 2 11], 2, _,
    oneWaits_isIdle p,
    .cons ⟨nobody rfl, .claims ⟨p, 1, rfl⟩ rfl (by simp [oneWaits, World.empty]) rfl⟩
      (.cons ⟨nobody rfl, .asks (payloads := [p]) (by idle) (by simp [oneWaits, World.empty, put])⟩
        (.cons ⟨nobody rfl, .isRefused rfl rfl ⟨10, .inl ⟨rfl, by simp [oneWaits, World.empty, put]⟩, fun _ => rfl⟩⟩
          (.cons ⟨nobody rfl, look copies rfl rfl rfl rfl (by simp [put])⟩
            (.cons ⟨nobody rfl, .passes rfl rfl (List.mem_singleton.mpr rfl) (.inl ⟨3, by decide, rfl⟩)⟩
              (.cons ⟨nobody rfl, .seesNone rfl rfl⟩
                (.cons ⟨nobody rfl, .adds (p := p) (n := 2) (round := 1) rfl
                  (by simp [Call.afterLook, rounds]) ⟨rfl, rfl⟩ ?_ (by simp [oneWaits, World.empty])⟩
                  .nil)))))),
    ⟨nobody rfl, .commits ?_⟩, rfl, ?_, ⟨11, rfl⟩, 10, 3, rfl, rfl⟩
  · intro i row
    by_cases eq : i = 10 <;> simp [oneWaits, World.empty, put, eq] at row
  · intro call is
    simp only [put_same, Option.some.injEq] at is
    subst is
    simp [Call.afterInsert, Call.afterLook, rounds, Call.start, Call.next]
  · simp [Call.afterInsert, Call.afterLook, rounds, Call.start, Call.next]

/-! ### What each rule is for -/

/-- A change that nobody reads: a call for `p` commits, and in the end no job for `p` is active, no
worker is at work, no job has failed, and whoever has read torrents did it before the commit. -/
def Loses (limits : Limits) (rules : Rules) (p : P) : Prop :=
  ∃ (w₀ w₁ w₂ w₃ : World P) (before after : List Event) (t : Tx) (call : Call P),
    w₀.IsIdle ∧ Run limits rules w₀ before w₁ ∧ Step limits rules w₁ (.commits t) w₂ ∧
    Run limits rules w₂ after w₃ ∧ w₁.calls t = some call ∧ p ∈ call.asked ∧
    (∀ j, w₃.claim j = none ∧ ∀ n, w₃.rows j ≠ some ⟨p, n, true⟩) ∧
    ∀ event ∈ before ++ after, (∀ u j seen, event = .reads u j seen → t ∉ seen) ∧
      ∀ u j, event ≠ .marks u j .failed

/-- `Covers` rules that out. -/
theorem covers_loses_nothing {limits : Limits} {rules : Rules} (covers : Covers P limits rules)
    (p : P) : ¬ Loses limits rules p := by
  rintro ⟨w₀, w₁, w₂, w₃, before, after, t, call, idle, first, commit, rest, called, asked, nothing, all⟩
  have ⟨j, _, fate⟩ := covers w₀ w₁ w₂ w₃ before after t call p idle first commit rest called asked
  rcases fate with ⟨⟨n, row⟩, _⟩ | ⟨u, mine, _⟩ | ⟨u, seen, mem, sub⟩ | ⟨u, sub⟩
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

/-- (a) If any active job is enough, also one that runs, as with `ON CONFLICT DO NOTHING` alone: the
worker has read the torrents before the change. -/
theorem without_a_look_a_change_is_lost (limits : Limits) (p : P) :
    Loses limits { looks := false } p := by
  refine ⟨oneWaits p, _, _, _, [.claims 3 10, .reads 3 10 [], .asks 2, .isRefused 2],
    [.marks 3 10 .processed, .commits 3], 2, _, oneWaits_isIdle p,
    .cons ⟨nobody rfl, .claims ⟨p, 1, rfl⟩ rfl (by idle) rfl⟩
      (.cons ⟨nobody rfl, .reads fun _ => rfl⟩
        (.cons ⟨nobody rfl, .asks (payloads := [p]) (by idle) (by idle)⟩
          (.cons ⟨nobody rfl, .isRefused rfl rfl ⟨10, .inl ⟨rfl, by idle⟩, fun _ => rfl⟩⟩ .nil))),
    ⟨nobody rfl, .commits (by returned)⟩,
    .cons ⟨by idle, .marks rfl rfl (by idle)⟩ (.cons ⟨by idle, .commits (by idle)⟩ .nil),
    rfl, List.mem_singleton.mpr rfl, ?_⟩
  finish

/-- (b) If the lock ends before the transaction does: a worker claims the job in between, and reads
the torrents before the commit. -/
theorem without_the_lock_until_the_end_a_change_is_lost (limits : Limits)
    (copies : 1 < limits.copies) (p : P) : Loses limits { holds := false } p := by
  refine ⟨oneWaits p, _, _, _,
    [.asks 2, .isRefused 2, .looks 2, .locks 2 10, .drops 2 10, .claims 3 10, .reads 3 10 []],
    [.marks 3 10 .processed, .commits 3], 2, _, oneWaits_isIdle p,
    .cons ⟨nobody rfl, .asks (payloads := [p]) (by idle) (by idle)⟩
      (.cons ⟨nobody rfl, .isRefused rfl rfl ⟨10, .inl ⟨rfl, by idle⟩, fun _ => rfl⟩⟩
        (.cons ⟨nobody rfl, look copies rfl rfl rfl rfl (by idle)⟩
          (.cons ⟨nobody rfl, .locks rfl rfl (List.mem_singleton.mpr rfl) ⟨1, .inl ⟨rfl, by idle⟩⟩
            (by simp [World.isHeld, oneWaits, World.empty])⟩
            (.cons ⟨nobody rfl, .drops rfl⟩
              (.cons ⟨nobody rfl, .claims ⟨p, 1, rfl⟩ rfl (by idle) rfl⟩
                (.cons ⟨nobody rfl, .reads fun _ => rfl⟩ .nil)))))),
    ⟨nobody rfl, .commits (by returned)⟩,
    .cons ⟨by idle, .marks rfl rfl (by idle)⟩ (.cons ⟨by idle, .commits (by idle)⟩ .nil),
    rfl, List.mem_singleton.mpr rfl, ?_⟩
  finish

/-- (c) If the look sees that a job waits and doesn't lock it: the same. -/
theorem without_a_lock_a_change_is_lost (limits : Limits) (copies : 1 < limits.copies) (p : P) :
    Loses limits { locks := false } p := by
  refine ⟨oneWaits p, _, _, _,
    [.asks 2, .isRefused 2, .looks 2, .locks 2 10, .claims 3 10, .reads 3 10 []],
    [.marks 3 10 .processed, .commits 3], 2, _, oneWaits_isIdle p,
    .cons ⟨nobody rfl, .asks (payloads := [p]) (by idle) (by idle)⟩
      (.cons ⟨nobody rfl, .isRefused rfl rfl ⟨10, .inl ⟨rfl, by idle⟩, fun _ => rfl⟩⟩
        (.cons ⟨nobody rfl, look copies rfl rfl rfl rfl (by idle)⟩
          (.cons ⟨nobody rfl, .locks rfl rfl (List.mem_singleton.mpr rfl) ⟨1, .inl ⟨rfl, by idle⟩⟩
            (by simp [World.isHeld, oneWaits, World.empty])⟩
            (.cons ⟨nobody rfl, .claims ⟨p, 1, rfl⟩ rfl (by idle) rfl⟩
              (.cons ⟨nobody rfl, .reads fun _ => rfl⟩ .nil))))),
    ⟨nobody rfl, .commits (by returned)⟩,
    .cons ⟨by idle, .marks rfl rfl (by idle)⟩ (.cons ⟨by idle, .commits (by idle)⟩ .nil),
    rfl, List.mem_singleton.mpr rfl, ?_⟩
  finish

/-- (d) If a worker reads the torrents and claims the job after that: it gets the lock when the
transaction has committed, and has read them before. The same goes for a worker that reads with a
snapshot from before its claim. -/
theorem without_a_claim_first_a_change_is_lost (limits : Limits) (copies : 1 < limits.copies) (p : P) :
    Loses limits { claimsFirst := false } p := by
  refine ⟨oneWaits p, _, _, _,
    [.reads 3 10 [], .asks 2, .isRefused 2, .looks 2, .locks 2 10],
    [.claims 3 10, .marks 3 10 .processed, .commits 3], 2, _, oneWaits_isIdle p,
    .cons ⟨nobody rfl, .reads (by simp)⟩
      (.cons ⟨nobody rfl, .asks (payloads := [p]) (by idle) (by idle)⟩
        (.cons ⟨nobody rfl, .isRefused rfl rfl ⟨10, .inl ⟨rfl, by idle⟩, fun _ => rfl⟩⟩
          (.cons ⟨nobody rfl, look copies rfl rfl rfl rfl (by idle)⟩
            (.cons ⟨nobody rfl, .locks rfl rfl (List.mem_singleton.mpr rfl) ⟨1, .inl ⟨rfl, by idle⟩⟩
              (by simp [World.isHeld, oneWaits, World.empty])⟩ .nil)))),
    ⟨nobody rfl, .commits (by returned)⟩,
    .cons ⟨by idle, .claims ⟨p, 1, by simp [World.commit, World.isEnded, oneWaits, World.empty, put]⟩
        (by idle) (by idle) (by idle)⟩
      (.cons ⟨by idle, .marks (by idle) (by idle) (by idle)⟩
        (.cons ⟨by idle, .commits (by idle)⟩ .nil)),
    rfl, List.mem_singleton.mpr rfl, ?_⟩
  finish

/-! ## A call that nobody disturbs -/

section Alone

variable [DecidableEq P]

/-- An active job, and whether another transaction runs it. -/
structure Job (P : Type) where
  payload : P
  number : Nat
  runs : Bool

def isActive (jobs : List (Job P)) (p : P) (n : Nat) : Bool :=
  jobs.any fun job => job.payload = p ∧ job.number = n

/-- The number that a call adds for one payload, if it adds one. -/
def choose (limits : Limits) (jobs : List (Job P)) (p : P) : Except Refusal (Option Nat) :=
  if !isActive jobs p 1 then .ok (some 1)
  else if jobs.any fun job =>
      job.payload = p ∧ 1 ≤ job.number ∧ job.number ≤ limits.copies ∧ job.runs = false then .ok none
  else match (List.range' 1 limits.copies).find? fun n => !isActive jobs p n with
    | none => .error .copies
    | some n => if 1 < limits.rounds then .ok (some n) else .error .rounds

/-- What a call adds, payload by payload, if nobody else does anything meanwhile. -/
def alone (limits : Limits) (jobs : List (Job P)) : List P → Except Refusal (List (P × Nat))
  | [] => .ok []
  | p :: rest => match choose limits jobs p with
    | .error why => .error why
    | .ok none => alone limits jobs rest
    | .ok (some n) => match alone limits (⟨p, n, false⟩ :: jobs) rest with
      | .error why => .error why
      | .ok added => .ok ((p, n) :: added)

private theorem isActive_iff {jobs : List (Job P)} {p : P} {n : Nat} :
    isActive jobs p n = true ↔ ∃ b, ⟨p, n, b⟩ ∈ jobs := by
  simp only [isActive, List.any_eq_true, decide_eq_true_eq]
  constructor
  · rintro ⟨⟨q, m, b⟩, mem, rfl, rfl⟩
    exact ⟨b, mem⟩
  · rintro ⟨b, mem⟩
    exact ⟨_, mem, rfl, rfl⟩

private theorem choose_first {limits : Limits} {jobs : List (Job P)} {p : P}
    (free : ¬ ∃ b, ⟨p, 1, b⟩ ∈ jobs) : choose limits jobs p = .ok (some 1) := by
  have : isActive jobs p 1 = false := by rwa [← Bool.not_eq_true, isActive_iff]
  simp [choose, this]

private theorem choose_waits {limits : Limits} {jobs : List (Job P)} {p : P} {n : Nat}
    (first : ∃ b, ⟨p, 1, b⟩ ∈ jobs) (low : 1 ≤ n) (high : n ≤ limits.copies)
    (waits : ⟨p, n, false⟩ ∈ jobs) : choose limits jobs p = .ok none := by
  have : (jobs.any fun job => job.payload = p ∧ 1 ≤ job.number ∧ job.number ≤ limits.copies ∧
      job.runs = false) = true := by
    simp only [List.any_eq_true, decide_eq_true_eq]
    exact ⟨_, waits, rfl, low, high, rfl⟩
  rw [choose, isActive_iff.mpr first, this]
  rfl

private theorem choose_runs {limits : Limits} {jobs : List (Job P)} {p : P}
    (first : ∃ b, ⟨p, 1, b⟩ ∈ jobs)
    (run : ∀ n, 1 ≤ n → n ≤ limits.copies → ⟨p, n, false⟩ ∉ jobs) :
    choose limits jobs p = match (List.range' 1 limits.copies).find? fun n => !isActive jobs p n with
      | none => .error .copies
      | some n => if 1 < limits.rounds then .ok (some n) else .error .rounds := by
  have : (jobs.any fun job => job.payload = p ∧ 1 ≤ job.number ∧ job.number ≤ limits.copies ∧
      job.runs = false) = false := by
    simp only [List.any_eq_false, decide_eq_true_eq]
    rintro ⟨q, n, b⟩ mem ⟨rfl, low, high, rfl⟩
    exact run n low high mem
  rw [choose, isActive_iff.mpr first, this]
  rfl

/-- What the function sees, as a list of jobs. -/
private structure Table (w : World P) (t : Tx) (jobs : List (Job P)) (added : List (P × Nat)) :
    Prop where
  own : ∀ j, w.claim j ≠ some t
  jobs : ∀ p n b, ⟨p, n, b⟩ ∈ jobs ↔
    (∃ j, w.rows j = some ⟨p, n, true⟩ ∧ (b = true ↔ w.claim j ≠ none)) ∨
      (b = false ∧ ∃ j, w.added j = some (t, p, n) ∧ w.claim j = none)
  mine : ∀ j row, w.added j = some row → row.1 = t ∧ w.claim j = none
  added : ∀ p n, (p, n) ∈ added ↔ ∃ j, w.added j = some (t, p, n)
  claimed : ∀ j, w.rows j = none → w.claim j = none

omit [DecidableEq P] in
private theorem Table.sees {w : World P} {t : Tx} {jobs : List (Job P)} {added : List (P × Nat)}
    (table : Table w t jobs added) (p : P) (n : Nat) :
    (∃ j, w.sees t j p n) ↔ ∃ b, ⟨p, n, b⟩ ∈ jobs := by
  constructor
  · rintro ⟨j, ⟨row, _⟩ | row⟩
    · by_cases claim : w.claim j = none
      · exact ⟨false, (table.jobs ..).mpr (.inl ⟨j, row, by simp [claim]⟩)⟩
      · exact ⟨true, (table.jobs ..).mpr (.inl ⟨j, row, by simp [claim]⟩)⟩
    · exact ⟨false, (table.jobs ..).mpr (.inr ⟨rfl, j, row, (table.mine j _ row).2⟩)⟩
  · rintro ⟨b, mem⟩
    rcases (table.jobs ..).mp mem with ⟨j, row, _⟩ | ⟨_, j, row, _⟩
    · exact ⟨j, .inl ⟨row, fun h => table.own j h.1⟩⟩
    · exact ⟨j, .inr row⟩

omit [DecidableEq P] in
/-- One that `t` sees and nobody holds is on the list as a job that waits, and the other way round. -/
private theorem Table.waits {w : World P} {t : Tx} {jobs : List (Job P)} {added : List (P × Nat)}
    (table : Table w t jobs added) (p : P) (n : Nat) :
    ⟨p, n, false⟩ ∈ jobs ↔ ∃ j, w.sees t j p n ∧ ¬ w.isHeld t j := by
  rw [table.jobs]
  constructor
  · rintro (⟨j, row, claim⟩ | ⟨_, j, row, claim⟩)
    · have claim : w.claim j = none := by simpa using claim
      exact ⟨j, .inl ⟨row, by simp [claim]⟩, by simp [World.isHeld, claim]⟩
    · exact ⟨j, .inr row, by simp [World.isHeld, claim]⟩
  · rintro ⟨j, sees, free⟩
    have claim : w.claim j = none := by
      cases claim : w.claim j with
      | none => rfl
      | some u => exact absurd ⟨u, fun eq => table.own j (eq ▸ claim), claim⟩ free
    rcases sees with ⟨row, _⟩ | row
    · exact .inl ⟨j, row, by simp [claim]⟩
    · exact .inr ⟨rfl, j, row, claim⟩

/-- The rest of a call's work, after what it has added. -/
private def rest (limits : Limits) (jobs : List (Job P)) (added : List (P × Nat)) (todo : List P) :
    Except Refusal (List (P × Nat)) :=
  match alone limits jobs todo with
  | .error why => .error why
  | .ok more => .ok (added ++ more)

/-- How far a call has come with `whole`, the outcome that `alone` gives. -/
private def Goes (limits : Limits) (w : World P) (t : Tx) (jobs : List (Job P))
    (added : List (P × Nat)) (whole : Except Refusal (List (P × Nat))) (call : Call P) : Prop :=
  match call.here with
  | .inserts p n round => whole = rest limits jobs added (p :: call.todo) ∧
      ((n = 1 ∧ round = 0) ∨
        (round = 1 ∧ choose limits jobs p = .ok (some n) ∧ ¬ ∃ b, ⟨p, n, b⟩ ∈ jobs))
  | .looks p round => whole = rest limits jobs added (p :: call.todo) ∧ round = 0 ∧
      ∃ b, ⟨p, 1, b⟩ ∈ jobs
  | .visits p round left lowest => whole = rest limits jobs added (p :: call.todo) ∧ round = 0 ∧
      (∃ b, ⟨p, 1, b⟩ ∈ jobs) ∧
      (∀ i, i ∈ left → ∃ n, 1 ≤ n ∧ n ≤ limits.copies ∧ w.sees t i p n) ∧
      (∀ i n, 1 ≤ n → n ≤ limits.copies → w.sees t i p n → i ∈ left ∨ w.isHeld t i) ∧
      lowest = (List.range' 1 limits.copies).find? fun n => !isActive jobs p n
  | .returned => whole = .ok added
  | .raised why => whole = .error why

private theorem Goes.next {limits : Limits} {w : World P} {t : Tx} {jobs : List (Job P)}
    {added : List (P × Nat)} {whole : Except Refusal (List (P × Nat))} {call : Call P}
    (eq : whole = rest limits jobs added call.todo) : Goes limits w t jobs added whole call.next := by
  unfold Call.next
  split
  · rename_i nil
    simpa [Goes, nil, rest, alone] using eq
  · rename_i cons
    exact ⟨cons ▸ eq, .inl ⟨rfl, rfl⟩⟩

private theorem rest_none {limits : Limits} {jobs : List (Job P)} {added : List (P × Nat)} {p : P}
    {todo : List P} (chosen : choose limits jobs p = .ok none) :
    rest limits jobs added (p :: todo) = rest limits jobs added todo := by
  simp [rest, alone, chosen]

private theorem rest_some {limits : Limits} {jobs : List (Job P)} {added : List (P × Nat)} {p : P}
    {n : Nat} {todo : List P} (chosen : choose limits jobs p = .ok (some n)) :
    rest limits jobs added (p :: todo) =
      rest limits (⟨p, n, false⟩ :: jobs) (added ++ [(p, n)]) todo := by
  simp only [rest, alone, chosen]
  cases alone limits (⟨p, n, false⟩ :: jobs) todo <;> simp

private theorem rest_error {limits : Limits} {jobs : List (Job P)} {added : List (P × Nat)} {p : P}
    {why : Refusal} {todo : List P} (chosen : choose limits jobs p = .error why) :
    rest limits jobs added (p :: todo) = .error why := by
  simp [rest, alone, chosen]

/-- The look finds the lowest number that is free. -/
private theorem lowest_eq {limits : Limits} {w : World P} {t : Tx} {jobs : List (Job P)}
    {added : List (P × Nat)} (table : Table w t jobs added) {p : P} {lowest : Option Nat}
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

private theorem Goes.step {limits : Limits} {w w' : World P} {t : Tx} {jobs : List (Job P)}
    {added : List (P × Nat)} {whole : Except Refusal (List (P × Nat))} {call : Call P} {event : Event}
    (table : Table w t jobs added) (called : w.calls t = some call)
    (goes : Goes limits w t jobs added whole call) (step : Step limits {} w event w')
    (mine : event.tx = some t)
    (open_ : event ≠ .asks t ∧ event ≠ .commits t ∧ event ≠ .rollsBack t) :
    ∃ jobs' added' call', Table w' t jobs' added' ∧ w'.calls t = some call' ∧
      Goes limits w' t jobs' added' whole call' := by
  have move := step.2
  clear step
  cases move with
  | claims active free unshared noCall =>
    cases mine
    simp [called] at noCall
  | reads own =>
    cases mine
    exact absurd (own rfl) (table.own _)
  | marks own =>
    cases mine
    exact absurd own (table.own _)
  | asks =>
    cases mine
    exact absurd rfl open_.1
  | adds called' here new noRow noneAdded =>
    rename_i u j n call' p round
    cases mine
    obtain rfl : call = call' := by simpa [called] using called'
    simp only [Goes, here] at goes
    obtain ⟨eq, how⟩ := goes
    have free : ¬ ∃ b, ⟨p, n, b⟩ ∈ jobs := by
      rw [← table.sees]
      rintro ⟨i, ⟨row, _⟩ | row⟩
      · exact table.own i (noRow i row).1
      · exact noneAdded i t row
    have chosen : choose limits jobs p = .ok (some n) := by
      rcases how with ⟨rfl, _⟩ | ⟨_, chosen, _⟩
      · exact choose_first free
      · exact chosen
    have noClaim := table.claimed j new.1
    refine ⟨⟨p, n, false⟩ :: jobs, added ++ [(p, n)], _, ?_, put_same .., ?_⟩
    · have adds : ∀ q m, (∃ i, put w.added j (some (t, p, n)) i = some (t, q, m)) ↔
          (q = p ∧ m = n) ∨ ∃ i, w.added i = some (t, q, m) := by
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
      have mine : ∀ i row, put w.added j (some (t, p, n)) i = some row →
          row.1 = t ∧ w.claim i = none := by
        intro i row is
        by_cases same : i = j
        · simp only [same, put_same, Option.some.injEq] at is
          exact ⟨is ▸ rfl, same ▸ noClaim⟩
        · exact table.mine i row (by simpa [put, same] using is)
      refine ⟨table.own, fun q m b => ?_, mine, fun q m => ?_, table.claimed⟩
      · have both : ∀ added : RowId → Option (Tx × P × Nat),
            (∀ i row, added i = some row → row.1 = t ∧ w.claim i = none) →
            ((∃ i, added i = some (t, q, m) ∧ w.claim i = none) ↔ ∃ i, added i = some (t, q, m)) :=
          fun added mine => ⟨fun ⟨i, is, _⟩ => ⟨i, is⟩, fun ⟨i, is⟩ => ⟨i, is, (mine i _ is).2⟩⟩
        simp only [List.mem_cons, Job.mk.injEq, table.jobs, both _ table.mine, both _ mine, adds]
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
      exact Goes.next (eq.trans (rest_some chosen))
  | isRefused called' here taken =>
    rename_i u n call' p round
    cases mine
    obtain rfl : call = call' := by simpa [called] using called'
    simp only [Goes, here] at goes
    obtain ⟨eq, how⟩ := goes
    obtain ⟨i, sees, _⟩ := taken
    have ⟨b, mem⟩ := (table.sees p n).mp ⟨i, sees⟩
    refine ⟨jobs, added, _, ⟨table.own, table.jobs, table.mine, table.added, table.claimed⟩, put_same .., ?_⟩
    rcases how with ⟨rfl, rfl⟩ | ⟨_, _, free⟩
    · exact ⟨eq, rfl, b, mem⟩
    · exact absurd ⟨b, mem⟩ free
  | looks called' here snapshot isLowest =>
    rename_i u left lowest call' p round
    cases mine
    obtain rfl : call = call' := by simpa [called] using called'
    simp only [Goes, here] at goes
    obtain ⟨eq, zero, first⟩ := goes
    exact ⟨jobs, added, _, ⟨table.own, table.jobs, table.mine, table.added, table.claimed⟩, put_same ..,
      eq, zero, first, fun i mem => (snapshot i).mp mem,
      fun i n low high sees => .inl ((snapshot i).mpr ⟨n, low, high, sees⟩), lowest_eq table isLowest⟩
  | locks called' here visited active free =>
    rename_i u j left lowest call' p round
    cases mine
    obtain rfl : call = call' := by simpa [called] using called'
    simp only [Goes, here] at goes
    obtain ⟨eq, zero, first, inLeft, _, _⟩ := goes
    have ⟨n, low, high, sees⟩ := inLeft j visited
    have chosen := choose_waits first low high ((table.waits p n).mpr ⟨j, sees, free⟩)
    refine ⟨jobs, added, _, ⟨table.own, table.jobs, table.mine, table.added, table.claimed⟩, put_same .., ?_⟩
    simp only [Call.afterLook, ite_true]
    exact Goes.next (eq.trans (rest_none chosen))
  | passes called' here visited why =>
    rename_i u j left lowest call' p round
    cases mine
    obtain rfl : call = call' := by simpa [called] using called'
    simp only [Goes, here] at goes
    obtain ⟨eq, zero, first, inLeft, others, isLowest⟩ := goes
    refine ⟨jobs, added, _, ⟨table.own, table.jobs, table.mine, table.added, table.claimed⟩, put_same ..,
      eq, zero, first, fun i mem => inLeft i (List.mem_of_mem_erase mem), fun i n low high sees => ?_,
      isLowest⟩
    rcases others i n low high sees with mem | held
    · by_cases same : i = j
      · subst same
        exact .inr (why.resolve_right fun none => none ⟨n, sees⟩)
      · exact .inl ((List.mem_erase_of_ne same).mpr mem)
    · exact .inr held
  | seesNone called' here =>
    rename_i u lowest call' p round
    cases mine
    obtain rfl : call = call' := by simpa [called] using called'
    simp only [Goes, here] at goes
    obtain ⟨eq, zero, first, _, others, isLowest⟩ := goes
    subst zero
    have run : ∀ n, 1 ≤ n → n ≤ limits.copies → ⟨p, n, false⟩ ∉ jobs := by
      intro n low high mem
      have ⟨j, sees, free⟩ := (table.waits p n).mp mem
      exact free ((others j n low high sees).resolve_left List.not_mem_nil)
    have chosen := choose_runs first run
    rw [← isLowest] at chosen
    refine ⟨jobs, added, _, ⟨table.own, table.jobs, table.mine, table.added, table.claimed⟩, put_same .., ?_⟩
    simp only [Call.afterLook, Bool.false_eq_true, ite_false]
    cases lowest with
    | none => exact eq.trans (rest_error chosen)
    | some n =>
      have free : ¬ ∃ b, ⟨p, n, b⟩ ∈ jobs := by
        have := List.find?_some isLowest.symm
        rwa [Bool.not_eq_true', ← Bool.not_eq_true, isActive_iff] at this
      simp only [Nat.zero_add] at *
      split
      · rename_i enough
        simp only [enough, ite_true] at chosen
        exact ⟨eq, .inr ⟨rfl, chosen, free⟩⟩
      · rename_i enough
        simp only [enough, ite_false] at chosen
        exact eq.trans (rest_error chosen)
  | drops broken => simp at broken
  | commits =>
    cases mine
    exact absurd rfl open_.2.1
  | rollsBack =>
    cases mine
    exact absurd rfl open_.2.2
  | cleans => cases mine

/-- A call adds exactly the jobs that `alone` says, or fails as it says, if nobody else does anything
until it is done: `jobs` are the active jobs, and no open transaction has added one. -/
theorem a_call_alone {limits : Limits} {w₀ w w' : World P} {t : Tx} {asked : List P} {call : Call P}
    {jobs : List (Job P)} {before events : List Event} (idle : w₀.IsIdle)
    (first : Run limits {} w₀ before w) (start : w.calls t = some (Call.start [] asked))
    (noneAdded : ∀ j, w.added j = none) (own : ∀ j, w.claim j ≠ some t)
    (table : ∀ p n runs, ⟨p, n, runs⟩ ∈ jobs ↔
      ∃ j, w.rows j = some ⟨p, n, true⟩ ∧ (runs = true ↔ w.claim j ≠ none))
    (run : Run limits {} w events w')
    (nobodyElse : ∀ e ∈ events, e.tx = some t ∧ e ≠ .asks t ∧ e ≠ .commits t ∧ e ≠ .rollsBack t)
    (called : w'.calls t = some call) :
    (call.here = .returned → ∃ added, alone limits jobs asked = .ok added ∧
      ∀ p n, (p, n) ∈ added ↔ ∃ j, w'.added j = some (t, p, n)) ∧
    ∀ why, call.here = .raised why → alone limits jobs asked = .error why := by
  have begins : Goes limits w t jobs [] (alone limits jobs asked) (Call.start [] asked) := by
    apply Goes.next
    simp only [rest, List.nil_append]
    cases alone limits jobs asked <;> rfl
  have table₀ : Table w t jobs [] := by
    refine ⟨own, by simpa [noneAdded] using table, by simp [noneAdded], by simp [noneAdded],
      fun j none => ?_⟩
    cases claim : w.claim j with
    | none => rfl
    | some u =>
      have ⟨p, n, row⟩ := (idle.sound.run first).claimed j u claim
      simp [none] at row
  generalize alone limits jobs asked = whole at *
  suffices ∃ jobs' added' call', Table w' t jobs' added' ∧ w'.calls t = some call' ∧
      Goes limits w' t jobs' added' whole call' by
    obtain ⟨jobs', added', call', table', called', goes⟩ := this
    obtain rfl : call = call' := by simpa [called] using called'
    refine ⟨fun here => ⟨added', ?_, table'.added⟩, fun why here => ?_⟩
    · simpa [Goes, here] using goes
    · simpa [Goes, here] using goes
  clear noneAdded own table called first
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
  | .inserts p n _ => 1 < n → HasLooked limits w₀ events t p [] (some n)
  | .visits p _ left lowest => HasLooked limits w₀ events t p left lowest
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
  | locks => exact only (by simpa [Call.afterLook] using Looked.next ..)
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
passed over every job that it saw. It passes over a job only while another transaction runs it, or
when it has ended. -/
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

private theorem World.ext {w v : World P} (rows : w.rows = v.rows) (added : w.added = v.added)
    (claim : w.claim = v.claim) (marked : w.marked = v.marked) (share : w.share = v.share)
    (read : w.read = v.read) (calls : w.calls = v.calls) (committed : w.committed = v.committed) :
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
private def calling (rows : RowId → Option (Row P)) (done : List Tx) (t : Tx) (call : Option (Call P)) :
    World P :=
  { World.empty with rows, committed := done, calls := put (fun _ => none) t call }

private theorem calling_calls {rows : RowId → Option (Row P)} {done : List Tx} {t : Tx}
    {call : Option (Call P)} : (calling rows done t call).calls t = call := by
  simp [calling, put]

/-- One step of the only call. -/
private theorem calling_put {rows : RowId → Option (Row P)} {done : List Tx} {t : Tx}
    {call call' : Option (Call P)} :
    { calling rows done t call with calls := put (calling rows done t call).calls t call' } =
      calling rows done t call' := by
  apply World.ext <;> try rfl
  funext u
  by_cases same : u = t <;> simp [calling, put, same]

private theorem calling_oneRuns {rows : RowId → Option (Row P)} {done : List Tx} {t : Tx}
    {call : Option (Call P)} : OneRuns (calling rows done t call) :=
  fun _ _ is => absurd rfl is

/-- Rows 0, 1, 2 and so on have the numbers 1, 2, 3 and so on, up to `count`. -/
private def copies (p : P) (count : Nat) : RowId → Option (Row P) :=
  fun j => if j < count then some ⟨p, j + 1, true⟩ else none

/-- The worker claims each job when the look comes to it, and gives it back when the look has passed. -/
private theorem passes_all {limits : Limits} (p : P) (count : Nat) (done : List Tx) (t : Tx)
    (asked todo : List P) (lowest : Option Nat) (fresh : t ∉ done) (worker : 0 ∉ done) (ne : t ≠ 0)
    (left : List RowId) (all : ∀ j ∈ left, j < count) :
    ∃ events, Along limits OneRuns
      (calling (copies p count) done t (some ⟨asked, todo, .visits p 0 left lowest⟩)) events
      (calling (copies p count) done t (some ⟨asked, todo, .visits p 0 [] lowest⟩)) := by
  induction left with
  | nil => exact ⟨[], .nil⟩
  | cons j left ih =>
    have ⟨events, rest⟩ := ih fun i mem => all i (List.mem_cons_of_mem _ mem)
    have row : copies p count j = some ⟨p, j + 1, true⟩ := by simp [copies, all j (List.mem_cons_self ..)]
    refine ⟨.claims 0 j :: .passes t j :: .rollsBack 0 :: events, ?_⟩
    refine .cons ⟨by simpa [Event.tx, calling] using worker,
      .claims ⟨p, j + 1, row⟩ rfl (by simp [calling, World.empty]) ?_⟩ ?_ ?_
    · simp [calling, put, Ne.symm ne]
    · intro i k; by_cases i = j <;> by_cases k = j <;> simp_all [calling, World.empty, put]
    refine .cons ⟨by simpa [Event.tx, calling] using fresh,
      .passes (call := ⟨asked, todo, .visits p 0 (j :: left) lowest⟩) (by simp [calling, put]) rfl
        (List.mem_cons_self ..) (.inl ⟨0, Ne.symm ne, by simp [put]⟩)⟩ ?_ ?_
    · intro i k; by_cases i = j <;> by_cases k = j <;> simp_all [calling, World.empty, put]
    refine rest.to ⟨by simpa [Event.tx, calling] using worker, .rollsBack⟩ ?_ calling_oneRuns
    apply World.ext
    · rfl
    · rfl
    · funext x
      by_cases same : x = j <;> simp [World.without, calling, World.empty, put, same]
    · funext x
      by_cases same : x = j <;> simp [World.without, calling, World.empty, put, same]
    · rfl
    · funext u x
      by_cases same : u = 0 <;> simp [World.without, calling, World.empty, put, same]
    · funext u
      by_cases same : u = t <;> simp [World.without, calling, World.empty, put, same, ne]
    · rfl

/-- From the call up to the end of its look, which found no job that waits. -/
private theorem finds_none {limits : Limits} (p : P) (count : Nat) (some_ : 0 < count)
    (allowed : count ≤ limits.copies) (done : List Tx) (t : Tx) (fresh : t ∉ done) (worker : 0 ∉ done)
    (ne : t ≠ 0) :
    ∃ events, Along limits OneRuns { World.empty with rows := copies p count, committed := done } events
      (calling (copies p count) done t (some (Call.afterLook limits
        ⟨[p], [], .visits p 0 [] (if count < limits.copies then some (count + 1) else none)⟩ p 0 false
        (if count < limits.copies then some (count + 1) else none)))) := by
  have sees : ∀ call i n, (calling (copies p count) done t call).sees t i p n ↔ i < count ∧ n = i + 1 := by
    intro call i n
    by_cases less : i < count <;> simp [World.sees, calling, World.empty, copies, less, eq_comm]
  have ⟨events, all⟩ := passes_all (limits := limits) p count done t [p] []
    (if count < limits.copies then some (count + 1) else none) fresh worker ne (List.range count)
    fun j mem => List.mem_range.mp mem
  refine ⟨.asks t :: .isRefused t :: .looks t :: (events ++ [.seesNone t]), ?_⟩
  have last : Along limits OneRuns (calling (copies p count) done t (some ⟨[p], [],
      .visits p 0 [] (if count < limits.copies then some (count + 1) else none)⟩)) [.seesNone t] _ :=
    Along.nil.to ⟨by simpa [Event.tx, calling] using fresh, .seesNone calling_calls rfl⟩
      calling_put calling_oneRuns
  refine Along.to (v := calling (copies p count) done t (some ⟨[p], [], .inserts p 1 0⟩)) ?_
    ⟨by simpa [Event.tx] using fresh, .asks (payloads := [p]) (by idle) (by simp [World.empty])⟩ rfl
    calling_oneRuns
  refine Along.to (v := calling (copies p count) done t (some ⟨[p], [], .looks p 0⟩)) ?_
    ⟨by simpa [Event.tx, calling] using fresh, .isRefused calling_calls rfl
      ⟨0, (sees ..).mpr ⟨some_, rfl⟩, fun _ => rfl⟩⟩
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
private theorem all_copies {limits : Limits} (rounds : 1 < limits.rounds) (p : P) (count : Nat)
    (allowed : count ≤ limits.copies) :
    ∃ events done, (∀ t ∈ done, 1 ≤ t ∧ t ≤ count) ∧ Along limits OneRuns World.empty events
      { World.empty with rows := copies p count, committed := done } := by
  induction count with
  | zero => exact ⟨[], [], by simp, by
      have : copies p 0 = fun _ => none := by funext j; simp [copies]
      rw [this]; exact .nil⟩
  | succ count ih =>
    have ⟨events, done, bound, run⟩ := ih (by counting)
    have fresh : count + 1 ∉ done := fun mem => by have := bound _ mem; counting
    have worker : 0 ∉ done := fun mem => by have := bound _ mem; counting
    have next : ∀ call : Call P, call.here = .inserts p (count + 1) (if count = 0 then 0 else 1) →
        call.todo = [] → ∃ last, Along limits OneRuns
          (calling (copies p count) done (count + 1) (some call)) last
          { World.empty with rows := copies p (count + 1), committed := (count + 1) :: done } := by
      intro call here nil
      refine ⟨[.adds (count + 1) count, .commits (count + 1)], ?_⟩
      refine .cons ⟨by simpa [Event.tx, calling] using fresh,
        .adds calling_calls here ⟨by simp [calling, copies], rfl⟩ ?_ (by simp [calling, World.empty])⟩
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
      exact ⟨by simpa [Event.tx] using fresh, .asks (payloads := [p]) (by idle) (by simp [World.empty])⟩
    · have ⟨look, looks⟩ := finds_none (limits := limits) p count (by counting) (by counting) done
        (count + 1) fresh worker (by counting)
      have more : count < limits.copies := by counting
      simp only [Call.afterLook, more, ite_true, Bool.false_eq_true, ite_false, Nat.zero_add,
        rounds] at looks
      have ⟨last, adds⟩ := next ⟨[p], [], .inserts p (count + 1) 1⟩ (by simp [first]) rfl
      exact ⟨events ++ (look ++ last), _, bound', run.append (looks.append adds)⟩

/-- Neither the number of a copy nor the limit says anything about how many jobs run. A call can
raise the error at the limit though no two jobs have ever run at the same time: it is enough that a
worker claims each job just when the look comes to it, and gives it back. -/
theorem known_limit_one_worker_is_enough_to_reach_the_limit (limits : Limits)
    (some_ : 0 < limits.copies) (rounds : 1 < limits.rounds) (p : P) :
    ∃ (events : List Event) (w : World P) (t : Tx) (call : Call P),
      Along limits OneRuns World.empty events w ∧ w.calls t = some call ∧
      call.here = .raised .copies ∧ ∀ n, 1 ≤ n → n ≤ limits.copies →
        ∃ j, w.waits j p ∧ w.rows j = some ⟨p, n, true⟩ := by
  have ⟨events, done, bound, run⟩ := all_copies rounds p limits.copies (Nat.le_refl _)
  have ⟨last, looks⟩ := finds_none (limits := limits) p limits.copies some_ (Nat.le_refl _) done
    (limits.copies + 1) (fun mem => by have := bound _ mem; counting)
    (fun mem => by have := bound _ mem; counting) (by counting)
  refine ⟨_, _, limits.copies + 1, _, run.append looks, calling_calls, ?_, fun n low high => ?_⟩
  · simp [Call.afterLook]
  · have row : copies p limits.copies (n - 1) = some ⟨p, n, true⟩ := by
      have less : n - 1 < limits.copies := by counting
      have eq : n - 1 + 1 = n := by counting
      simp only [copies, less, ite_true, eq]
    exact ⟨n - 1, ⟨⟨n, row⟩, rfl⟩, row⟩

/-- Number 1 is added without a look, also if a copy waits. So more than one job for a payload can
wait, and all of them read the same torrents. -/
theorem known_limit_number_one_is_added_beside_a_copy_that_waits (limits : Limits)
    (two : 1 < limits.copies) (rounds : 1 < limits.rounds) (p : P) :
    ∃ (events : List Event) (w : World P) (i j : RowId),
      Along limits OneRuns World.empty events w ∧ i ≠ j ∧ w.waits i p ∧ w.waits j p := by
  have ⟨events, done, bound, run⟩ := all_copies (limits := limits) rounds p 2 two
  have worker : 3 ∉ done := fun mem => by have := bound _ mem; counting
  have fresh : 4 ∉ done := fun mem => by have := bound _ mem; counting
  -- The worker ends the job with number 1. Number 2 waits.
  let left : RowId → Option (Row P) := put (copies p 2) 0 (some ⟨p, 1, false⟩)
  have ends : Along limits OneRuns { World.empty with rows := copies p 2, committed := done }
      [.claims 3 0, .marks 3 0 .failed, .commits 3] (calling left (3 :: done) 4 none) := by
    have one : ∀ marked, OneRuns { World.empty with
        rows := copies p 2, committed := done, claim := put (fun _ => none) 0 (some 3), marked } := by
      intro marked i k
      by_cases h : i = 0 <;> by_cases h' : k = 0 <;> simp [put, h, h']
    refine .to (v := { World.empty with
        rows := copies p 2, committed := done, claim := put (fun _ => none) 0 (some 3) })
      (.to (v := { World.empty with
          rows := copies p 2, committed := done, claim := put (fun _ => none) 0 (some 3)
          marked := put (fun _ => none) 0 (some .failed) })
        (.to .nil ⟨by simpa [Event.tx] using worker, .commits (by simp [World.empty])⟩ ?_ calling_oneRuns)
        ⟨by simpa [Event.tx] using worker, .marks rfl rfl (by simp)⟩ rfl (one _))
      ⟨by simpa [Event.tx] using worker, .claims ⟨p, 1, rfl⟩ rfl (by simp [World.empty]) rfl⟩ ?_ (one _)
    · apply World.ext <;> try rfl
      all_goals
        funext x
        by_cases same : x = 0 <;> simp [World.commit, World.without, World.isEnded, World.empty,
          calling, put, left, copies, same]
    · apply World.ext <;> try rfl
      funext u x
      by_cases same : u = 3 <;> simp [World.empty, put, same]
  -- So a call adds number 1 again.
  let all : RowId → Option (Row P) := put left 2 (some ⟨p, 1, true⟩)
  have adds : Along limits OneRuns (calling left (3 :: done) 4 none) [.asks 4, .adds 4 2, .commits 4]
      (calling all (4 :: 3 :: done) 4 none) := by
    have new : ∀ t, some 4 = some t → t ∉ 3 :: done := by simpa using fresh
    refine .to (v := calling left (3 :: done) 4 (some ⟨[p], [], .inserts p 1 0⟩))
      (.cons ⟨new, .adds calling_calls rfl ⟨by simp [calling, left, put, copies], rfl⟩ ?_
          (by simp [calling, World.empty])⟩ (fun _ _ is => absurd rfl is)
        (.to .nil ⟨new, .commits ?_⟩ ?_ calling_oneRuns))
      ⟨new, .asks (payloads := [p]) (by simp [calling, put]) (by simp [calling, World.empty])⟩ calling_put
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

end Bitmagnet.Queue.EnsureJob
