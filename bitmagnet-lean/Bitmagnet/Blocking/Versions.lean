/-!
# A torrent is saved or deleted only as it was read

`hold_unchanged` of `bitmagnet-blocking`, beside any number of other transactions. The README says which
step here is which statement, what this takes from PostgreSQL, and what it leaves out.
-/

namespace Bitmagnet.Blocking.Versions

/-- The number of a transaction. It is the version (`xmin`) of each row that the transaction writes. -/
abbrev Tx := Nat

/-- The rows of a torrent: its own, its hint, its rows in `torrent_contents`, and all that refers to it and
is not compared, like its sources. -/
inductive Part where
  | torrent | hint | content (id : Nat) | other (id : Nat)
  deriving DecidableEq, Repr

structure Row where
  torrent : Nat
  part : Part
  deriving DecidableEq, Repr

/-! ## Locks -/

/-- `FOR KEY SHARE`, `FOR SHARE`, `FOR NO KEY UPDATE`, `FOR UPDATE`. -/
inductive Strength where
  | keyShare | share | noKeyUpdate | update
  deriving DecidableEq, Repr

/-- PostgreSQL's table of conflicts between row locks. -/
def Strength.conflicts : Strength → Strength → Bool
  | .keyShare, .update | .update, .keyShare => true
  | .keyShare, _ | _, .keyShare | .share, .share => false
  | _, _ => true

/-! ## Our transaction -/

/-- The versions of the rows of a torrent that are compared. -/
structure View where
  torrent : Option Tx
  hint : Option Tx
  contents : List (Option Tx)
  deriving DecidableEq, Repr

/-- Which rows a statement locks. -/
inductive Which where
  | contents | hint | torrent
  deriving DecidableEq, Repr

inductive Statement where
  | locks (which : Which) (how : Strength)
  | readsAgain
  deriving DecidableEq, Repr

/-- What `hold_unchanged` does in each round, and what it compares. -/
structure Code where
  statements : List Statement
  /-- A row that somebody else has locked is waited for, and not passed over. -/
  waits : Bool := false
  /-- What was locked has to be what the second read finds. -/
  comparesLocked : Bool := true
  deriving DecidableEq, Repr

/-- What the locks are for. -/
inductive Hold where
  | save | delete | deleteOnceFree
  deriving DecidableEq, Repr

def Hold.code : Hold → Code
  | .save => { statements := [.locks .contents .update, .locks .torrent .noKeyUpdate, .readsAgain] }
  | .delete =>
    { statements := [.locks .contents .update, .locks .hint .update, .locks .torrent .update, .readsAgain] }
  | .deleteOnceFree =>
    { statements := [.locks .contents .update, .locks .hint .update, .locks .torrent .update, .readsAgain], waits := true }

def Code.lockOf (code : Code) (which : Which) : Bool :=
  code.statements.any fun
    | .locks w _ => w == which
    | .readsAgain => false

/-- What everybody keeps to. Each one can be switched off, to show what it is for. -/
structure Rules where
  code : Hold → Code := Hold.code
  /-- The rows that are classified and their versions come from one snapshot. -/
  oneSnapshot : Bool := true
  /-- Whoever adds a row to `torrent_contents` has locked the torrent, at least `FOR NO KEY UPDATE`. -/
  contentsUnderLock : Bool := true

inductive Verdict where
  | unchanged | changed | gone
  deriving DecidableEq, Repr

/-- A call of `hold_unchanged`. -/
structure Call where
  hold : Hold
  code : Code
  /-- The torrents of this round. -/
  left : List Nat
  todo : List Statement
  /-- The rows that a locking statement still has to come to, as its snapshot had them. -/
  visiting : Option (List (Row × Tx)) := none
  locked : Row → Option Tx := fun _ => none
  /-- What the second read has found. -/
  current : Option (Row → Option Tx) := none

structure Mine where
  /-- What the torrents were classified from: the committed rows of that moment. -/
  data : Row → Option Tx := fun _ => none
  /-- The versions that go with it, to be compared. -/
  read : Row → Option Tx := fun _ => none
  call : Option Call := none
  /-- The torrents that it holds, and what for. -/
  held : List (Nat × Hold) := []
  changed : List Nat := []
  gone : List Nat := []
  /-- It has begun with what it needs the locks for. -/
  works : Bool := false

/-! ## The database -/

inductive Change where
  | written | deleted
  deriving DecidableEq, Repr

structure World where
  /-- The newest committed version of each row. -/
  rows : Row → Option Tx
  /-- What an open transaction has written or deleted. Only it sees that. -/
  pending : Row → Option (Tx × Change)
  locks : Row → List (Tx × Strength)
  /-- The numbers that are taken: no transaction gets one of these again. -/
  used : List Tx
  mine : Mine

def put {α β : Type} [DecidableEq α] (f : α → β) (a : α) (b : β) : α → β := fun x => if x = a then b else f x

/-- Nobody else has a lock on the row that keeps `t` from this one. -/
def World.isFree (w : World) (t : Tx) (r : Row) (how : Strength) : Bool :=
  (w.locks r).all fun (u, other) => u == t || !other.conflicts how

/-- At least `FOR NO KEY UPDATE`. -/
def World.canWrite (w : World) (t : Tx) (r : Row) : Bool :=
  (w.locks r).any fun (u, how) => u == t && (how == .noKeyUpdate || how == .update)

def World.lock (w : World) (t : Tx) (r : Row) (how : Strength) : World :=
  { w with locks := put w.locks r ((t, how) :: w.locks r) }

def viewOf (rows : Row → Option Tx) (ids : List Nat) (h : Nat) : View where
  torrent := rows ⟨h, .torrent⟩
  hint := rows ⟨h, .hint⟩
  contents := ids.map fun i => rows ⟨h, .content i⟩

def World.view (w : World) : List Nat → Nat → View := viewOf w.rows

/-- The end of a transaction: its locks go, and what it did is there for all, or for nobody. -/
def World.end (w : World) (t : Tx) (commits : Bool) : World := { w with
  rows := fun r => match w.pending r with
    | some (u, what) => if u = t ∧ commits then (match what with | .written => some t | .deleted => none) else w.rows r
    | none => w.rows r
  pending := fun r => match w.pending r with
    | some (u, what) => if u = t then none else some (u, what)
    | none => none
  locks := fun r => (w.locks r).filter fun (u, _) => u != t
  used := t :: w.used }

/-! ## Steps -/

inductive Event where
  /-- `SELECT .. FOR ..` of one row. -/
  | locks (t : Tx) (r : Row) (how : Strength)
  | writes (t : Tx) (r : Row)
  | inserts (t : Tx) (r : Row)
  | deletes (t : Tx) (r : Row)
  | commits (t : Tx)
  | rollsBack (t : Tx)
  /-- Our transaction, and the reads before it. -/
  | reads
  | readsData
  | readsVersions
  | begins (hold : Hold) (torrents : List Nat)
  | starts
  | gets
  | passes
  | finishes
  | readsAgain
  | compares

/-- The rows of a torrent that a statement is about. -/
def Which.parts (ids : List Nat) : Which → List Part
  | .contents => ids.map .content
  | .hint => [.hint]
  | .torrent => [.torrent]

/-- What a locking statement finds in its snapshot. -/
def World.finds (w : World) (ids : List Nat) (which : Which) (torrents : List Nat) : List (Row × Tx) :=
  torrents.flatMap fun h => (which.parts ids).filterMap fun part => (w.rows ⟨h, part⟩).map (⟨h, part⟩, ·)

/-- What was locked of a torrent. What the code doesn't lock is taken from `otherwise`. -/
def Call.lockedView (call : Call) (ids : List Nat) (otherwise : View) (h : Nat) : View where
  torrent := if call.code.lockOf .torrent then call.locked ⟨h, .torrent⟩ else otherwise.torrent
  hint := if call.code.lockOf .hint then call.locked ⟨h, .hint⟩ else otherwise.hint
  contents := if call.code.lockOf .contents then ids.map fun i => call.locked ⟨h, .content i⟩ else otherwise.contents

def Call.verdict (call : Call) (ids : List Nat) (read : View) (h : Nat) : Verdict :=
  let now := match call.current with
    | some current => viewOf current ids h
    | none => call.lockedView ids read h
  if now.torrent = none then .gone
  else if now = read ∧ (call.code.comparesLocked → call.lockedView ids now h = now) then .unchanged
  else .changed

/-- The children of a torrent that can exist. -/
def children (ids : List Nat) (h : Nat) : List Row :=
  ⟨h, .hint⟩ :: ids.flatMap fun i => [⟨h, .content i⟩, ⟨h, .other i⟩]

def Part.id : Part → Option Nat
  | .content i | .other i => some i
  | .torrent | .hint => none

def Part.isContent : Part → Bool
  | .content _ => true
  | _ => false

/-- What a statement of any transaction does, or nothing if it has to wait or can't be. -/
def World.others (rules : Rules) (ids : List Nat) (w : World) : Event → Option World
  | .locks t r how =>
    if t ∉ w.used ∧ (w.rows r).isSome ∧ w.pending r ≠ some (t, .deleted) ∧ w.isFree t r how then some (w.lock t r how)
    else none
  | .writes t r =>
    if t ∉ w.used ∧ (w.rows r).isSome ∧ w.pending r ≠ some (t, .deleted) ∧ w.isFree t r .noKeyUpdate then
      some { w.lock t r .noKeyUpdate with pending := put w.pending r (some (t, .written)) }
    else none
  | .inserts t r =>
    -- The row isn't there, or this transaction has deleted it.
    if t ∉ w.used ∧ ((w.rows r = none ∧ w.pending r = none) ∨ w.pending r = some (t, .deleted)) ∧
        r.part.id.all (· ∈ ids) then
      let added : World := { w with pending := put w.pending r (some (t, .written)) }
      let parent : Row := ⟨r.torrent, .torrent⟩
      if r.part = .torrent then some added
      -- The foreign key: the torrent is there, and gets a lock, or this transaction has just added it.
      else if w.rows parent = none ∧ w.pending parent = some (t, .written) then some added
      else if (w.rows parent).isSome ∧ w.pending parent ≠ some (t, .deleted) ∧ w.isFree t parent .keyShare ∧
          (rules.contentsUnderLock → r.part.isContent → w.canWrite t parent) then
        some (added.lock t parent .keyShare)
      else none
    else none
  | .deletes t r =>
    if t ∉ w.used ∧ (w.rows r).isSome ∧ w.pending r ≠ some (t, .deleted) ∧ w.isFree t r .update then
      if r.part = .torrent then
        -- `ON DELETE CASCADE`
        if (children ids r.torrent).all fun c => w.isFree t c .update then some { w with
          pending := fun c => if c ∈ r :: children ids r.torrent then (w.rows c).map fun _ => (t, .deleted) else w.pending c
          locks := fun c => if c ∈ r :: children ids r.torrent then (t, .update) :: w.locks c else w.locks c }
        else none
      else some { w.lock t r .update with pending := put w.pending r (some (t, .deleted)) }
    else none
  | .commits t => if t ∉ w.used then some (w.end t true) else none
  | .rollsBack t => if t ∉ w.used then some (w.end t false) else none
  | _ => none

/-- The savepoint of a round is rolled back: the locks on its torrents go. -/
def World.letGo (w : World) (me : Tx) (torrents : List Nat) : World :=
  { w with locks := fun r => if r.torrent ∈ torrents then (w.locks r).filter fun (u, _) => u != me else w.locks r }

def World.withCall (w : World) (call : Option Call) : World := { w with mine := { w.mine with call } }

/-- What `hold_unchanged` does next, statement by statement. A locking statement comes to its rows one by one. -/
def World.ours (rules : Rules) (ids : List Nat) (me : Tx) (w : World) : Event → Option World
  | .reads => if w.mine.call.isNone ∧ w.mine.held = [] then
      some { w with mine := { w.mine with data := w.rows, read := w.rows } } else none
  | .readsData => if !rules.oneSnapshot ∧ w.mine.call.isNone ∧ w.mine.held = [] then
      some { w with mine := { w.mine with data := w.rows } } else none
  | .readsVersions => if !rules.oneSnapshot ∧ w.mine.call.isNone ∧ w.mine.held = [] then
      some { w with mine := { w.mine with read := w.rows } } else none
  | .begins hold torrents =>
    if me ∉ w.used ∧ w.mine.call.isNone ∧ !w.mine.works ∧
        torrents.all fun h => w.mine.held.all fun (g, _) => g != h then
      some (w.withCall (some { hold, code := rules.code hold, left := torrents, todo := (rules.code hold).statements }))
    else none
  | .starts => match w.mine.call with
    | some call => match call.todo, call.visiting with
      | .locks which _ :: _, none => some (w.withCall (some { call with visiting := some (w.finds ids which call.left) }))
      | _, _ => none
    | none => none
  | .gets => match w.mine.call with
    | some call => match call.todo, call.visiting with
      | .locks _ how :: _, some ((r, _) :: rows) => match w.rows r with
        | some now => if w.isFree me r how then
            some ((w.lock me r how).withCall (some { call with
              visiting := some rows, locked := put call.locked r (some now) }))
          else none
        | none => none
      | _, _ => none
    | none => none
  | .passes => match w.mine.call with
    | some call => match call.todo, call.visiting with
      | .locks _ how :: _, some ((r, seen) :: rows) =>
        if w.rows r ≠ some seen ∨ (!call.code.waits ∧ !w.isFree me r how) then
          some (w.withCall (some { call with visiting := some rows }))
        else none
      | _, _ => none
    | none => none
  | .finishes => match w.mine.call with
    | some call => match call.todo, call.visiting with
      | .locks _ _ :: rest, some [] => some (w.withCall (some { call with todo := rest, visiting := none }))
      | _, _ => none
    | none => none
  | .readsAgain => match w.mine.call with
    | some call => match call.todo with
      | .readsAgain :: rest => some (w.withCall (some { call with todo := rest, current := some w.rows }))
      | _ => none
    | none => none
  | .compares => match w.mine.call with
    | some call => if call.todo = [] then
        let are (what : Verdict) := call.left.filter fun h => call.verdict ids (viewOf w.mine.read ids h) h = what
        if are .changed = [] then
          some { w with mine := { w.mine with
            call := none
            held := (are .unchanged).map (·, call.hold) ++ w.mine.held
            gone := are .gone ++ w.mine.gone } }
        else
          some { w.letGo me call.left with mine := { w.mine with
            -- Another round, with those that are left, if there are any.
            call := if are .unchanged = [] then none else
              some { hold := call.hold, code := call.code, left := are .unchanged, todo := call.code.statements }
            changed := are .changed ++ w.mine.changed
            gone := are .gone ++ w.mine.gone } }
      else none
    | none => none
  | _ => none

def Event.tx : Event → Option Tx
  | .locks t _ _ | .writes t _ | .inserts t _ | .deletes t _ | .commits t | .rollsBack t => some t
  | _ => none

/-- Our transaction does nothing else while `hold_unchanged` runs, and calls it only before all else. -/
def World.step (rules : Rules) (ids : List Nat) (me : Tx) (w : World) (event : Event) : Option World :=
  if event.tx = none then w.ours rules ids me event
  else if event.tx = some me then
    if w.mine.call.isNone then
      (w.others rules ids event).map fun w => { w with mine := { w.mine with works := true } }
    else none
  else w.others rules ids event

def World.run (rules : Rules) (ids : List Nat) (me : Tx) (w : World) (events : List Event) : Option World :=
  events.foldlM (World.step rules ids me) w

/-! ## The database -/

private theorem put_same {α β : Type} [DecidableEq α] (f : α → β) (a : α) (b : β) : put f a b a = b := by simp [put]

private theorem put_other {α β : Type} [DecidableEq α] (f : α → β) {a x : α} (b : β) (ne : x ≠ a) :
    put f a b x = f x := by simp [put, ne]

private def Row.parent (r : Row) : Row := ⟨r.torrent, .torrent⟩

/-- A lock with which one may write a row. -/
private def Strength.strong (s : Strength) : Prop := s = .noKeyUpdate ∨ s = .update

private theorem strong_conflicts {s s' : Strength} (a : s.strong) (b : s'.strong) : s.conflicts s' = true := by
  rcases a with rfl | rfl <;> rcases b with rfl | rfl <;> rfl

private theorem update_conflicts (s : Strength) : s.conflicts .update = true := by cases s <;> rfl

private theorem conflicts_comm (a b : Strength) : a.conflicts b = b.conflicts a := by cases a <;> cases b <;> rfl

private def World.Owns (w : World) (t : Tx) (r : Row) : Prop := ∃ s : Strength, (t, s) ∈ w.locks r ∧ s.strong

/-- What PostgreSQL keeps to: two transactions have no locks on a row that conflict, whoever has written a row has
locked it, and whoever has added one has locked its torrent, or has added that too. -/
private structure World.Base (w : World) : Prop where
  apart : ∀ r t s u s', (t, s) ∈ w.locks r → (u, s') ∈ w.locks r → t ≠ u → s.conflicts s' = false
  owned : ∀ r t what, w.pending r = some (t, what) → w.rows r ≠ none → w.Owns t r
  added : ∀ r t what, w.pending r = some (t, what) → w.rows r = none → r.part ≠ .torrent →
    (w.rows r.parent = none ∧ w.pending r.parent = some (t, .written)) ∨
    ((∃ s, (t, s) ∈ w.locks r.parent) ∧ (r.part.isContent = true → w.Owns t r.parent))

private theorem isFree_iff {w : World} {t : Tx} {r : Row} {how : Strength} :
    w.isFree t r how = true ↔ ∀ u s, (u, s) ∈ w.locks r → u = t ∨ s.conflicts how = false := by
  simp [World.isFree, List.all_eq_true]

private theorem mem_lock {w : World} {t u : Tx} {r x : Row} {how s : Strength} :
    (u, s) ∈ (w.lock t r how).locks x ↔ (x = r ∧ u = t ∧ s = how) ∨ (u, s) ∈ w.locks x := by
  by_cases h : x = r
  · subst h; simp [World.lock, put_same]
  · simp [World.lock, put_other _ _ h, h]

private theorem World.Owns.lock {w : World} {t u : Tx} {r x : Row} {how : Strength} (owns : w.Owns u x) :
    (w.lock t r how).Owns u x :=
  owns.elim fun s h => ⟨s, mem_lock.2 (.inr h.1), h.2⟩

/-- Two transactions have no locks on a row that conflict. -/
private def Apart (locks : Row → List (Tx × Strength)) : Prop :=
  ∀ r t s u s', (t, s) ∈ locks r → (u, s') ∈ locks r → t ≠ u → s.conflicts s' = false

private theorem lock_apart {w : World} (apart : Apart w.locks) {t : Tx} {r : Row} {how : Strength}
    (free : w.isFree t r how = true) : Apart (w.lock t r how).locks := by
  intro x a s b s' ha hb ne
  rcases mem_lock.1 ha with ⟨xr, at_, sh⟩ | oa <;> rcases mem_lock.1 hb with ⟨xr', bt, sh'⟩ | ob
  · exact absurd (at_.trans bt.symm) ne
  · subst xr at_ sh; rw [conflicts_comm]; exact ((isFree_iff.1 free) b s' ob).resolve_left (Ne.symm ne)
  · subst xr' bt sh'; exact ((isFree_iff.1 free) a s oa).resolve_left ne
  · exact apart x a s b s' oa ob ne

private theorem World.Base.lock {w : World} (base : w.Base) {t : Tx} {r : Row} {how : Strength}
    (free : w.isFree t r how = true) :
    (w.lock t r how).Base where
  apart := lock_apart base.apart free
  owned x u what pend there := World.Owns.lock (base.owned x u what pend there)
  added x u what pend none child := (base.added x u what pend none child).imp id fun h =>
    ⟨h.1.elim fun s m => ⟨s, mem_lock.2 (.inr m)⟩, fun content => World.Owns.lock (h.2 content)⟩

private theorem end_pending {w : World} {t u : Tx} {b : Bool} {r : Row} {what : Change} :
    (w.end t b).pending r = some (u, what) ↔ w.pending r = some (u, what) ∧ u ≠ t := by
  simp only [World.end]
  cases h : w.pending r with
  | none => simp
  | some p =>
    obtain ⟨v, x⟩ := p
    by_cases e : v = t
    · simp only [e, ite_true, Option.some.injEq, Prod.mk.injEq]
      constructor
      · intro h; cases h
      · rintro ⟨⟨rfl, _⟩, ne⟩; exact absurd rfl ne
    · simp only [e, ite_false, Option.some.injEq, Prod.mk.injEq]
      constructor
      · rintro ⟨rfl, rfl⟩; exact ⟨⟨rfl, rfl⟩, e⟩
      · exact fun h => h.1

private theorem end_locks {w : World} {t u : Tx} {b : Bool} {r : Row} {s : Strength} :
    (u, s) ∈ (w.end t b).locks r ↔ (u, s) ∈ w.locks r ∧ u ≠ t := by
  simp [World.end, List.mem_filter]

/-- Only what the transaction itself has done to a row changes it when the transaction ends. -/
private theorem end_rows {w : World} {t : Tx} {b : Bool} {r : Row} (change : (w.end t b).rows r ≠ w.rows r) :
    ∃ what, w.pending r = some (t, what) := by
  simp only [World.end] at change
  cases h : w.pending r with
  | none => simp [h] at change
  | some p =>
    obtain ⟨v, x⟩ := p
    by_cases e : v = t
    · exact ⟨x, by rw [e]⟩
    · simp [h, e] at change

private theorem World.Base.end {w : World} (base : w.Base) (t : Tx) (b : Bool) : (w.end t b).Base := by
  have same {r : Row} {u : Tx} {what : Change} (pend : w.pending r = some (u, what)) (ne : u ≠ t) :
      (w.end t b).rows r = w.rows r := Classical.byContradiction fun change => by
    have ⟨_, h⟩ := end_rows change
    rw [pend] at h; cases h; exact ne rfl
  refine ⟨fun r a s c s' ha hc ne => ?_, fun r u what pend there => ?_, fun r u what pend none child => ?_⟩
  · exact base.apart r a s c s' (end_locks.1 ha).1 (end_locks.1 hc).1 ne
  · have ⟨pend, ne⟩ := end_pending.1 pend
    rw [same pend ne] at there
    have ⟨s, m, strong⟩ := base.owned r u what pend there
    exact ⟨s, end_locks.2 ⟨m, ne⟩, strong⟩
  · have ⟨pend, ne⟩ := end_pending.1 pend
    rw [same pend ne] at none
    rcases base.added r u what pend none child with ⟨gone, new⟩ | ⟨⟨s, m⟩, owns⟩
    · exact .inl ⟨by rw [same new ne]; exact gone, end_pending.2 ⟨new, ne⟩⟩
    · exact .inr ⟨⟨s, end_locks.2 ⟨m, ne⟩⟩, fun content =>
        (owns content).elim fun s h => ⟨s, end_locks.2 ⟨h.1, ne⟩, h.2⟩⟩

/-- What a statement of another transaction can do to what `me` relies on. -/
private structure Frame (me : Tx) (w w' : World) : Prop where
  locks : ∀ r s, (me, s) ∈ w.locks r → (me, s) ∈ w'.locks r
  rows : ∀ r, w'.rows r ≠ w.rows r → ∃ t what, t ≠ me ∧ w.pending r = some (t, what)

/-- **A row that is locked stays as it is.** -/
private theorem World.Base.stays {w w' : World} {me : Tx} (base : w.Base) (frame : Frame me w w') {r : Row} {s : Strength}
    (lock : (me, s) ∈ w.locks r) (strong : s.strong) (there : w.rows r ≠ none) : w'.rows r = w.rows r :=
  Classical.byContradiction fun change => by
    have ⟨t, what, ne, pend⟩ := frame.rows r change
    have ⟨s', m, strong'⟩ := base.owned r t what pend there
    have := base.apart r t s' me s m lock ne
    rw [strong_conflicts strong' strong] at this
    cases this

/-- **A row that isn't there stays away,** as long as its torrent is locked: `FOR UPDATE` keeps every row away,
and `FOR NO KEY UPDATE` an association. -/
private theorem World.Base.staysAway {w w' : World} {me : Tx} (base : w.Base) (frame : Frame me w w') {r : Row} {s : Strength}
    (child : r.part ≠ .torrent) (lock : (me, s) ∈ w.locks r.parent) (there : w.rows r.parent ≠ none)
    (strong : s = .update ∨ (s.strong ∧ r.part.isContent = true)) (absent : w.rows r = none) : w'.rows r = none :=
  Classical.byContradiction fun change => by
    have ⟨t, what, ne, pend⟩ := frame.rows r (by rw [absent]; exact change)
    rcases base.added r t what pend absent child with ⟨gone, _⟩ | ⟨⟨s', m⟩, owns⟩
    · exact there gone
    · rcases strong with rfl | ⟨strong, content⟩
      · have := base.apart _ t s' me _ m lock ne
        rw [update_conflicts] at this; cases this
      · have ⟨s'', m, strong'⟩ := owns content
        have := base.apart _ t s'' me s m lock ne
        rw [strong_conflicts strong' strong] at this; cases this

/-! ### Each statement -/

private theorem others_base {rules : Rules} {ids : List Nat} {w w' : World} {e : Event}
    (contents : rules.contentsUnderLock = true) (base : w.Base) (step : w.others rules ids e = some w') : w'.Base := by
  cases e with
  | locks t r how =>
    simp only [World.others] at step
    split at step <;> cases step
    rename_i can
    exact base.lock can.2.2.2
  | writes t r =>
    simp only [World.others] at step
    split at step <;> cases step
    rename_i can
    obtain ⟨_, there, _, free⟩ := can
    have there : w.rows r ≠ none := by intro h; simp [h] at there
    have locked := base.lock free
    refine ⟨locked.apart, fun x u what pend thereX => ?_, fun x u what pend none child => ?_⟩
    · by_cases h : x = r
      · subst h
        have pend := (put_same w.pending x (some (t, Change.written))).symm.trans pend
        cases pend
        exact ⟨_, mem_lock.2 (.inl ⟨rfl, rfl, rfl⟩), .inl rfl⟩
      · exact locked.owned x u what ((put_other _ _ h).symm.trans pend) thereX
    · have h : x ≠ r := fun h => there (h ▸ none)
      rcases locked.added x u what ((put_other _ _ h).symm.trans pend) none child with ⟨gone, new⟩ | h
      · have : x.parent ≠ r := fun h => there (h ▸ gone)
        exact .inl ⟨gone, (put_other _ _ this).trans new⟩
      · exact .inr h
  | inserts t r =>
    simp only [World.others] at step
    split at step
    case isFalse => cases step
    rename_i can
    obtain ⟨_, here, _⟩ := can
    have others : ∀ {x u what}, put w.pending r (some (t, .written)) x = some (u, what) → x ≠ r →
        w.pending x = some (u, what) := fun pend ne => (put_other _ _ ne).symm.trans pend
    have parents : ∀ {x u}, w.pending x = some (u, .written) →
        put w.pending r (some (t, .written)) x = some (u, .written) := by
      intro x u new
      by_cases h : x = r
      · subst h
        rcases here with ⟨_, no⟩ | mine
        · rw [no] at new; cases new
        · rw [mine] at new; cases new
      · rw [put_other _ _ h]; exact new
    have owned : ∀ {x u what}, put w.pending r (some (t, .written)) x = some (u, what) → w.rows x ≠ none →
        w.Owns u x := by
      intro x u what pend there
      by_cases h : x = r
      · subst h
        rw [put_same] at pend; cases pend
        rcases here with ⟨no, _⟩ | mine
        · exact absurd no there
        · exact base.owned x t _ mine there
      · exact base.owned x u what (others pend h) there
    split at step
    · rename_i isTorrent
      cases step
      refine ⟨base.apart, fun x u what => owned, fun x u what pend none child => ?_⟩
      have h : x ≠ r := fun h => child (h ▸ isTorrent)
      exact (base.added x u what (others pend h) none child).imp (fun h => ⟨h.1, parents h.2⟩) id
    · split at step
      · rename_i new
        cases step
        refine ⟨base.apart, fun x u what => owned, fun x u what pend none child => ?_⟩
        by_cases h : x = r
        · subst h
          have pend := (put_same w.pending x (some (t, Change.written))).symm.trans pend
          cases pend
          exact .inl ⟨new.1, parents new.2⟩
        · exact (base.added x u what (others pend h) none child).imp (fun h => ⟨h.1, parents h.2⟩) id
      · split at step <;> cases step
        rename_i foreign
        obtain ⟨_, _, free, under⟩ := foreign
        refine ⟨lock_apart (w := { w with pending := _ }) base.apart free,
          fun x u what pend there => World.Owns.lock (w := { w with pending := _ }) (owned pend there),
          fun x u what pend none child => ?_⟩
        by_cases h : x = r
        · subst h
          have pend := (put_same w.pending x (some (t, Change.written))).symm.trans pend
          cases pend
          refine .inr ⟨⟨_, mem_lock.2 (.inl ⟨rfl, rfl, rfl⟩)⟩, fun content => ?_⟩
          have can := under contents content
          simp only [World.canWrite, List.any_eq_true, Bool.and_eq_true, Bool.or_eq_true, beq_iff_eq] at can
          obtain ⟨⟨v, s⟩, m, same, strong⟩ := can
          exact ⟨s, mem_lock.2 (.inr (same ▸ m)), strong⟩
        · rcases base.added x u what (others pend h) none child with ⟨gone, new⟩ | ⟨⟨s, m⟩, owns⟩
          · exact .inl ⟨gone, parents new⟩
          · exact .inr ⟨⟨s, mem_lock.2 (.inr m)⟩,
              fun content => World.Owns.lock (w := { w with pending := _ }) (owns content)⟩
  | deletes t r =>
    simp only [World.others] at step
    split at step
    case isFalse => cases step
    rename_i can
    obtain ⟨_, there, _, free⟩ := can
    have there : w.rows r ≠ none := by intro h; simp [h] at there
    split at step
    · split at step <;> cases step
      rename_i frees
      have frees : ∀ c ∈ r :: children ids r.torrent, w.isFree t c .update = true := by
        intro c m
        rcases List.mem_cons.1 m with rfl | m
        · exact free
        · exact List.all_eq_true.1 frees c m
      have more : ∀ {x : Row} {u : Tx} {s : Strength}, (u, s) ∈ w.locks x →
          (u, s) ∈ (if x ∈ r :: children ids r.torrent then (t, Strength.update) :: w.locks x else w.locks x) := by
        intro x u s m
        split
        · exact List.mem_cons_of_mem _ m
        · exact m
      refine ⟨fun x a s b s' ha hb ne => ?_, fun x u what pend thereX => ?_, fun x u what pend none child => ?_⟩
      · by_cases h : x ∈ r :: children ids r.torrent
        · simp only [h, ite_true] at ha hb
          exact lock_apart base.apart (frees x h) x a s b s' (by simpa [World.lock, put_same] using ha)
            (by simpa [World.lock, put_same] using hb) ne
        · simp only [h, ite_false] at ha hb
          exact base.apart x a s b s' ha hb ne
      · by_cases h : x ∈ r :: children ids r.torrent
        · simp only [h, ite_true] at pend
          cases e : w.rows x with
          | none => simp [e] at pend
          | some v =>
            simp only [e, Option.map_some, Option.some.injEq, Prod.mk.injEq] at pend
            exact ⟨.update, by simp [h, pend.1], .inr rfl⟩
        · simp only [h, ite_false] at pend
          exact (base.owned x u what pend thereX).elim fun s m => ⟨s, more m.1, m.2⟩
      · by_cases h : x ∈ r :: children ids r.torrent
        · simp only [h, ite_true] at pend
          have : w.rows x = Option.none := none
          simp [this] at pend
        · simp only [h, ite_false] at pend
          rcases base.added x u what pend none child with ⟨gone, new⟩ | ⟨⟨s, m⟩, owns⟩
          · refine .inl ⟨gone, ?_⟩
            by_cases h : x.parent ∈ r :: children ids r.torrent
            · exfalso
              rcases List.mem_cons.1 h with h | h
              · exact there (h ▸ gone)
              · simp [children, Row.parent] at h
            · simp only [h, ite_false]; exact new
          · exact .inr ⟨⟨s, more m⟩, fun content => (owns content).elim fun s m => ⟨s, more m.1, m.2⟩⟩
    · cases step
      have locked := base.lock free
      refine ⟨locked.apart, fun x u what pend thereX => ?_, fun x u what pend none child => ?_⟩
      · by_cases h : x = r
        · subst h
          have pend := (put_same w.pending x (some (t, Change.deleted))).symm.trans pend
          cases pend
          exact ⟨_, mem_lock.2 (.inl ⟨rfl, rfl, rfl⟩), .inr rfl⟩
        · exact locked.owned x u what ((put_other _ _ h).symm.trans pend) thereX
      · have h : x ≠ r := fun h => there (h ▸ none)
        rcases locked.added x u what ((put_other _ _ h).symm.trans pend) none child with ⟨gone, new⟩ | h
        · have : x.parent ≠ r := fun h => there (h ▸ gone)
          exact .inl ⟨gone, (put_other _ _ this).trans new⟩
        · exact .inr h
  | commits t =>
    simp only [World.others] at step
    split at step <;> cases step
    exact base.end t true
  | rollsBack t =>
    simp only [World.others] at step
    split at step <;> cases step
    exact base.end t false
  | reads | readsData | readsVersions | begins _ _ | starts | gets | passes | finishes | readsAgain | compares =>
    cases step

/-! ### What the others can do to us -/

private theorem others_mine {rules : Rules} {ids : List Nat} {w w' : World} {e : Event}
    (step : w.others rules ids e = some w') : w'.mine = w.mine := by
  cases e <;> simp only [World.others] at step <;> (repeat' split at step) <;> cases step <;> rfl

private theorem others_used {rules : Rules} {ids : List Nat} {w w' : World} {e : Event} {t : Tx}
    (step : w.others rules ids e = some w') (used : t ∈ w.used) : t ∈ w'.used := by
  cases e <;> simp only [World.others] at step <;> (repeat' split at step) <;> cases step <;>
    first | exact used | exact List.mem_cons_of_mem _ used

private theorem others_open {rules : Rules} {ids : List Nat} {w w' : World} {e : Event} {me : Tx}
    (step : w.others rules ids e = some w') (other : e.tx ≠ some me) (free : me ∉ w.used) : me ∉ w'.used := by
  cases e with
  | commits t | rollsBack t =>
    simp only [World.others] at step
    split at step <;> cases step
    intro m
    rcases List.mem_cons.1 m with rfl | m
    · exact other rfl
    · exact free m
  | _ =>
    simp only [World.others] at step
    first | cases step | (repeat' split at step) <;> cases step <;> exact free

/-- Only the end of a transaction changes what is committed, and only what that transaction has worked on. -/
private theorem others_rows {rules : Rules} {ids : List Nat} {w w' : World} {e : Event} {r : Row}
    (step : w.others rules ids e = some w') (change : w'.rows r ≠ w.rows r) :
    ∃ t what, t ∉ w.used ∧ t ∈ w'.used ∧ w.pending r = some (t, what) ∧
      (w'.rows r = none ∨ w'.rows r = some t) := by
  cases e with
  | commits t =>
    simp only [World.others] at step
    split at step <;> cases step
    rename_i free
    have ⟨what, pend⟩ := end_rows change
    refine ⟨t, what, free, List.mem_cons_self, pend, ?_⟩
    cases what <;> simp [World.end, pend]
  | rollsBack t =>
    simp only [World.others] at step
    split at step <;> cases step
    refine absurd ?_ change
    simp only [World.end]
    cases w.pending r <;> simp
  | locks | writes | inserts | deletes =>
    simp only [World.others] at step
    refine absurd ?_ change
    (repeat' split at step) <;> cases step <;> rfl
  | reads | readsData | readsVersions | begins _ _ | starts | gets | passes | finishes | readsAgain | compares =>
    cases step

private theorem others_locks {rules : Rules} {ids : List Nat} {w w' : World} {e : Event} {me : Tx} {r : Row} {s : Strength}
    (step : w.others rules ids e = some w') (busy : me ∉ w'.used) (lock : (me, s) ∈ w.locks r) :
    (me, s) ∈ w'.locks r := by
  cases e with
  | commits t | rollsBack t =>
    simp only [World.others] at step
    split at step <;> cases step
    exact end_locks.2 ⟨lock, fun h => busy (h ▸ List.mem_cons_self)⟩
  | locks t x how =>
    simp only [World.others] at step
    split at step <;> cases step
    exact mem_lock.2 (.inr lock)
  | writes t x =>
    simp only [World.others] at step
    split at step <;> cases step
    exact mem_lock.2 (.inr lock)
  | inserts t x =>
    simp only [World.others] at step
    (repeat' split at step) <;> cases step
    · exact lock
    · exact lock
    · exact (mem_lock (w := { w with pending := _ })).2 (.inr lock)
  | deletes t x =>
    simp only [World.others] at step
    (repeat' split at step) <;> cases step
    · simp only
      split
      · exact List.mem_cons_of_mem _ lock
      · exact lock
    · exact mem_lock.2 (.inr lock)
  | reads | readsData | readsVersions | begins _ _ | starts | gets | passes | finishes | readsAgain | compares =>
    cases step

private theorem others_frame {rules : Rules} {ids : List Nat} {w w' : World} {e : Event} {me : Tx}
    (step : w.others rules ids e = some w') (busy : me ∉ w'.used) : Frame me w w' where
  locks _ _ := others_locks step busy
  rows r change := by
    have ⟨t, what, _, used, pend, _⟩ := others_rows step change
    exact ⟨t, what, fun h => busy (h ▸ used), pend⟩

/-- Nobody does something in our name. -/
private theorem others_pending {rules : Rules} {ids : List Nat} {w w' : World} {e : Event} {me : Tx} {r : Row} {what : Change}
    (step : w.others rules ids e = some w') (other : e.tx ≠ some me) (pend : w'.pending r = some (me, what)) :
    w.pending r = some (me, what) := by
  have ne : ∀ {t}, e.tx = some t → t ≠ me := fun h eq => other (eq ▸ h)
  have old : ∀ {t x change}, t ≠ me → put w.pending x (some (t, change)) r = some (me, what) →
      w.pending r = some (me, what) := by
    intro t x change ne pend
    by_cases h : r = x
    · subst h; rw [put_same] at pend; cases pend; exact absurd rfl ne
    · rwa [put_other _ _ h] at pend
  cases e with
  | commits t | rollsBack t =>
    simp only [World.others] at step
    split at step <;> cases step
    exact (end_pending.1 pend).1
  | locks t x how =>
    simp only [World.others] at step
    split at step <;> cases step
    exact pend
  | writes t x =>
    simp only [World.others] at step
    split at step <;> cases step
    exact old (ne rfl) pend
  | inserts t x =>
    simp only [World.others] at step
    (repeat' split at step) <;> cases step <;> exact old (ne rfl) pend
  | deletes t x =>
    simp only [World.others] at step
    (repeat' split at step) <;> cases step
    · simp only at pend
      split at pend
      · cases h : w.rows r with
        | none => simp [h] at pend
        | some v => simp [h] at pend; exact absurd pend.1 (ne rfl)
      · exact pend
    · exact old (ne rfl) pend
  | reads | readsData | readsVersions | begins _ _ | starts | gets | passes | finishes | readsAgain | compares =>
    cases step

/-! ## Our transaction -/

/-- The parts of a torrent that stay as they are for as long as it is held. A save lets a hint in. -/
private def Hold.Keeps (hold : Hold) (ids : List Nat) (p : Part) : Prop :=
  p = .torrent ∨ (∃ i ∈ ids, p = .content i) ∨ (p = .hint ∧ hold ≠ .save)

/-- Our transaction has a lock with which nobody else writes the row, and on a torrent to delete, one with which
nobody adds anything to it. -/
private def World.Secured (w : World) (me : Tx) (hold : Hold) (r : Row) : Prop :=
  ∃ s : Strength, (me, s) ∈ w.locks r ∧ s.strong ∧ (r.part = .torrent → hold ≠ .save → s = .update)

private theorem World.Secured.next {w w' : World} {me : Tx} {hold : Hold} {r : Row} (frame : Frame me w w')
    (secured : w.Secured me hold r) : w'.Secured me hold r :=
  secured.elim fun s h => ⟨s, frame.locks r s h.1, h.2⟩

/-- The torrent is there, and the parts that are kept are those of `rows`. -/
private structure World.Keeps (w : World) (ids : List Nat) (me : Tx) (hold : Hold) (h : Nat)
    (rows : Row → Option Tx) : Prop where
  there : w.rows ⟨h, .torrent⟩ ≠ none
  same : ∀ p, hold.Keeps ids p → w.rows ⟨h, p⟩ = rows ⟨h, p⟩
  secured : ∀ p, hold.Keeps ids p → w.rows ⟨h, p⟩ ≠ none → w.Secured me hold ⟨h, p⟩

/-- **Whoever else does something, a torrent that is held stays as it is.** -/
private theorem World.Keeps.stays {w w' : World} {ids : List Nat} {me : Tx} {hold : Hold} {h : Nat} {rows : Row → Option Tx}
    (keeps : w.Keeps ids me hold h rows) (base : w.Base) (frame : Frame me w w') {p : Part} (kept : hold.Keeps ids p) :
    w'.rows ⟨h, p⟩ = w.rows ⟨h, p⟩ := by
  have ⟨s, lock, strong, update⟩ := keeps.secured .torrent (.inl rfl) keeps.there
  by_cases absent : w.rows ⟨h, p⟩ = none
  · rw [absent]
    refine base.staysAway frame (r := ⟨h, p⟩) (s := s) ?_ lock keeps.there ?_ absent
    · rintro (rfl : p = .torrent); exact keeps.there absent
    · rcases kept with rfl | ⟨i, _, rfl⟩ | ⟨rfl, delete⟩
      · exact absurd absent keeps.there
      · exact .inr ⟨strong, rfl⟩
      · exact .inl (update rfl delete)
  · have ⟨s, lock, strong, _⟩ := keeps.secured p kept absent
    exact base.stays frame lock strong absent

private theorem World.Keeps.next {w w' : World} {ids : List Nat} {me : Tx} {hold : Hold} {h : Nat} {rows : Row → Option Tx}
    (keeps : w.Keeps ids me hold h rows) (base : w.Base) (frame : Frame me w w') : w'.Keeps ids me hold h rows where
  there := by rw [keeps.stays base frame (.inl rfl)]; exact keeps.there
  same p kept := by rw [keeps.stays base frame kept]; exact keeps.same p kept
  secured p kept there := by
    rw [keeps.stays base frame kept] at there
    exact (keeps.secured p kept there).next frame

/-- A locking statement takes locks that are strong enough. -/
private def Statement.Fits (hold : Hold) : Statement → Prop
  | .locks which how => how.strong ∧ (which = .torrent → hold ≠ .save → how = .update)
  | .readsAgain => False

private theorem code_fits (hold : Hold) :
    ∃ first, hold.code.statements = first ++ [.readsAgain] ∧ ∀ s ∈ first, s.Fits hold := by
  cases hold
  · exact ⟨[.locks .contents .update, .locks .torrent .noKeyUpdate], rfl, by simp [Statement.Fits, Strength.strong]⟩
  all_goals exact ⟨[.locks .contents .update, .locks .hint .update, .locks .torrent .update], rfl, by
    simp [Statement.Fits, Strength.strong]⟩

/-- What is true while `hold_unchanged` runs. -/
private structure Call.Fine (call : Call) (w : World) (ids : List Nat) (me : Tx) : Prop where
  code : call.code = call.hold.code
  locked : ∀ r v, call.locked r = some v → w.rows r = some v ∧ w.Secured me call.hold r
  /-- The second read comes last, and what it didn't find of a torrent that is locked hasn't come since. -/
  order : (call.current = none ∧ ∃ first, call.todo = first ++ [.readsAgain] ∧ ∀ s ∈ first, s.Fits call.hold) ∨
    (call.todo = [] ∧ ∃ seen, call.current = some seen ∧ ∀ h p, call.hold.Keeps ids p →
      call.locked ⟨h, .torrent⟩ ≠ none → seen ⟨h, p⟩ = none → w.rows ⟨h, p⟩ = none)
  visiting : ∀ rows, call.visiting = some rows → ∃ which how rest, call.todo = .locks which how :: rest ∧
    ∀ x ∈ rows, x.1.part ∈ which.parts ids

private theorem Call.Fine.next {call : Call} {w w' : World} {ids : List Nat} {me : Tx} (fine : call.Fine w ids me)
    (base : w.Base) (frame : Frame me w w') : call.Fine w' ids me where
  code := fine.code
  visiting := fine.visiting
  locked r v locked := by
    have ⟨here, secured⟩ := fine.locked r v locked
    have ⟨s, lock, strong, _⟩ := secured
    exact ⟨(base.stays frame lock strong (by simp [here])).trans here, secured.next frame⟩
  order := fine.order.imp id fun ⟨todo, seen, current, away⟩ => ⟨todo, seen, current, fun h p kept locked unseen => by
    have absent := away h p kept locked unseen
    cases e : call.locked ⟨h, .torrent⟩ with
    | none => exact absurd e locked
    | some v =>
      have ⟨here, s, lock, strong, update⟩ := fine.locked _ v e
      refine base.staysAway frame (r := ⟨h, p⟩) (s := s) ?_ lock (by simp [here, Row.parent]) ?_ absent
      · rintro (rfl : p = .torrent); rw [here] at absent; cases absent
      · rcases kept with rfl | ⟨i, _, rfl⟩ | ⟨rfl, delete⟩
        · rw [here] at absent; cases absent
        · exact .inr ⟨strong, rfl⟩
        · exact .inl (update rfl delete)⟩

/-- What is true at any time. -/
private structure World.Fine (w : World) (ids : List Nat) (me : Tx) : Prop where
  base : w.Base
  /-- The versions are those of what was classified. -/
  read : w.mine.read = w.mine.data
  held : me ∉ w.used → ∀ h hold, (h, hold) ∈ w.mine.held → w.Keeps ids me hold h w.mine.data
  call : ∀ call, w.mine.call = some call →
    me ∉ w.used ∧ call.Fine w ids me ∧ (∀ h ∈ call.left, ∀ hold, (h, hold) ∉ w.mine.held) ∧ w.mine.works = false
  rests : me ∉ w.used → w.mine.works = false → ∀ r what, w.pending r ≠ some (me, what)

private theorem unchanged_keeps {call : Call} {w : World} {ids : List Nat} {me : Tx} {rows : Row → Option Tx} {h : Nat}
    (fine : call.Fine w ids me) (done : call.todo = []) (same : call.verdict ids (viewOf rows ids h) h = .unchanged) :
    w.Keeps ids me call.hold h rows := by
  rcases fine.order with ⟨_, first, todo, _⟩ | ⟨_, seen, current, away⟩
  · simp [done] at todo
  · simp only [Call.verdict, current] at same
    split at same
    · cases same
    · rename_i there
      split at same
      case isFalse => cases same
      rename_i equal
      obtain ⟨asRead, locked⟩ := equal
      have locked := locked (by rw [fine.code]; cases call.hold <;> rfl)
      have there : seen ⟨h, .torrent⟩ ≠ none := there
      -- What was locked is what the second read has found, and that is what was read.
      have each : ∀ p, call.hold.Keeps ids p →
          call.locked ⟨h, p⟩ = seen ⟨h, p⟩ ∧ seen ⟨h, p⟩ = rows ⟨h, p⟩ := by
        intro p kept
        rcases kept with rfl | ⟨i, m, rfl⟩ | ⟨rfl, delete⟩
        · refine ⟨?_, congrArg View.torrent asRead⟩
          have := congrArg View.torrent locked
          simp only [Call.lockedView] at this
          rwa [ite_eq_left (by rw [fine.code]; cases call.hold <;> rfl)] at this
        · refine ⟨?_, List.map_inj_left.1 (congrArg View.contents asRead) i m⟩
          have := congrArg View.contents locked
          simp only [Call.lockedView] at this
          rw [ite_eq_left (by rw [fine.code]; cases call.hold <;> rfl)] at this
          exact List.map_inj_left.1 this i m
        · refine ⟨?_, congrArg View.hint asRead⟩
          have := congrArg View.hint locked
          simp only [Call.lockedView] at this
          rwa [ite_eq_left (by rw [fine.code]; revert delete; cases call.hold <;> simp [Hold.code, Code.lockOf])] at this
      have torrent := (each .torrent (.inl rfl)).1
      have now : ∀ p, call.hold.Keeps ids p → w.rows ⟨h, p⟩ = seen ⟨h, p⟩ := by
        intro p kept
        cases e : seen ⟨h, p⟩ with
        | none => exact away h p kept (by rw [torrent]; exact there) e
        | some v => exact (fine.locked _ v ((each p kept).1.trans e)).1
      refine ⟨by rw [now _ (.inl rfl)]; exact there, fun p kept => (now p kept).trans (each p kept).2,
        fun p kept here => ?_⟩
      rw [now p kept] at here
      cases e : seen ⟨h, p⟩ with
      | none => exact absurd e here
      | some v => exact (fine.locked _ v ((each p kept).1.trans e)).2

/-! ### Each step -/

private theorem others_fine {rules : Rules} {ids : List Nat} {me : Tx} {w w' : World} {e : Event}
    (contents : rules.contentsUnderLock = true) (fine : w.Fine ids me) (step : w.others rules ids e = some w')
    (other : e.tx ≠ some me) : w'.Fine ids me := by
  have mine := others_mine step
  have before : me ∉ w'.used → me ∉ w.used := fun h used => h (others_used step used)
  refine ⟨others_base contents fine.base step, by rw [mine]; exact fine.read, fun busy h hold m => ?_,
    fun call is => ?_, fun busy rests r what pend => ?_⟩
  · rw [mine] at m ⊢
    exact (fine.held (before busy) h hold m).next fine.base (others_frame step busy)
  · rw [mine] at is ⊢
    have ⟨free, call, rest⟩ := fine.call call is
    have busy := others_open step other free
    exact ⟨busy, call.next fine.base (others_frame step busy), rest⟩
  · rw [mine] at rests
    exact fine.rests (before busy) rests r what (others_pending step other pend)

/-- What our transaction does with what it holds. -/
private theorem works_fine {rules : Rules} {ids : List Nat} {me : Tx} {w w' : World} {e : Event}
    (contents : rules.contentsUnderLock = true) (fine : w.Fine ids me) (step : w.others rules ids e = some w')
    (free : w.mine.call = none) : ({ w' with mine := { w'.mine with works := true } } : World).Fine ids me := by
  have mine := others_mine step
  have before : me ∉ w'.used → me ∉ w.used := fun h used => h (others_used step used)
  have base := others_base contents fine.base step
  refine ⟨⟨base.apart, base.owned, base.added⟩, by simp only [mine]; exact fine.read, fun busy h hold m => ?_,
    fun call is => ?_, fun busy rests => by cases rests⟩
  · simp only [mine] at m ⊢
    have := (fine.held (before busy) h hold m).next fine.base (others_frame step busy)
    exact ⟨this.there, this.same, this.secured⟩
  · simp only [mine, free] at is; cases is

private theorem mem_finds {w : World} {ids : List Nat} {which : Which} {torrents : List Nat} {x : Row × Tx}
    (m : x ∈ w.finds ids which torrents) : x.1.torrent ∈ torrents ∧ x.1.part ∈ which.parts ids := by
  simp only [World.finds, List.mem_flatMap, List.mem_filterMap, Option.map_eq_some_iff] at m
  obtain ⟨h, mh, p, mp, v, _, rfl⟩ := m
  exact ⟨mh, mp⟩

private theorem same_frame {me : Tx} {w w' : World} (rows : w'.rows = w.rows)
    (locks : ∀ r s, (me, s) ∈ w.locks r → (me, s) ∈ w'.locks r) : Frame me w w' :=
  ⟨locks, fun r change => absurd (congrFun rows r) change⟩

/-- While a locking statement is at work, the second read is still to come. -/
private theorem Call.Fine.locking {call : Call} {w : World} {ids : List Nat} {me : Tx} (fine : call.Fine w ids me)
    {which : Which} {how : Strength} {rest : List Statement} (todo : call.todo = .locks which how :: rest) :
    call.current = none ∧ (Statement.locks which how).Fits call.hold ∧
      ∃ first, rest = first ++ [.readsAgain] ∧ ∀ s ∈ first, s.Fits call.hold := by
  rcases fine.order with ⟨current, first, is, fits⟩ | ⟨done, _⟩
  · rw [todo] at is
    cases first with
    | nil => simp at is
    | cons s first =>
      simp only [List.cons_append, List.cons.injEq] at is
      obtain ⟨rfl, rfl⟩ := is
      exact ⟨current, fits _ List.mem_cons_self, first, rfl, fun s m => fits s (List.mem_cons_of_mem _ m)⟩
  · rw [todo] at done; cases done

private theorem mem_are {call : Call} {ids : List Nat} {read : Row → Option Tx} {what : Verdict} {h : Nat} :
    h ∈ call.left.filter (fun h => call.verdict ids (viewOf read ids h) h = what) ↔
      h ∈ call.left ∧ call.verdict ids (viewOf read ids h) h = what := by
  simp [List.mem_filter]

private theorem ours_fine {rules : Rules} {ids : List Nat} {me : Tx} {w w' : World} {e : Event}
    (code : rules.code = Hold.code) (snapshot : rules.oneSnapshot = true)
    (fine : w.Fine ids me) (step : w.ours rules ids me e = some w') : w'.Fine ids me := by
  -- A step that changes only the call.
  have goesOn : ∀ {call new : Call} {w' : World}, w.mine.call = some call → w'.used = w.used →
      w'.mine = { w.mine with call := some new } → w'.pending = w.pending → w'.Base → Frame me w w' →
      (call.Fine w ids me → new.Fine w' ids me) → new.left = call.left → w'.Fine ids me := by
    intro call new w' is used mine pending base frame next left
    refine ⟨base, by rw [mine]; exact fine.read, fun busy h hold m => ?_, fun c isNew => ?_,
      fun busy rests r what => ?_⟩
    · rw [used] at busy; rw [mine] at m ⊢
      exact (fine.held busy h hold m).next fine.base frame
    · rw [mine] at isNew ⊢
      cases isNew
      have ⟨busy, callFine, apart, rests⟩ := fine.call call is
      exact ⟨by rw [used]; exact busy, next callFine, by rw [left]; exact apart, rests⟩
    · rw [used] at busy; rw [mine] at rests; rw [pending]
      exact fine.rests busy rests r what
  have sameBase : ∀ {mine : Mine}, ({ w with mine } : World).Base :=
    ⟨fine.base.apart, fine.base.owned, fine.base.added⟩
  cases e with
  | reads =>
    simp only [World.ours] at step
    split at step <;> cases step
    rename_i can
    refine ⟨sameBase, rfl, fun _ h hold m => ?_, fun call is => ?_, fine.rests⟩
    · simp [can.2] at m
    · have : w.mine.call = some call := is
      simp [this] at can
  | readsData | readsVersions => simp [World.ours, snapshot] at step
  | begins hold torrents =>
    simp only [World.ours] at step
    split at step <;> cases step
    rename_i can
    obtain ⟨busy, _, rests, apart⟩ := can
    refine ⟨sameBase, fine.read, fun busy h hold' m => ?_, fun call is => ?_, fine.rests⟩
    · have keeps := fine.held busy h hold' m
      exact ⟨keeps.there, keeps.same, keeps.secured⟩
    cases is
    refine ⟨busy, ⟨by simp only [code], fun r v l => (by cases l), .inl ⟨rfl, ?_⟩, fun rows v => (by cases v)⟩, ?_,
      show w.mine.works = false by simpa using rests⟩
    · simp only [code]; exact code_fits hold
    · intro h m hold' held
      have := List.all_eq_true.1 (List.all_eq_true.1 apart h m) _ held
      simp at this
  | starts =>
    simp only [World.ours] at step
    split at step
    case h_2 => cases step
    rename_i call is
    split at step <;> cases step
    rename_i which how rest todo visiting
    refine goesOn is rfl rfl rfl sameBase (same_frame rfl fun _ _ => id) (fun callFine => ?_) rfl
    exact ⟨callFine.code, callFine.locked, callFine.order, fun rows v => by
      cases v; exact ⟨which, how, rest, todo, fun x m => (mem_finds m).2⟩⟩
  | gets =>
    simp only [World.ours] at step
    split at step
    case h_2 => cases step
    rename_i call is
    split at step
    case h_2 => cases step
    rename_i which how rest r seen rows todo visiting
    split at step
    case h_2 => cases step
    rename_i now here
    split at step <;> cases step
    rename_i free
    refine goesOn is rfl rfl rfl ?_ (same_frame rfl fun _ _ l => mem_lock.2 (.inr l)) (fun callFine => ?_) rfl
    · have := fine.base.lock free
      exact ⟨this.apart, this.owned, this.added⟩
    · have ⟨current, fits, _⟩ := callFine.locking todo
      have ⟨which', how', rest', todo', parts⟩ := callFine.visiting _ visiting
      rw [todo] at todo'; cases todo'
      refine ⟨callFine.code, fun x v locked => ?_, ?_, fun rows' v => by
        cases v; exact ⟨which, how, rest, todo, fun x m => parts x (List.mem_cons_of_mem _ m)⟩⟩
      · by_cases h : x = r
        · subst h
          have locked := (put_same call.locked x (some now)).symm.trans locked
          cases locked
          refine ⟨here, how, mem_lock.2 (.inl ⟨rfl, rfl, rfl⟩), fits.1, fun torrent => fits.2 ?_⟩
          have := parts _ List.mem_cons_self
          simp only [torrent] at this
          cases which <;> simp [Which.parts] at this ⊢
        · have ⟨same, s, lock, strong⟩ := callFine.locked x v ((put_other _ _ h).symm.trans locked)
          exact ⟨same, s, mem_lock.2 (.inr lock), strong⟩
      · rcases callFine.order with order | ⟨done, _⟩
        · exact .inl order
        · rw [todo] at done; cases done
  | passes =>
    simp only [World.ours] at step
    split at step
    case h_2 => cases step
    rename_i call is
    split at step
    case h_2 => cases step
    rename_i which how rest r seen rows todo visiting
    split at step <;> cases step
    refine goesOn is rfl rfl rfl sameBase (same_frame rfl fun _ _ => id) (fun callFine => ?_) rfl
    have ⟨which', how', rest', todo', parts⟩ := callFine.visiting _ visiting
    exact ⟨callFine.code, callFine.locked, callFine.order, fun rows' v => by
      cases v; exact ⟨which', how', rest', todo', fun x m => parts x (List.mem_cons_of_mem _ m)⟩⟩
  | finishes =>
    simp only [World.ours] at step
    split at step
    case h_2 => cases step
    rename_i call is
    split at step <;> cases step
    rename_i which how rest todo visiting
    refine goesOn is rfl rfl rfl sameBase (same_frame rfl fun _ _ => id) (fun callFine => ?_) rfl
    have ⟨current, _, first, order⟩ := callFine.locking todo
    exact ⟨callFine.code, callFine.locked, .inl ⟨current, first, order⟩, fun rows' v => by cases v⟩
  | readsAgain =>
    simp only [World.ours] at step
    split at step
    case h_2 => cases step
    rename_i call is
    split at step <;> cases step
    rename_i rest todo
    refine goesOn is rfl rfl rfl sameBase (same_frame rfl fun _ _ => id) (fun callFine => ?_) rfl
    refine ⟨callFine.code, callFine.locked, .inr ⟨?_, w.rows, rfl, fun h p _ _ absent => absent⟩, fun rows' v => ?_⟩
    · rcases callFine.order with ⟨_, first, is, fits⟩ | ⟨done, _⟩
      · rw [todo] at is
        cases first with
        | nil => simpa using is
        | cons s first =>
          simp only [List.cons_append, List.cons.injEq] at is
          have := fits s List.mem_cons_self
          rw [← is.1] at this
          exact this.elim
      · rw [todo] at done; cases done
    · have ⟨_, _, _, todo', _⟩ := callFine.visiting _ v
      rw [todo] at todo'; cases todo'
  | compares =>
    simp only [World.ours] at step
    split at step
    case h_2 => cases step
    rename_i call is
    split at step
    case isFalse => cases step
    rename_i done
    split at step <;> cases step
    · refine ⟨sameBase, fine.read, fun busy h hold m => ?_, fun c is => (by cases is), fine.rests⟩
      rcases List.mem_append.1 m with m | m
      · obtain ⟨g, mem, eq⟩ := List.mem_map.1 m
        cases eq
        have := unchanged_keeps (rows := w.mine.read) (fine.call call is).2.1 done (mem_are.1 mem).2
        rw [fine.read] at this
        exact ⟨this.there, this.same, this.secured⟩
      · have := fine.held busy h hold m
        exact ⟨this.there, this.same, this.secured⟩
    · have ⟨busy, callFine, apart, rests⟩ := fine.call call is
      have others : ∀ {r u s}, u ≠ me → (u, s) ∈ w.locks r → (u, s) ∈ (w.letGo me call.left).locks r := by
        intro r u s ne m
        simp only [World.letGo]
        split
        · simpa [List.mem_filter] using ⟨m, ne⟩
        · exact m
      have fewer : ∀ {r x}, x ∈ (w.letGo me call.left).locks r → x ∈ w.locks r := by
        intro r x m
        simp only [World.letGo] at m
        split at m
        · exact (List.mem_filter.1 m).1
        · exact m
      have notMe : ∀ {r u what}, w.pending r = some (u, what) → u ≠ me := fun pend h =>
        fine.rests busy rests _ _ (h ▸ pend)
      refine ⟨⟨fun r t s u s' a b => fine.base.apart r t s u s' (fewer a) (fewer b), fun r t what pend there => ?_,
        fun r t what pend none child => ?_⟩, fine.read, fun _ h hold m => ?_, fun c isNew => ?_, fine.rests⟩
      · exact (fine.base.owned r t what pend there).elim fun s m => ⟨s, others (notMe pend) m.1, m.2⟩
      · exact (fine.base.added r t what pend none child).imp id fun ⟨⟨s, m⟩, owns⟩ =>
          ⟨⟨s, others (notMe pend) m⟩, fun content =>
            (owns content).elim fun s m => ⟨s, others (notMe pend) m.1, m.2⟩⟩
      · have keeps := fine.held busy h hold m
        refine ⟨keeps.there, keeps.same, fun p kept there => ?_⟩
        have ⟨s, lock, strong⟩ := keeps.secured p kept there
        refine ⟨s, ?_, strong⟩
        simp only [World.letGo]
        rw [ite_eq_right fun left => apart h left hold m]
        exact lock
      · split at isNew <;> cases isNew
        refine ⟨busy, ⟨callFine.code, fun r v l => (by cases l), .inl ⟨rfl, ?_⟩, fun rows v => (by cases v)⟩,
          fun h m => apart h (mem_are.1 m).1, rests⟩
        simp only [callFine.code]; exact code_fits call.hold
  | locks | writes | inserts | deletes | commits | rollsBack => cases step

/-! ## The theorems -/

/-- Nobody is at work yet. What is in the tables, and which numbers are taken, is left open. -/
structure World.Fresh (w : World) : Prop where
  pending : ∀ r, w.pending r = none
  locks : ∀ r, w.locks r = []
  mine : w.mine = {}

private theorem fresh_fine {w : World} {ids : List Nat} {me : Tx} (fresh : w.Fresh) : w.Fine ids me where
  base := ⟨fun r t s u s' m => by simp [fresh.locks] at m, fun r t what p => by simp [fresh.pending] at p,
    fun r t what p => by simp [fresh.pending] at p⟩
  read := by simp [fresh.mine]
  held _ h hold m := by simp [fresh.mine] at m
  call c is := by simp [fresh.mine] at is
  rests _ _ r what p := by simp [fresh.pending] at p

/-- A step is somebody else's, what we do with what we hold, or one of `hold_unchanged`. -/
private theorem step_cases {rules : Rules} {ids : List Nat} {me : Tx} {w w' : World} {e : Event}
    (step : w.step rules ids me e = some w') :
    (w.others rules ids e = some w' ∧ e.tx ≠ some me) ∨
    (∃ x, w.others rules ids e = some x ∧ w.mine.call = none ∧ w' = { x with mine := { x.mine with works := true } }) ∨
    w.ours rules ids me e = some w' := by
  simp only [World.step] at step
  split at step
  · exact .inr (.inr step)
  · split at step
    · split at step
      · rename_i free
        obtain ⟨x, others, is⟩ := Option.map_eq_some_iff.1 step
        exact .inr (.inl ⟨x, others, by simpa using free, is.symm⟩)
      · cases step
    · rename_i other
      exact .inl ⟨step, other⟩

private theorem step_fine {ids : List Nat} {me : Tx} {w w' : World} {e : Event} (fine : w.Fine ids me)
    (step : w.step {} ids me e = some w') : w'.Fine ids me := by
  rcases step_cases step with ⟨others, other⟩ | ⟨x, others, free, rfl⟩ | ours
  · exact others_fine rfl fine others other
  · exact works_fine rfl fine others free
  · exact ours_fine rfl rfl fine ours

/-- What each step keeps is true after any number of them. -/
private theorem run_keeps {rules : Rules} {ids : List Nat} {me : Tx} {P : World → Prop}
    (each : ∀ {w w' e}, P w → w.step rules ids me e = some w' → P w') :
    ∀ {events w w'}, P w → w.run rules ids me events = some w' → P w'
  | [], _, _, p, run => by cases run; exact p
  | e :: events, w, w', p, run => by
    simp only [World.run, List.foldlM_cons, Option.bind_eq_bind, Option.bind_eq_some_iff] at run
    obtain ⟨x, step, run⟩ := run
    exact run_keeps each (each p step) run

private theorem run_fine {ids : List Nat} {me : Tx} {start w : World} {events : List Event} (fresh : start.Fresh)
    (run : start.run {} ids me events = some w) : w.Fine ids me :=
  run_keeps step_fine (fresh_fine fresh) run

/-- **A torrent is written only as it was read.** Whatever any number of other transactions do, and whenever: for as
long as our transaction is open, the torrent is there, and its row and its associations are those that were read. To
delete it, that is true for its hint too. -/
theorem a_held_torrent_is_as_it_was_read {ids : List Nat} {me : Tx} {start w : World} {events : List Event}
    (fresh : start.Fresh) (run : start.run {} ids me events = some w) (busy : me ∉ w.used) {h : Nat} {hold : Hold}
    (held : (h, hold) ∈ w.mine.held) :
    w.rows ⟨h, .torrent⟩ ≠ none ∧ w.rows ⟨h, .torrent⟩ = w.mine.data ⟨h, .torrent⟩ ∧
      (∀ i ∈ ids, w.rows ⟨h, .content i⟩ = w.mine.data ⟨h, .content i⟩) ∧
      (hold ≠ .save → w.rows ⟨h, .hint⟩ = w.mine.data ⟨h, .hint⟩) :=
  have keeps := (run_fine fresh run).held busy h hold held
  ⟨keeps.there, keeps.same _ (.inl rfl), fun i m => keeps.same _ (.inr (.inl ⟨i, m, rfl⟩)),
    fun delete => keeps.same _ (.inr (.inr ⟨rfl, delete⟩))⟩

private theorem step_held {rules : Rules} {ids : List Nat} {me : Tx} {w w' : World} {e : Event} {x : Nat × Hold}
    (step : w.step rules ids me e = some w') (m : x ∈ w.mine.held) : x ∈ w'.mine.held := by
  rcases step_cases step with ⟨others, _⟩ | ⟨y, others, _, rfl⟩ | ours
  · rw [others_mine others]; exact m
  · simp only [others_mine others]; exact m
  · cases e <;> simp only [World.ours] at ours <;>
      first
      | cases ours
      | (repeat' split at ours) <;> cases ours <;> first | exact m | exact List.mem_append_right _ m

private theorem step_open {rules : Rules} {ids : List Nat} {me : Tx} {w w' : World} {e : Event}
    (step : w.step rules ids me e = some w') (busy : me ∉ w'.used) : me ∉ w.used ∧ Frame me w w' ∨
      w'.rows = w.rows ∧ w'.used = w.used := by
  rcases step_cases step with ⟨others, _⟩ | ⟨y, others, _, rfl⟩ | ours
  · exact .inl ⟨fun used => busy (others_used others used), others_frame others busy⟩
  · have frame := others_frame others busy
    exact .inl ⟨fun used => busy (others_used (w' := y) others used), ⟨frame.locks, frame.rows⟩⟩
  · right
    cases e <;> simp only [World.ours] at ours <;>
      first | cases ours | (repeat' split at ours) <;> cases ours <;> exact ⟨rfl, rfl⟩

/-- **Nobody adds anything to a torrent that is held to delete it**, so the delete takes nothing with it that came
after the comparison. -/
theorem nobody_adds_to_a_torrent_to_delete {ids : List Nat} {me : Tx} {start w w' : World} {events more : List Event}
    (fresh : start.Fresh) (run : start.run {} ids me events = some w) {h : Nat} {hold : Hold} (delete : hold ≠ .save)
    (held : (h, hold) ∈ w.mine.held) (goesOn : w.run {} ids me more = some w') (busy : me ∉ w'.used) {p : Part}
    (absent : w.rows ⟨h, p⟩ = none) : w'.rows ⟨h, p⟩ = none := by
  have := run_keeps (P := fun w => w.Fine ids me ∧ (h, hold) ∈ w.mine.held ∧ (me ∉ w.used → w.rows ⟨h, p⟩ = none))
    (rules := {}) (ids := ids) (me := me) (fun {w w' e} ⟨fine, held, absent⟩ step => by
      refine ⟨step_fine fine step, step_held step held, fun busy => ?_⟩
      rcases step_open step busy with ⟨before, frame⟩ | ⟨rows, used⟩
      · have keeps := fine.held before h hold held
        have ⟨s, lock, _, update⟩ := keeps.secured _ (.inl rfl) keeps.there
        have absent := absent before
        refine fine.base.staysAway frame (r := ⟨h, p⟩) ?_ lock keeps.there (.inl (update rfl delete)) absent
        rintro (rfl : p = .torrent); exact keeps.there absent
      · rw [rows]; exact absent (used ▸ busy)) ⟨run_fine fresh run, held, fun _ => absent⟩ goesOn
  exact this.2.2 busy

/-- **A row that has been written never gets an old version again,** so equal versions mean that nobody has written
the row in between. Only a row that wasn't there can have come and gone. -/
theorem a_version_never_comes_back {rules : Rules} {ids : List Nat} {me : Tx} {w w' w'' : World}
    {events more : List Event} {r : Row} (known : ∀ v, w.rows r = some v → v ∈ w.used)
    (run : w.run rules ids me events = some w') (goesOn : w'.run rules ids me more = some w'')
    (written : w'.rows r ≠ w.rows r) (again : w''.rows r = w.rows r) : w.rows r = none := by
  have one : ∀ {x y : World} {e}, x.step rules ids me e = some y → (∀ t ∈ x.used, t ∈ y.used) ∧
      (y.rows r = x.rows r ∨ y.rows r = none ∨ ∃ t, t ∉ x.used ∧ y.rows r = some t) := by
    intro x y e step
    have others : ∀ {z}, x.others rules ids e = some z → (∀ t ∈ x.used, t ∈ z.used) ∧
        (z.rows r = x.rows r ∨ z.rows r = none ∨ ∃ t, t ∉ x.used ∧ z.rows r = some t) := fun step =>
      ⟨fun _ => others_used step, (Classical.em _).imp id fun change =>
        have ⟨t, _, new, _, _, is⟩ := others_rows step change
        is.imp id fun is => ⟨t, new, is⟩⟩
    rcases step_cases step with ⟨theirs, _⟩ | ⟨z, theirs, _, rfl⟩ | ours
    · exact others theirs
    · have := others theirs
      exact this
    · cases e <;> simp only [World.ours] at ours <;>
        first | cases ours | (repeat' split at ours) <;> cases ours <;> exact ⟨fun _ => id, .inl rfl⟩
  have since : ∀ {x y : World} {e}, ((∀ t ∈ w.used, t ∈ x.used) ∧ (x.rows r = w.rows r ∨ x.rows r = none ∨
      ∃ t, t ∉ w.used ∧ x.rows r = some t)) → x.step rules ids me e = some y →
      ((∀ t ∈ w.used, t ∈ y.used) ∧ (y.rows r = w.rows r ∨ y.rows r = none ∨
        ∃ t, t ∉ w.used ∧ y.rows r = some t)) := by
    intro x y e ⟨used, is⟩ step
    have ⟨more, now⟩ := one step
    refine ⟨fun t m => more t (used t m), ?_⟩
    rcases now with same | none | ⟨t, new, now⟩
    · rw [same]; exact is
    · exact .inr (.inl none)
    · exact .inr (.inr ⟨t, fun m => new (used t m), now⟩)
  have after : ∀ {x y : World} {e}, ((∀ t ∈ w.used, t ∈ x.used) ∧ (x.rows r = none ∨
      ∃ t, t ∉ w.used ∧ x.rows r = some t)) → x.step rules ids me e = some y →
      ((∀ t ∈ w.used, t ∈ y.used) ∧ (y.rows r = none ∨ ∃ t, t ∉ w.used ∧ y.rows r = some t)) := by
    intro x y e ⟨used, is⟩ step
    have ⟨more, now⟩ := one step
    refine ⟨fun t m => more t (used t m), ?_⟩
    rcases now with same | none | ⟨t, new, now⟩
    · rw [same]; exact is
    · exact .inl none
    · exact .inr ⟨t, fun m => new (used t m), now⟩
  have ⟨used, is⟩ := run_keeps since ⟨fun _ => id, .inl rfl⟩ run
  have ⟨_, is⟩ := run_keeps after ⟨used, is.resolve_left written⟩ goesOn
  rcases is with none | ⟨t, new, is⟩
  · rw [← again]; exact none
  · exact absurd (known t (again ▸ is)) new

/-! ## Each torrent gets an answer -/

/-- What our transaction knows about a torrent when `hold_unchanged` has returned. -/
def World.Answers (w : World) (h : Nat) : Verdict → Prop
  | .unchanged => ∃ hold, (h, hold) ∈ w.mine.held
  | .changed => h ∈ w.mine.changed
  | .gone => h ∈ w.mine.gone

/-- The torrent is in this round, and has no answer yet. -/
private def World.Asks (w : World) (h : Nat) : Prop := ∃ call, w.mine.call = some call ∧ h ∈ call.left

/-- It is asked for, or it has one answer. -/
private def World.One (w : World) (h : Nat) : Prop :=
  (w.Asks h ∧ ∀ what, ¬ w.Answers h what) ∨
    (¬ w.Asks h ∧ ∃ what, w.Answers h what ∧ ∀ other, w.Answers h other → other = what)

private theorem One.of_mine {w w' : World} {h : Nat} (one : w.One h) (held : w'.mine.held = w.mine.held)
    (changed : w'.mine.changed = w.mine.changed) (gone : w'.mine.gone = w.mine.gone)
    (asks : w'.Asks h ↔ w.Asks h) : w'.One h := by
  have : w'.Answers h = w.Answers h := by
    funext what; cases what <;> simp [World.Answers, held, changed, gone]
  simpa only [World.One, asks, this] using one

private theorem step_one {rules : Rules} {ids : List Nat} {me : Tx} {w w' : World} {e : Event} {h : Nat} (one : w.One h)
    (goesOn : ∀ hold torrents, e ≠ .begins hold torrents) (step : w.step rules ids me e = some w') : w'.One h := by
  rcases step_cases step with ⟨others, _⟩ | ⟨y, others, _, rfl⟩ | ours
  · have mine := others_mine others
    exact One.of_mine one (by rw [mine]) (by rw [mine]) (by rw [mine]) (by simp only [World.Asks, mine])
  · have mine := others_mine others
    exact One.of_mine one (by simp only [mine]) (by simp only [mine]) (by simp only [mine]) (by simp only [World.Asks, mine])
  · -- A step that asks for the same torrents.
    have same : ∀ {call new : Call} {locks}, w.mine.call = some call → new.left = call.left →
        World.One { w with locks, mine := { w.mine with call := some new } } h := fun is left =>
      One.of_mine one rfl rfl rfl (by simp [World.Asks, is, left])
    cases e with
    | begins hold torrents => exact absurd rfl (goesOn hold torrents)
    | reads | readsData | readsVersions =>
      simp only [World.ours] at ours
      split at ours <;> cases ours
      exact One.of_mine one rfl rfl rfl Iff.rfl
    | starts | gets | passes | finishes | readsAgain =>
      simp only [World.ours] at ours
      split at ours
      case h_2 => cases ours
      rename_i call is
      (repeat' split at ours) <;> cases ours <;> exact same is rfl
    | locks | writes | inserts | deletes | commits | rollsBack => cases ours
    | compares =>
      simp only [World.ours] at ours
      split at ours
      case h_2 => cases ours
      rename_i call is
      split at ours
      case isFalse => cases ours
      have asks : w.Asks h ↔ h ∈ call.left := by simp [World.Asks, is]
      have mem : ∀ {what}, h ∈ call.left.filter (fun h => call.verdict ids (viewOf w.mine.read ids h) h = what) ↔
          h ∈ call.left ∧ call.verdict ids (viewOf w.mine.read ids h) h = what := mem_are
      -- What it answers afterwards, in a round that is the last, and in one that isn't.
      have last : ∀ what, World.Answers { w with mine := { w.mine with
          call := none
          held := (call.left.filter fun h => call.verdict ids (viewOf w.mine.read ids h) h = .unchanged).map
            (·, call.hold) ++ w.mine.held
          gone := (call.left.filter fun h => call.verdict ids (viewOf w.mine.read ids h) h = .gone) ++ w.mine.gone } }
          h what ↔ (what ≠ .changed ∧ h ∈ call.left ∧ call.verdict ids (viewOf w.mine.read ids h) h = what) ∨
            w.Answers h what := by
        intro what
        cases what with
        | unchanged =>
          simp only [World.Answers, List.mem_append, List.mem_map, Prod.mk.injEq]
          constructor
          · rintro ⟨hold, ⟨g, m, rfl, _⟩ | m⟩
            · exact .inl ⟨by simp, mem.1 m⟩
            · exact .inr ⟨hold, m⟩
          · rintro (⟨_, m⟩ | ⟨hold, m⟩)
            · exact ⟨call.hold, .inl ⟨h, mem.2 m, rfl, rfl⟩⟩
            · exact ⟨hold, .inr m⟩
        | changed => simp [World.Answers]
        | gone => simp only [World.Answers, List.mem_append, mem]; simp
      have between : ∀ {locks new} what, World.Answers { w with locks, mine := { w.mine with
          call := new
          changed := (call.left.filter fun h => call.verdict ids (viewOf w.mine.read ids h) h = .changed) ++ w.mine.changed
          gone := (call.left.filter fun h => call.verdict ids (viewOf w.mine.read ids h) h = .gone) ++ w.mine.gone } }
          h what ↔ (what ≠ .unchanged ∧ h ∈ call.left ∧ call.verdict ids (viewOf w.mine.read ids h) h = what) ∨
            w.Answers h what := by
        intro _ _ what
        cases what <;> simp only [World.Answers, List.mem_append, mem] <;> simp
      split at ours <;> cases ours
      · rename_i none
        have settled : h ∈ call.left → call.verdict ids (viewOf w.mine.read ids h) h ≠ .changed := fun left is => by
          have := mem.2 ⟨left, is⟩
          rw [none] at this; cases this
        refine .inr ⟨by simp [World.Asks], ?_⟩
        rcases one with ⟨asked, no⟩ | ⟨asked, what, is, only⟩
        · have left := asks.1 asked
          refine ⟨call.verdict ids (viewOf w.mine.read ids h) h, (last _).2 (.inl ⟨settled left, left, rfl⟩),
            fun other a => ?_⟩
          rcases (last _).1 a with ⟨_, _, is⟩ | is
          · exact is.symm
          · exact absurd is (no other)
        · refine ⟨what, (last _).2 (.inr is), fun other a => ?_⟩
          rcases (last _).1 a with ⟨_, left, _⟩ | is
          · exact absurd (asks.2 left) asked
          · exact only other is
      · rcases one with ⟨asked, no⟩ | ⟨asked, what, is, only⟩
        · have left := asks.1 asked
          by_cases verdict : call.verdict ids (viewOf w.mine.read ids h) h = .unchanged
          · have some := List.ne_nil_of_mem (mem.2 ⟨left, verdict⟩)
            refine .inl ⟨⟨_, ite_eq_right some, mem.2 ⟨left, verdict⟩⟩, fun what a => ?_⟩
            rcases (between _).1 a with ⟨ne, _, is⟩ | is
            · exact ne (is.symm.trans verdict)
            · exact no what is
          · refine .inr ⟨fun ⟨_, is, m⟩ => ?_, call.verdict ids (viewOf w.mine.read ids h) h,
              (between _).2 (.inl ⟨verdict, left, rfl⟩), fun other a => ?_⟩
            · simp only at is
              split at is <;> cases is
              exact verdict (mem.1 m).2
            · rcases (between _).1 a with ⟨_, _, is⟩ | is
              · exact is.symm
              · exact absurd is (no other)
        · refine .inr ⟨fun ⟨_, is, m⟩ => ?_, what, (between _).2 (.inr is), fun other a => ?_⟩
          · simp only at is
            split at is <;> cases is
            exact asked (asks.2 (mem.1 m).1)
          · rcases (between _).1 a with ⟨_, left, _⟩ | is
            · exact absurd (asks.2 left) asked
            · exact only other is

/-- **Each torrent gets exactly one answer** when `hold_unchanged` returns: unchanged, changed or gone. -/
theorem each_torrent_gets_one_answer {rules : Rules} {ids : List Nat} {me : Tx} {w w' w'' : World} {hold : Hold}
    {torrents : List Nat} {events : List Event} (begins : w.step rules ids me (.begins hold torrents) = some w')
    (run : w'.run rules ids me events = some w'') (once : ∀ e ∈ events, ∀ hold torrents, e ≠ .begins hold torrents)
    (returned : w''.mine.call = none) {h : Nat} (asked : h ∈ torrents) (new : ∀ what, ¬ w.Answers h what) :
    ∃ what, w''.Answers h what ∧ ∀ other, w''.Answers h other → other = what := by
  have first : w'.One h := by
    rcases step_cases begins with ⟨others, _⟩ | ⟨y, others, _⟩ | ours
    · cases others
    · cases others
    · simp only [World.ours] at ours
      split at ours <;> cases ours
      exact .inl ⟨⟨_, rfl, asked⟩, fun what => by have := new what; cases what <;> exact this⟩
  have all : ∀ {events : List Event} {x y : World},
      (∀ e ∈ events, ∀ hold torrents, e ≠ .begins hold torrents) → x.One h →
      x.run rules ids me events = some y → y.One h := by
    intro events
    induction events with
    | nil => intro x y _ one run; cases run; exact one
    | cons e events ih =>
      intro x y once one run
      simp only [World.run, List.foldlM_cons, Option.bind_eq_bind, Option.bind_eq_some_iff] at run
      obtain ⟨z, step, run⟩ := run
      exact ih (fun e m => once e (List.mem_cons_of_mem _ m)) (step_one one (once e List.mem_cons_self) step) run
  rcases all once first run with ⟨⟨call, is, _⟩, _⟩ | ⟨_, one⟩
  · rw [returned] at is; cases is
  · exact one

/-- **The rounds come to an end:** each one that isn't the last is followed by one with fewer torrents. -/
theorem each_round_has_fewer_torrents {rules : Rules} {ids : List Nat} {me : Tx} {w w' : World} {call next : Call}
    (is : w.mine.call = some call) (step : w.step rules ids me .compares = some w') (again : w'.mine.call = some next) :
    next.left.length < call.left.length := by
  rcases step_cases step with ⟨others, _⟩ | ⟨y, others, _⟩ | ours
  · cases others
  · cases others
  · simp only [World.ours, is] at ours
    split at ours
    case isFalse => cases ours
    split at ours <;> cases ours
    · cases again
    · rename_i some
      simp only at again
      split at again <;> cases again
      have ⟨h, m⟩ := List.exists_mem_of_ne_nil _ some
      have ⟨left, verdict⟩ := mem_are.1 m
      refine List.length_filter_lt_length_iff_exists.2 ⟨h, left, ?_⟩
      simp [verdict]

/-! ## A torrent that nobody touches -/

/-- The torrent that a statement is about. The end of a transaction is about all that it has touched. -/
def Event.torrent : Event → Option Nat
  | .locks _ r _ | .writes _ r | .inserts _ r | .deletes _ r => some r.torrent
  | _ => none

private theorem others_elsewhere {rules : Rules} {ids : List Nat} {w w' : World} {e : Event} {r : Row}
    (step : w.others rules ids e = some w') (elsewhere : e.torrent ≠ some r.torrent) (idle : w.pending r = none) :
    w'.rows r = w.rows r ∧ w'.pending r = none ∧ ∀ x ∈ w'.locks r, x ∈ w.locks r := by
  have ne : ∀ {x : Row}, x.torrent ≠ r.torrent → r ≠ x := fun h eq => h (eq ▸ rfl)
  cases e with
  | commits t | rollsBack t =>
    simp only [World.others] at step
    split at step <;> cases step
    exact ⟨by simp [World.end, idle], by simp [World.end, idle], fun x m => (List.mem_filter.1 m).1⟩
  | locks t x how =>
    simp only [World.others] at step
    split at step <;> cases step
    have other := ne fun h => elsewhere (congrArg some h)
    exact ⟨rfl, idle, fun l m => (mem_lock (s := l.2).1 m).elim (fun h => absurd h.1 other) id⟩
  | writes t x =>
    simp only [World.others] at step
    split at step <;> cases step
    have other := ne fun h => elsewhere (congrArg some h)
    exact ⟨rfl, (put_other _ _ other).trans idle,
        fun l m => (mem_lock (s := l.2).1 m).elim (fun h => absurd h.1 other) id⟩
  | inserts t x =>
    simp only [World.others] at step
    have away : x.torrent ≠ r.torrent := fun h => elsewhere (congrArg some h)
    have other := ne away
    have parent : r ≠ ⟨x.torrent, .torrent⟩ := ne away
    (repeat' split at step) <;> cases step
    · exact ⟨rfl, (put_other _ _ other).trans idle, fun _ => id⟩
    · exact ⟨rfl, (put_other _ _ other).trans idle, fun _ => id⟩
    · exact ⟨rfl, (put_other _ _ other).trans idle,
        fun l m => (mem_lock (s := l.2).1 m).elim (fun h => absurd h.1 parent) id⟩
  | deletes t x =>
    simp only [World.others] at step
    have away : x.torrent ≠ r.torrent := fun h => elsewhere (congrArg some h)
    have other := ne away
    have none : r ∉ x :: children ids x.torrent := by
      intro m
      rcases List.mem_cons.1 m with m | m
      · exact other m
      · simp only [children, List.mem_cons, List.mem_flatMap, List.not_mem_nil, or_false] at m
        rcases m with rfl | ⟨i, _, rfl | rfl⟩ <;> exact away rfl
    (repeat' split at step) <;> cases step
    · exact ⟨rfl, by simp only [none, ite_false]; exact idle, fun l m => by simpa only [none, ite_false] using m⟩
    · exact ⟨rfl, (put_other _ _ other).trans idle,
        fun l m => (mem_lock (s := l.2).1 m).elim (fun h => absurd h.1 other) id⟩
  | reads | readsData | readsVersions | begins _ _ | starts | gets | passes | finishes | readsAgain | compares =>
    cases step

/-- How far a call has come with a torrent that nobody touches. -/
private structure Call.Gets (call : Call) (ids : List Nat) (h : Nat) (rows : Row → Option Tx) : Prop where
  /-- A locking statement that is over has locked all there is. -/
  got : ∀ which, call.code.lockOf which = true → (∃ how, .locks which how ∈ call.todo) ∨
    ∀ p ∈ which.parts ids, rows ⟨h, p⟩ ≠ none → call.locked ⟨h, p⟩ ≠ none
  /-- One that is at work has locked all there is, or will come to it. -/
  visiting : ∀ list, call.visiting = some list → (∀ x ∈ list, x.1.torrent = h → rows x.1 = some x.2) ∧
    ∀ which how rest, call.todo = .locks which how :: rest → ∀ p ∈ which.parts ids, rows ⟨h, p⟩ ≠ none →
      call.locked ⟨h, p⟩ ≠ none ∨ ∃ v, (⟨h, p⟩, v) ∈ list
  current : ∀ seen, call.current = some seen → ∀ p, seen ⟨h, p⟩ = rows ⟨h, p⟩

/-- Nobody else has touched the torrent since it was read. -/
private structure World.Quiet (w : World) (ids : List Nat) (me : Tx) (h : Nat) (rows : Row → Option Tx) : Prop where
  fine : w.Fine ids me
  there : rows ⟨h, .torrent⟩ ≠ none
  same : ∀ p, w.rows ⟨h, p⟩ = rows ⟨h, p⟩
  read : ∀ p, w.mine.read ⟨h, p⟩ = rows ⟨h, p⟩
  pending : ∀ p, w.pending ⟨h, p⟩ = none
  locks : ∀ p, ∀ x ∈ w.locks ⟨h, p⟩, x.1 = me
  call : ∀ call, w.mine.call = some call → h ∈ call.left → call.Gets ids h rows
  answers : h ∉ w.mine.changed ∧ h ∉ w.mine.gone

private theorem first_gets {hold : Hold} {ids : List Nat} {left : List Nat} {h : Nat} {rows : Row → Option Tx} :
    ({ hold, code := hold.code, left, todo := hold.code.statements } : Call).Gets ids h rows where
  got which locks := .inl (by
    simp only [Code.lockOf, List.any_eq_true] at locks
    obtain ⟨s, m, is⟩ := locks
    cases s with
    | readsAgain => cases is
    | locks w how => simp only [beq_iff_eq] at is; exact ⟨how, is ▸ m⟩)
  visiting _ v := by cases v
  current _ c := by cases c

/-- Then the torrent isn't changed, and it isn't gone. -/
private theorem quiet_verdict {w : World} {ids : List Nat} {me : Tx} {h : Nat} {rows : Row → Option Tx} {call : Call}
    (quiet : w.Quiet ids me h rows) (is : w.mine.call = some call) (left : h ∈ call.left) (done : call.todo = []) :
    call.verdict ids (viewOf w.mine.read ids h) h = .unchanged := by
  have ⟨_, fine, _⟩ := quiet.fine.call call is
  have gets := quiet.call call is left
  rcases fine.order with ⟨_, first, todo, _⟩ | ⟨_, seen, current, _⟩
  · simp [done] at todo
  · have same := gets.current seen current
    have locked : ∀ which, call.code.lockOf which = true → ∀ p ∈ which.parts ids,
        call.locked ⟨h, p⟩ = seen ⟨h, p⟩ := by
      intro which locks p m
      rcases gets.got which locks with ⟨how, todo⟩ | got
      · rw [done] at todo; cases todo
      · rw [same]
        cases e : call.locked ⟨h, p⟩ with
        | some v => rw [← quiet.same]; exact (fine.locked _ v e).1.symm
        | none => exact (Classical.byContradiction fun there => got p m (Ne.symm there) e)
    have equal : call.lockedView ids (viewOf seen ids h) h = viewOf seen ids h := by
      simp only [Call.lockedView, viewOf, View.mk.injEq]
      refine ⟨?_, ?_, ?_⟩ <;> split <;> rename_i locks
      · exact locked _ locks _ (by simp [Which.parts])
      · rfl
      · exact locked _ locks _ (by simp [Which.parts])
      · rfl
      · exact List.map_inj_left.2 fun i m => locked _ locks _ (List.mem_map_of_mem m)
      · rfl
    have read : viewOf seen ids h = viewOf w.mine.read ids h := by simp [viewOf, same, quiet.read]
    simp only [Call.verdict, current]
    rw [ite_eq_right (by simp only [viewOf, same]; exact quiet.there), ite_eq_left ⟨read, fun _ => equal⟩]

private theorem step_quiet {ids : List Nat} {me : Tx} {h : Nat} {rows : Row → Option Tx} {w w' : World} {e : Event}
    (quiet : w.Quiet ids me h rows) (elsewhere : e.torrent ≠ some h) (step : w.step {} ids me e = some w') :
    w'.Quiet ids me h rows := by
  have fine := step_fine quiet.fine step
  rcases step_cases step with ⟨others, _⟩ | ⟨y, others, free, rfl⟩ | ours
  · have mine := others_mine others
    have at_ := fun p => others_elsewhere (r := ⟨h, p⟩) others elsewhere (quiet.pending p)
    exact ⟨fine, quiet.there, fun p => (at_ p).1.trans (quiet.same p), by rw [mine]; exact quiet.read, fun p => (at_ p).2.1,
      fun p x m => quiet.locks p x ((at_ p).2.2 x m), by rw [mine]; exact quiet.call, by rw [mine]; exact quiet.answers⟩
  · have mine := others_mine others
    have at_ := fun p => others_elsewhere (r := ⟨h, p⟩) others elsewhere (quiet.pending p)
    exact ⟨fine, quiet.there, fun p => (at_ p).1.trans (quiet.same p), by simp only [mine]; exact quiet.read,
      fun p => (at_ p).2.1, fun p x m => quiet.locks p x ((at_ p).2.2 x m), by simp only [mine]; exact quiet.call,
      by simp only [mine]; exact quiet.answers⟩
  · -- A step that changes only the call.
    have goesOn : ∀ {call new : Call}, w.mine.call = some call → w' = w.withCall (some new) →
        new.left = call.left → (h ∈ call.left → call.Gets ids h rows → new.Gets ids h rows) →
        w'.Quiet ids me h rows := by
      intro call new is eq left next
      subst eq
      exact ⟨fine, quiet.there, quiet.same, quiet.read, quiet.pending, quiet.locks, fun c isNew m => by
        cases isNew; rw [left] at m; exact next m (quiet.call call is m), quiet.answers⟩
    cases e with
    | locks | writes | inserts | deletes | commits | rollsBack => cases ours
    | reads =>
      simp only [World.ours] at ours
      split at ours <;> cases ours
      rename_i can
      exact ⟨fine, quiet.there, quiet.same, quiet.same, quiet.pending, quiet.locks, quiet.call, quiet.answers⟩
    | readsData | readsVersions => simp [World.ours] at ours
    | begins hold torrents =>
      simp only [World.ours] at ours
      split at ours <;> cases ours
      exact ⟨fine, quiet.there, quiet.same, quiet.read, quiet.pending, quiet.locks,
        fun c is _ => (by cases is; exact first_gets), quiet.answers⟩
    | starts =>
      simp only [World.ours] at ours
      split at ours
      case h_2 => cases ours
      rename_i call is
      split at ours <;> cases ours
      rename_i which how rest todo visiting
      refine goesOn is rfl rfl fun left gets => ⟨gets.got, fun list v => ?_, gets.current⟩
      cases v
      refine ⟨fun x m eq => ?_, fun which' how' rest' todo' p m there => .inr ?_⟩
      · simp only [World.finds, List.mem_flatMap, List.mem_filterMap, Option.map_eq_some_iff] at m
        obtain ⟨g, _, p, _, v, here, rfl⟩ := m
        cases eq
        exact (quiet.same p).symm.trans here
      · simp only [todo] at todo'
        cases todo'
        cases here : rows ⟨h, p⟩ with
        | none => exact absurd here there
        | some v =>
          refine ⟨v, ?_⟩
          simp only [World.finds, List.mem_flatMap, List.mem_filterMap, Option.map_eq_some_iff]
          exact ⟨h, left, p, m, v, (quiet.same p).trans here, rfl⟩
    | gets =>
      simp only [World.ours] at ours
      split at ours
      case h_2 => cases ours
      rename_i call is
      split at ours
      case h_2 => cases ours
      rename_i which how rest r seen list todo visiting
      split at ours
      case h_2 => cases ours
      rename_i now here
      split at ours <;> cases ours
      have more : ∀ {x}, call.locked x ≠ none → put call.locked r (some now) x ≠ none := by
        intro x locked
        by_cases eq : x = r
        · subst eq; simp [put_same]
        · rwa [put_other _ _ eq]
      refine ⟨fine, quiet.there, quiet.same, quiet.read, quiet.pending, fun p x m => ?_,
        fun c isNew left => ?_, quiet.answers⟩
      · rcases mem_lock (s := x.2).1 m with ⟨_, eq, _⟩ | m
        · exact eq
        · exact quiet.locks p x m
      · cases isNew
        have gets := quiet.call call is left
        have ⟨listed, comes⟩ := gets.visiting _ visiting
        refine ⟨fun w' locks => (gets.got w' locks).imp id fun got p m there => more (got p m there),
          fun l v => ?_, gets.current⟩
        cases v
        refine ⟨fun x m => listed x (List.mem_cons_of_mem _ m), fun which' how' rest' todo' p m there => ?_⟩
        rcases comes which' how' rest' todo' p m there with locked | ⟨v, m⟩
        · exact .inl (more locked)
        · rcases List.mem_cons.1 m with eq | m
          · cases eq; exact .inl (by simp [put_same])
          · exact .inr ⟨v, m⟩
    | passes =>
      simp only [World.ours] at ours
      split at ours
      case h_2 => cases ours
      rename_i call is
      split at ours
      case h_2 => cases ours
      rename_i which how rest r seen list todo visiting
      split at ours <;> cases ours
      rename_i why
      refine goesOn is rfl rfl fun left gets => ⟨gets.got, fun l v => ?_, gets.current⟩
      cases v
      have ⟨listed, comes⟩ := gets.visiting _ visiting
      refine ⟨fun x m => listed x (List.mem_cons_of_mem _ m), fun which' how' rest' todo' p m there => ?_⟩
      refine (comes which' how' rest' todo' p m there).imp id fun ⟨v, m⟩ => ?_
      rcases List.mem_cons.1 m with eq | m
      · -- It has no reason to pass this one over.
        cases eq
        exfalso
        rcases why with changed | ⟨_, busy⟩
        · exact changed ((quiet.same p).trans (listed _ List.mem_cons_self rfl))
        · have free : w.isFree me ⟨h, p⟩ how = true := isFree_iff.2 fun u s m => .inl (quiet.locks p (u, s) m)
          rw [free] at busy; cases busy
      · exact ⟨v, m⟩
    | finishes =>
      simp only [World.ours] at ours
      split at ours
      case h_2 => cases ours
      rename_i call is
      split at ours <;> cases ours
      rename_i which how rest todo visiting
      refine goesOn is rfl rfl fun left gets => ⟨fun which' locks => ?_, fun l v => (by cases v), gets.current⟩
      rcases gets.got which' locks with ⟨how', m⟩ | got
      · rw [todo] at m
        rcases List.mem_cons.1 m with eq | m
        · cases eq
          refine .inr fun p m there => ?_
          rcases (gets.visiting _ visiting).2 _ _ _ todo p m there with locked | ⟨_, m⟩
          · exact locked
          · cases m
        · exact .inl ⟨how', m⟩
      · exact .inr got
    | readsAgain =>
      simp only [World.ours] at ours
      split at ours
      case h_2 => cases ours
      rename_i call is
      split at ours <;> cases ours
      rename_i rest todo
      have ⟨_, callFine, _⟩ := quiet.fine.call call is
      refine goesOn is rfl rfl fun left gets => ⟨fun which' locks => ?_, fun l v => ?_,
        fun seen now => by cases now; exact quiet.same⟩
      · refine (gets.got which' locks).imp (fun ⟨how', m⟩ => ⟨how', ?_⟩) id
        rw [todo] at m
        rcases List.mem_cons.1 m with eq | m
        · cases eq
        · exact m
      · have ⟨_, _, _, todo', _⟩ := callFine.visiting _ v
        rw [todo] at todo'; cases todo'
    | compares =>
      simp only [World.ours] at ours
      split at ours
      case h_2 => cases ours
      rename_i call is
      split at ours
      case isFalse => cases ours
      rename_i done
      have ⟨_, callFine, _⟩ := quiet.fine.call call is
      have not : ∀ {what}, what ≠ .unchanged →
          h ∉ call.left.filter fun h => call.verdict ids (viewOf w.mine.read ids h) h = what := by
        intro what ne m
        have ⟨left, verdict⟩ := mem_are.1 m
        exact ne (verdict.symm.trans (quiet_verdict quiet is left done))
      have or : ∀ {a b : List Nat}, h ∉ a → h ∉ b → h ∉ a ++ b := fun a b m => (List.mem_append.1 m).elim a b
      split at ours <;> cases ours
      · exact ⟨fine, quiet.there, quiet.same, quiet.read, quiet.pending, quiet.locks, fun c isNew => (by cases isNew),
          quiet.answers.1, or (not (by simp)) quiet.answers.2⟩
      · refine ⟨fine, quiet.there, quiet.same, quiet.read, quiet.pending, fun p x m => ?_, fun c isNew _ => ?_,
          or (not (by simp)) quiet.answers.1, or (not (by simp)) quiet.answers.2⟩
        · simp only [World.letGo] at m
          split at m
          · exact quiet.locks p x (List.mem_filter.1 m).1
          · exact quiet.locks p x m
        · simp only at isNew
          split at isNew <;> cases isNew
          simp only [callFine.code]
          exact first_gets

/-- **A torrent that nobody else touches after it was read is unchanged,** whatever happens to all others. So it isn't
an answer to call everything changed. -/
theorem a_torrent_that_nobody_touches_is_unchanged {ids : List Nat} {me : Tx} {start read asked begun w : World}
    {hold : Hold} {torrents : List Nat} {before during : List Event} {h : Nat} (fresh : start.Fresh)
    (reads : start.step {} ids me .reads = some read) (there : start.rows ⟨h, .torrent⟩ ≠ none)
    (first : read.run {} ids me before = some asked) (begins : asked.step {} ids me (.begins hold torrents) = some begun)
    (then_ : begun.run {} ids me during = some w) (once : ∀ e ∈ during, ∀ hold torrents, e ≠ .begins hold torrents)
    (untouched : ∀ e ∈ before ++ during, e.torrent ≠ some h) (isAsked : h ∈ torrents) (returned : w.mine.call = none) :
    ∃ hold, (h, hold) ∈ w.mine.held := by
  have all : ∀ {events : List Event} {x y : World}, (∀ e ∈ events, e.torrent ≠ some h) →
      x.Quiet ids me h start.rows →
      x.run {} ids me events = some y → y.Quiet ids me h start.rows := by
    intro events
    induction events with
    | nil => intro x y _ quiet run; cases run; exact quiet
    | cons e events ih =>
      intro x y away quiet run
      simp only [World.run, List.foldlM_cons, Option.bind_eq_bind, Option.bind_eq_some_iff] at run
      obtain ⟨z, step, run⟩ := run
      exact ih (fun e m => away e (List.mem_cons_of_mem _ m)) (step_quiet quiet (away e List.mem_cons_self) step) run
  have quiet : read.Quiet ids me h start.rows := by
    have fine := step_fine (fresh_fine fresh) reads
    rcases step_cases reads with ⟨others, _⟩ | ⟨y, others, _⟩ | ours
    · cases others
    · cases others
    · simp only [World.ours] at ours
      split at ours <;> cases ours
      exact ⟨fine, there, fun _ => rfl, fun _ => rfl, fun p => fresh.pending _, fun p x m => by simp [fresh.locks] at m,
        fun c is => by simp [fresh.mine] at is, by simp [fresh.mine]⟩
  have quiet := all (fun e m => untouched e (List.mem_append_left _ m)) quiet first
  have ended := all (fun e m => untouched e (List.mem_append_right _ m))
    (step_quiet quiet (by simp [Event.torrent]) begins) then_
  have ⟨what, answer, _⟩ := each_torrent_gets_one_answer begins then_ once returned isAsked fun what answer => by
    cases what with
    | changed => exact quiet.answers.1 answer
    | gone => exact quiet.answers.2 answer
    | unchanged =>
      obtain ⟨hold', m⟩ := answer
      rcases step_cases begins with ⟨others, _⟩ | ⟨y, others, _⟩ | ours
      · cases others
      · cases others
      · simp only [World.ours] at ours
        split at ours <;> cases ours
        rename_i can
        have := List.all_eq_true.1 (List.all_eq_true.1 can.2.2.2 h isAsked) _ m
        simp at this
  cases what with
  | unchanged => exact answer
  | changed => exact absurd answer ended.answers.1
  | gone => exact absurd answer ended.answers.2

/-! ## What each rule is for -/

/-- A table with these rows, and nobody at work. -/
def World.at (rows : List (Row × Tx)) : World where
  rows := fun r => (rows.find? (·.1 = r)).map (·.2)
  pending := fun _ => none
  locks := fun _ => []
  used := rows.map (·.2)
  mine := {}

def torrent (h : Nat) : Row := ⟨h, .torrent⟩
def hint (h : Nat) : Row := ⟨h, .hint⟩
def content (h i : Nat) : Row := ⟨h, .content i⟩

/-- A torrent with one association, written by transaction 1. Ours is 100. -/
def oneTorrent : World := .at [(torrent 7, 1), (content 7 1, 1)]

/-- After these events, our transaction holds the torrents in `held`. `now` and `classified` are the rows of
torrent 7 and those that it was classified from. -/
structure Outcome where
  held : List Nat
  changed : List Nat
  now : View
  classified : View
  deriving DecidableEq, Repr

def outcome (rules : Rules) (events : List Event) (w : World := oneTorrent) : Option Outcome :=
  (w.run rules [1, 2] 100 events).map fun w =>
    ⟨w.mine.held.map (·.1), w.mine.changed, w.view [1, 2] 7, viewOf w.mine.data [1, 2] 7⟩

/-- A statement that gets all its rows. -/
def getsAll (rows : Nat) : List Event := .starts :: List.replicate rows .gets ++ [.finishes]

/-- Nobody else is there: the torrent is held. -/
theorem alone_it_is_held :
    outcome {} ([.reads, .begins .save [7]] ++ getsAll 1 ++ getsAll 1 ++ [.readsAgain, .compares]) =
    some ⟨[7], [], ⟨some 1, none, [some 1, none]⟩, ⟨some 1, none, [some 1, none]⟩⟩ := by decide

theorem alone_it_is_held_to_delete :
    outcome {} ([.reads, .begins .delete [7]] ++ getsAll 1 ++ getsAll 0 ++ getsAll 1 ++ [.readsAgain, .compares]) =
    some ⟨[7], [], ⟨some 1, none, [some 1, none]⟩, ⟨some 1, none, [some 1, none]⟩⟩ := by decide

/-- (a) If the second read comes before the locks: another worker adds an association after it. -/
theorem without_the_locks_first_a_change_is_missed :
    outcome { code := fun _ => { statements := [.readsAgain, .locks .contents .update, .locks .torrent .noKeyUpdate] } }
      ([.reads, .begins .save [7], .readsAgain] ++ getsAll 1 ++
        [.locks 2 (torrent 7) .noKeyUpdate, .inserts 2 (content 7 2), .commits 2] ++ getsAll 1 ++ [.compares]) =
    some ⟨[7], [], ⟨some 1, none, [some 1, some 2]⟩, ⟨some 1, none, [some 1, none]⟩⟩ := by decide

/-- (b) If it compares only what it has locked, without a second read: another worker adds an association between
the two locks. The statement for the associations didn't see it, and the torrent itself is as it was. -/
theorem without_a_second_read_a_change_is_missed :
    outcome { code := fun _ => { statements := [.locks .contents .update, .locks .torrent .noKeyUpdate] } }
      ([.reads, .begins .save [7]] ++ getsAll 1 ++
      [.locks 2 (torrent 7) .noKeyUpdate, .inserts 2 (content 7 2), .commits 2] ++ getsAll 1 ++ [.compares]) =
    some ⟨[7], [], ⟨some 1, none, [some 1, some 2]⟩, ⟨some 1, none, [some 1, none]⟩⟩ := by decide

/-- (c) If it doesn't lock the associations: somebody writes one, which takes no lock on the torrent. -/
theorem without_a_lock_on_the_associations_a_change_is_missed :
    outcome { code := fun _ => { statements := [.locks .torrent .noKeyUpdate, .readsAgain] } }
      ([.reads, .begins .save [7]] ++ getsAll 1 ++ [.readsAgain, .compares, .writes 2 (content 7 1), .commits 2]) =
    some ⟨[7], [], ⟨some 1, none, [some 2, none]⟩, ⟨some 1, none, [some 1, none]⟩⟩ := by decide

/-- (d) If it locks a torrent `FOR NO KEY UPDATE` to delete it: an importer adds a hint, and the torrent is deleted
although it is another one now. -/
theorem without_for_update_a_hint_gets_in :
    outcome { code := fun _ => { statements :=
        [.locks .contents .update, .locks .hint .update, .locks .torrent .noKeyUpdate, .readsAgain] } }
      ([.reads, .begins .delete [7]] ++ getsAll 1 ++ getsAll 0 ++ getsAll 1 ++
        [.readsAgain, .compares, .inserts 2 (hint 7), .commits 2]) =
    some ⟨[7], [], ⟨some 1, some 2, [some 1, none]⟩, ⟨some 1, none, [some 1, none]⟩⟩ := by decide

/-- (e) If the versions come from a later snapshot than what was classified: a change in between is in the versions
already. -/
theorem without_one_snapshot_a_change_is_missed :
    outcome { oneSnapshot := false } ([.readsData, .writes 2 (torrent 7), .commits 2, .readsVersions,
      .begins .save [7]] ++ getsAll 1 ++ getsAll 1 ++ [.readsAgain, .compares]) =
    some ⟨[7], [], ⟨some 2, none, [some 1, none]⟩, ⟨some 1, none, [some 1, none]⟩⟩ := by decide

/-- (f) If it is enough that the second read finds what was read: a row that somebody is writing is passed over, the
second read finds its old version, and then the other one commits. -/
theorem without_comparing_the_locks_a_change_is_missed :
    outcome { code := fun hold => { hold.code with comparesLocked := false } }
      ([.reads, .writes 2 (content 7 1), .begins .save [7], .starts, .passes, .finishes] ++ getsAll 1 ++
        [.readsAgain, .compares, .commits 2]) =
    some ⟨[7], [], ⟨some 1, none, [some 2, none]⟩, ⟨some 1, none, [some 1, none]⟩⟩ := by decide

/-- Go's worker adds an association without a lock on the torrent. The foreign key takes `FOR KEY SHARE`, and a save
lets that in. -/
theorem known_limit_go_adds_an_association :
    outcome { contentsUnderLock := false } ([.reads, .begins .save [7]] ++ getsAll 1 ++ getsAll 1 ++
      [.readsAgain, .compares, .inserts 2 (content 7 2), .commits 2]) =
    some ⟨[7], [], ⟨some 1, none, [some 1, some 2]⟩, ⟨some 1, none, [some 1, none]⟩⟩ := by decide

/-- A save lets a hint in. Whoever adds one asks for a job that reads it. -/
theorem known_limit_a_hint_gets_into_a_save :
    outcome {} ([.reads, .begins .save [7]] ++ getsAll 1 ++ getsAll 1 ++
      [.readsAgain, .compares, .inserts 2 (hint 7), .commits 2]) =
    some ⟨[7], [], ⟨some 1, some 2, [some 1, none]⟩, ⟨some 1, none, [some 1, none]⟩⟩ := by decide

/-- A row that refers to the torrent and was there already, like a source, can still be written while the torrent is
held to delete it. -/
theorem known_limit_a_source_is_written_before_the_delete :
    ((World.at [(torrent 7, 1), (⟨7, .other 1⟩, 1)]).run {} [1, 2] 100
      ([.reads, .begins .delete [7]] ++ getsAll 0 ++ getsAll 0 ++ getsAll 1 ++
        [.readsAgain, .compares, .writes 2 ⟨7, .other 1⟩, .commits 2])).map
      (fun w => (w.mine.held.map (·.1), w.rows ⟨7, .other 1⟩)) = some ([7], some 2) := by decide

/-- An association that comes and goes between the read and the comparison isn't noticed. All rows are as they were
read. -/
theorem known_limit_what_comes_and_goes_is_not_noticed :
    outcome {} ([.reads, .locks 2 (torrent 7) .noKeyUpdate, .inserts 2 (content 7 2), .commits 2,
      .deletes 3 (content 7 2), .commits 3, .begins .save [7]] ++ getsAll 1 ++ getsAll 1 ++ [.readsAgain, .compares]) =
    some ⟨[7], [], ⟨some 1, none, [some 1, none]⟩, ⟨some 1, none, [some 1, none]⟩⟩ := by decide

end Bitmagnet.Blocking.Versions
