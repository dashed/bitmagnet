import Bitmagnet.Blocking.Versions
import Lean.Data.Json

/-!
# `hold_unchanged` beside other transactions, as a program

It takes the steps that the theorems of `Versions.lean` are about, each with `World.step`, so that a test can
take the same steps with the real code on PostgreSQL. It reads one history a line and answers with one line:

    {"contentsUnderLock": BOOL, "rows": [ROW, ...], "steps": [STEP, ...]}

`ROW` is `[TORRENT, PART, ID]`, with `torrent`, `hint`, `content` or `other` as the part. These rows are there from
the beginning, written by transaction 1. A step of ours, which is transaction 0, is one of

    ["reads"]           the versions, in one snapshot
    ["calls", [[HOLD, [TORRENT, ...]], ...]]
                        one after the other, each for those of its torrents that were there
    ["snapshot"]        the next locking statement begins, and has no lock yet
    ["next"]            the statement goes on to its end, or until it has to wait
    ["finish"]          goes on to the end of the calls, writes what is held, and commits

and one of transaction N is `[N, "locks", ROW, STRENGTH]`, `[N, VERB, ROW]` with `writes`, `adds` or `deletes`, or
`[N, "commits"]` or `[N, "rollsBack"]`. The answer has for each step

    {"did": "yes" | "waits" | "cannot", "at": ..., "got": N, "rows": [[TORRENT, PART, ID, VERSION], ...]}

`waits`: a lock of somebody else is in the way. `at` is the statement that comes next in our transaction, `waits`,
or `returned`, `got` how many rows its last locking statement has locked, and `rows` what is committed. After the
steps come the answers: `held`, `changed` and `gone`.
-/

open Lean (Json)
open Bitmagnet.Blocking.Versions

namespace Conformance.Versions

def me : Tx := 0

/-- The associations that a torrent can have, and whatever else refers to it. -/
def ids : List Nat := [1, 2]

structure State where
  rules : Rules
  world : World
  /-- The calls that wait for their turn. -/
  calls : List (Hold × List Nat) := []
  /-- The locking statement has its snapshot, and nobody has told it to go on. -/
  stopped : Bool := false
  /-- The rows that each open transaction has added. -/
  adds : List (Tx × Row) := []
  /-- The rows that were added since the snapshot. The statement doesn't see them, also in the place of old ones. -/
  unseen : List Row := []
  got : Nat := 0

def State.step (s : State) (event : Event) : Option State :=
  (s.world.step s.rules ids me event).map fun world => { s with world }

/-- The next call begins, if it is its turn and it has something to do. -/
partial def State.turn (s : State) : State :=
  match s.world.mine.call, s.calls with
  | none, (hold, torrents) :: calls =>
    let there := torrents.filter fun h => (s.world.mine.data ⟨h, .torrent⟩).isSome
    let s := { s with calls }
    if there = [] then s.turn else (s.step (.begins hold there)).getD s
  | _, _ => s

/-- A locking statement goes on until it is over or has to wait. PostgreSQL takes the newest version of a row that
has changed, and passes over one that was deleted, also if there is a new one in its place. `World.step` knows only
versions, so it lets a statement do either with a row that isn't the one of its snapshot. Here it is decided, and
the test has to see the same. -/
partial def State.goesOn (s : State) : State :=
  match s.world.mine.call.bind (·.visiting) with
  | some [] => (s.step .finishes).getD s
  | some ((r, _) :: _) =>
    let isThere := r ∉ s.unseen ∧ (s.world.rows r).isSome
    match (if isThere then s.step .gets else none) with
    | some s => { s with got := s.got + 1 }.goesOn
    | none =>
      if isThere ∧ s.world.mine.call.any (·.code.waits) then s
      else match s.step .passes with
        | some s => s.goesOn
        | none => s
  | none => s

def State.snapshot (s : State) : Option State :=
  (s.step .starts).map fun s => { s with stopped := true, unseen := [], got := 0 }

def State.next (s : State) : Option State := do
  let call ← s.world.mine.call
  if call.visiting.isSome then
    if s.stopped then some { s with stopped := false }.goesOn else none
  else match call.todo with
    | .locks .. :: _ => return { ← s.snapshot with stopped := false }.goesOn
    | .readsAgain :: _ => return (← (← s.step .readsAgain).step .compares).turn
    | [] => none

/-- What our transaction does with what it holds: it writes the associations, or deletes the torrent. -/
def State.writes (s : State) : Option State :=
  s.world.mine.held.foldlM (init := s) fun s (h, hold) =>
    if hold = .save then
      ids.foldlM (init := s) fun s i =>
        let r : Row := ⟨h, .content i⟩
        s.step (if (s.world.rows r).isSome then .writes me r else .inserts me r)
    else s.step (.deletes me ⟨h, .torrent⟩)

partial def State.finish (s : State) : Option State :=
  if s.world.mine.call.isSome then s.next.bind State.finish
  else s.writes.bind (·.step (.commits me))

/-- What PostgreSQL does beside this step: a transaction that writes a row which it has written before gets the lock
of the foreign key once more. After the first write there is no need for it, since the key is the same. But then the
version of the row is the transaction's own, and PostgreSQL doesn't look whether that one was checked. -/
def State.beside (s : State) : Event → Option Event
  | .writes t r =>
    if r.part ≠ .torrent ∧ s.world.pending r = some (t, .written) then some (.locks t ⟨r.torrent, .torrent⟩ .keyShare)
    else none
  | _ => none

/-- A step of somebody else. -/
def State.other (s : State) (event : Event) : Option State := do
  let beside := s.beside event
  let s ← s.step event
  let s ← match beside with
    | some event => s.step event
    | none => some s
  let s := match event with
    | .inserts t r => { s with adds := (t, r) :: s.adds }
    | .commits t => { s with unseen := (s.adds.filter (·.1 = t)).map (·.2) ++ s.unseen }
    | _ => s
  return if s.stopped then s else s.goesOn

/-- The step could be taken if nobody else had a lock. -/
def State.waits (s : State) (event : Event) : Bool :=
  match event.tx with
  | none => false
  | some t =>
    let alone := { s.world with locks := fun r => (s.world.locks r).filter (·.1 = t) }
    (alone.step s.rules ids me event).isSome

inductive Step where
  | reads | snapshot | next | finish
  | calls (calls : List (Hold × List Nat))
  | other (event : Event)

def State.take (s : State) : Step → String × State
  | .reads => did (s.step .reads)
  | .snapshot => did s.snapshot
  | .next => did s.next
  | .finish => did s.finish
  | .calls calls => did (some { s with calls }.turn)
  | .other event => match s.other event with
    | some s => ("yes", s)
    | none => (if s.waits event then "waits" else "cannot", s)
where did : Option State → String × State
  | some s => ("yes", s)
  | none => ("cannot", s)

/-! ## JSON -/

def readRow (json : Json) : Except String Row := do
  match (← json.getArr?).toList with
  | [torrent, part, id] =>
    let id ← id.getNat?
    let part ← match ← part.getStr? with
      | "torrent" => pure .torrent
      | "hint" => pure .hint
      | "content" => pure (.content id)
      | "other" => pure (.other id)
      | part => throw s!"no part is called {part}"
    return ⟨← torrent.getNat?, part⟩
  | _ => throw "a row has three parts"

def writeRow (r : Row) (version : Tx) : Json :=
  let (part, id) := match r.part with
    | .torrent => ("torrent", 0)
    | .hint => ("hint", 0)
    | .content i => ("content", i)
    | .other i => ("other", i)
  .arr #[.num r.torrent, .str part, .num id, .num version]

def readStrength : String → Except String Strength
  | "KEY SHARE" => pure .keyShare
  | "SHARE" => pure .share
  | "NO KEY UPDATE" => pure .noKeyUpdate
  | "UPDATE" => pure .update
  | how => throw s!"no lock is called {how}"

def readHold : String → Except String Hold
  | "save" => pure .save
  | "delete" => pure .delete
  | "deleteOnceFree" => pure .deleteOnceFree
  | hold => throw s!"nothing is held to {hold}"

def readCall (json : Json) : Except String (Hold × List Nat) := do
  match (← json.getArr?).toList with
  | [hold, torrents] => return (← readHold (← hold.getStr?), ← (← torrents.getArr?).toList.mapM (·.getNat?))
  | _ => throw "a call has two parts"

def readStep (json : Json) : Except String Step := do
  match (← json.getArr?).toList with
  | [.str "reads"] => return .reads
  | [.str "snapshot"] => return .snapshot
  | [.str "next"] => return .next
  | [.str "finish"] => return .finish
  | [.str "calls", calls] => return .calls (← (← calls.getArr?).toList.mapM readCall)
  | [t, .str "locks", r, how] => return .other (.locks (← t.getNat?) (← readRow r) (← readStrength (← how.getStr?)))
  | [t, .str "writes", r] => return .other (.writes (← t.getNat?) (← readRow r))
  | [t, .str "adds", r] => return .other (.inserts (← t.getNat?) (← readRow r))
  | [t, .str "deletes", r] => return .other (.deletes (← t.getNat?) (← readRow r))
  | [t, .str "commits"] => return .other (.commits (← t.getNat?))
  | [t, .str "rollsBack"] => return .other (.rollsBack (← t.getNat?))
  | _ => throw s!"no step is {json.compress}"

def State.at (s : State) : String :=
  match s.world.mine.call with
  | none => "returned"
  | some call => if call.visiting.isSome then (if s.stopped then "snapshot" else "waits") else match call.todo with
    | .locks .contents _ :: _ => "contents"
    | .locks .hint _ :: _ => "hint"
    | .locks .torrent _ :: _ => "torrent"
    | .readsAgain :: _ => "read"
    | [] => "nothing"

/-- What is committed, of these torrents. -/
def State.rows (s : State) (torrents : List Nat) : Json :=
  .arr (torrents.flatMap fun h => (⟨h, .torrent⟩ :: children ids h).filterMap fun r =>
    (s.world.rows r).map (writeRow r)).toArray

def numbers (list : List Nat) : Json := .arr (list.mergeSort.map fun n => .num n).toArray

def answer (line : String) : Except String Json := do
  let json ← Json.parse line
  let rows ← (← (← json.getObjVal? "rows").getArr?).toList.mapM readRow
  let steps ← (← (← json.getObjVal? "steps").getArr?).toList.mapM readStep
  let rules : Rules := { contentsUnderLock := ← (← json.getObjVal? "contentsUnderLock").getBool? }
  let torrents := (rows.map (·.torrent) ++ steps.filterMap fun
    | .other event => event.torrent
    | _ => none).eraseDups
  let mut state : State := { rules, world := .at (rows.map (·, 1)) }
  let mut did := #[]
  for step in steps do
    let (what, next) := state.take step
    state := next
    did := did.push <| .mkObj [("did", .str what), ("at", .str state.at), ("got", .num state.got),
      ("rows", state.rows torrents)]
  let held (what : Hold → Bool) := numbers ((state.world.mine.held.filter (what ·.2)).map (·.1))
  return .mkObj [("steps", .arr did), ("saves", held (· = .save)), ("deletes", held (· ≠ .save)),
    ("changed", numbers state.world.mine.changed), ("gone", numbers state.world.mine.gone)]

end Conformance.Versions

partial def main : IO UInt32 := do
  let line ← (← IO.getStdin).getLine
  if line.isEmpty then return 0
  match Conformance.Versions.answer line with
  | .error error =>
    IO.eprintln s!"{error}: {line}"
    return 2
  | .ok answer =>
    (← IO.getStdout).putStrLn answer.compress
    (← IO.getStdout).flush
    main
