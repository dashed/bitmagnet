import Bitmagnet.Blocking.AfterWait
import Lean.Data.Json

/-!
Reads the same observations as SharedFilter.tla, one complete two-writer history per line.
Spock and Everystate check the locks and refusal. Here we compare the row and mark of each
torrent with the proven function after every observed action, including the refusal and retry.
-/

open Lean (Json)
open Bitmagnet.Blocking.AfterWait

namespace Conformance.AfterWait

def effect (slot action : String) : Effect :=
  if action == "PublishSeed" || action == "CommitGo" || action == "CommitClassified" then
    if (action == "PublishSeed" && slot == "seed") ||
       (action == "CommitGo" && slot == "ordinary") ||
       (action == "CommitClassified" && slot == "held") then .deleteHere
    else .writeBeside
  else .noWrite

def label : Row → String
  | (true, false) => "Live"
  | (false, true) => "Blocked"
  | (true, true) => "Both"
  | (false, false) => "Gone"

def check (line : String) : Except String Unit := do
  let entries := (← (← Json.parse line).getArr?).toList
  let mut names : List String := []
  for entry in entries do
    let state ← entry.getObjVal? "state"
    let pos ← (← state.getObjVal? "seen").getNat?
    if pos != names.length then throw "missing or repeated observation"
    let action ← match (entry.getObjVal? "action").toOption with
      | none => if pos == 0 then pure "Init" else throw "missing action"
      | some value => do
        if pos == 0 then throw "unexpected initial action"
        value.getStr?
    names := names ++ [action]
    for slot in ["seed", "ordinary", "held"] do
      let actual ← (← state.getObjVal? slot).getStr?
      let expected := label (replay live (names.map (effect slot)))
      if actual != expected then throw s!"{slot} at observation {pos + 1} expected {expected}"
  let initial := ["Init", "Warm", "PublishSeed", "Refuse", "Decline", "Allow"]
  let go := ["BeginGo", "BeginClassified", "CommitGo", "CommitClassified"]
  let held := ["BeginClassified", "BeginGo", "CommitClassified", "CommitGo"]
  unless names == initial ++ go || names == initial ++ held do
    throw "expected a complete retry and two ordered commits"

partial def read (count : Nat) : IO UInt32 := do
  let line ← (← IO.getStdin).getLine
  if line.isEmpty then
    if count == 0 then
      IO.eprintln "no histories"
      return 2
    IO.println s!"accepted {count} filter histories"
    return 0
  match check line with
  | .error msg =>
    IO.eprintln s!"history {count + 1} failed on {msg}"
    return 1
  | .ok _ => read (count + 1)

end Conformance.AfterWait

def main : IO UInt32 := Conformance.AfterWait.read 0
