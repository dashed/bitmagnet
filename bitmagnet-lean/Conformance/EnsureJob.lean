import Bitmagnet.Queue.EnsureJob
import Lean.Data.Json

/-!
# A call of `ensure_process_torrent_jobs` as a program

It runs `alone`, which `a_call_alone` is about, so that a test can compare it with the function in
PostgreSQL. It reads one call a line and answers each with one line:

    {"copies": N, "rounds": N, "dueNow": BOOL, "jobs": [JOB, ...], "asked": [[PAYLOAD, AFTER, PRIORITY], ...]}

`jobs` are the active jobs. A `JOB` is `[PAYLOAD, NUMBER, HELD, PENDING, RETRIES, AFTER, PRIORITY]`. `HELD` says
whether a look passes over it: another transaction has it, or the call names it as the one that its own has claimed.
`alone` makes no difference between the two, so it isn't told which one is named. The answer is `{"raises": "copies"}` or
`{"raises": "rounds"}` or `{"adds": [[PAYLOAD, NUMBER], ...], "jobs": [JOB, ...]}`, with all jobs that are active
then. A payload is any string, and `AFTER` a number that is not negative. Anything else ends the program with an
error.
-/

open Lean (Json)
open Bitmagnet.Queue.EnsureJob

namespace Conformance.EnsureJob

def readList {α : Type} (read : Json → Except String α) (json : Json) : Except String (List α) := do
  (← json.getArr?).toList.mapM read

def readJob (json : Json) : Except String (Job String) := do
  match (← json.getArr?).toList with
  | [payload, number, held, pending, retries, after, priority] =>
    return ⟨← payload.getStr?, ← number.getNat?, ← held.getBool?,
      ⟨← pending.getBool?, ← retries.getNat?, ← after.getNat?, ← priority.getInt?⟩⟩
  | _ => throw "a job has seven parts"

def readAsk (dueNow : Bool) (json : Json) : Except String (Ask String) := do
  match (← json.getArr?).toList with
  | [payload, after, priority] =>
    return ⟨← payload.getStr?, ← after.getNat?, ← priority.getInt?, dueNow, none⟩
  | _ => throw "what is asked for has three parts"

def showJob (job : Job String) : Json :=
  .arr #[.str job.payload, .num job.number, .bool job.runs, .bool job.turn.isPending, .num job.turn.retries,
    .num job.turn.runAfter, .num (.fromInt job.turn.priority)]

def answer (line : String) : Except String Json := do
  let json ← Json.parse line
  let limits : Limits :=
    ⟨← (← json.getObjVal? "copies").getNat?, ← (← json.getObjVal? "rounds").getNat?⟩
  let jobs ← readList readJob (← json.getObjVal? "jobs")
  let asked ← readList (readAsk (← (← json.getObjVal? "dueNow").getBool?)) (← json.getObjVal? "asked")
  return match alone limits jobs asked with
    | .ok (added, after) => .mkObj [
        ("adds", .arr (added.map fun (payload, number) => .arr #[.str payload, .num number]).toArray),
        ("jobs", .arr (after.map showJob).toArray)]
    | .error .copies => .mkObj [("raises", .str "copies")]
    | .error .rounds => .mkObj [("raises", .str "rounds")]

end Conformance.EnsureJob

partial def main : IO UInt32 := do
  let line ← (← IO.getStdin).getLine
  if line.isEmpty then return 0
  match Conformance.EnsureJob.answer line with
  | .error error =>
    IO.eprintln s!"{error}: {line}"
    return 2
  | .ok answer =>
    (← IO.getStdout).putStrLn answer.compress
    (← IO.getStdout).flush
    main
