import Bitmagnet.Queue.EnsureJob
import Lean.Data.Json

/-!
# A call of `ensure_process_torrent_jobs` as a program

It runs `alone`, which `a_call_alone` is about, so that a test can compare it with the function in
PostgreSQL. It reads one call a line and answers each with one line:

    {"copies": N, "rounds": N, "jobs": [[PAYLOAD, NUMBER, RUNS], ...], "asked": [PAYLOAD, ...]}

`jobs` are the active jobs, and `RUNS` says whether another transaction has claimed the job. The answer
is `{"adds": [[PAYLOAD, NUMBER], ...]}` or `{"raises": "copies"}` or `{"raises": "rounds"}`. A payload is
any string. Anything else ends the program with an error.
-/

open Lean (Json)
open Bitmagnet.Queue.EnsureJob

namespace Conformance.EnsureJob

def readList {α : Type} (read : Json → Except String α) (json : Json) : Except String (List α) := do
  (← json.getArr?).toList.mapM read

def readJob (json : Json) : Except String (Job String) := do
  match (← json.getArr?).toList with
  | [payload, number, runs] => return ⟨← payload.getStr?, ← number.getNat?, ← runs.getBool?⟩
  | _ => throw "a job has three parts"

def answer (line : String) : Except String Json := do
  let json ← Json.parse line
  let limits : Limits :=
    ⟨← (← json.getObjVal? "copies").getNat?, ← (← json.getObjVal? "rounds").getNat?⟩
  let jobs ← readList readJob (← json.getObjVal? "jobs")
  let asked ← readList Json.getStr? (← json.getObjVal? "asked")
  return match alone limits jobs asked with
    | .ok added => .mkObj [("adds", .arr (added.map fun (payload, number) =>
        .arr #[.str payload, .num number]).toArray)]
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
