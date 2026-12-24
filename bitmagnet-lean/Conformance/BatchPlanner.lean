import Bitmagnet.Queue.BatchPlanner
import Lean.Data.Json

/-!
# The batch planner as a program

It runs the definition that the theorems are about, so that a test can compare it with the Rust code,
step by step. It reads one operation a line and answers each with one line:

    {"new": MESSAGE}                              start a planner
    {"addPage": [HASH, ...]}                      add_page
    {"finalize": null}                            finalize
    {"run": {"message": MESSAGE, "tables": [[HASH, ...], ...], "chunks": N}}
                                                  a whole batch, over the table that is there at each
                                                  question. The last one stays.

`MESSAGE` is the payload of a `process_torrent_batch` job. The answer to one of the first three has the
result of the call and all that can be seen of the planner after it, which includes the plan that it
would make now. Anything else ends the program with an error.
-/

open Lean (Json)
open Bitmagnet.Queue

namespace Conformance

/-! ## Reading -/

def readHash (json : Json) : Except String InfoHash := do
  let text ← json.getStr?
  let digits ← text.toList.mapM fun char =>
    if char.isDigit then pure (char.toNat - '0'.toNat)
    else if 'a' ≤ char ∧ char ≤ 'f' then pure (char.toNat - 'a'.toNat + 10)
    else throw s!"not a hash: {text}"
  let bytes := (List.range (digits.length / 2)).map fun i =>
    UInt8.ofNat (digits[2 * i]! * 16 + digits[2 * i + 1]!)
  if size : bytes.toArray.size = 20 ∧ digits.length = 40 then
    return ⟨bytes.toArray, size.1⟩
  throw s!"not 20 bytes: {text}"

def readList {α : Type} (read : Json → Except String α) (json : Json) : Except String (List α) := do
  (← json.getArr?).toList.mapM read

def readUInt64 (json : Json) : Except String UInt64 := do
  let number ← json.getNat?
  if number < UInt64.size then return .ofNat number
  throw s!"not a u64: {number}"

def readFlags (json : Json) : Except String Flags := do
  return (← json.getObj?).toList.map fun (name, value) =>
    match value with
    | .bool value => (name, .bool value)
    | value => (name, .other value.compress)

/-- A payload leaves out a field that has its default, as Go's `omitempty` does. -/
def readField {α : Type} (json : Json) (name : String) (read : Json → Except String α)
    (default : α) : Except String α :=
  match json.getObjVal? name with
  | .ok value => read value
  | .error _ => pure default

def readMessage (json : Json) : Except String BatchMessage := do
  let message : BatchMessage := {}
  return {
    infoHashGreaterThan := ← readField json "InfoHashGreaterThan" readHash message.infoHashGreaterThan
    updatedBefore := ← readField json "UpdatedBefore" Json.getStr? message.updatedBefore
    classifyMode := .ofInt (← readField json "ClassifyMode" Json.getInt? 0)
    classifierWorkflow := ← readField json "ClassifierWorkflow" Json.getStr? message.classifierWorkflow
    classifierFlags := ← readField json "ClassifierFlags" (some <$> readFlags ·) message.classifierFlags
    chunkSize := ← readField json "ChunkSize" readUInt64 message.chunkSize
    batchSize := ← readField json "BatchSize" readUInt64 message.batchSize
    contentTypes := ← readField json "ContentTypes"
      (readList fun json => if json.isNull then pure none else some <$> json.getStr?)
      message.contentTypes
    orphans := ← readField json "Orphans" Json.getBool? message.orphans }

/-! ## Writing -/

def hash (infoHash : InfoHash) : Json :=
  let digit (n : Nat) := (Nat.digitChar n).toString
  .str (String.join (infoHash.toList.map fun byte =>
    digit (byte.toNat / 16) ++ digit (byte.toNat % 16)))

def hashes (list : List InfoHash) : Json := .arr (list.map hash).toArray

def number (n : UInt64) : Json := .num n.toNat

/-- The JSON of a job has no flags if there are none, so both are `null` here. -/
def flags : Option Flags → Json
  | none | some [] => .null
  | some list => .mkObj (list.map fun (name, value) =>
      match value with
      | .bool value => (name, .bool value)
      | .other json => (name, (Json.parse json).toOption.getD .null))

def contentTypes (list : List (Option String)) : Json :=
  .arr (list.map fun type => type.elim .null .str).toArray

def job (job : Job) : Json :=
  let payload := match job.payload with
    | .torrents mode workflow classifierFlags infoHashes => [
        ("classifyMode", .num mode.toInt), ("classifierWorkflow", .str workflow),
        ("classifierFlags", flags classifierFlags), ("infoHashes", hashes infoHashes)]
    | .batch message => [
        ("infoHashGreaterThan", hash message.infoHashGreaterThan),
        ("updatedBefore", .str message.updatedBefore),
        ("classifyMode", .num message.classifyMode.toInt),
        ("classifierWorkflow", .str message.classifierWorkflow),
        ("classifierFlags", flags message.classifierFlags),
        ("chunkSize", number message.chunkSize), ("batchSize", number message.batchSize),
        ("contentTypes", contentTypes message.contentTypes), ("orphans", .bool message.orphans)]
  .mkObj [("queue", .str job.queue), ("payload", .mkObj payload), ("status", .str job.status),
    ("maxRetries", .num job.maxRetries.toNat), ("priority", .num job.priority.toInt),
    ("archivalSeconds", .num job.archivalSeconds), ("delaySeconds", .num job.delaySeconds)]

def plan (plan : Plan) : Json :=
  .mkObj [("jobs", .arr (plan.jobs.map job).toArray), ("maxInfoHash", hash plan.maxInfoHash),
    ("chunkSize", number plan.chunkSize), ("done", .bool plan.done)]

def selection (selection : Selection) : Json :=
  .mkObj [("afterExclusive", hash selection.afterExclusive),
    ("updatedBefore", .str selection.updatedBefore),
    ("contentTypes", contentTypes selection.contentTypes), ("orphans", .bool selection.orphans),
    ("orderBy", .str selection.orderBy), ("limit", number selection.limit)]

def planError : PlanError → Json
  | .finalized => .str "finalized"
  | .invalidPage => .str "invalidPage"

/-- The result of a call, and what can be seen of the planner after it. -/
def answer (result : Except PlanError (Option Plan)) (p : Planner) : Json :=
  let (error, made) := match result with
    | .ok made => (.null, made.elim .null plan)
    | .error error => (planError error, .null)
  .mkObj [("error", error), ("made", made), ("shouldQuery", .bool p.shouldQuery),
    ("maxInfoHash", hash p.maxInfoHash), ("selection", selection p.selection),
    ("wouldMake", match p.finalize.1 with
      | .ok made => plan made
      | .error error => planError error)]

/-! ## The operations -/

def table (list : List InfoHash) : Except String Table :=
  if ascends : list.Pairwise (· < ·) then pure ⟨fun _ => list, fun _ => ascends⟩
  else throw "the hashes of a table have to ascend"

def runBatch (json : Json) : Except String Json := do
  let message ← readMessage (← json.getObjVal? "message")
  let tables ← (← readList (readList readHash) (← json.getObjVal? "tables")).mapM table
  let some last := tables.getLast? | throw "no table"
  let answers := tablesOver fun asked => tables[asked]?.getD last
  match run answers (← (← json.getObjVal? "chunks").getNat?) 0 message with
  | .ok plans => return .mkObj [("plans", .arr (plans.map plan).toArray)]
  | .error error => return .mkObj [("error", .str (match error with
      | .unfinished => "unfinished"
      | .handle .batchSizeZero => "batchSizeZero"
      | .handle .chunkSizeZero => "chunkSizeZero"
      | .handle (.plan .finalized) => "finalized"
      | .handle (.plan .invalidPage) => "invalidPage"))]

def step (planner : Option Planner) (line : String) : Except String (Json × Option Planner) := do
  let json ← Json.parse line
  match (← json.getObj?).toList, planner with
  | [("new", message)], _ =>
    let p := Planner.new (← readMessage message)
    return (answer (.ok none) p, some p)
  | [("addPage", page)], some p =>
    let (result, p) := p.addPage (← readList readHash page)
    return (answer (result.map fun _ => none) p, some p)
  | [("finalize", _)], some p =>
    let (result, p) := p.finalize
    return (answer (result.map some) p, some p)
  | [("run", arguments)], _ => return (← runBatch arguments, planner)
  | _, _ => throw "no such operation, or no planner yet"

end Conformance

partial def main : IO UInt32 := do
  let input ← IO.getStdin
  let output ← IO.getStdout
  let rec serve (planner : Option Planner) : IO UInt32 := do
    let line ← input.getLine
    if line.isEmpty then return 0
    match Conformance.step planner line with
    | .error error =>
      IO.eprintln s!"{error}: {line}"
      return 2
    | .ok (answer, planner) =>
      output.putStrLn answer.compress
      output.flush
      serve planner
  serve none
