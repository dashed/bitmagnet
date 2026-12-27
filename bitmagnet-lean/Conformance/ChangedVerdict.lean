import Bitmagnet.Queue.ChangedVerdict
import Lean.Data.Json

/-!
Run the definitions on requests, one JSON array per line. Only the test inputs are given to
Lean. The test compares each answer with rows read independently of the handler or worker.
-/

open Lean (Json)
open Bitmagnet.Queue.ChangedVerdict

namespace Conformance.ChangedVerdict

def fate : String → Except String Fate
  | "Accepted" | "Acknowledged" => .ok .accepted
  | "RolledBack" => .ok .rollback
  | "LostBefore" => .ok .lostBefore
  | "LostAfter" | "ReplyLost" => .ok .lostAfter
  | _ => .error "unknown fate"

def decision : String → Except String Answer
  | "Changed" => .ok .changed
  | "Current" => .ok .success
  | "Broken" => .ok .ordinary
  | _ => .error "unknown answer"

def observe (r : Row Nat) (now calls : Nat) (expired : Bool) : Json :=
  let j := r.job
  let status := match r.stage with
    | .processed => "Processed"
    | .failed => "Failed"
    | _ => if j.turn.isPending then "Pending" else "Retry"
  let pause := if now < j.turn.runAfter then
      match r.stage with | .backoff => "Backoff" | _ => "Deferred"
    else "Ready"
  let problem := match j.problem with
    | .clear => "Clear"
    | .prior => "Prior"
    | .ordinary => "Ordinary"
    | .expired => "Expired"
  .mkObj [("status", .str status), ("retries", .num j.turn.retries), ("expired", .bool expired),
    ("pause", .str pause), ("problem", .str problem), ("calls", .num calls), ("ran", .num j.ran),
    ("intact", .bool (j.identity == 7 && j.turn.priority == 21 && j.limit == 2)), ("child", .bool false)]

/-- The clock jumps to the new due time only at a test's explicit `due` action. -/
def queue (status : String) (retries : Nat) (past : Bool) (actions : Array Json) : Except String Json := do
  let pending := status == "Pending"
  unless (pending && retries == 0) || (status == "Retry" && retries < 2) do throw "invalid seed"
  let j : Job Nat := ⟨7, ⟨pending, retries, 0, 21⟩, 2, if pending then .clear else .prior, 0⟩
  let mut r : Row Nat := ⟨.active, j⟩
  let mut now := 0
  let mut calls := 0
  let mut expired := past
  let mut seen := #[observe r now calls expired]
  for step in actions do
    match (← step.getArr?).toList with
    | [.str "due"] =>
      unless now < r.job.turn.runAfter do throw "job is already due"
      now := r.job.turn.runAfter
    | [.str "expires"] =>
      if expired then throw "job already expired"
      expired := true
    | [.str "poll", .str answer, .str reply] =>
      let (after, called) := poll r now expired (← decision answer) (← fate reply) 0
      r := after
      if called then calls := calls + 1
    | _ => throw "unknown step"
    seen := seen.push (observe r now calls expired)
  return .arr seen

/-- A present torrent and one missing hash, with no tag rule for the synthetic title. -/
def mixed (stale : Bool) (fault : String) : Except String Json := do
  unless ["none", "queue_jobs", "torrent_contents"].contains fault do throw "unknown refusal"
  let p : Plan := ⟨⟨1, if stale then .changed else .unchanged⟩, [], [2]⟩
  let result := classify .guarded p (fault != "none")
  let outcome := match result.answer with
    | .changed => "deferred"
    | .ordinary => "ordinary"
    | .success => "success"
  return .mkObj [("outcome", .str outcome), ("saved", .num result.edits.length),
    ("jobs", .num (if result.subset.isEmpty then 0 else 1)), ("tags", .num 0),
    ("current", .bool (!stale && result.edits == [1])), ("subset", .bool (result.subset == [2]))]

/-- At Settle in ChangedReply the renamed torrent still has its ebook association. -/
def settled (persist settlement : Fate) : Json :=
  let result := Bitmagnet.Queue.ChangedVerdict.split persist settlement
  let parent := match result.owner with
    | .original => "pending"
    | .retry => "retry"
    | .child => "processed"
  let child := match result.owner with | .child => true | _ => false
  let report := match result.report with
    | .split => "Split"
    | .retry => "Retry"
    | .error => "Error"
  .mkObj [("parent", .str parent), ("retries", .num 0),
    ("child", .str (if child then "pending" else "absent")),
    ("shape", .str (if child then "changed" else "absent")),
    ("other", .str (if result.saved then "movie" else "absent")),
    ("kind", .str "ebook"), ("blocked", .bool false), ("audited", .bool false), ("report", .str report)]

def answer (line : String) : Except String Json := do
  match (← (← Json.parse line).getArr?).toList with
  | [.str "queue", .str status, count, past, .arr actions] =>
    queue status (← count.getNat?) (← past.getBool?) actions
  | [.str "mixed", .bool stale, .str fault] => mixed stale fault
  | [.str "split", .str persist, .str settlement] => return settled (← fate persist) (← fate settlement)
  | _ => throw "unknown comparison"

end Conformance.ChangedVerdict

partial def serve (seen : Bool) : IO UInt32 := do
  let line ← (← IO.getStdin).getLine
  if line.isEmpty then return if seen then 0 else 2
  match Conformance.ChangedVerdict.answer line with
  | .error _ =>
    IO.eprintln "Invalid changed-verdict request"
    return 2
  | .ok response =>
    (← IO.getStdout).putStrLn response.compress
    (← IO.getStdout).flush
    serve true

def main : IO UInt32 := serve false
