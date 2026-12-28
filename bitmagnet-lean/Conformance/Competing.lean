import Bitmagnet.Queue.Competing
import Lean.Data.Json

/-!
Run both definitions from `rank_preserves_claim` on each first lock recorded by the
two-job handoff test. The test numbers its samples because a generated input can recur.
Read the output of one successful `--exact --show-output` run, including its summary.
-/

open Lean (Json FromJson fromJson? toJson)
open Bitmagnet.Queue.Competing

namespace Conformance.Competing

private def pair {α : Type} [FromJson α] (obj : Json) (key : String) : Except String (α × α) := do
  let values : List (String × α) ← fromJson? (← obj.getObjVal? key)
  match values with
  | [("j1", x), ("j2", y)] => return (x, y)
  | _ => throw s!"expected j1 and j2 in {key}"

private def check (sample : Nat) (line : String) : Except String Unit := do
  let row ← Json.parse line
  unless (← (← row.getObjVal? "sample").getNat?) == sample do throw "out of order"
  let poll ← row.getObjVal? "poll"
  let (p, q) ← pair (α := Int) row "priorities"
  let (a, b) ← pair (α := String) poll "status"
  let (low, high, left, right, x, y) :=
    if p < q then (p, q, "j1", "j2", a, b) else (q, p, "j2", "j1", b, a)
  unless -2147483648 ≤ low ∧ low < 20 ∧ 20 ≤ high ∧ high ≤ 2147483647 do
    throw "priorities outside the two ranks"
  unless (x == "Pending" || x == "Retry") && y == "Pending" do throw "jobs are not due"
  let sole := (← poll.getObjVal? "admission") == .str "Sole"
  let raw := first 20 low high (x == "Retry") sole
  let reduced := first 1 (rank 20 low) (rank 20 high) (x == "Retry") sole
  unless (raw == 1 || raw == 2) && raw == reduced do throw "ranking changed the claim"
  let expected := if raw == 1 then left else right
  unless (← poll.getObjVal? "rust") == toJson [expected] do throw s!"expected Rust to hold {expected}"
  let zeros := toJson [("j1", 0), ("j2", 0)]
  let state := Json.mkObj [
    ("admission", .str (if sole then "Sole" else "BesideGo")),
    ("mode", .str (if sole then "Off" else "Active")), ("moves", toJson (if sole then 2 else 0)),
    ("priority", toJson [("j1", rank 20 p), ("j2", rank 20 q)]),
    ("status", toJson [("j1", a), ("j2", b)]), ("rust", toJson [expected]),
    ("torrents", toJson ["j1", "j2"]), ("go", .arr #[]), ("refused", .arr #[]),
    ("written", .arr #[]), ("settled_by", .arr #[]),
    ("overdue", zeros), ("retries", zeros), ("settles", zeros)]
  let expectedRow := Json.mkObj [("sample", toJson sample), ("poll", state),
    ("priorities", toJson [("j1", p), ("j2", q)])]
  unless expectedRow.compress == line do throw "unexpected first poll or rank"

private def selected := "handoff::competition::two_due_jobs_compete_through_a_handoff"
private def count := 64

inductive Phase where
  | start | running | selectedTest | polls (seen : Nat) | reported | done

def step (phase : Phase) (line : String) : Except String Phase := do
  if line.startsWith "running " then
    let .start := phase | throw "more than one test run"
    unless line == "running 1 test" do throw "select exactly one test"
    return .running
  if line.startsWith "test result:" then
    let .reported := phase | throw "incomplete campaign"
    unless line.startsWith "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured;" do
      throw "test did not pass"
    return .done
  if line.startsWith "test " then
    let .running := phase | throw "unexpected test"
    unless line == s!"test {selected} ... ok" do throw "expected the handoff test to pass"
    return .selectedTest
  if line.startsWith "---- " then
    let .selectedTest := phase | throw "unexpected output"
    unless line == s!"---- {selected} stdout ----" do throw "wrong recording"
    return .polls 0
  if line.startsWith "competing" then
    let .polls seen := phase | throw "unexpected observation"
    unless seen < count do throw "extra observation"
    match check (seen + 1) (line.dropPrefix "competing ").copy with
    | .error cause => throw s!"sample {seen + 1}: {cause}"
    | .ok () => return .polls (seen + 1)
  if line.startsWith "ephyra:" then
    let .polls seen := phase | throw "unexpected campaign"
    unless seen == count && line.startsWith s!"ephyra: ok, {count} tests passed (" &&
        line.endsWith ", seed 20261227" do throw "missing observations or wrong campaign"
    return .reported
  return phase

def run : IO Unit := do
  let input ← IO.getStdin
  let mut phase := Phase.start
  repeat
    let line ← input.getLine
    if line.isEmpty then break
    phase ← IO.ofExcept (step phase line.trimAscii.copy)
  let .done := phase | throw (IO.userError "incomplete handoff test")
  IO.println s!"{count} first locks agree with both priority decisions."

end Conformance.Competing

def main : IO Unit := Conformance.Competing.run
