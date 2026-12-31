import Bitmagnet.Crawler.NodeHandover
import Lean.Data.Json

open Lean (Json FromJson fromJson?)
open Bitmagnet.Crawler.NodeHandover

namespace Conformance.NodeHandover

private def parseSnapshot (j : Json) : Except String Snapshot := do
  -- Accept either bare snapshot objects or `{"state": {...}}` trace lines.
  let obj := match j.getObjVal? "state" with
    | .ok inner => inner
    | .error _ => j
  let maxHandovers : Nat ← fromJson? (← obj.getObjVal? "max_handovers")
  let queueCap : Nat ← fromJson? (← obj.getObjVal? "queue_cap")
  let queue : Nat ← fromJson? (← obj.getObjVal? "queue")
  let receiverClosed : Bool ← fromJson? (← obj.getObjVal? "receiver_closed")
  let stopped : Bool ← fromJson? (← obj.getObjVal? "stopped")
  let activeHandovers : Nat ← fromJson? (← obj.getObjVal? "active_handovers")
  let inFlight : Nat ← fromJson? (← obj.getObjVal? "in_flight")
  let offered : Nat ← fromJson? (← obj.getObjVal? "offered")
  let queued : Nat ← fromJson? (← obj.getObjVal? "queued")
  let droppedFull : Nat ← fromJson? (← obj.getObjVal? "dropped_full")
  let droppedTimedOut : Nat ← fromJson? (← obj.getObjVal? "dropped_timed_out")
  let droppedClosed : Nat ← fromJson? (← obj.getObjVal? "dropped_closed")
  let droppedStopped : Nat ← fromJson? (← obj.getObjVal? "dropped_stopped")
  return {
    maxHandovers, queueCap, queue, receiverClosed, stopped, activeHandovers,
    inFlight, offered, queued, droppedFull, droppedTimedOut, droppedClosed, droppedStopped
  }

/-- Accepts either `[drained, states]` (request-response protocol used by Rust
`lean_program`) or a single JSON trace object / array of trace lines. -/
def answer (line : String) : Except String Bool := do
  let parsed ← Json.parse line
  match parsed with
  | .arr #[drain, states] =>
    let drained ← drain.getBool?
    let list ← match states with
      | .arr xs => xs.toList.mapM parseSnapshot
      | single => return (← parseSnapshot single).fits drained
    return checkHistory drained list
  | .arr xs =>
    let list ← xs.toList.mapM parseSnapshot
    return checkHistory false list
  | obj =>
    let snap ← parseSnapshot obj
    return snap.fits false

end Conformance.NodeHandover

partial def main : IO UInt32 := do
  let line ← (← IO.getStdin).getLine
  if line.isEmpty then return 0
  match Conformance.NodeHandover.answer line with
  | .error err =>
    (← IO.getStderr).putStrLn err
    return 2
  | .ok ok =>
    (← IO.getStdout).putStrLn (Json.bool ok).compress
    (← IO.getStdout).flush
    main
