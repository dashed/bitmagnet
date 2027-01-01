import Bitmagnet.Crawler.CachedBlockFilter
import Lean.Data.Json

open Lean (Json fromJson?)
open Bitmagnet.Crawler.CachedBlockFilter

namespace Conformance.CachedBlockFilter

private def parsePair (j : Json) : Except String (Nat × Nat) := do
  match j with
  | .arr #[k, v] =>
    let key : Nat ← fromJson? k
    let val : Nat ← fromJson? v
    return (key, val)
  | _ => throw "expected [hash_id, epoch] pair"

private def parsePairs (j : Json) : Except String (List (Nat × Nat)) := do
  match j with
  | .arr xs => xs.toList.mapM parsePair
  | _ => throw "expected array of [hash_id, epoch] pairs"

private def parseSnapshot (j : Json) : Except String Snapshot := do
  let obj := match j.getObjVal? "state" with
    | .ok inner => inner
    | .error _ => j
  let ttl : Nat ← fromJson? (← obj.getObjVal? "ttl")
  let maxLocal : Nat ← fromJson? (← obj.getObjVal? "max_local")
  let dbBlocked : List Nat ← fromJson? (← obj.getObjVal? "db_blocked")
  let localCommitted : List Nat ← fromJson? (← obj.getObjVal? "local_committed")
  let epoch : Nat ← fromJson? (← obj.getObjVal? "epoch")
  let evictedAtEpoch : Nat ← fromJson? (← obj.getObjVal? "evicted_at_epoch")
  let locallyBlocked ← parsePairs (← obj.getObjVal? "locally_blocked")
  let hasSnapshot : Bool ← fromJson? (← obj.getObjVal? "has_snapshot")
  let snapshotBlocked : List Nat ← fromJson? (← obj.getObjVal? "snapshot_blocked")
  let snapshotAge : Nat ← fromJson? (← obj.getObjVal? "snapshot_age")
  let snapshotCaptureAge : Nat ← fromJson? (← obj.getObjVal? "snapshot_capture_age")
  let refreshInflight : Bool ← fromJson? (← obj.getObjVal? "refresh_inflight")
  let refreshAge : Nat ← fromJson? (← obj.getObjVal? "refresh_age")
  let lastFilterOk : Bool ← fromJson? (← obj.getObjVal? "last_filter_ok")
  let failedOpen : Bool ← fromJson? (← obj.getObjVal? "failed_open")
  let servedExpired : Bool ← fromJson? (← obj.getObjVal? "served_expired")
  let refusedValid : Bool ← fromJson? (← obj.getObjVal? "refused_valid")
  return {
    ttl, maxLocal, dbBlocked, localCommitted, epoch, evictedAtEpoch,
    locallyBlocked, hasSnapshot, snapshotBlocked, snapshotAge,
    snapshotCaptureAge, refreshInflight, refreshAge, lastFilterOk,
    failedOpen, servedExpired, refusedValid
  }

def answer (line : String) : Except String Bool := do
  let parsed ← Json.parse line
  match parsed with
  | .arr xs =>
    let list ← xs.toList.mapM parseSnapshot
    return checkHistory list
  | obj =>
    let snap ← parseSnapshot obj
    return snap.fits

end Conformance.CachedBlockFilter

partial def main : IO UInt32 := do
  let line ← (← IO.getStdin).getLine
  if line.isEmpty then return 0
  match Conformance.CachedBlockFilter.answer line with
  | .error err =>
    (← IO.getStderr).putStrLn err
    return 2
  | .ok ok =>
    (← IO.getStdout).putStrLn (Json.bool ok).compress
    (← IO.getStdout).flush
    main
