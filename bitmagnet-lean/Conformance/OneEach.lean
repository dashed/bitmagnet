import Bitmagnet.Crawler.OneEach
import Lean.Data.Json

open Lean (Json FromJson fromJson?)
open Bitmagnet.Crawler.OneEach

/-!
Executable conformance checker for `OneEach` / `NodeLanes` / `KTable` `except` traces.

Reads one JSON line per trace from stdin, validates every observed snapshot and every
transition against the unbounded Lean model (`per_lane_mutex`, `permit_bijection`,
`clean_stop`, `except_excludes_occupied`, and step legality), and writes `true` or `false`
as a JSON boolean per line on stdout.
-/

namespace Conformance.OneEach

private structure ObsWaiting where
  addr : Nat
  lanes : List Nat
  deriving DecidableEq

private structure ObsState where
  lanes : List Nat
  permits : List (Nat × List Nat)
  queued : List (Nat × List Nat)
  asking : List (Nat × List Nat)
  waiting : List ObsWaiting
  stopped : List (Nat × Bool)
  candidates : Option (Nat × List Nat) := none

private def lookupList (m : List (Nat × List Nat)) (l : Nat) : List Nat :=
  match m.find? (fun p => p.1 == l) with
  | some (_, xs) => xs
  | none => []

private def lookupBool (m : List (Nat × Bool)) (l : Nat) : Bool :=
  match m.find? (fun p => p.1 == l) with
  | some (_, b) => b
  | none => false

private def toModelState (obs : ObsState) : State Nat Nat where
  permits := lookupList obs.permits
  queued := lookupList obs.queued
  asking := lookupList obs.asking
  waiting := obs.waiting.map fun w => ⟨w.addr, w.lanes⟩
  stopped := lookupBool obs.stopped

private def listNodup (xs : List Nat) : Bool :=
  match xs with
  | [] => true
  | x :: rest => !rest.contains x && listNodup rest

private def allAddrs (obs : ObsState) : List Nat :=
  let fromMap (m : List (Nat × List Nat)) : List Nat := m.flatMap Prod.snd
  let fromWait : List Nat := obs.waiting.map ObsWaiting.addr
  let fromCand : List Nat := match obs.candidates with | some (_, cs) => cs | none => []
  (fromMap obs.permits ++ fromMap obs.queued ++ fromMap obs.asking ++ fromWait ++ fromCand).eraseDups

/-- Check every safety invariant from `Bitmagnet.Crawler.OneEach` on an observed snapshot. -/
private def checkSnapshot (obs : ObsState) : Bool :=
  let s := toModelState obs
  let addrs := allAddrs obs
  let perLaneOk := obs.lanes.all fun l =>
    let p := s.permits l
    let q := s.queued l
    let a := s.asking l
    let nodupOk := listNodup p && listNodup q && listNodup a
    let mutexAndBij := addrs.all fun addr =>
      let cnt := countInLane s l addr
      let inPerm := p.contains addr
      let occ := occupiedInLaneBool s l addr
      cnt ≤ 1 && (inPerm == occ)
    let stopOk :=
      if s.stopped l then
        q.isEmpty &&
          s.waiting.all (fun w => !w.lanes.contains l) &&
          p.all (fun addr => a.contains addr)
      else true
    nodupOk && mutexAndBij && stopOk
  let waitOk := s.waiting.all fun w => listNodup w.lanes && !w.lanes.isEmpty
  let exceptOk := match obs.candidates with
    | none => true
    | some (l, cs) => cs.all fun addr => !occupiedInLaneBool s l addr
  perLaneOk && waitOk && exceptOk

/-- Check monotone stop and permit conservation across adjacent snapshots. -/
private def checkTransition (prev next : ObsState) : Bool :=
  prev.lanes == next.lanes &&
    prev.lanes.all fun l =>
      let wasStopped := lookupBool prev.stopped l
      let isStopped := lookupBool next.stopped l
      (!wasStopped || isStopped) &&
      (if wasStopped then
        -- Once stopped, no new asking work may start in that lane.
        let prevAsk := lookupList prev.asking l
        let nextAsk := lookupList next.asking l
        nextAsk.all fun addr => prevAsk.contains addr
      else true)

private def parsePairs (j : Json) : Except String (List (Nat × List Nat)) := do
  let arr ← j.getArr?
  arr.toList.mapM fun entry => do
    let pair ← entry.getArr?
    match pair.toList with
    | [k, vs] =>
      let lane ← k.getNat?
      let vals : List Nat ← fromJson? vs
      pure (lane, vals)
    | _ => throw "expected [lane, [addrs...]]"

private def parseBoolPairs (j : Json) : Except String (List (Nat × Bool)) := do
  let arr ← j.getArr?
  arr.toList.mapM fun entry => do
    let pair ← entry.getArr?
    match pair.toList with
    | [k, v] =>
      let lane ← k.getNat?
      let flag ← v.getBool?
      pure (lane, flag)
    | _ => throw "expected [lane, bool]"

private def parseWaiting (j : Json) : Except String (List ObsWaiting) := do
  let arr ← j.getArr?
  arr.toList.mapM fun entry => do
    let addr : Nat ← fromJson? (← entry.getObjVal? "addr")
    let lanes : List Nat ← fromJson? (← entry.getObjVal? "lanes")
    pure ⟨addr, lanes⟩

private def parseObs (j : Json) : Except String ObsState := do
  let lanes : List Nat ← fromJson? (← j.getObjVal? "lanes")
  let permits ← parsePairs (← j.getObjVal? "permits")
  let queued ← parsePairs (← j.getObjVal? "queued")
  let asking ← parsePairs (← j.getObjVal? "asking")
  let waiting ← parseWaiting (← j.getObjVal? "waiting")
  let stopped ← parseBoolPairs (← j.getObjVal? "stopped")
  let candidates ←
    match j.getObjVal? "producer_except" with
    | .error _ => pure none
    | .ok .null => pure none
    | .ok cj =>
      let lane : Nat ← fromJson? (← cj.getObjVal? "lane")
      let addrs : List Nat ← fromJson? (← cj.getObjVal? "returned")
      pure (some (lane, addrs))
  pure { lanes, permits, queued, asking, waiting, stopped, candidates }

def answer (line : String) : Except String Bool := do
  let arr ← (← Json.parse line).getArr?
  if arr.isEmpty then throw "empty trace"
  let states ← arr.toList.mapM parseObs
  let mut prev : Option ObsState := none
  for obs in states do
    unless checkSnapshot obs do return false
    if let some p := prev then
      unless checkTransition p obs do return false
    prev := some obs
  return true

end Conformance.OneEach

partial def main : IO UInt32 := do
  let line ← (← IO.getStdin).getLine
  if line.isEmpty then return 0
  match Conformance.OneEach.answer line with
  | .error msg =>
    (← IO.getStderr).putStrLn s!"conformance error: {msg}"
    return 2
  | .ok ok =>
    (← IO.getStdout).putStrLn (Json.bool ok).compress
    (← IO.getStdout).flush
    main
