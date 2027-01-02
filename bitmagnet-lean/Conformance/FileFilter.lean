import Bitmagnet.StorageOpt.FileFilter
import Lean.Data.Json

open Lean (Json fromJson?)
open Bitmagnet.StorageOpt.FileFilter

namespace Conformance.FileFilter

private def parseFileEntry (j : Json) : Except String FileEntry := do
  let index : Nat ← fromJson? (← j.getObjVal? "index")
  let path : String ← fromJson? (← j.getObjVal? "path")
  let extension : String ← fromJson? (← j.getObjVal? "extension")
  let size : Nat ← fromJson? (← j.getObjVal? "size")
  return { index, path, extension, size }

private def parseFileList (j : Json) : Except String (List FileEntry) := do
  match j with
  | .arr xs => xs.toList.mapM parseFileEntry
  | _ => throw "expected array of file entries"

private def parseListState (j : Json) : Except String FileListState := do
  let kind : String ← fromJson? (← j.getObjVal? "kind")
  match kind with
  | "known_complete" =>
    let files ← parseFileList (← j.getObjVal? "files")
    return .knownComplete files
  | "absent_by_policy" => return .absentByPolicy
  | "partial" =>
    let files ← parseFileList (← j.getObjVal? "files")
    return .partialList files
  | "stale" =>
    let files ← parseFileList (← j.getObjVal? "files")
    return .stale files
  | "missing" => return .missing
  | "damaged" => return .damaged
  | other => throw s!"unknown FileListState kind: {other}"

private def parseFreshness (j : Json) : Except String SummaryFreshness := do
  let s : String ← fromJson? j
  match s with
  | "current" => return .current
  | "stale" => return .stale
  | "absent" => return .absent
  | other => throw s!"unknown SummaryFreshness: {other}"

private def parseInterval (j : Json) : Except String SizeInterval := do
  let min : Nat ← fromJson? (← j.getObjVal? "min")
  let max : Nat ← fromJson? (← j.getObjVal? "max")
  return { min, max }

private def parseQuery (j : Json) : Except String FileFilterQuery := do
  let extension : String ← fromJson? (← j.getObjVal? "extension")
  let interval ← parseInterval (← j.getObjVal? "interval")
  return { extension, interval }

private def parseGroups (j : Json) : Except String (List (List Nat)) := do
  match j with
  | .arr xs => xs.toList.mapM (fun g => fromJson? g)
  | _ => throw "expected array of Nat arrays for groups"

private def statusToJson : EvidenceStatus → Json
  | .absentByPolicy => Json.str "absent_by_policy"
  | .partialList => Json.str "partial"
  | .stale => Json.str "stale"
  | .missing => Json.str "missing"
  | .damaged => Json.str "damaged"

private def outcomeToJson : OracleOutcome → Json
  | .definitive b => Json.mkObj [("kind", "definitive"), ("matched", Json.bool b)]
  | .unavailable st => Json.mkObj [("kind", "unavailable"), ("status", statusToJson st)]

private def reasonToJson : FallbackReason → Json
  | .boundaryStraddle => Json.mkObj [("kind", "boundary_straddle")]
  | .staleSummary => Json.mkObj [("kind", "stale_summary")]
  | .missingSummary => Json.mkObj [("kind", "missing_summary")]
  | .incompleteEvidence st => Json.mkObj [("kind", "incomplete_evidence"), ("status", statusToJson st)]
  | .outOfDomain => Json.mkObj [("kind", "out_of_domain")]

private def decisionToJson : SummaryDecision → Json
  | .yes => Json.mkObj [("kind", "yes")]
  | .no => Json.mkObj [("kind", "no")]
  | .unknown r => Json.mkObj [("kind", "unknown"), ("reason", reasonToJson r)]

def answer (line : String) : Except String Json := do
  let j ← Json.parse line
  let state ← parseListState (← j.getObjVal? "state")
  let freshness ← parseFreshness (← j.getObjVal? "freshness")
  let groups ← parseGroups (← j.getObjVal? "groups")
  let query ← parseQuery (← j.getObjVal? "query")
  let (occ, allInDomain) :=
    match state with
    | .knownComplete files =>
      let sizes := sizesForExtension files query.extension
      (summaryOf groups sizes, allSizesInGroups groups sizes)
    | _ =>
      (groups.map (fun _ => false), true)
  let full := evalFullList state query
  let decision := evalSummary state.unavailableStatus freshness groups occ allInDomain query.interval
  let combined := evalWithFallback state freshness groups occ allInDomain query
  return Json.mkObj [
    ("full_list", outcomeToJson full),
    ("occupancy", Json.arr (occ.toArray.map Json.bool)),
    ("all_in_domain", Json.bool allInDomain),
    ("summary_decision", decisionToJson decision),
    ("with_fallback", outcomeToJson combined)
  ]

end Conformance.FileFilter

partial def main : IO UInt32 := do
  let line ← (← IO.getStdin).getLine
  if line.isEmpty then return 0
  match Conformance.FileFilter.answer line with
  | .error err =>
    (← IO.getStderr).putStrLn err
    return 2
  | .ok out =>
    (← IO.getStdout).putStrLn out.compress
    (← IO.getStdout).flush
    main
