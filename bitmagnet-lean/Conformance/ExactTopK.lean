import Bitmagnet.StorageOpt.ExactTopK
import Lean.Data.Json

open Lean (Json fromJson? toJson)
open Bitmagnet.StorageOpt.ExactTopK

namespace Conformance.ExactTopK

private def parseHit (j : Json) : Except String Hit := do
  let score : Nat ← fromJson? (← j.getObjVal? "score")
  let tieSecondary : Nat ← fromJson? (← j.getObjVal? "tie_secondary")
  let rowId : Nat ← fromJson? (← j.getObjVal? "row_id")
  let publishedAt : Nat ← fromJson? (← j.getObjVal? "published_at")
  let eligible : Bool ← fromJson? (← j.getObjVal? "eligible")
  return { score, tieSecondary, rowId, publishedAt, eligible }

private def parseBound (j : Json) : Except String (Option ScoreBound) := do
  if j.isNull then
    return none
  let kind : String ← fromJson? (← j.getObjVal? "kind")
  match kind with
  | "score_only" =>
    let maxScore : Nat ← fromJson? (← j.getObjVal? "max_score")
    return some (.scoreOnly maxScore)
  | "with_tie" =>
    let maxScore : Nat ← fromJson? (← j.getObjVal? "max_score")
    let maxSecondary : Nat ← fromJson? (← j.getObjVal? "max_secondary")
    let maxRowId : Nat ← fromJson? (← j.getObjVal? "max_row_id")
    return some (.withTie maxScore maxSecondary maxRowId)
  | other => throw s!"unknown bound kind: {other}"

private def parseStep (j : Json) : Except String ScanStep := do
  let hit ← parseHit (← j.getObjVal? "hit")
  let boundAfter ← parseBound (← j.getObjVal? "bound_after")
  return { hit, boundAfter }

private def hitToJson (h : Hit) : Json :=
  .mkObj [
    ("score", toJson h.score),
    ("tie_secondary", toJson h.tieSecondary),
    ("row_id", toJson h.rowId),
    ("published_at", toJson h.publishedAt),
    ("eligible", toJson h.eligible)
  ]

private def pageToJson (p : PageResult) : Json :=
  .mkObj [
    ("items", Json.arr (p.items.map hitToJson).toArray),
    ("has_next_page", toJson p.hasNextPage)
  ]

def answer (line : String) : Except String Json := do
  let parsed ← Json.parse line
  let op : String ← fromJson? (← parsed.getObjVal? "op")
  match op with
  | "scan" =>
    let offset : Nat ← fromJson? (← parsed.getObjVal? "offset")
    let limit : Nat ← fromJson? (← parsed.getObjVal? "limit")
    let wantNextPage : Bool ← fromJson? (← parsed.getObjVal? "want_next_page")
    let stepsJson ← parsed.getObjVal? "steps"
    let steps ← match stepsJson with
      | .arr xs => xs.toList.mapM parseStep
      | _ => throw "expected steps array"
    let full := fullScanPage (steps.map (·.hit)) offset limit wantNextPage
    let early := scanWithEarlyStop steps offset limit wantNextPage
    return .mkObj [
      ("full", pageToJson full),
      ("early", pageToJson early.page),
      ("stopped_early", toJson early.stoppedEarly),
      ("scanned", toJson early.scanned),
      ("skipped", toJson early.skipped),
      ("exact_match", toJson (early.page == full))
    ]
  | "torznab_newest" =>
    let ranked : Nat ← fromJson? (← parsed.getObjVal? "ranked")
    let offset : Nat ← fromJson? (← parsed.getObjVal? "offset")
    let limit : Nat ← fromJson? (← parsed.getObjVal? "limit")
    let wantNextPage : Bool ← fromJson? (← parsed.getObjVal? "want_next_page")
    let rowsJson ← parsed.getObjVal? "rows"
    let rows ← match rowsJson with
      | .arr xs => xs.toList.mapM parseHit
      | _ => throw "expected rows array"
    let exact := fullScanPage rows offset limit wantNextPage
    let newest := torznabNewestPage rows ranked offset limit wantNextPage
    let afterCutoff := buggyFilterAfterCutoffPage rows ranked offset limit wantNextPage
    return .mkObj [
      ("exact", pageToJson exact),
      ("torznab_newest", pageToJson newest),
      ("buggy_filter_after_cutoff", pageToJson afterCutoff)
    ]
  | other => throw s!"unknown op: {other}"

end Conformance.ExactTopK

partial def main : IO UInt32 := do
  let line ← (← IO.getStdin).getLine
  if line.isEmpty then return 0
  match Conformance.ExactTopK.answer line with
  | .error err =>
    (← IO.getStderr).putStrLn err
    return 2
  | .ok resp =>
    (← IO.getStdout).putStrLn resp.compress
    (← IO.getStdout).flush
    main
