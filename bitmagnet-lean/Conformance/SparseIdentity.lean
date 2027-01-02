import Bitmagnet.StorageOpt.SparseIdentity
import Lean.Data.Json

open Lean (Json fromJson? toJson)
open Bitmagnet.StorageOpt.SparseIdentity

namespace Conformance.SparseIdentity

private def parseOptNat (j : Json) : Except String (Option Nat) :=
  match j with
  | .null => return none
  | other => return some (← fromJson? other)

private def parseRow (j : Json) : Except String TorrentRow := do
  let pk : Nat ← fromJson? (← j.getObjVal? "pk")
  let v1 ← parseOptNat (← j.getObjVal? "v1")
  let v2Prefix ← parseOptNat (← j.getObjVal? "v2_prefix")
  let v2Suffix : Nat := match j.getObjVal? "v2_suffix" with
    | .ok s => match fromJson? s with | .ok n => n | .error _ => 0
    | .error _ => 0
  let v2 := v2Prefix.map (fun p => ⟨p, v2Suffix⟩)
  return { infoHash := pk, infoHashV1 := v1, infoHashV2 := v2 }

private def parseRows (j : Json) : Except String (List TorrentRow) := do
  match j with
  | .arr xs => xs.toList.mapM parseRow
  | _ => throw "expected array of rows"

def answer (line : String) : Except String Json := do
  let parsed ← Json.parse line
  let rows ← parseRows (← parsed.getObjVal? "rows")
  let batch : List Nat ← fromJson? (← parsed.getObjVal? "batch")
  return Json.mkObj [
    ("full", toJson (evalFull rows batch)),
    ("sparse", toJson (evalSparse rows batch)),
    ("broken_alias_only", toJson (evalBrokenAliasOnly rows batch)),
    ("broken_null_v1", toJson (evalBrokenAssumePrimaryIsV1 rows batch))
  ]

end Conformance.SparseIdentity

partial def main : IO UInt32 := do
  let line ← (← IO.getStdin).getLine
  if line.isEmpty then return 0
  match Conformance.SparseIdentity.answer line with
  | .error err =>
    (← IO.getStderr).putStrLn err
    return 2
  | .ok reply =>
    (← IO.getStdout).putStrLn reply.compress
    (← IO.getStdout).flush
    main
