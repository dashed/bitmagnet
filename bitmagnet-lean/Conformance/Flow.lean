import Bitmagnet.Crawler.Flow
import Lean.Data.Json

open Lean (Json FromJson fromJson?)
open Bitmagnet.Crawler.Flow

namespace Conformance.Flow

private def stages := ["Triage", "GetPeers", "MetaInfo", "SaveTorrent", "Scrape", "SaveSource"]

private def counts {α : Type} [FromJson α] (state : Json) (key : String)
    (names := stages) : Except String (List α) := do
  let pairs : List (String × α) ← fromJson? (← state.getObjVal? key)
  unless pairs.map Prod.fst == names do throw s!"unexpected names in {key}"
  return pairs.map Prod.snd

/-- One settled observation from the crawler driver, including the independent
desks of the database, nodes and peers. A saved torrent is still on its way
to Scrape. The other way there comes straight from Triage. -/
private def observe (state : Json) : Except String (Option (Pipeline × List Nat)) := do
  let offered : List Nat ← fromJson? (← state.getObjVal? "offered")
  let sent ← counts (α := Nat) state "sent"
  let [inputs, _, metadata, torrents, scrapes, sources] := sent | throw "expected six stages"
  let [fresh, direct, known, blocked] ← counts (α := Nat) state "routed"
    ["New", "Scraped", "Known", "Blocked"] | throw "expected four routes"
  let reasons ← counts (α := Nat) state "ended"
    ["IsKnown", "IsBlocked", "NotLookedUp", "NoNode", "NoPeers", "NoInfo", "OutOfTime",
     "IsBanned", "TorrentRefused", "TorrentUnheard", "NotScraped",
     "SourceSaved", "SourceRefused", "SourceUnheard"]
  let [seen, filtered, miss, node, noneFound, info, late, unwanted, refused, lost, skipped,
       saved, rejected, unheard] := reasons | throw "expected all exits"
  unless inputs == offered.length && known == seen && blocked == filtered do return none
  let passed := [fresh + direct, metadata, torrents, scrapes - direct, sources, 0]
  let ended := [seen + filtered + miss, node + noneFound, info + late + unwanted,
    refused + lost, skipped, saved + rejected + unheard]
  let taken ← counts (α := Nat) state "taken"
  let dropped ← counts (α := Nat) state "dropped"
  let unsure ← counts (α := Nat) state "unsure"
  let asks ← counts (α := List Nat) state "asks"
  let [0, 0, 0, _, 0, _] := unsure | return none
  let mut books := []
  for r in sent, t in taken, p in passed, e in ended, d in dropped, u in unsure, a in asks do
    books := (⟨r, t, p, e, d, u, a.length⟩ : Stage) :: books
  let [source, scrape, torrent, info, peers, triage] := books | throw "expected six ledgers"
  -- Each saved row in the scripted histories produces one result for Scrape.
  let savedTorrents : Nat ← fromJson? (← state.getObjVal? "saved")
  unless torrent.resultsFit savedTorrents do return none
  return some (⟨triage, peers, info, torrent, scrape, source, direct, savedTorrents⟩, reasons)

/-- A single observation or a nonempty history. The final read may
repeat the last step. After a stop no more inputs may arrive. -/
def answer (line : String) : Except String Bool := do
  let (drained, input) : Bool × Json ← fromJson? (← Json.parse line)
  let history := match input with
    | .arr xs => xs
    | _ => #[input]
  let mut previous : Option (Pipeline × List Nat × Bool) := none
  for state in history do
    let some (p, exits) ← observe state | return false
    unless p.valid false do return false
    let stopped : Bool ← fromJson? (← state.getObjVal? "stopped")
    if let some (q, before, closed) := previous then
      unless q.followsWithSaves p && exitsGrow before exits do return false
      if closed && (!stopped || p.triage.received != q.triage.received) then return false
    previous := some (p, exits, stopped)
  let some (last, _) := previous | throw "empty history"
  return !drained || last.valid true

end Conformance.Flow

partial def main : IO UInt32 := do
  let line ← (← IO.getStdin).getLine
  if line.isEmpty then return 0
  match Conformance.Flow.answer line with
  | .error _ => return 2
  | .ok ok =>
    (← IO.getStdout).putStrLn (Json.bool ok).compress
    (← IO.getStdout).flush
    main
