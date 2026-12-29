import Bitmagnet.Crawler.Single
import Lean.Data.Json

open Lean (Json FromJson fromJson?)
open Bitmagnet.Crawler.Flow
open Bitmagnet.Crawler.Single (View)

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
private def observe (state : Json) (single : Bool) : Except String (Option (View × List Nat)) := do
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
  let groups := [[seen, filtered, miss], [node, noneFound], [info, late, unwanted],
    [refused, lost], [skipped], [saved, rejected, unheard]]
  let ended := groups.map List.sum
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
  let p : Pipeline := ⟨triage, peers, info, torrent, scrape, source, direct, savedTorrents⟩
  let causes := groups.zipWith (fun group s => group ++ [s.dropped, s.unsure]) p.stages
  let rows ← if single then do
    let torrents : List Nat ← fromJson? (← state.getObjVal? "torrents")
    let sources : List Nat ← fromJson? (← state.getObjVal? "sources")
    pure [torrents, sources]
  else pure []
  let view : View := ⟨p, offered, asks, causes, rows⟩
  if single && !view.records lost saved unheard then return none
  return some (view, reasons)

/-- A single observation or a nonempty history. The final read may
repeat the last step. After a stop no more inputs may arrive. For a single item,
the script puts its original offer before the drain flag. These scripts
include a reading after every command, in particular before the cutoff. -/
def answer (line : String) : Except String Bool := do
  let (key, drained, input) : Option Nat × Bool × Json ←
    match (← (← Json.parse line).getArr?).toList with
      | [drain, states] => pure (none, ← drain.getBool?, states)
      | [item, drain, states] => pure (some (← item.getNat?), ← drain.getBool?, states)
      | _ => throw "expected a drain flag and observations, optionally preceded by an item"
  let history := match input with
    | .arr xs => xs
    | _ => #[input]
  let mut previous : Option (Pipeline × List Nat × Bool × Bool) := none
  let mut views := []
  for state in history do
    let some (v, exits) ← observe state key.isSome | return false
    if key.isSome then views := v :: views
    let p := v.p
    unless p.valid false do return false
    let stopped : Bool ← fromJson? (← state.getObjVal? "stopped")
    let cut ← if key.isSome then do
      (← state.getObjVal? "cut_off").getBool?
    else pure false
    if let some (q, before, closed, wasCut) := previous then
      unless q.followsWithSaves p && exitsGrow before exits do return false
      if closed && (!stopped || p.triage.received != q.triage.received) then return false
      if wasCut && !cut then return false
      if cut && !wasCut && (!closed || !View.interrupted q p) then return false
    else if cut then return false
    previous := some (p, exits, stopped, cut)
  let some (last, _) := previous | throw "empty history"
  if let some item := key then
    let initial :: later := views.reverse | throw "no initial reading"
    return initial.offered.isEmpty && initial.valid false && View.history item drained later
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
