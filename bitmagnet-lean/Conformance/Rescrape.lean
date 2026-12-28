import Bitmagnet.Crawler.Rescrape
import Lean.Data.Json

open Lean (Json)

namespace Conformance.Rescrape

/-- One fully described row, with presence bits for the two counts. -/
def answer (line : String) : Except String Bool := do
  let [now, age, counted, seeders, leechers] := (← (← Json.parse line).getArr?).toList
    | throw "expected a clock, minimum age, timestamp and two count flags"
  let stamp ← if counted.isNull then pure none else some <$> counted.getInt?
  return Bitmagnet.Crawler.Rescrape.ask (← now.getInt?) (← age.getNat?) stamp
    (← seeders.getBool?) (← leechers.getBool?)

end Conformance.Rescrape

partial def main : IO UInt32 := do
  let line ← (← IO.getStdin).getLine
  if line.isEmpty then return 0
  match Conformance.Rescrape.answer line with
  | .error _ => return 2
  | .ok route =>
    (← IO.getStdout).putStrLn (Json.bool route).compress
    (← IO.getStdout).flush
    main
