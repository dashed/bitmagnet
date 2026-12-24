module
public import StageLedger.Proof.Books
/-!
# The books of a crawler stage show what became of each item

`bitmagnet_stage_ledger` is the Rust crate, translated by Aeneas. `f x ⦃ r => P r ⦄` says that the call `f x`
ends, without a panic and without an overflow, and that its result has the property `P`.
-/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet.Stage

namespace bitmagnet_stage_ledger

/-- Books, and the entries of the batches at work. A batch is named by its number: the first is 0. In the
program each entry belongs to the task that works on the batch. -/
structure Office where
  ledger : Ledger
  entries : List (Nat × Entry) := []
  started : Nat := 0

/-- A call of the crate. `done` is the only one that brings a number along. -/
inductive Call where
  | take
  | start
  | find (batch : Nat)
  | handOn (batch : Nat) (how : HandedOn)
  | done (batch : Nat) (items : U64)
  | act (batch : Nat)
  | hasActed (batch : Nat)
  | finish (batch : Nat) (how : Ending)
  | close

/-- What happens to the stage of the specification at a call. -/
def Call.step : Call → Step
  | .take => .take
  | .start => .start
  | .find b => .find b
  | .handOn b how => .handOn b (match how with | .Taken => true | .Refused => false)
  | .done b n => .done b n.val
  | .act b => .act b
  | .hasActed b => .hasActed b
  | .finish b how => .finish b how.meant
  | .close => .close

namespace Office

def put (o : Office) (b : Nat) (t : Ledger) (e : Entry) : Office :=
  { o with ledger := t, entries := o.entries.map fun x => if x.1 = b then (b, e) else x }

/-- Calls the Rust code. Nobody has an entry of a batch that never was or that has ended, since `end` takes
it: then there is nothing to call, and the answer is `false`. -/
def call (o : Office) : Call → Result (Bool × Office)
  | .take => do
    let (answer, t) ← o.ledger.take
    ok (answer, { o with ledger := t })
  | .start => do
    let (entry, t) ← o.ledger.start
    match entry with
    | none => ok (false, { o with ledger := t })
    | some e => ok (true, ⟨t, (o.started, e) :: o.entries, o.started + 1⟩)
  | .find b => match o.entries.lookup b with
    | none => ok (false, o)
    | some e => do
      let (t, e) ← o.ledger.find e
      ok (true, o.put b t e)
  | .handOn b how => match o.entries.lookup b with
    | none => ok (false, o)
    | some e => do
      let (answer, t, e) ← o.ledger.hand_on e how
      ok (answer, o.put b t e)
  | .done b n => match o.entries.lookup b with
    | none => ok (false, o)
    | some e => do
      let (answer, t, e) ← o.ledger.done e n
      ok (answer, o.put b t e)
  | .act b => match o.entries.lookup b with
    | none => ok (false, o)
    | some e => do
      let e ← e.act
      ok (true, o.put b o.ledger e)
  | .hasActed b => match o.entries.lookup b with
    | none => ok (false, o)
    | some e => do
      let e ← e.has_acted
      ok (true, o.put b o.ledger e)
  | .finish b how => match o.entries.lookup b with
    | none => ok (false, o)
    | some e => do
      let t ← o.ledger.end e how
      ok (true, { o with ledger := t, entries := o.entries.filter fun x => x.1 ≠ b })
  | .close => do
    let t ← o.ledger.close
    ok (true, { o with ledger := t })

def calls (o : Office) : List Call → Result (List Bool × Office)
  | [] => ok ([], o)
  | c :: rest => do
    let (x, o) ← o.call c
    let (xs, o) ← o.calls rest
    ok (x :: xs, o)

end Office

end bitmagnet_stage_ledger
