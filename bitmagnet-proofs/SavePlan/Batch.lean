module
public import SavePlan.Translated
public import SavePlan.Spec
/-!
# What a batch asks the translated code

`persist_torrent.rs` and `chunks.rs` of `bitmagnet-dht-crawler` are not translated.

**What this assumes of them:**

- A new `Batch` gets one find after the other, each once, and what it says is done.
- `chunks` asks for the first chunk from row 0 on, then for the one after it, until there is none. It hands on the
  rows that the answer names.
-/

@[expose] public section

open Aeneas Aeneas.Std Result

namespace bitmagnet_save_plan

def byte (x : U8) : UInt8 := ⟨x.bv⟩

/-- The bytes of a hash. -/
def bytes {n : Usize} (h : Array U8 n) : List UInt8 := h.val.map byte

/-- What a find of the code is in the specification. -/
def Found.means (f : Found) : Bitmagnet.SavePlan.Find :=
  { «name» := bytes f.name, v1 := f.v1.map bytes, v2 := f.v2.map bytes, stored := f.stored.map bytes }

def Verdict.means : Verdict → Bitmagnet.SavePlan.Verdict
  | .Save => .save
  | .HasAnotherName => .hasAnotherName
  | .Again => .again
  | .WrongMetadata => .wrongMetadata

/-- Shows the batch one find after the other. -/
def Batch.finds (batch : Batch) : List Found → Result (List Verdict)
  | [] => ok []
  | f :: later => do
    let (verdict, batch) ← batch.find f
    let verdicts ← batch.finds later
    ok (verdict :: verdicts)

/-- What a new batch says about these finds. -/
def verdicts (finds : List Found) : Result (List Verdict) := do
  let batch ← Batch.empty
  batch.finds finds

/-- The chunks of `rows` from `first` on, if the code is asked at most `asked` times. -/
def rowsFrom {α : Type} (rows : List α) (all atMost first : Usize) : (asked : Nat) → Result (List (List α))
  | 0 => ok []
  | asked + 1 => do
    let chunk ← chunks.chunk all first atMost
    match chunk with
    | none => ok []
    | some c => do
      let next ← c.first + c.rows
      let later ← rowsFrom rows all atMost next asked
      ok ((rows.drop c.first.val).take c.rows.val :: later)

end bitmagnet_save_plan
