module
public import SavePlan.Translated
public import SavePlan.Spec
/-!
# What a batch asks the translated code

The caller loops in `persist_torrent.rs`, `persist_torrent_worker.rs`, `persist_source.rs` and `chunks.rs`
are written here by hand.

**What this assumes of them:**

- A lookup asks for distinct full hashes. Each reply row goes to the same lookup, with the position returned by
  binary search. Only a complete reply contributes any names. The database and the search are outside the proof.
- A scrape batch offers each hash once per occurrence to a new name table. It keeps the whole observation when the table says yes.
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

/-- What the caller hands to the writer. Each successful find keeps its own name and payload.
The payload can label the occurrence even if two finds have identical metadata. -/
def selectedRows {α : Type} (xs : List (Found × α)) (vs : List Verdict) : List (Bitmagnet.SavePlan.Name × α) :=
  ((xs.zip vs).filter fun x => x.2.means = .save).map fun x => (x.1.1.means.name, x.1.2)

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

/-- The caller in `persist_source.rs` keeps an observation and both of its counts together.
The payload can be any type because the decision reads only the 20 bytes of the name. -/
abbrev Observation (α : Type) := Array U8 20#usize × α

/-- Ask the translated name table once per observation, in input order. -/
def selectSources {α : Type} (table : names.Names) : List (Observation α) → Result (List (Observation α))
  | [] => ok []
  | first :: later => do
    let (fresh, table) ← names.Names.is_new table first.1
    let kept ← selectSources table later
    ok (if fresh then first :: kept else kept)

/-- A batch starts with no names. -/
def firstSources {α : Type} (xs : List (Observation α)) : Result (List (Observation α)) := do
  let table ← names.Names.none
  selectSources table xs

/-- One row from a lookup, with the position supplied by the caller's binary search.
An absent or wrong position is an input to the check. -/
structure LookupRow where
  position : Option Usize
  full : Array U8 32#usize
  primary : Array U8 20#usize

def LookupRow.pair (r : LookupRow) : Bitmagnet.SavePlan.Full × Bitmagnet.SavePlan.Name :=
  (bytes r.full, bytes r.primary)

def LookupRow.placed (r : LookupRow) (asked : List Bitmagnet.SavePlan.Full) : Prop :=
  match r.position with
  | none => False
  | some i => asked[i.val]? = some (bytes r.full)

def choices (slots : stored.Lookup) : List (Bitmagnet.SavePlan.Full × Option Bitmagnet.SavePlan.Name) :=
  slots.val.map fun p => (bytes p.1, p.2.map bytes)

/-- The worker's short-circuit fold. It only reads the result after the last row. -/
def takeRows (slots : stored.Lookup) : List LookupRow → Result (Option stored.Lookup)
  | [] => do
    let answer ← stored.Lookup.names slots
    ok (some answer)
  | row :: rest => do
    let more ← stored.Lookup.with_row slots row.position row.full row.primary
    match more with
    | none => ok none
    | some next => takeRows next rest

/-- A fresh lookup for one question. With no rows the worker skips the allocation entirely.
The resulting empty set of names to insert is the same. -/
def resolve (asked : Slice (Array U8 32#usize)) (rows : List LookupRow) : Result (Option stored.Lookup) := do
  let slots ← stored.Lookup.new asked
  takeRows slots rows

end bitmagnet_save_plan
