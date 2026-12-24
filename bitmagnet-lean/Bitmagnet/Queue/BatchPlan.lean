module

/-!
# The decisions of a batch

Which torrents of a batch go into which job, and where the next chunk starts. This stands for the crate
`bitmagnet-rs/crates/bitmagnet-batch-plan`, definition by definition. `BatchPlanner.lean` builds the
planner on it, as `BatchPlanner` in `bitmagnet-queue` does on the crate.
-/

@[expose] public section

namespace Bitmagnet.Queue

/-- The info hash of a torrent. The order is lexicographic, as it is for `bytea` in PostgreSQL. -/
abbrev InfoHash := Vector UInt8 20

namespace BatchPlan

/-- `Request` -/
structure Request where
  after : InfoHash
  pageSize : UInt64
  chunkSize : UInt64
  apisDisabled : Bool
  deriving DecidableEq, Repr

/-- `Chunk` -/
structure Chunk where
  request : Request
  after : InfoHash
  selected : UInt64
  ended : Bool
  deriving DecidableEq, Repr

/-- `Plan` -/
structure Plan where
  hashes : List InfoHash
  priority : Int32
  deriving DecidableEq, Repr

/-- `ascend`: each hash has to be above the one before it, and the first one above `previous`. -/
def ascendsFrom (previous : InfoHash) : List InfoHash → Bool
  | [] => true
  | hash :: rest => if hash ≤ previous then false else ascendsFrom hash rest

namespace Chunk

/-- `Chunk::new` -/
def new (request : Request) : Chunk where
  request := request
  after := request.after
  selected := 0
  ended := false

/-- `Chunk::wants_a_page` -/
def wantsAPage (c : Chunk) : Bool :=
  !c.ended && (c.selected = 0 || c.selected < c.request.chunkSize)

/-- `Chunk::page`: the job for the page, if it has torrents, and the chunk from there on. `none` if the
page is refused. -/
def page (c : Chunk) (hashes : List InfoHash) : Option (Option Plan × Chunk) :=
  if h : hashes = [] then
    some (none, { c with ended := true })
  else if c.request.pageSize > 0 ∧ hashes.length > c.request.pageSize.toNat then
    none
  else if !ascendsFrom c.after hashes then
    none
  else
    some (some { hashes, priority := if c.request.apisDisabled then 4 else 10 }, { c with
      after := hashes.getLast h
      -- `saturating_add`: `ofNatClamp` gives the largest `UInt64` for anything above it.
      selected := .ofNatClamp (c.selected.toNat + hashes.length)
      ended := c.ended || hashes.length < c.request.pageSize.toNat })

end Chunk

end BatchPlan

end Bitmagnet.Queue
