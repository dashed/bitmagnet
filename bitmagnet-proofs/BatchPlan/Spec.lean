module
public import Bitmagnet.Queue.BatchPlan
/-!
# What a batch does

Written without the Rust code. `Bitmagnet.Queue.BatchPlan` says what one page does to a chunk; here are the
loops around it. The database is a function that may answer anything. `Promises.lean` proves that the Rust
code does this.
-/

@[expose] public section

namespace Bitmagnet.Queue.BatchPlan

/-- What the database answers when it is asked for the page after a torrent. The questions of a batch are
counted, because a table can change. Nothing is assumed about the answers here. -/
abbrev Answers := Nat → InfoHash → List InfoHash

inductive Unfinished where
  | refused
  /-- There was still a page or a chunk to come after the given number of them. -/
  | wantsMore
  deriving DecidableEq

/-- Gives a chunk one page after the other for as long as it wants one, but at most `pages`. -/
def Chunk.fill (ask : Answers) : (pages asked : Nat) → Chunk → Except Unfinished (List Plan × Nat × Chunk)
  | 0, asked, c => if c.wantsAPage then .error .wantsMore else .ok ([], asked, c)
  | pages + 1, asked, c =>
    if c.wantsAPage then
      match c.page (ask asked c.after) with
      | none => .error .refused
      | some (plan, next) =>
        match next.fill ask pages (asked + 1) with
        | .error why => .error why
        | .ok (plans, last) => .ok (plan.toList ++ plans, last)
    else .ok ([], asked, c)

/-- No chunk takes more pages than this, whatever the database answers. -/
def Request.pages (r : Request) : Nat := max 1 r.chunkSize.toNat

/-- A chunk after the other, each from the last torrent of the one before it. -/
def batch (ask : Answers) : (chunks asked : Nat) → Request → Except Unfinished (List (List Plan))
  | 0, _, _ => .error .wantsMore
  | chunks + 1, asked, r =>
    match (Chunk.new r).fill ask r.pages asked with
    | .error why => .error why
    | .ok (plans, asked, last) =>
      if last.ended then .ok [plans]
      else match batch ask chunks asked { r with after := last.after } with
        | .error why => .error why
        | .ok rest => .ok (plans :: rest)

end Bitmagnet.Queue.BatchPlan
