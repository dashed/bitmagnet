module
public import BatchPlan.Spec
public import BatchPlan.Proof.Page
/-! The loops of the Rust code around a chunk, with the translated functions in them. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet.Queue
open BatchPlan (Unfinished)

namespace bitmagnet_batch_plan

def rawByteOf (b : UInt8) : U8 := ⟨b.toBitVec⟩

/-- The bytes of a hash. -/
def rawOf (h : InfoHash) : RawHash :=
  Std.Array.from (h.toList.map rawByteOf) (by rw [List.length_map, Vector.length_toList]; rfl)

theorem hashOf_rawOf (h : InfoHash) : hashOf (rawOf h) = h := by
  apply Vector.toList_inj.1
  have back : byteOf ∘ rawByteOf = id := rfl
  change (rawOf h).val.map byteOf = h.toList
  rw [rawOf, Std.Array.from_val, List.map_map, back, List.map_id]

theorem rawOf_hashOf (a : RawHash) : rawOf (hashOf a) = a := hashOf_injective (hashOf_rawOf _)

/-- What the database answers to the code, when it is asked for the page after a torrent. The questions are
counted, because a table can change. Nothing is assumed about the answers here. -/
abbrev Pages := Nat → RawHash → alloc.vec.Vec RawHash

def Pages.means (ask : Pages) : BatchPlan.Answers := fun asked after => hashesOf (ask asked (rawOf after))

/-- How `handle_process_torrent_batch_payload_with_clock` fills a chunk: it asks for a page for as long as
the chunk wants one, but here at most `pages` times. The shell isn't translated, so this is written by hand. -/
def runChunk (ask : Pages) :
    (pages asked : Nat) → Chunk → Result (Except Unfinished (List Plan × Nat × Chunk))
  | 0, asked, c => do
    let wants ← c.wants_a_page
    if wants then ok (.error .wantsMore) else ok (.ok ([], asked, c))
  | pages + 1, asked, c => do
    let wants ← c.wants_a_page
    if wants then
      let after ← Chunk.impl.after c
      let answer ← c.page (ask asked after)
      match answer with
      | .Err _ => ok (.error .refused)
      | .Ok answer =>
        let rest ← runChunk ask pages (asked + 1) answer.next
        match rest with
        | .error why => ok (.error why)
        | .ok (plans, last) => ok (.ok (answer.job.toList ++ plans, last))
    else ok (.ok ([], asked, c))

/-- How the jobs of a batch follow each other: each one starts where the chunk before it ended. -/
def runBatch (ask : Pages) : (chunks asked : Nat) → Request → Result (Except Unfinished (List (List Plan)))
  | 0, _, _ => ok (.error .wantsMore)
  | chunks + 1, asked, r => do
    let c ← Chunk.new r
    let filled ← runChunk ask r.means.pages asked c
    match filled with
    | .error why => ok (.error why)
    | .ok (plans, asked, last) =>
      let ends ← last.finish
      if ends.done then ok (.ok [plans])
      else
        let rest ← runBatch ask chunks asked { r with after := ends.after }
        match rest with
        | .error why => ok (.error why)
        | .ok rest => ok (.ok (plans :: rest))

def filledMeans : Except Unfinished (List Plan × Nat × Chunk) →
    Except Unfinished (List BatchPlan.Plan × Nat × BatchPlan.Chunk)
  | .error why => .error why
  | .ok (plans, asked, last) => .ok (plans.map Plan.means, asked, last.means)

def batchMeans : Except Unfinished (List (List Plan)) → Except Unfinished (List (List BatchPlan.Plan))
  | .error why => .error why
  | .ok parts => .ok (parts.map (·.map Plan.means))

theorem runChunk_spec (ask : Pages) (pages asked : Nat) (c : Chunk) :
    runChunk ask pages asked c ⦃ out => filledMeans out = c.means.fill ask.means pages asked ⦄ := by
  induction pages generalizing asked c with
  | zero =>
    unfold runChunk BatchPlan.Chunk.fill
    refine spec_bind (wants_a_page_spec c) ?_
    rintro wants rfl
    split <;> simp [filledMeans]
  | succ pages ih =>
    unfold runChunk BatchPlan.Chunk.fill
    refine spec_bind (wants_a_page_spec c) ?_
    rintro wants rfl
    split
    · refine spec_bind (after_spec c) ?_
      intro after same
      refine spec_bind (page_spec c _) ?_
      intro answer said
      have : ask.means asked c.means.after = hashesOf (ask asked after) := by
        rw [Pages.means, ← same, rawOf_hashOf]
      rw [this, ← said]
      cases answer with
      | Err _ => simp [meansOf, filledMeans]
      | Ok answer =>
        simp only [meansOf]
        refine spec_bind (ih (asked + 1) answer.next) ?_
        intro rest filled
        rw [← filled]
        rcases rest with why | ⟨plans, asked', last⟩
        · simp [filledMeans]
        · cases h : answer.job <;> simp [filledMeans]
    · simp [filledMeans]

theorem runBatch_spec (ask : Pages) (chunks asked : Nat) (r : Request) :
    runBatch ask chunks asked r ⦃ out => batchMeans out = BatchPlan.batch ask.means chunks asked r.means ⦄ := by
  induction chunks generalizing asked r with
  | zero => simp [runBatch, BatchPlan.batch, batchMeans]
  | succ chunks ih =>
    unfold runBatch BatchPlan.batch
    refine spec_bind (new_spec r) ?_
    intro c fresh
    refine spec_bind (runChunk_spec ask _ asked c) ?_
    intro out filled
    rw [← fresh, ← filled]
    rcases out with why | ⟨plans, asked', last⟩
    · simp [filledMeans, batchMeans]
    · simp only [filledMeans]
      refine spec_bind (finish_spec last) ?_
      rintro ends ⟨after, -, done⟩
      rw [← done]
      split
      · simp [batchMeans]
      · refine spec_bind (ih asked' { r with after := ends.after }) ?_
        intro rest batched
        have : ({ r with after := ends.after } : Request).means =
            { r.means with after := last.means.after } := by simp [Request.means, ← after]
        rw [← this, ← batched]
        rcases rest with why | parts <;> simp [batchMeans]

end bitmagnet_batch_plan
