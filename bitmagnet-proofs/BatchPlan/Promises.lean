module
public import BatchPlan.Proof.Loop
public import BatchPlan.Proof.Run
/-!
# A batch plans each torrent once, and ends

`bitmagnet_batch_plan` is the Rust crate, translated by Aeneas. `f x ⦃ r => P r ⦄` says that the call `f x`
ends, without a panic and without an overflow, and that its result has the property `P`.

`runChunk` and `runBatch` are the loops of the shell, written by hand, with the translated functions in them.
What the database answers in them is a function that may give any page to any question.
-/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet.Queue
open BatchPlan (Unfinished)

namespace bitmagnet_batch_plan

/-- The torrents of some plans, in order. -/
def torrentsOf (plans : List Plan) : List InfoHash := plans.flatMap fun plan => hashesOf plan.hashes

private theorem torrentsOf_means (plans : List Plan) :
    BatchPlan.hashesOf (plans.map Plan.means) = torrentsOf plans := by
  simp [BatchPlan.hashesOf, torrentsOf, List.flatMap_map, Plan.means]

/-! ## Hashes -/

/-- The 20 bytes of the code and the hashes of the specification are the same thing: each hash is spelled by
exactly one array. So what holds for every array here holds for every hash, and the other way round. -/
theorem each_hash_has_its_bytes : Function.Bijective hashOf :=
  ⟨fun _ _ => hashOf_injective, fun h => ⟨rawOf h, hashOf_rawOf h⟩⟩

/-- How the code compares two hashes: the first byte that differs decides, and a byte is a number from 0 to 255.
That PostgreSQL does the same is not proven, `tests/batch_selection_pg.rs` tests it. -/
theorem the_first_different_byte_decides (a b : RawHash) :
    is_below a b ⦃ below => below = true ↔ ∃ i, ∃ hi : i < 20,
      (∀ j, ∀ hj : j < i, a.val[j]'(by simp; omega) = b.val[j]'(by simp; omega)) ∧
      (a.val[i]'(by simp; omega)).val < (b.val[i]'(by simp; omega)).val ⦄ := by
  refine spec_mono (is_below_spec a b) ?_
  rintro below rfl
  rw [decide_eq_true_eq, hashOf_lt]

/-! ## One page, for every chunk and every page -/

/-- **Exactly these pages are taken:** those that are not larger than the page size, if there is one, and whose
hashes ascend from the chunk's last torrent, which is not one of them. So legitimate pages get through. -/
theorem page_is_taken_iff (c : Chunk) (page : alloc.vec.Vec RawHash) :
    c.page page ⦃ out => (∃ answer, out = .Ok answer) ↔
      (0 < c.request.page_size.val → page.val.length ≤ c.request.page_size.val) ∧
      (hashOf c.after :: hashesOf page).Pairwise (· < ·) ⦄ := by
  refine spec_mono (page_spec c page) ?_
  intro out said
  have := BatchPlan.Chunk.page_takes_iff c.means (hashesOf page)
  rw [← said] at this
  have size : (hashesOf page).length = page.val.length := by simp [hashesOf]
  rw [size] at this
  refine Iff.trans ?_ this
  cases out <;> simp [meansOf]

/-- What follows from a page that is taken: its torrents become one plan, as they are and at the priority for
the message, and the chunk goes on after the last one. A page without torrents ends the chunk. -/
theorem page_becomes_one_plan (c : Chunk) (page : alloc.vec.Vec RawHash) :
    c.page page ⦃ out => ∀ answer, out = .Ok answer →
      answer.next.means.request = c.means.request ∧
      hashOf answer.next.after = (hashOf c.after :: hashesOf page).getLast (List.cons_ne_nil _ _) ∧
      (answer.next.ended = true ↔
        c.ended = true ∨ page.val = [] ∨ page.val.length < c.request.page_size.val) ∧
      answer.job.map Plan.means = if page.val = [] then none else
        some { hashes := hashesOf page, priority := if c.request.apis_disabled then 4 else 10 } ⦄ := by
  refine spec_mono (page_spec c page) ?_
  rintro out said answer rfl
  have size : (hashesOf page).length = page.val.length := by simp [hashesOf]
  have empty : hashesOf page = [] ↔ page.val = [] := by simp [hashesOf]
  have := BatchPlan.Chunk.page_gives said.symm
  simp only [size, empty] at this
  exact this

/-! ## A chunk, whatever the database answers -/

/-- The Rust code does what the definition does, page after page, from any state of a chunk. -/
theorem every_history (ask : Pages) (pages asked : Nat) (c : Chunk) :
    runChunk ask pages asked c ⦃ out => filledMeans out = c.means.fill ask.means pages asked ⦄ :=
  runChunk_spec ask pages asked c

/-- A new chunk, filled with at most `max 1 chunk_size` pages. -/
def fillNew (ask : Pages) (asked : Nat) (r : Request) :
    Result (Except Unfinished (List Plan × Nat × Chunk)) := do
  let c ← Chunk.new r
  runChunk ask (max 1 r.chunk_size.val) asked c

private theorem fillNew_spec (ask : Pages) (asked : Nat) (r : Request) :
    fillNew ask asked r ⦃ out =>
      filledMeans out = (BatchPlan.Chunk.new r.means).fill ask.means r.means.pages asked ⦄ := by
  unfold fillNew
  refine spec_bind (new_spec r) ?_
  intro c fresh
  rw [← fresh]
  exact runChunk_spec ask _ asked c

/-- **A chunk ends:** after at most `max 1 chunk_size` pages it doesn't want another one. This holds for every
page size and chunk size, zero too. -/
theorem chunk_ends (ask : Pages) (asked : Nat) (r : Request) :
    fillNew ask asked r ⦃ out => out ≠ .error .wantsMore ⦄ := by
  refine spec_mono (fillNew_spec ask asked r) ?_
  rintro out same rfl
  exact BatchPlan.Chunk.fill_ends _ _ _ _ (Nat.le_of_eq (BatchPlan.left_new _)) same.symm

private theorem ne_zero {x : U64} (positive : 0 < x.val) : number x ≠ 0 := by
  intro zero
  rw [← UInt64.toNat_inj, number_toNat] at zero
  exact absurd zero (by simpa using Nat.ne_of_gt positive)

section

variable (ask : Pages) (asked : Nat) (r : Request) (sizeB : 0 < r.page_size.val) (sizeC : 0 < r.chunk_size.val)
include sizeB sizeC

/-- **No torrent is planned twice** in a chunk, and none that the chunk before had: the torrents of all plans
ascend, from the torrent after which the chunk starts. -/
theorem chunk_ascends :
    fillNew ask asked r ⦃ out => ∀ plans asked' last, out = .ok (plans, asked', last) →
      (hashOf r.after :: torrentsOf plans).Pairwise (· < ·) ⦄ := by
  refine spec_mono (fillNew_spec ask asked r) ?_
  rintro out same plans asked' last rfl
  rw [← torrentsOf_means]
  exact BatchPlan.fill_ascends (ne_zero sizeB) (ne_zero sizeC) same.symm

/-- **A chunk has at most C + B − 1 torrents.** -/
theorem chunk_is_bounded :
    fillNew ask asked r ⦃ out => ∀ plans asked' last, out = .ok (plans, asked', last) →
      (torrentsOf plans).length ≤ r.chunk_size.val + r.page_size.val - 1 ⦄ := by
  refine spec_mono (fillNew_spec ask asked r) ?_
  rintro out same plans asked' last rfl
  rw [← torrentsOf_means]
  exact BatchPlan.fill_is_bounded (ne_zero sizeB) (ne_zero sizeC) same.symm

/-- A chunk counts its torrents. The count stops at the largest number of 64 bits. -/
theorem chunk_counts_its_torrents :
    fillNew ask asked r ⦃ out => ∀ plans asked' last, out = .ok (plans, asked', last) →
      last.selected.val = min (torrentsOf plans).length (2 ^ 64 - 1) ⦄ := by
  refine spec_mono (fillNew_spec ask asked r) ?_
  rintro out same plans asked' last rfl
  have := congrArg UInt64.toNat (BatchPlan.fill_is_counted (ne_zero sizeB) (ne_zero sizeC) same.symm)
  rw [BatchPlan.toNat_ofNatClamp, torrentsOf_means] at this
  exact this

/-- The next chunk starts right after the last torrent of this one. If this one is not the last, it is full and
the next one starts further on. -/
theorem next_chunk_starts_after_the_last_torrent :
    fillNew ask asked r ⦃ out => ∀ plans asked' last, out = .ok (plans, asked', last) →
      hashOf last.after = (hashOf r.after :: torrentsOf plans).getLast (List.cons_ne_nil _ _) ∧
      (last.ended = false →
        r.chunk_size.val ≤ (torrentsOf plans).length ∧ hashOf r.after < hashOf last.after) ⦄ := by
  refine spec_mono (fillNew_spec ask asked r) ?_
  rintro out same plans asked' last rfl
  simp only [← torrentsOf_means]
  exact ⟨BatchPlan.fill_ends_at_its_last_torrent (ne_zero sizeB) (ne_zero sizeC) same.symm,
    BatchPlan.fill_before_the_last_is_full (ne_zero sizeB) (ne_zero sizeC) same.symm⟩

end

/-! ## A whole batch -/

/-- The database that `batch_goes_through` asks for exists, for every selection that fits into a `Vec`. -/
theorem a_database_can_answer_so (torrents : List InfoHash) (fits : torrents.length ≤ Usize.max) (size : Nat) :
    ∃ ask : Pages, ∀ asked after,
      hashesOf (ask asked after) = (torrents.filter (hashOf after < ·)).take size := by
  have short (after : RawHash) :
      (((torrents.filter (hashOf after < ·)).take size).map rawOf).length ≤ Usize.max := by
    rw [List.length_map]
    exact Nat.le_trans (List.length_take_le' _ _) (Nat.le_trans (List.length_filter_le _ _) fits)
  refine ⟨fun _ after => .from _ (short after), fun _ after => ?_⟩
  have back : hashOf ∘ rawOf = id := funext hashOf_rawOf
  rw [hashesOf, alloc.vec.Vec.from_val, List.map_map, back, List.map_id]

/-- **A selection that doesn't change goes through as a whole.** If the database answers each question with the
first torrents after the given one, the batch ends without a refusal, and its plans have exactly the torrents
after the start, each once and in order. -/
theorem batch_goes_through (torrents : List InfoHash) (ascends : torrents.Pairwise (· < ·)) (ask : Pages)
    (r : Request) (sizeB : 0 < r.page_size.val) (sizeC : 0 < r.chunk_size.val)
    (answers : ∀ asked after,
      hashesOf (ask asked after) = (torrents.filter (hashOf after < ·)).take r.page_size.val)
    (asked : Nat) :
    ∃ chunks, runBatch ask chunks asked r ⦃ out => ∃ parts, out = .ok parts ∧
      torrentsOf parts.flatten = torrents.filter (hashOf r.after < ·) ⦄ := by
  have ⟨chunks, parts, ran, all⟩ :=
    BatchPlan.batch_goes_through torrents ascends asked r.means (ne_zero sizeB) (ne_zero sizeC)
  refine ⟨chunks, spec_mono (runBatch_spec ask chunks asked r) ?_⟩
  intro out same
  have : ask.means = fun _ after => (torrents.filter (after < ·)).take r.means.pageSize.toNat := by
    funext asked after
    rw [Pages.means, answers, hashOf_rawOf]; rfl
  rw [this, ran] at same
  cases out with
  | error why => simp [batchMeans] at same
  | ok made =>
    refine ⟨made, rfl, ?_⟩
    simp only [batchMeans, Except.ok.injEq] at same
    rw [← torrentsOf_means, List.map_flatten, same]
    exact all

end bitmagnet_batch_plan
