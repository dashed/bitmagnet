module
public import BatchPlan.Translated
public import BatchPlan.Proof.Hash
/-! Each function of the translated code does what the definition of the same name does. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet.Queue

namespace bitmagnet_batch_plan

/-! ## What the values of the Rust code stand for -/

def number (x : U64) : UInt64 := ⟨x.bv⟩

theorem number_toNat (x : U64) : (number x).toNat = x.val := rfl

def Request.means (r : Request) : BatchPlan.Request where
  after := hashOf r.after
  pageSize := number r.page_size
  chunkSize := number r.chunk_size
  apisDisabled := r.apis_disabled

def Chunk.means (c : Chunk) : BatchPlan.Chunk where
  request := c.request.means
  after := hashOf c.after
  selected := number c.selected
  ended := c.ended

/-- The hashes of a page. -/
def hashesOf (page : alloc.vec.Vec RawHash) : List InfoHash := page.val.map hashOf

def Plan.means (p : Plan) : BatchPlan.Plan where
  hashes := hashesOf p.hashes
  priority := .ofBitVec p.priority.bv

/-- What `page` says: nothing if the page is refused, and else the job and the chunk from there on. -/
def meansOf : core.result.Result Answer Refused → Option (Option BatchPlan.Plan × BatchPlan.Chunk)
  | .Err _ => none
  | .Ok answer => some (answer.job.map Plan.means, answer.next.means)

/-! ## The order of two hashes -/

theorem is_below_spec (a b : RawHash) : is_below a b ⦃ r => r = decide (hashOf a < hashOf b) ⦄ := by
  unfold is_below is_below_loop
  apply loop.spec_decr_nat (fun i => 20 - i.val)
    (fun i => i.val ≤ 20 ∧ ∀ j, ∀ hj : j < 20, j < i.val →
      a.val[j]'(by simp; omega) = b.val[j]'(by simp; omega))
  · rintro i ⟨top, same⟩
    unfold is_below_loop.body
    by_cases more : i < 20#usize
    · have hi : i.val < 20 := by scalar_tac
      simp only [more, ite_true]
      step as ⟨x, hx⟩
      step as ⟨y, hy⟩
      by_cases differ : x = y
      · simp only [differ, bne_self_eq_false, Bool.false_eq_true, ite_false]
        step as ⟨next, hnext⟩
        refine ⟨by scalar_tac, fun j hj below => ?_, by scalar_tac⟩
        rcases Nat.lt_succ_iff_lt_or_eq.1 (by omega : j < i.val + 1) with h | rfl
        · exact same j hj h
        · rw [← hx, ← hy, differ]
      · simp only [bne_iff_ne, ne_eq, differ, not_false_eq_true, ite_true, spec_ok]
        rw [Bool.eq_iff_iff, decide_eq_true_eq, decide_eq_true_eq, hashOf_lt]
        constructor
        · intro lt
          refine ⟨i.val, hi, fun j hj => same j (by omega) hj, ?_⟩
          rw [← hx, ← hy]; scalar_tac
        · rintro ⟨k, hk, before, lt⟩
          rcases Nat.lt_trichotomy k i.val with h | rfl | h
          · rw [same k hk h] at lt; omega
          · rw [← hx, ← hy] at lt; scalar_tac
          · exact absurd (by rw [hx, hy]; exact before i.val h) differ
    · have hi : i.val = 20 := by scalar_tac
      simp only [more, ite_false, spec_ok]
      symm
      rw [decide_eq_false_iff_not, hashOf_lt]
      rintro ⟨k, hk, _, lt⟩
      rw [same k hk (by omega)] at lt; omega
  · exact ⟨by scalar_tac, fun j _ h => by scalar_tac⟩

theorem ascend_spec (after : RawHash) (page : Slice RawHash) :
    ascend after page ⦃ r => r = BatchPlan.ascendsFrom (hashOf after) (page.val.map hashOf) ⦄ := by
  unfold ascend ascend_loop
  apply loop.spec_decr_nat (fun x => page.length - x.2.val)
    (fun x => x.2.val ≤ page.length ∧
      BatchPlan.ascendsFrom (hashOf after) (page.val.map hashOf) =
        BatchPlan.ascendsFrom (hashOf x.1) ((page.val.drop x.2.val).map hashOf))
  · rintro ⟨previous, i⟩ ⟨top, same⟩
    simp only at top same ⊢
    unfold ascend_loop.body
    by_cases more : i < Slice.len page
    · have hi : i.val < page.val.length := by scalar_tac
      simp only [more, ite_true]
      step as ⟨x, hx⟩
      have split_ : page.val.drop i.val = x :: page.val.drop (i.val + 1) := by
        rw [hx]; exact List.drop_eq_getElem_cons hi
      rw [split_, List.map_cons, BatchPlan.ascendsFrom] at same
      apply spec_bind (is_below_spec previous x)
      rintro below rfl
      by_cases lt : hashOf previous < hashOf x
      · simp only [lt, decide_true, ite_true]
        rw [ite_eq_right (Vector.not_le.mpr lt)] at same
        step as ⟨next, hnext⟩
        refine ⟨by scalar_tac, by rw [same, hnext], by scalar_tac⟩
      · simp only [lt, decide_false, Bool.false_eq_true, ite_false, spec_ok]
        rw [same, ite_eq_left (Vector.not_lt.mp lt)]
    · have hi : page.val.length ≤ i.val := by scalar_tac
      simp only [more, ite_false, spec_ok]
      rw [same, List.drop_eq_nil_of_le hi]; rfl
  · exact ⟨by scalar_tac, by simp⟩

/-! ## A chunk -/

theorem new_spec (r : Request) : Chunk.new r ⦃ c => c.means = BatchPlan.Chunk.new r.means ⦄ := by
  unfold Chunk.new; exact (spec_ok _).2 rfl

theorem after_spec (c : Chunk) : Chunk.impl.after c ⦃ a => hashOf a = c.means.after ⦄ := by
  unfold Chunk.impl.after; exact (spec_ok _).2 rfl

theorem wants_a_page_spec (c : Chunk) : c.wants_a_page ⦃ b => b = c.means.wantsAPage ⦄ := by
  have zero : (number c.selected = 0) ↔ c.selected = 0#u64 := by
    rw [← UInt64.toNat_inj, number_toNat]
    constructor <;> intro h
    · exact UScalar.eq_of_val_eq h
    · rw [h]; rfl
  have less : (number c.selected < number c.request.chunk_size) ↔ c.selected < c.request.chunk_size := by
    rw [UInt64.lt_iff_toNat_lt]; rfl
  unfold Chunk.wants_a_page
  simp only [BatchPlan.Chunk.wantsAPage, Chunk.means, Request.means, zero, less]
  split <;> rename_i h
  · simp [h]
  split <;> rename_i h' <;> simp [h, h']

theorem finish_spec (c : Chunk) :
    c.finish ⦃ e => hashOf e.after = c.means.after ∧ number e.selected = c.means.selected ∧
      e.done = c.means.ended ⦄ := by
  unfold Chunk.finish; exact (spec_ok _).2 ⟨rfl, rfl, rfl⟩

end bitmagnet_batch_plan
