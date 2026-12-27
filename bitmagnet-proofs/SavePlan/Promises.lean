module
public import SavePlan.Proof.Batch
public import SavePlan.Proof.Lookup
/-!
# What the code promises about the finds of a batch

`verdicts` in `Batch.lean` shows a new batch one find after the other. Each theorem is about the translated code, for
every batch that fits into the memory of a machine, in any order.
-/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet.SavePlan (judge)

namespace bitmagnet_save_plan

variable {finds : List Found} {vs : List Verdict}

/-- **Each find gets one verdict**, and nothing panics. -/
theorem each_find_has_one_verdict (finds : List Found) (room : finds.length ≤ Usize.max) :
    ∃ vs, verdicts finds = ok vs ∧ vs.length = finds.length := by
  have h := verdicts_spec finds room
  cases e : verdicts finds with
  | ret vs => rw [e] at h; exact ⟨vs, rfl, ((spec_ok vs).1 h).1⟩
  | vis x k => rw [e] at h; simp at h
  | div => rw [e] at h; simp at h

private theorem known (room : finds.length ≤ Usize.max) (h : verdicts finds = ok vs) :
    vs.length = finds.length ∧ (finds.map Found.means).zip (vs.map Verdict.means) = judge (finds.map Found.means) := by
  have := verdicts_spec finds room
  rw [h] at this; exact (spec_ok vs).1 this

/-- **The code does what the rule says.** The rule is in `Spec.lean`: it looks at all finds before. -/
theorem it_follows_the_rule (room : finds.length ≤ Usize.max) (h : verdicts finds = ok vs) :
    vs.map Verdict.means = (judge (finds.map Found.means)).map (·.2) := by
  obtain ⟨hl, e⟩ := known room h
  rw [← e, List.map_snd_zip (by simp [hl])]

/-- The finds that are saved, as the rule sees them. -/
def saved (finds : List Found) (vs : List Verdict) : List Bitmagnet.SavePlan.Find :=
  (((finds.map Found.means).zip (vs.map Verdict.means)).filter fun x => x.2 = .save).map (·.1)

private theorem saved_is (room : finds.length ≤ Usize.max) (h : verdicts finds = ok vs) :
    saved finds vs = Bitmagnet.SavePlan.saved (finds.map Found.means) := by
  rw [saved, (known room h).2]; rfl

/-- **No torrent is saved twice**, not under one name, and not under two. -/
theorem no_torrent_is_saved_twice (room : finds.length ≤ Usize.max) (h : verdicts finds = ok vs) :
    (saved finds vs).Pairwise fun f g => f.name ≠ g.name ∧ ¬f.isSameTorrent g := by
  rw [saved_is room h]; exact Bitmagnet.SavePlan.none_twice _

/-- **What is saved belongs to its name**, and the database doesn't have it under another one. -/
theorem what_is_saved_is_right (room : finds.length ≤ Usize.max) (h : verdicts finds = ok vs) :
    ∀ f ∈ saved finds vs, f.isItsMetadata ∧ ¬f.isStoredElsewhere := by
  rw [saved_is room h]; exact Bitmagnet.SavePlan.saved_is_right _

/-- **Nothing is lost**, if the metadata of all finds is right. Then each is saved, or its name is, or the same
torrent under the name that came first, or the database has it under another name. The crawler hands on only
metadata that it has checked. -/
theorem nothing_is_lost (room : finds.length ≤ Usize.max) (h : verdicts finds = ok vs)
    (right : ∀ f ∈ finds, f.means.isItsMetadata) : ∀ f ∈ finds,
      f.means.isStoredElsewhere ∨ ∃ g ∈ saved finds vs, g.name = f.means.name ∨
        ∃ h ∈ finds, h.means.name = g.name ∧ f.means.isSameTorrent h.means := by
  intro f hf
  rw [saved_is room h]
  have := Bitmagnet.SavePlan.nothing_is_lost (finds.map Found.means)
    (fun g hg => by obtain ⟨g', hg', rfl⟩ := List.mem_map.1 hg; exact right g' hg') f.means (List.mem_map_of_mem hf)
  refine this.imp id fun ⟨g, hg, h⟩ => ⟨g, hg, h.imp id fun ⟨h, hh, e⟩ => ?_⟩
  obtain ⟨h', hh', rfl⟩ := List.mem_map.1 hh
  exact ⟨h', hh', e⟩

/-- **Each row is in one chunk, in its place**, and no chunk is empty or too large. A limit of 0 counts as 1. The
caller never asks more often than there are rows, and once more. -/
theorem each_row_is_in_one_chunk {α : Type} (rows : List α) (all atMost : Usize) (ha : all.val = rows.length) :
    ∃ cs, rowsFrom rows all atMost 0#usize (rows.length + 1) = ok cs ∧ cs.flatten = rows ∧
      ∀ c ∈ cs, 1 ≤ c.length ∧ c.length ≤ max 1 atMost.val := by
  have h := rows_spec rows all atMost ha (rows.length + 1) 0#usize (by simp) (by simp)
  cases e : rowsFrom rows all atMost 0#usize (rows.length + 1) with
  | ret cs =>
    rw [e] at h
    have h := (spec_ok cs).1 h
    exact ⟨cs, rfl, by rw [h]; simpa using Bitmagnet.SavePlan.chunks_are_right α atMost.val rows⟩
  | vis x k => rw [e] at h; simp at h
  | div => rw [e] at h; simp at h

private theorem selected_attached {α : Type} (xs : List (Found × α)) (vs : List Verdict) :
    selectedRows xs vs = Bitmagnet.SavePlan.attached
      (((xs.map Prod.fst).map Found.means).zip (vs.map Verdict.means)) (xs.map Prod.snd) := by
  induction xs generalizing vs with
  | nil => simp [selectedRows, Bitmagnet.SavePlan.attached]
  | cons x xs ih =>
    cases vs with
    | nil => simp [selectedRows, Bitmagnet.SavePlan.attached]
    | cons v vs =>
      have h := ih vs
      unfold selectedRows Bitmagnet.SavePlan.attached at h ⊢
      simp only [List.map_cons, List.zip_cons_cons, List.filter_cons]
      split
      · exact congrArg (List.cons (x.1.means.name, x.2)) h
      · exact h

private theorem selected_names {α : Type} (xs : List (Found × α)) (vs : List Verdict) :
    (selectedRows xs vs).map Prod.fst = (saved (xs.map Prod.fst) vs).map (·.name) := by
  rw [selectedRows, saved, List.map_map (f := @Prod.fst Found α) (g := Found.means), List.zip_map,
    List.filter_map, List.map_map, List.map_map, List.map_map]
  rfl

/-- **The chosen names go into the exact chunks, once and in order, with their own payloads.**
The caller hands each selected occurrence to the chunk loop before any exclusions by the writer. -/
theorem selected_rows_keep_their_payloads {α : Type} (xs : List (Found × α)) (atMost : Usize)
    (room : xs.length ≤ Usize.max) :
    ∃ vs all cs, verdicts (xs.map Prod.fst) = ok vs ∧
      rowsFrom (selectedRows xs vs) all atMost 0#usize ((selectedRows xs vs).length + 1) = ok cs ∧
      all.val = (selectedRows xs vs).length ∧
      cs = Bitmagnet.SavePlan.chunks atMost.val (Bitmagnet.SavePlan.attached
        (judge ((xs.map Prod.fst).map Found.means)) (xs.map Prod.snd)) ∧
      (cs.map (List.map Prod.fst)).flatten =
        (Bitmagnet.SavePlan.saved ((xs.map Prod.fst).map Found.means)).map (·.name) ∧
      (cs.flatten.map Prod.fst).Nodup := by
  have fit : (xs.map Prod.fst).length ≤ Usize.max := by simpa using room
  obtain ⟨vs, decided, _⟩ := each_find_has_one_verdict _ fit
  let rows := selectedRows xs vs
  have small : rows.length ≤ Usize.max := by
    change (selectedRows xs vs).length ≤ Usize.max
    rw [selectedRows, List.length_map]
    exact (List.length_filter_le _ _).trans (by rw [List.length_zip]; exact (Nat.min_le_left _ _).trans room)
  let all : Usize := UScalar.ofNatCore rows.length
    (Nat.lt_of_le_of_lt small (by simp [Usize.max, Usize.numBits]))
  have ha : all.val = rows.length := by simp [all]
  obtain ⟨cs, sent, flat, _⟩ := each_row_is_in_one_chunk rows all atMost ha
  have grouped := rows_spec rows all atMost ha (rows.length + 1) 0#usize (by simp) (by simp)
  rw [sent] at grouped
  have exactChunks : cs = Bitmagnet.SavePlan.chunks atMost.val rows := by simpa using (spec_ok cs).1 grouped
  have keys : rows.map Prod.fst = (saved (xs.map Prod.fst) vs).map (·.name) := selected_names xs vs
  refine ⟨vs, all, cs, decided, sent, ha, ?_, ?_, ?_⟩
  · rw [exactChunks]
    change Bitmagnet.SavePlan.chunks atMost.val (selectedRows xs vs) = _
    rw [selected_attached, (known fit decided).2]
  · rw [← List.map_flatten, flat, keys, saved_is fit decided]
  · rw [flat, keys, List.nodup_iff_pairwise_ne, List.pairwise_map]
    exact (no_torrent_is_saved_twice fit decided).imp fun pair => pair.1

/-- For **each name**, the caller of the translated table gets exactly the first scrape of that
name, including its payload. The table cannot fail for a batch that fits in memory. -/
theorem keeps_the_first_scrape {α : Type} (xs : List (Observation α)) (room : xs.length ≤ Usize.max) :
    ∃ kept, firstSources xs = ok kept ∧ ∀ n : Bitmagnet.SavePlan.Name,
      kept.filter (fun x => decide (n = bytes x.1)) =
        (xs.filter fun x => decide (n = bytes x.1)).take 1 := by
  have h := firstSources_spec xs room
  cases e : firstSources xs with
  | ret kept => rw [e] at h; exact ⟨kept, rfl, (spec_ok kept).1 h⟩
  | vis x k => rw [e] at h; simp at h
  | div => rw [e] at h; simp at h

/-- **One wrong row costs the whole reply. Otherwise each full hash has its least name.**
The positions are inputs, so even an incorrect search result must be refused. -/
theorem a_lookup_is_whole_and_keeps_the_least_names (asked : Slice (Array U8 32#usize))
    (rows : List LookupRow) (unique : (asked.val.map bytes).Nodup) :
    ∃ r, resolve asked rows = ok r ∧
      match r with
      | none => ∃ bad ∈ rows, ¬ bad.placed (asked.val.map bytes)
      | some answer => (∀ row ∈ rows, row.placed (asked.val.map bytes)) ∧
          Bitmagnet.SavePlan.Resolves (asked.val.map bytes) (rows.map LookupRow.pair) (choices answer) := by
  have h := resolve_spec asked rows unique
  cases e : resolve asked rows with
  | ret result =>
    rw [e] at h
    have answer := (spec_ok result).1 h
    exact ⟨result, rfl, answer⟩
  | vis x k => rw [e] at h; simp at h
  | div => rw [e] at h; simp at h

end bitmagnet_save_plan
