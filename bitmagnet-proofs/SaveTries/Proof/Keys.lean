module
public import SaveTries.Proof.Receipts

/-!
# What the keys on one writer reply mean

The writer names omitted torrents. The retry rule knows positions. Read
the same replies in both ways, including replies to parts of a split.
We observe a set by visiting the submitted keys in their original order.
This models membership and counts, not the implementation of the set.
-/

@[expose] public section

namespace Bitmagnet.SaveTries.Keys

structure Reply (α : Type) where
  attempt : Try
  omitted : List α

variable {α : Type} [DecidableEq α]

/-- Remove the keys named by this reply one at a time. -/
def remove (keys : List α) : List α → List α
  | [] => keys
  | k :: ks => remove (keys.filter fun x => decide (x ≠ k)) ks

theorem remaining (keys omitted : List α) :
    remove keys omitted = keys.filter (fun k => decide (k ∉ omitted)) := by
  induction omitted generalizing keys with
  | nil =>
    rw [remove]
    exact (List.filter_eq_self.mpr (by simp)).symm
  | cons k ks ih =>
    rw [remove, ih, List.filter_filter]
    congr 1
    funext x
    by_cases h : x = k <;> simp [h]

theorem member (keys omitted : List α) (k : α) :
    k ∈ remove keys omitted ↔ k ∈ keys ∧ k ∉ omitted := by
  simp [remaining]

/-- It is the submitted keys that count, even if a reply repeats a key
or names one outside the part. -/
theorem counts (keys omitted : List α) (once : keys.Nodup) :
    let confirmed := remove keys omitted
    let missed := keys.filter (fun k => decide (k ∈ omitted))
    confirmed.Nodup ∧ confirmed.length + missed.length = keys.length ∧
      keys.length - confirmed.length = missed.length := by
  rw [remaining]
  refine ⟨List.Nodup.sublist List.filter_sublist once, ?_⟩
  clear once
  induction keys with
  | nil => simp
  | cons k ks ih => by_cases h : k ∈ omitted <;> simp [h] at ih ⊢ <;> omega

variable (twice : Bool) (key : Nat → α) (items : List Nat)

/-- Ordinal omissions for the original receipt rule. Each reply is
applied only to the positions ending on that turn. -/
def positions (r : Reply α) : Receipts.Reply :=
  ⟨r.attempt, items.filter fun i => decide (key i ∈ r.omitted)⟩

/-- Look directly at the submitted part and the raw reply, before
any conversion to positions. -/
def released (rs : List (Reply α)) (k : α) : Prop :=
  ∃ before r after p rest, rs = before ++ r :: after ∧ r.attempt.answer = .saved ∧
    (Batch.run twice items (before.map Reply.attempt)).parts = p :: rest ∧
    k ∈ remove (p.items.map key) r.omitted

private theorem current {ts : List Try} {p : Part Nat} {rest : List (Part Nat)}
    (front : (Batch.run twice items ts).parts = p :: rest) : List.Sublist p.items items := by
  have all := Batch.keeps_each_item twice items ts
  simp only [front, List.flatMap_cons] at all
  exact all ▸ ((List.sublist_append_left _ _).trans (List.sublist_append_right _ _))

/-- The caller subtracts the number of confirmed keys from the number
of submitted positions. This has to count omitted positions rather than
the length of the reply. -/
def accounted : Prop :=
  ∀ (ts : List Try) (p : Part Nat) rest,
    (Batch.run twice items ts).parts = p :: rest →
    ∀ omitted : List α,
      let confirmed := remove (p.items.map key) omitted
      let missed := p.items.filter (fun i => decide (key i ∈ omitted))
      confirmed.Nodup ∧ confirmed.length + missed.length = p.items.length ∧
        p.items.length - confirmed.length = missed.length

theorem balance (once : (items.map key).Nodup) : accounted twice key items := by
  intro ts p rest front omitted
  have one := List.Nodup.sublist ((current twice items front).map key) once
  simpa only [List.filter_map, List.length_map, Function.comp_def] using counts _ omitted one

private theorem at_reply (before : List (Reply α)) (r : Reply α) (k : α) :
    (∃ i, Receipts.includes (Receipts.read twice items (before.map (positions key items)))
        (positions key items r) i ∧ key i = k) ↔
      r.attempt.answer = .saved ∧ ∃ p rest,
        (Batch.run twice items (before.map Reply.attempt)).parts = p :: rest ∧
        k ∈ remove (p.items.map key) r.omitted := by
  have eq := (Receipts.exact_reasons twice items (before.map (positions key items))).1
  rw [List.map_map] at eq
  change _ = Batch.run twice items (before.map Reply.attempt) at eq
  simp only [Receipts.includes, eq]
  constructor
  · rintro ⟨i, ⟨yes, allowed, p, rest, front, inside⟩, rfl⟩
    refine ⟨yes, p, rest, front, (member _ _ _).mpr ⟨List.mem_map.mpr ⟨i, inside, rfl⟩, ?_⟩⟩
    intro no
    apply allowed
    exact List.mem_filter.mpr ⟨(current twice items front).subset inside, decide_eq_true no⟩
  · rintro ⟨yes, p, rest, front, found⟩
    obtain ⟨inside, allowed⟩ := (member _ _ _).mp found
    obtain ⟨i, mem, rfl⟩ := List.mem_map.mp inside
    exact ⟨i, ⟨yes, fun no => allowed (of_decide_eq_true (List.mem_filter.mp no).2),
      p, rest, front, mem⟩, rfl⟩

theorem same_keys (rs : List (Reply α)) (k : α) :
    (∃ i, Receipts.hasReply twice (Receipts.init items) (rs.map (positions key items)) i ∧
      key i = k) ↔ released twice key items rs k := by
  constructor
  · rintro ⟨i, ⟨first, reply, last, split, kept⟩, name⟩
    obtain ⟨before, tail, rfl, rfl, rest⟩ := List.map_eq_append_iff.mp split
    obtain ⟨r, after, rfl, rfl, rfl⟩ := List.map_eq_cons_iff.mp rest
    obtain ⟨yes, p, later, front, found⟩ :=
      (at_reply twice key items before r k).mp ⟨i, kept, name⟩
    exact ⟨before, r, after, p, later, rfl, yes, front, found⟩
  · rintro ⟨before, r, after, p, later, rfl, yes, front, found⟩
    obtain ⟨i, kept, name⟩ :=
      (at_reply twice key items before r k).mpr ⟨yes, p, later, front, found⟩
    exact ⟨i, ⟨_, _, after.map (positions key items),
      by rw [List.map_append, List.map_cons], kept⟩, name⟩

end Bitmagnet.SaveTries.Keys
