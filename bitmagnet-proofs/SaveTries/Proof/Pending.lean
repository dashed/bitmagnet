module
public import SaveTries.Proof.Tells
/-!
The caller remembers one number between tries. A lost reply adds the current prefix, even if an earlier
try covered more. Ending a part removes its items. The rule already decides which part the caller tries
and when that part ends. This file checks only the width against the individual items in the rule.
-/

@[expose] public section

namespace Bitmagnet.SaveTries.Pending

variable {α : Type}

/-- What the per-item histories say, in exactly the order that the parts still wait. -/
def flags (ps : List (Part α)) : List Bool :=
  ps.flatMap (fun p => List.replicate p.items.length p.maybeSaved)

def Fits (ps : List (Part α)) (k : Nat) : Prop :=
  ∀ i : Nat, (flags ps)[i]? = some true ↔ i < k

private theorem first (p : Part α) (ps : List (Part α)) (i : Nat) :
    (flags (p :: ps))[i]? = some true ↔
      if i < p.items.length then p.maybeSaved = true else (flags ps)[i - p.items.length]? = some true := by
  change (List.replicate p.items.length p.maybeSaved ++ flags ps)[i]? = some true ↔ _
  by_cases h : i < p.items.length
  · rw [List.getElem?_append_left (by simpa using h), List.getElem?_replicate_of_lt h, ite_eq_left h]
    simp
  · rw [List.getElem?_append_right (by simpa using Nat.le_of_not_gt h), List.length_replicate, ite_eq_right h]

def tried (p : Part α) (t : Try) : Part α := { p with past := t :: p.past }

def widen (k n : Nat) (t : Try) : Nat := if t.answer = .unknown then max k n else k

private theorem grow {p : Part α} {ps : List (Part α)} {k : Nat} (h : Fits (p :: ps) k) (t : Try) :
    Fits (tried p t :: ps) (widen k p.items.length t) := by
  intro i
  have old := h i
  rw [first] at old ⊢
  by_cases hn : t.answer = .unknown
  · by_cases hi : i < p.items.length
    · simp [tried, Part.maybeSaved, widen, hi, hn, show i < max k p.items.length by omega]
    · simp only [tried, hi, ite_false, widen, hn, ite_true] at old ⊢
      rw [old]
      omega
  · simpa [tried, Part.maybeSaved, widen, hn] using old

private theorem release {p : Part α} {ps : List (Part α)} {k : Nat} (h : Fits (p :: ps) k) :
    Fits ps (k - p.items.length) := by
  intro i
  have old := h (p.items.length + i)
  rw [first, ite_eq_right (by omega), Nat.add_sub_cancel_left] at old
  rw [old]
  omega

private theorem split (p : Part α) (ps : List (Part α)) :
    flags (p.halves ++ ps) = flags (p :: ps) := by
  simp only [Part.halves, flags, Part.maybeSaved, List.cons_append, List.nil_append,
    List.flatMap_cons, List.length_take, List.length_drop]
  rw [← List.append_assoc, List.replicate_append_replicate,
    show min (p.items.length / 2) p.items.length + (p.items.length - p.items.length / 2)
      = p.items.length by omega]

/-- Track one number. The retry decision and order still come from the original specification. -/
def advance (twice : Bool) (b : Batch α) (k : Nat) (t : Try) : Nat :=
  match b.parts with
  | [] => k
  | p :: _ =>
    let k' := widen k p.items.length t
    match (tried p t).next twice t with
    | .ends _ => k' - p.items.length
    | _ => k'

private theorem step {b : Batch α} {k : Nat} (h : Fits b.parts k) (twice : Bool) (t : Try) :
    Fits (Batch.step twice b t).parts (advance twice b k t) := by
  cases b with
  | mk ended parts =>
    cases parts with
    | nil => exact h
    | cons p ps =>
      have g := grow (p := p) (ps := ps) h t
      cases eq : (tried p t).next twice t with
      | again _ =>
        unfold tried at eq
        simpa only [Batch.step, advance, tried, eq] using g
      | halve =>
        unfold tried at eq
        simp only [Batch.step, advance, tried, eq, Fits, split]
        exact g
      | ends _ =>
        unfold tried at eq
        simpa only [Batch.step, advance, tried, eq] using release g

def width (twice : Bool) (b : Batch α) (k : Nat) : List Try → Nat
  | [] => k
  | t :: ts => width twice (Batch.step twice b t) (advance twice b k t) ts

private theorem run {b : Batch α} {k : Nat} (h : Fits b.parts k) (twice : Bool) (ts : List Try) :
    Fits (ts.foldl (Batch.step twice) b).parts (width twice b k ts) := by
  induction ts generalizing b k with
  | nil => exact h
  | cons t ts ih => exact ih (step h twice t)

/-- After any finite history the width describes precisely the pending, possibly saved positions. -/
theorem agrees (twice : Bool) (items : List α) (ts : List Try) :
    Fits (Batch.run twice items ts).parts (width twice (Batch.new items) 0 ts) := by
  apply run
  intro i
  simp [Batch.new, flags, Part.maybeSaved, List.getElem?_replicate]

/-- The nonzero check handed to the stage is existential over the pending positions. -/
theorem unsure (twice : Bool) (items : List α) (ts : List Try) :
    0 < width twice (Batch.new items) 0 ts ↔
      ∃ i : Nat, (flags (Batch.run twice items ts).parts)[i]? = some true := by
  constructor
  · intro nonempty
    exact ⟨0, (agrees twice items ts 0).mpr nonempty⟩
  · rintro ⟨i, seen⟩
    exact Nat.lt_of_le_of_lt (Nat.zero_le i) ((agrees twice items ts i).mp seen)

theorem length_flags (ps : List (Part α)) :
    (flags ps).length = (ps.flatMap (·.items)).length := by
  induction ps with
  | nil => rfl
  | cons p ps ih =>
    simp only [flags, List.flatMap_cons, List.length_append, List.length_replicate] at *
    rw [ih]

/-- At each pending position the flag belongs to that very item's history. -/
private theorem at_position {ps : List (Part α)} {log : Log α}
    (seen : ∀ p ∈ ps, ∀ x ∈ p.items, SoFar log x p)
    {i : Nat} {x : α} (atItem : (ps.flatMap (·.items))[i]? = some x) :
    (flags ps)[i]? = some true ↔ ∃ e ∈ log, x ∈ e.1 ∧ e.2.answer = .unknown := by
  induction ps generalizing i with
  | nil => simp at atItem
  | cons p ps ih =>
    rw [List.flatMap_cons] at atItem
    rw [flags, List.flatMap_cons]
    by_cases h : i < p.items.length
    · rw [List.getElem?_append_left h] at atItem
      rw [List.getElem?_append_left (by simpa using h), List.getElem?_replicate_of_lt h]
      have belongs : x ∈ p.items := List.mem_iff_getElem?.2 ⟨i, atItem⟩
      rw [Option.some.injEq]
      exact (seen p List.mem_cons_self x belongs).doubt
    · rw [List.getElem?_append_right (Nat.le_of_not_gt h)] at atItem
      rw [List.getElem?_append_right (by simpa using Nat.le_of_not_gt h), List.length_replicate]
      exact ih (fun q hq => seen q (List.mem_cons_of_mem _ hq)) atItem

/-- The caller's width describes the exact positions of pending items
that appeared in an unanswered attempt. -/
theorem positions {twice : Bool} {items : List α} {ts : List Try} {log : Log α}
    (once : items.Nodup) (records : (Batch.run twice items ts).all.Nodup → Tells twice (Batch.run twice items ts) log) :
    let k := width twice (Batch.new items) 0 ts
    let pending := (Batch.run twice items ts).parts.flatMap (·.items)
    k ≤ pending.length ∧ ∀ i x, pending[i]? = some x →
      (i < k ↔ ∃ e ∈ log, x ∈ e.1 ∧ e.2.answer = .unknown) := by
  have kept : (Batch.run twice items ts).all = items := Batch.keeps_each_item (α := α) twice items ts
  have seen := records (by rw [kept]; exact once)
  have fit := agrees twice items ts
  constructor
  · rw [← length_flags]
    apply Nat.le_of_not_gt
    intro tooFew
    have := (fit _).mpr tooFew
    simp at this
  · intro i x atItem
    exact (fit i).symm.trans (at_position seen.parts atItem)

/-- For distinct inputs, identify the positions by name in the caller's log. -/
theorem logged {twice : Bool} {items : List α} {ts : List Try} {log : Log α}
    (once : items.Nodup) (records : (Batch.run twice items ts).all.Nodup → Tells twice (Batch.run twice items ts) log) :
    0 < width twice (Batch.new items) 0 ts ↔
      ∃ x ∈ items, x ∉ (Batch.run twice items ts).ended.map Prod.fst ∧
        ∃ e ∈ log, x ∈ e.1 ∧ e.2.answer = .unknown := by
  let b := Batch.run twice items ts
  have kept : b.all = items := Batch.keeps_each_item (α := α) twice items ts
  have nodup : b.all.Nodup := by rw [kept]; exact once
  have disjoint := (List.nodup_append.1 nodup).2.2
  have exactAt := positions (ts := ts) (twice := twice) once records
  let pending := b.parts.flatMap (·.items)
  constructor
  · intro nonempty
    have length : 0 < pending.length := Nat.lt_of_lt_of_le nonempty exactAt.1
    let x := pending[0]'length
    have pos : pending[0]? = some x := List.getElem?_eq_getElem length
    have here : x ∈ pending := List.mem_iff_getElem?.2 ⟨0, pos⟩
    have inAll : x ∈ b.all := List.mem_append.2 (.inr here)
    exact ⟨x, kept ▸ inAll, fun done => disjoint x done x here rfl,
      (exactAt.2 0 x pos).mp nonempty⟩
  · rintro ⟨x, hx, remains, heard⟩
    have inAll : x ∈ b.all := by rw [kept]; exact hx
    have here : x ∈ pending := (List.mem_append.1 inAll).resolve_left remains
    obtain ⟨i, pos⟩ := List.mem_iff_getElem?.1 here
    exact Nat.lt_of_le_of_lt (Nat.zero_le i) ((exactAt.2 i x pos).mpr heard)

end Bitmagnet.SaveTries.Pending
