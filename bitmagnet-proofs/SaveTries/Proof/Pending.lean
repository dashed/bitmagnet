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

/-- For distinct inputs, identify the positions by name in the caller's log. -/
theorem logged {twice : Bool} {items : List α} {ts : List Try} {log : Log α}
    (once : items.Nodup) (records : (Batch.run twice items ts).all.Nodup → Tells twice (Batch.run twice items ts) log) :
    0 < width twice (Batch.new items) 0 ts ↔
      ∃ x ∈ items, x ∉ (Batch.run twice items ts).ended.map Prod.fst ∧
        ∃ e ∈ log, x ∈ e.1 ∧ e.2.answer = .unknown := by
  let b := Batch.run twice items ts
  have kept : b.all = items := Batch.keeps_each_item (α := α) twice items ts
  have nodup : b.all.Nodup := by rw [kept]; exact once
  have tells := records nodup
  have disjoint := (List.nodup_append.1 nodup).2.2
  rw [unsure, ← List.mem_iff_getElem?]
  constructor
  · intro touched
    obtain ⟨p, hp, yes⟩ := List.mem_flatMap.1 touched
    obtain ⟨someItems, found⟩ := List.mem_replicate.1 yes
    obtain ⟨x, hx⟩ := List.length_pos_iff_exists_mem.1 (Nat.pos_of_ne_zero someItems)
    have here : x ∈ b.parts.flatMap (·.items) := List.mem_flatMap.2 ⟨p, hp, hx⟩
    have inAll : x ∈ b.all := List.mem_append.2 (.inr here)
    exact ⟨x, kept ▸ inAll, fun done => disjoint x done x here rfl,
      (tells.parts p hp x hx).doubt.mp found.symm⟩
  · rintro ⟨x, hx, remains, heard⟩
    have inAll : x ∈ b.all := by rw [kept]; exact hx
    obtain ⟨p, hp, atPart⟩ := List.mem_flatMap.1 ((List.mem_append.1 inAll).resolve_left remains)
    have someItems := List.length_pos_iff_exists_mem.2 ⟨x, atPart⟩
    exact List.mem_flatMap.2 ⟨p, hp, List.mem_replicate.2
      ⟨Nat.ne_of_gt someItems, ((tells.parts p hp x atPart).doubt.mpr heard).symm⟩⟩

end Bitmagnet.SaveTries.Pending
