module
public import QueryIds.Proof.Log
/-!
# One slot for each ID is enough

The code has no list of queries. It has what is known of the last query that got an ID, and nothing else. This is
what a slot has to be after each call. Nothing in here refers to the code.
-/

@[expose] public section

namespace Bitmagnet.Queries

variable {Node Way : Type}

inductive Slot (Node Way : Type) where
  | free
  | waiting (asked : Node) (way : Way)
  | answered (asked : Node)
  | resting (asked : Node) (until_ : Nat)

namespace Slot

/-- The slot of a query after its end. -/
def ended (asked : Node) : Option Nat → Slot Node Way
  | none => .free
  | some t => .resting asked t

def isTaken (now : Nat) : Slot Node Way → Prop
  | .free => False
  | .resting _ t => now < t
  | _ => True

def meets [DecidableEq Node] (now : Nat) (node : Node) : Slot Node Way → Reply Node Way
  | .free => .unknown
  | .waiting asked way => if asked = node then .first way else .mismatch asked
  | .answered asked => if asked = node then .second else .mismatch asked
  | .resting asked t => if now < t ∧ asked = node then .late else .unknown

end Slot

def Query.slot (q : Query Node Way) : Slot Node Way :=
  match q.ended with
  | some rest => .ended q.node rest
  | none => if q.isAnswered then .answered q.node else .waiting q.node q.way

namespace Log

variable {last : Nat} {l : Log Node Way}

def slot (l : Log Node Way) (id : Nat) : Slot Node Way := ((l.latest id).map Query.slot).getD .free

theorem slot_nil (id : Nat) : slot ([] : Log Node Way) id = .free := rfl

theorem isTaken_iff (now id : Nat) : l.isTaken now id ↔ (l.slot id).isTaken now := by
  unfold isTaken slot
  cases l.latest id with
  | none => simp [Slot.isTaken]
  | some q =>
    simp only [Option.some.injEq, exists_eq_left', Option.map_some, Option.getD_some]
    unfold Query.keepsId Query.slot
    cases q.ended with
    | none => cases q.isAnswered <;> simp [Slot.isTaken]
    | some rest => cases rest <;> simp [Slot.isTaken, Slot.ended]

theorem slot_open {id : Nat} {q : Query Node Way} (h : l.latest id = some q) (ho : q.isOpen = true) :
    l.slot id = if q.isAnswered then .answered q.node else .waiting q.node q.way := by
  simp [slot, h, Query.slot, Query.isOpen_iff.1 ho]

variable [DecidableEq Node]

theorem meets_eq (now id : Nat) (node : Node) : l.meets now id node = (l.slot id).meets now node := by
  unfold meets slot
  cases l.latest id with
  | none => rfl
  | some q =>
    simp only [Option.map_some, Option.getD_some]
    unfold Query.slot
    cases q.ended with
    | none =>
      cases q.isAnswered <;> by_cases e : q.node = node <;> simp [Slot.meets, e]
    | some rest => cases rest <;> simp [Slot.meets, Slot.ended]

theorem slot_after_open (now : Nat) (node : Node) (way : Way) (first id i : Nat) :
    (l.after (.open now node way first) (.opened id)).slot i =
      if i = id then .waiting node way else l.slot i := by
  simp only [Log.after, slot, latest_cons]
  by_cases e : id = i
  · simp [e, Query.slot]
  · simp [e, Ne.symm e]

/-- Only the open query with this ID changes. -/
theorem slot_after_first {now id : Nat} {node asked : Node} {way : Way}
    (hs : l.slot id = .waiting asked way) (i : Nat) :
    (l.after (.answer now id node) (.first way)).slot i = if i = id then .answered asked else l.slot i := by
  simp only [Log.after, slot]
  rw [latest_map _ (fun q => by split <;> rfl)]
  by_cases e : i = id
  · subst e
    unfold slot at hs
    cases hq : l.latest i with
    | none => simp [hq] at hs
    | some q =>
      have := (latest_mem hq).2
      simp only [hq, Option.map_some, Option.getD_some] at hs ⊢
      unfold Query.slot at hs
      split at hs
      · rename_i rest _; cases rest <;> simp [Slot.ended] at hs
      · rename_i ho
        split at hs
        · cases hs
        · simp only [Slot.waiting.injEq] at hs
          simp [this, Query.isOpen_iff.2 ho, Query.slot, ho, hs.1]
  · simp only [e, ite_false]
    cases hq : l.latest i with
    | none => rfl
    | some q =>
      have := (latest_mem hq).2
      have ne : ¬ q.id = id := by rw [this]; exact e
      simp [ne]

theorem slot_after_ended (h : Sound last l) {n : Nat} {q : Query Node Way} (hq : l.openOne n = some q)
    (rest : Option Nat) (i : Nat) :
    (l.after (.finish n rest) .ended).slot i = if i = q.id then .ended q.node rest else l.slot i := by
  obtain ⟨mem, num, ho⟩ := h.openOne_iff.1 hq
  simp only [Log.after, slot]
  rw [latest_map _ (fun q => by split <;> rfl)]
  by_cases e : i = q.id
  · subst e
    simp [h.open_is_latest q mem ho, num, Query.slot]
  · simp only [e, ite_false]
    cases hp : l.latest i with
    | none => rfl
    | some p =>
      have ⟨pm, pid⟩ := latest_mem hp
      have ne : ¬ p.number = n := by
        intro en
        rw [h.number_inj pm mem (en.trans num.symm)] at pid
        exact e pid.symm
      simp [ne]

omit [DecidableEq Node] in
/-- What the slot of an open query says. -/
theorem slot_of_openOne (h : Sound last l) {n : Nat} {q : Query Node Way} (hq : l.openOne n = some q) :
    l.slot q.id = if q.isAnswered then .answered q.node else .waiting q.node q.way := by
  obtain ⟨mem, _, ho⟩ := h.openOne_iff.1 hq
  exact slot_open (h.open_is_latest q mem ho) ho

end Log

end Bitmagnet.Queries
