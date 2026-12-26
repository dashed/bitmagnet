module
public import QueryIds.Proof.Log
/-! If the clock never goes back, an ID is only given out again after the rest of all queries that had it. -/

@[expose] public section

namespace Bitmagnet.Queries

variable {Node Way : Type}

def Call.now? : Call Node Way → Option Nat
  | .open now .. => some now
  | .answer now .. => some now
  | .finish .. => none

/-- The clock never goes back, and starts at `t` or later. -/
def Clock (t : Nat) : List (Call Node Way) → Prop
  | [] => True
  | c :: cs => t ≤ c.now?.getD t ∧ Clock (c.now?.getD t) cs

/-- The older one has ended, and its rest too when the newer one got its ID. -/
def Query.madeWay (newer older : Query Node Way) : Prop :=
  newer.id = older.id → ∃ rest, older.ended = some rest ∧ ∀ t, rest = some t → t ≤ newer.opened

structure Log.Apart (now : Nat) (l : Log Node Way) : Prop where
  pairs : l.Pairwise Query.madeWay
  opened : ∀ q ∈ l, q.opened ≤ now

namespace Log

variable {last now : Nat} {l : Log Node Way}

theorem Apart.later (h : Apart now l) {t : Nat} (ht : now ≤ t) : Apart t l :=
  ⟨h.pairs, fun q hq => Nat.le_trans (h.opened q hq) ht⟩

theorem Apart.map (h : Apart now l) (f : Query Node Way → Query Node Way) (h1 : ∀ q, (f q).id = q.id)
    (h2 : ∀ q, (f q).opened = q.opened) (h3 : ∀ q ∈ l, q.isOpen = false → (f q).ended = q.ended) :
    Apart now (l.map f) := by
  refine ⟨?_, ?_⟩
  · rw [List.pairwise_map]
    refine List.Pairwise.imp_of_mem (fun {a b} _ hb hab => ?_) h.pairs
    intro e
    rw [h1, h1] at e
    obtain ⟨rest, h4, h5⟩ := hab e
    refine ⟨rest, ?_, by rw [h2]; exact h5⟩
    rw [h3 b hb (by simp [Query.isOpen, h4]), h4]
  · simp only [List.mem_map]
    rintro _ ⟨q, hq, rfl⟩
    rw [h2]; exact h.opened q hq

/-- The last one that had an ID is the first of them in the list. -/
theorem latest_split {id : Nat} (h : l.latest id = none) : ∀ q ∈ l, q.id ≠ id := by
  intro q hq e
  have := List.find?_eq_none.1 h q hq
  simp [e] at this

/-- All queries that had this ID have made way, if the last one has. -/
theorem Apart.all (h : Apart now l) {id : Nat} (free : ¬ l.isTaken now id) :
    ∀ q ∈ l, q.id = id → ∃ rest, q.ended = some rest ∧ ∀ t, rest = some t → t ≤ now := by
  induction l with
  | nil => simp
  | cons p l ih =>
    have hp := List.pairwise_cons.1 h.pairs
    have tail : Apart now l := ⟨hp.2, fun q hq => h.opened q (List.mem_cons_of_mem _ hq)⟩
    intro q hq e
    by_cases hid : p.id = id
    · rcases List.mem_cons.1 hq with rfl | hq
      · have : ¬ q.keepsId now := fun k => free ⟨q, by simp [latest_cons, hid], k⟩
        unfold Query.keepsId at this
        split at this
        · exact absurd trivial this
        · rename_i hr; exact ⟨none, hr, by simp⟩
        · rename_i t hr
          refine ⟨some t, hr, fun t' ht => ?_⟩
          cases ht; omega
      · obtain ⟨rest, h1, h2⟩ := hp.1 q hq (hid.trans e.symm)
        exact ⟨rest, h1, fun t ht => Nat.le_trans (h2 t ht) (h.opened p List.mem_cons_self)⟩
    · have free' : ¬ isTaken l now id := by
        rintro ⟨r, hr, k⟩
        exact free ⟨r, by simp only [latest_cons, hid, ite_false, hr], k⟩
      rcases List.mem_cons.1 hq with rfl | hq
      · exact absurd e hid
      · exact ih tail free' q hq e

variable [DecidableEq Node]

theorem Apart.after (h : Apart now l) (hs : Sound last l) {c : Call Node Way} {r : Reply Node Way}
    (ha : l.allows last c r) (ht : now ≤ c.now?.getD now) : Apart (c.now?.getD now) (l.after c r) := by
  cases c with
  | «open» t node way first =>
    have h' := h.later ht
    cases r <;> try exact h'
    refine ⟨List.pairwise_cons.2 ⟨fun q hq e => ?_, h'.pairs⟩, ?_⟩
    · exact h'.all ha.2.1 q hq e.symm
    · simp only [Log.after, List.mem_cons]
      rintro q (rfl | hq)
      · exact Nat.le_refl _
      · exact h'.opened q hq
  | answer t id node =>
    have h' := h.later ht
    cases r <;> try exact h'
    refine h'.map _ (fun q => ?_) (fun q => ?_) (fun q _ _ => ?_) <;> split <;> rfl
  | finish number rest =>
    cases r <;> try exact h
    refine h.map _ (fun q => ?_) (fun q => ?_) (fun q hq ho => ?_)
    · split <;> rfl
    · split <;> rfl
    · -- Only an open one ends.
      have : ¬ q.number = number := by
        intro e
        simp only [allows] at ha
        cases ho' : l.openOne number with
        | none => rw [ho'] at ha; cases ha
        | some p =>
          obtain ⟨p1, p2, p3⟩ := hs.openOne_iff.1 ho'
          rw [hs.number_inj p1 hq (p2.trans e.symm), ho] at p3
          cases p3
      simp only [this, ite_false]

theorem Apart.afterAll {cs : List (Call Node Way)} {rs : List (Reply Node Way)} (h : Apart now l)
    (hs : Sound last l) (ha : l.allowsAll last cs rs) (hc : Clock now cs) :
    (l.afterAll cs rs).Pairwise Query.madeWay := by
  induction cs generalizing l rs now with
  | nil => cases rs <;> exact h.pairs
  | cons c cs ih =>
    cases rs with
    | nil => exact h.pairs
    | cons r rs => exact ih (h.after hs ha.1 hc.1) (hs.after ha.1) ha.2 hc.2

end Log

end Bitmagnet.Queries
