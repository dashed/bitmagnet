module
public import QueryIds.Proof.End
/-!
# The code with the tickets of all open queries, beside the queries of `Spec.lean`
-/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet

namespace Bitmagnet.Queries.Log

variable {Node Way : Type}

theorem openOne_cons (q : Query Node Way) (l : Log Node Way) (n : Nat) :
    openOne (q :: l) n = if q.number = n ∧ q.isOpen = true then some q else openOne l n := by
  simp only [openOne, List.find?_cons]
  by_cases h : q.number = n ∧ q.isOpen = true
  · rw [ite_eq_left_of_eq_true _ _ (eq_true h), decide_eq_true h]
  · rw [ite_eq_right_of_eq_false _ _ (eq_false h), decide_eq_false h]

theorem openOne_map (f : Query Node Way → Query Node Way) (h1 : ∀ q, (f q).number = q.number)
    (h2 : ∀ q, (f q).isOpen = q.isOpen) (l : Log Node Way) (n : Nat) :
    openOne (l.map f) n = (openOne l n).map f := by
  induction l with
  | nil => rfl
  | cons q l ih => simp only [List.map_cons, openOne_cons, h1, h2, ih]; split <;> rfl

theorem openOne_ended (l : Log Node Way) (number : Nat) (rest : Option Nat) (n : Nat) :
    openOne (l.map fun q => if q.number = number then { q with ended := some rest } else q) n =
      if n = number then none else openOne l n := by
  induction l with
  | nil => simp [openOne]
  | cons q l ih =>
    simp only [List.map_cons, openOne_cons, ih]
    by_cases e : q.number = number
    · by_cases h : n = number
      · simp [e, h, Query.isOpen]
      · simp [e, h, Ne.symm h, Query.isOpen]
    · by_cases h : n = number
      · simp [e, h]
      · simp [e, h]

end Bitmagnet.Queries.Log

namespace bitmagnet_query_ids

variable {N W : Type}

/-- The IDs, and the tickets of the open queries. A query is named by its number: the first is 0. In the program
each ticket belongs to whoever waits for the answer. -/
structure Office (N W : Type) where
  ids : QueryIds N W
  tickets : List (Nat × Ticket) := []
  opened : Nat := 0

/-- A call of the crate. -/
inductive Call (N W : Type) where
  | open (now : Std.U64) (asked : N) (way : W) (first : Std.U16)
  | answer (now : Std.U64) (id : Std.U16) (node : N)
  | end (query : Nat) (rest : Option Std.U64)

/-- The same call in `Spec.lean`. -/
def Call.shown : Call N W → Queries.Call N W
  | .open now asked way first => .open now.val asked way first.val
  | .answer now id node => .answer now.val id.val node
  | .end query rest => .finish query (rest.map (·.val))

namespace Office

variable (cp : core.marker.Copy N) (eq : core.cmp.PartialEq N N)

/-- Calls the Rust code. Nobody has the ticket of a query that never was or that has ended, since `end` takes it:
then there is nothing to call. -/
def call (o : Office N W) : Call N W → Result (Queries.Reply N W × Office N W)
  | .open now asked way first => do
    let (ticket, ids) ← o.ids.open cp eq now asked way first
    match ticket with
    | none => ok (.refused, { o with ids })
    | some k => ok (.opened k.id.val, ⟨ids, (o.opened, k) :: o.tickets, o.opened + 1⟩)
  | .answer now id node => do
    let (answer, ids) ← o.ids.answer cp eq now id node
    ok (answer.shown, { o with ids })
  | .end query rest => match o.tickets.lookup query with
    | none => ok (.nothing, o)
    | some k => do
      let ids ← o.ids.end cp eq k rest
      ok (.ended, { o with ids, tickets := o.tickets.filter fun x => x.1 ≠ query })

def calls (o : Office N W) : List (Call N W) → Result (List (Queries.Reply N W) × Office N W)
  | [] => ok ([], o)
  | c :: rest => do
    let (r, o) ← o.call cp eq c
    let (rs, o) ← o.calls rest
    ok (r :: rs, o)

/-- The slots and the tickets are those of the queries `l`. -/
structure Stands (last : Nat) (o : Office N W) (l : Queries.Log N W) : Prop where
  shows : Shows last o.ids l
  opened : o.opened = l.length
  /-- Who has a ticket has that of an open query, and each open query has one. -/
  tickets : ∀ n, (o.tickets.lookup n).map (·.id.val) = (Queries.Log.openOne l n).map (·.id)

theorem lookup_filter {α : Type} (xs : List (Nat × α)) (n m : Nat) :
    (xs.filter fun x => x.1 ≠ n).lookup m = if m = n then none else xs.lookup m := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
    obtain ⟨i, a⟩ := x
    by_cases h1 : i = n
    · subst h1
      by_cases h2 : m = i
      · subst h2; simpa using ih
      · simpa [List.lookup, h2, beq_eq_false_iff_ne.2 h2] using ih
    · by_cases h2 : m = i
      · subst h2; simp [List.lookup, h1]
      · simpa [List.lookup, h1, beq_eq_false_iff_ne.2 h2] using ih

variable [DecidableEq N] {eq} {last : Nat} {o : Office N W} {l : Queries.Log N W}

/-- Each call of the code gets a reply that is right, and goes with a step of the specification. -/
theorem call_spec (he : Lawful eq) (h : Stands last o l) (c : Call N W) :
    o.call cp eq c ⦃ x => Queries.Log.allows l last c.shown x.1 ∧
      Stands last x.2 (Queries.Log.after l c.shown x.1) ⦄ := by
  cases c with
  | «open» now asked way first =>
    simp only [call, Call.shown]
    apply spec_bind (open_spec cp eq h.shows now asked way first)
    rintro ⟨ticket, ids⟩ hx
    simp only [uncurry_apply_pair]
    cases ticket with
    | none =>
      obtain ⟨h1, rfl⟩ := hx
      exact (spec_ok _).2 ⟨h1, h⟩
    | some k =>
      obtain ⟨h1, h2⟩ := hx
      refine (spec_ok _).2 ⟨h1, h2, by simp [Queries.Log.after, h.opened], fun n => ?_⟩
      simp only [Queries.Log.after, Queries.Log.openOne_cons, Queries.Query.isOpen, Option.isNone_none, and_true,
        List.lookup]
      by_cases e : n = o.opened
      · simp [e, h.opened]
      · have e' : ¬ l.length = n := by rw [← h.opened]; exact Ne.symm e
        simp only [beq_eq_false_iff_ne.2 e, e', ite_false]
        exact h.tickets n
  | answer now id node =>
    simp only [call, Call.shown]
    apply spec_bind (answer_spec cp he h.shows now id node)
    rintro ⟨answer, ids⟩ ⟨h1, h2⟩
    simp only [uncurry_apply_pair]
    refine (spec_ok _).2 ⟨h1, h2, ?_, fun n => ?_⟩
    · dsimp only
      rw [h.opened]
      cases answer <;> simp [Answer.shown, Queries.Log.after]
    · dsimp only
      rw [h.tickets n]
      cases answer <;> simp only [Answer.shown, Queries.Log.after]
      rw [Queries.Log.openOne_map]
      · cases Queries.Log.openOne l n with
        | none => rfl
        | some q => simp only [Option.map_some]; split <;> rfl
      · intro q; split <;> rfl
      · intro q; split <;> rfl
  | «end» query rest =>
    have ht := h.tickets query
    simp only [call, Call.shown]
    cases e1 : o.tickets.lookup query with
    | none =>
      have e2 : Queries.Log.openOne l query = none := by simpa [e1] using ht.symm
      exact (spec_ok _).2 ⟨by simp [Queries.Log.allows, e2], h⟩
    | some k =>
      cases e2 : Queries.Log.openOne l query with
      | none => simp [e1, e2] at ht
      | some q =>
        have hk : k.id.val = q.id := by simpa [e1, e2] using ht
        apply spec_bind (end_spec cp eq h.shows e2 k hk rest)
        intro ids h2
        refine (spec_ok _).2 ⟨by simp [Queries.Log.allows, e2], h2, by simp [Queries.Log.after, h.opened],
          fun n => ?_⟩
        simp only [Queries.Log.after, Queries.Log.openOne_ended]
        rw [lookup_filter]
        split
        · rfl
        · exact h.tickets n

theorem calls_spec (he : Lawful eq) (h : Stands last o l) (cs : List (Call N W)) :
    o.calls cp eq cs ⦃ x => Queries.Log.allowsAll last l (cs.map Call.shown) x.1 ∧
      Stands last x.2 (Queries.Log.afterAll l (cs.map Call.shown) x.1) ⦄ := by
  induction cs generalizing o l with
  | nil => exact (spec_ok _).2 ⟨trivial, h⟩
  | cons c cs ih =>
    unfold calls
    apply spec_bind (call_spec cp he h c)
    rintro ⟨r, o1⟩ ⟨h1, h2⟩
    simp only [uncurry_apply_pair]
    apply spec_bind (ih h2)
    rintro ⟨rs, o2⟩ ⟨h3, h4⟩
    exact (spec_ok _).2 ⟨⟨h1, h3⟩, h4⟩

end Office

end bitmagnet_query_ids
