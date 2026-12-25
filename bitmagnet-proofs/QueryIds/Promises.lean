module
public import QueryIds.Proof.Office
public import QueryIds.Proof.Small
/-!
# An ID belongs to one query at a time, and an answer to the query that it is for

`bitmagnet_query_ids` is the Rust crate, translated by Aeneas. `f x ⦃ r => P r ⦄` says that the call `f x`
ends, without a panic and without an overflow, and that its result has the property `P`.

Two things are taken for granted. `Lawful eq`: comparing two nodes says whether they are the same one. And for the
third theorem `Clock`: from one call to the next, `now` never goes back.
-/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet

namespace bitmagnet_query_ids

open Office

variable {N W : Type} [DecidableEq N] {cp : core.marker.Copy N} {eq : core.cmp.PartialEq N N}

/-- **Every history.** New IDs from 0 to any `last`, and any calls after that: none panics or overflows, and each
gets a reply that the specification allows. The slots are those of all queries so far. -/
theorem every_history (he : Lawful eq) (last : Std.U16) (cs : List (Call N W)) :
    (do let ids ← QueryIds.new W cp eq last; Office.calls cp eq { ids } cs) ⦃ x =>
      Queries.Log.allowsAll last.val [] (cs.map Call.shown) x.1 ∧
      Stands last.val x.2 (Queries.Log.afterAll [] (cs.map Call.shown) x.1) ⦄ := by
  apply spec_bind (new_spec cp eq last)
  intro ids h
  exact calls_spec cp he ⟨h, rfl, fun n => rfl⟩ cs

/-! ## What that means -/

variable {last : Nat} {t : QueryIds N W} {o : Office N W} {l : Queries.Log N W}

omit [DecidableEq N] in
/-- 1. Two open queries never have the same ID, whatever came before. -/
theorem no_two_open_queries_share_an_id (h : Shows last t l) {p q : Queries.Query N W} (hp : p ∈ l) (hq : q ∈ l)
    (op : p.isOpen = true) (oq : q.isOpen = true) (e : p.id = q.id) : p = q :=
  h.sound.one_open hp hq op oq e

/-- 1. A query gets an ID that was free, or whose rest was over. So all that had it before have ended, and no answer
to them could still come then. -/
theorem an_id_is_given_out_again_only_after_its_rest (he : Lawful eq) (last : Std.U16) (cs : List (Call N W))
    (clock : Queries.Clock 0 (cs.map Call.shown)) :
    (do let ids ← QueryIds.new W cp eq last; Office.calls cp eq { ids } cs) ⦃ x =>
      (Queries.Log.afterAll [] (cs.map Call.shown) x.1).Pairwise Queries.Query.madeWay ⦄ := by
  apply spec_mono (every_history he last cs)
  rintro x ⟨h, -⟩
  exact Queries.Log.Apart.afterAll ⟨List.Pairwise.nil, by simp⟩ Queries.Log.sound_nil h clock

/-- 2. An answer reaches whoever waits only if its ID is that of an open query without an answer, and it comes
from the node that was asked. And if so, it does. -/
theorem the_first_answer_reaches_its_own_query (he : Lawful eq) (h : Shows last t l) (now : Std.U64) (id : Std.U16)
    (node : N) (way : W) :
    t.answer cp eq now id node ⦃ x => x.1 = .First way ↔
      ∃ q ∈ l, q.isOpen = true ∧ q.id = id.val ∧ q.node = node ∧ q.isAnswered = false ∧ q.way = way ⦄ := by
  apply spec_mono (answer_spec cp he h now id node)
  rintro ⟨answer, t'⟩ ⟨h1, -⟩
  simp only at h1 ⊢
  have shown : answer = .First way ↔ Queries.Log.meets l now.val id.val node = .first way := by
    rw [← h1]; cases answer <;> simp [Answer.shown]
  rw [shown]
  constructor
  · intro e
    obtain ⟨q, h2, h3, h4, h5, h6⟩ := Queries.Log.meets_first e
    exact ⟨q, (Queries.Log.latest_mem h2).1, h3, (Queries.Log.latest_mem h2).2, h5, h4, h6⟩
  · rintro ⟨q, mem, ho, e, rfl, ha, rfl⟩
    rw [Queries.Log.meets_eq, ← e, Queries.Log.slot_open (h.sound.open_is_latest q mem ho) ho]
    simp [ha, Queries.Slot.meets]

/-- 2. No query gets two answers. In a whole history, the ways that answers went are those of the queries that have
one, each of them once. -/
theorem no_query_is_answered_twice (he : Lawful eq) (last : Std.U16) (cs : List (Call N W)) :
    (do let ids ← QueryIds.new W cp eq last; Office.calls cp eq { ids } cs) ⦃ x =>
      (x.1.filterMap Queries.Reply.way?).Perm
        (Queries.Log.answeredWays (Queries.Log.afterAll [] (cs.map Call.shown) x.1)) ⦄ := by
  apply spec_mono (every_history he last cs)
  rintro x ⟨h, -⟩
  simpa [Queries.Log.answeredWays] using
    (Queries.Log.answeredWays_afterAll Queries.Log.sound_nil h).symm

/-- 3. A new query is refused exactly if each ID belongs to an open query or still rests. So IDs that are never given
out could not have these theorems. -/
theorem a_query_is_refused_only_if_each_id_is_taken (h : Shows last t l) (now : Std.U64) (asked : N) (way : W)
    (first : Std.U16) :
    t.open cp eq now asked way first ⦃ x => x.1 = none ↔ ∀ id ≤ last, Queries.Log.isTaken l now.val id ⦄ := by
  apply spec_mono (open_spec cp eq h now asked way first)
  rintro ⟨ticket, t'⟩ hx
  cases ticket with
  | none => exact ⟨fun _ => hx.1, fun _ => rfl⟩
  | some k =>
    simp only [reduceCtorEq, false_iff]
    exact fun all => hx.1.2.1 (all _ hx.1.1)

/-- 4. When a query ends, its ID is taken for exactly as long as it rests. -/
theorem an_id_is_free_after_its_rest (h : Shows last t l) {number : Nat} {q : Queries.Query N W}
    (hq : Queries.Log.openOne l number = some q) (k : Ticket) (hk : k.id.val = q.id) (rest : Option Std.U64)
    (now : Std.U64) :
    (do let t ← t.end cp eq k rest; t.is_taken cp eq now k.id) ⦃ b =>
      b = true ↔ ∃ t, rest = some t ∧ now.val < t.val ⦄ := by
  apply spec_bind (end_spec cp eq h hq k hk rest)
  intro t' h'
  apply spec_mono (is_taken_spec cp eq h' now k.id)
  intro b hb
  rw [hb, Queries.Log.isTaken_iff, Queries.Log.slot_after_ended h.sound hq, hk]
  cases rest <;> simp [Queries.Slot.ended, Queries.Slot.isTaken]

omit [DecidableEq N] in
/-- 5. `is_open` says whether an open query has this ID. -/
theorem is_open_is_true (h : Shows last t l) (id : Std.U16) :
    t.is_open cp eq id ⦃ b => b = true ↔ ∃ q ∈ l, q.id = id.val ∧ q.isOpen = true ⦄ :=
  is_open_spec cp eq h id

omit [DecidableEq N] in
/-- 5. `count_open` is the number of open queries. -/
theorem count_open_is_true (h : Shows last t l) :
    t.count_open cp eq ⦃ n => n.val = (l.filter (·.isOpen)).length ⦄ :=
  count_open_spec cp eq h

omit [DecidableEq N] in
/-- 5. Who has a ticket has that of an open query, and each open query has one. -/
theorem each_open_query_has_its_ticket (h : Stands last o l) (n : Nat) :
    (o.tickets.lookup n).map (·.id.val) = (Queries.Log.openOne l n).map (·.id) :=
  h.tickets n

end bitmagnet_query_ids
