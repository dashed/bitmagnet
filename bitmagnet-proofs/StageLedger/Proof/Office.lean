module
public import StageLedger.Proof.Books
/-! The books together with the entries of all batches at work, beside the stage of `Spec.lean`. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet.Stage Bitmagnet.Stage.Stage

namespace bitmagnet_stage_ledger

/-- Books, and the entries of the batches at work. A batch is named by its number: the first is 0. In the
program each entry belongs to the task that works on the batch. -/
structure Office where
  ledger : Ledger
  entries : List (Nat × Entry) := []
  started : Nat := 0

/-- A call of the crate. `done` is the only one that brings a number along. -/
inductive Call where
  | take
  | start
  | find (batch : Nat)
  | handOn (batch : Nat) (how : HandedOn)
  | done (batch : Nat) (items : U64)
  | act (batch : Nat)
  | hasActed (batch : Nat)
  | holdBack (batch : Nat)
  | goOn (batch : Nat)
  | onlyHandsOn (batch : Nat)
  | finish (batch : Nat) (how : Ending)
  | close

/-- What happens to the stage of the specification at a call. -/
def Call.step : Call → Step
  | .take => .take
  | .start => .start
  | .find b => .find b
  | .handOn b how => .handOn b how.isTaken
  | .done b n => .done b n.val
  | .act b => .act b
  | .hasActed b => .hasActed b
  | .holdBack b => .holdBack b
  | .goOn b => .goOn b
  | .onlyHandsOn b => .onlyHandsOn b
  | .finish b how => .finish b how.meant
  | .close => .close

namespace Office

def put (o : Office) (b : Nat) (t : Ledger) (e : Entry) : Office :=
  { o with ledger := t, entries := o.entries.map fun x => if x.1 = b then (b, e) else x }

/-- Calls the Rust code. Nobody has an entry of a batch that never was or that has ended, since `end` takes
it: then there is nothing to call, and the answer is `false`. -/
def call (o : Office) : Call → Result (Bool × Office)
  | .take => do
    let (answer, t) ← o.ledger.take
    ok (answer, { o with ledger := t })
  | .start => do
    let (entry, t) ← o.ledger.start
    match entry with
    | none => ok (false, { o with ledger := t })
    | some e => ok (true, ⟨t, (o.started, e) :: o.entries, o.started + 1⟩)
  | .find b => match o.entries.lookup b with
    | none => ok (false, o)
    | some e => do
      let (t, e) ← o.ledger.find e
      ok (true, o.put b t e)
  | .handOn b how => match o.entries.lookup b with
    | none => ok (false, o)
    | some e => do
      let (answer, t, e) ← o.ledger.hand_on e how
      ok (answer, o.put b t e)
  | .done b n => match o.entries.lookup b with
    | none => ok (false, o)
    | some e => do
      let (answer, t, e) ← o.ledger.done e n
      ok (answer, o.put b t e)
  | .act b => match o.entries.lookup b with
    | none => ok (false, o)
    | some e => do
      let e ← e.act
      ok (true, o.put b o.ledger e)
  | .hasActed b => match o.entries.lookup b with
    | none => ok (false, o)
    | some e => do
      let e ← e.has_acted
      ok (true, o.put b o.ledger e)
  | .holdBack b => match o.entries.lookup b with
    | none => ok (false, o)
    | some e => do
      let (t, e) ← o.ledger.hold_back e
      ok (true, o.put b t e)
  | .goOn b => match o.entries.lookup b with
    | none => ok (false, o)
    | some e => do
      let (t, e) ← o.ledger.go_on e
      ok (true, o.put b t e)
  | .onlyHandsOn b => match o.entries.lookup b with
    | none => ok (false, o)
    | some e => do
      let (t, e) ← o.ledger.only_hands_on e
      ok (true, o.put b t e)
  | .finish b how => match o.entries.lookup b with
    | none => ok (false, o)
    | some e => do
      let t ← o.ledger.end e how
      ok (true, { o with ledger := t, entries := o.entries.filter fun x => x.1 ≠ b })
  | .close => do
    let t ← o.ledger.close
    ok (true, { o with ledger := t })

def calls (o : Office) : List Call → Result (List Bool × Office)
  | [] => ok ([], o)
  | c :: rest => do
    let (x, o) ← o.call c
    let (xs, o) ← o.calls rest
    ok (x :: xs, o)

/-- The books and the entries are those of the stage `s`. -/
structure Stands (limit : Nat) (o : Office) (s : Stage) : Prop where
  shows : Shows limit o.ledger s
  started : o.started = s.started
  /-- Whoever has an entry has that of a batch at work, and each batch at work has one. -/
  entries : ∀ b, match o.entries.lookup b, s.batch b with
    | none, none => True
    | some e, some a => Of e s b a
    | _, _ => False

variable {limit : Nat} {o : Office} {s : Stage}

theorem Stands.at (h : Stands limit o s) (b : Nat) :
    (o.entries.lookup b = none ∧ s.batch b = none) ∨
      ∃ e a, o.entries.lookup b = some e ∧ s.batch b = some a ∧ Of e s b a := by
  have := h.entries b
  cases h1 : o.entries.lookup b <;> cases h2 : s.batch b <;> simp_all

/-- After a call that is not about one batch. -/
theorem Stands.keep (h : Stands limit o s) {t : Ledger} {s' : Stage} (hs : Shows limit t s')
    (h1 : s'.started = s.started) (h2 : ∀ b, s'.batch b = s.batch b)
    (h3 : ∀ b, s'.items.count (.atWork b) = s.items.count (.atWork b))
    (h4 : ∀ b, s'.results.count (.waiting b) = s.results.count (.waiting b)) :
    Stands limit { o with ledger := t } s' := by
  refine ⟨hs, h.started.trans h1.symm, fun b => ?_⟩
  rcases h.at b with ⟨e1, e2⟩ | ⟨e, a, e1, e2, he⟩
  · simp only [e1, h2, e2]
  · simp only [e1, h2, e2]
    exact ⟨he.acts, he.place, by rw [h3]; exact he.items, by rw [h4]; exact he.waiting⟩

/-- After a call about the batch `b`, which stays at work. -/
theorem Stands.with (h : Stands limit o s) {t : Ledger} {e e' : Entry} {b : Nat} {a a' : Batch} {s' : Stage}
    (he : o.entries.lookup b = some e) (ha : s.batch b = some a) (hs : Shows limit t s') (hb : Of e' s' b a')
    (h1 : s'.started = s.started) (h2 : ∀ c, s'.batch c = if c = b then some a' else s.batch c)
    (h3 : ∀ c, c ≠ b → s'.items.count (.atWork c) = s.items.count (.atWork c))
    (h4 : ∀ c, c ≠ b → s'.results.count (.waiting c) = s.results.count (.waiting c)) :
    Stands limit (o.put b t e') s' := by
  refine ⟨hs, h.started.trans h1.symm, fun c => ?_⟩
  simp only [put, lookup_set, h2]
  by_cases hc : c = b
  · subst hc
    simp only [ite_true, he, Option.map_some]
    exact hb
  · simp only [hc, ite_false]
    rcases h.at c with ⟨e1, e2⟩ | ⟨e, a, e1, e2, he⟩
    · simp only [e1, e2]
    · simp only [e1, e2]
      exact ⟨he.acts, he.place, by rw [h3 c hc]; exact he.items, by rw [h4 c hc]; exact he.waiting⟩

theorem batch_same {b : Nat} {a : Batch} (hb : s.batch b = some a) (c : Nat) :
    s.batch c = if c = b then some a else s.batch c := by
  split
  · rename_i h; rw [h, hb]
  · rfl

/-- Each call of the code goes with a step of the specification. -/
theorem call_spec {limit : Nat} {o : Office} {s : Stage} (h : Stands limit o s) (c : Call)
    (room : s.size < U64.max) :
    o.call c ⦃ x => x.1 = (s.step limit c.step).1 ∧ Stands limit x.2 (s.step limit c.step).2 ⦄ := by
  cases c with
  | take =>
    simp only [call, Call.step]
    apply spec_bind (take_spec h.shows room)
    rintro ⟨x, t⟩ ⟨h1, h2⟩
    refine (spec_ok _).2 ⟨h1, h.keep h2 ?_ ?_ ?_ ?_⟩ <;> intros <;> simp only [step] <;> split <;> simp [batch]
  | start =>
    simp only [call, Call.step]
    apply spec_bind (start_spec h.shows)
    rintro ⟨x, t⟩ ⟨h1, h2⟩
    cases x with
    | none =>
      obtain ⟨h2, h3⟩ := h2
      have same : (s.step limit .start).2 = s := by
        simp only [step] at h2 ⊢; split <;> simp_all
      refine (spec_ok _).2 ⟨h2.symm, ?_⟩
      rw [same] at h1 ⊢
      exact h.keep h1 rfl (fun _ => rfl) (fun _ => rfl) (fun _ => rfl)
    | some e =>
      obtain ⟨h2, h3⟩ := h2
      have hr : ¬(s.isClosed = true ∨ limit ≤ s.batches.length) := by
        intro hr; simp [step, hr] at h2
      refine (spec_ok _).2 ⟨h2.symm, h1, ?_, fun c => ?_⟩
      · simp [step, hr, h.started]
      · have ha : (s.step limit .start).2.batch c = if c = s.started then some {} else s.batch c := by
          simp only [step, hr, ite_false, batch, List.lookup]
          by_cases hc : c = s.started
          · subst hc; simp
          · simp [hc, beq_eq_false_iff_ne.2 hc]
        rw [ha]
        by_cases hc : c = s.started
        · subst hc; simpa [h.started, List.lookup] using h3
        · have hc' : ¬ c = o.started := by rw [h.started]; exact hc
          simp only [List.lookup, beq_eq_false_iff_ne.2 hc', hc, ite_false]
          rcases h.at c with ⟨e1, e2⟩ | ⟨e, a, e1, e2, he⟩
          · simp only [e1, e2]
          · simp only [e1, e2]
            refine ⟨he.acts, he.place, ?_, by simpa [step, hr] using he.waiting⟩
            simp only [step, hr, ite_false, items_of_new, hc, Nat.add_zero]
            exact he.items
  | find b =>
    rcases h.at b with ⟨e1, e2⟩ | ⟨e, a, e1, e2, he⟩
    · simp only [call, e1, spec_ok, Call.step, step, e2]; exact ⟨trivial, h⟩
    · simp only [call, e1, Call.step]
      apply spec_bind (find_spec h.shows he e2 room)
      rintro ⟨t, e'⟩ ⟨h1, h2⟩
      refine (spec_ok _).2 ⟨by simp [step, e2], h.with e1 e2 h1 h2 ?_ ?_ ?_ ?_⟩ <;> simp only [step, e2]
      · exact batch_same e2
      · exact fun _ _ => trivial
      · intro c hc
        have hc' : ¬ b = c := fun e => hc e.symm
        simp [hc']
  | handOn b how =>
    rcases h.at b with ⟨e1, e2⟩ | ⟨e, a, e1, e2, he⟩
    · simp only [call, e1, spec_ok, Call.step, step, e2]; exact ⟨trivial, h⟩
    · simp only [call, e1, Call.step]
      apply spec_bind (hand_on_spec h.shows he e2 how)
      rintro ⟨x, t, e'⟩ ⟨h1, h2, h3⟩
      refine (spec_ok _).2 ⟨h1, h.with e1 e2 h2 h3 ?_ ?_ ?_ ?_⟩ <;> simp only [step, e2] <;> split
      · rfl
      · rfl
      · exact batch_same e2
      · exact batch_same e2
      · exact fun _ _ => rfl
      · exact fun _ _ => rfl
      · exact fun _ _ => rfl
      · intro c hc
        exact results_of_other (by cases how <;> rfl) (by omega) hc
  | done b n =>
    rcases h.at b with ⟨e1, e2⟩ | ⟨e, a, e1, e2, he⟩
    · simp only [call, e1, spec_ok, Call.step, step, e2]; exact ⟨trivial, h⟩
    · simp only [call, e1, Call.step]
      apply spec_bind (done_spec h.shows he e2 n)
      rintro ⟨x, t, e'⟩ ⟨h1, h2, h3⟩
      refine (spec_ok _).2 ⟨h1, h.with e1 e2 h2 h3 ?_ ?_ ?_ ?_⟩ <;> simp only [step, e2] <;> split
      · rfl
      · rfl
      · exact batch_same e2
      · exact batch_same e2
      · exact fun _ _ => rfl
      · intro c hc
        exact items_of_other rfl (by omega) hc
      · exact fun _ _ => rfl
      · exact fun _ _ => rfl
  | act b =>
    rcases h.at b with ⟨e1, e2⟩ | ⟨e, a, e1, e2, he⟩
    · simp only [call, e1, spec_ok, Call.step, step, e2]; exact ⟨trivial, h⟩
    · simp only [call, e1, Call.step]
      apply spec_bind (act_spec h.shows he e2)
      rintro e' ⟨h1, h2⟩
      refine (spec_ok _).2 ⟨by simp [step, e2], h.with e1 e2 h1 h2 ?_ ?_ ?_ ?_⟩ <;> simp only [step, e2]
      · rfl
      · exact batch_put e2
      · exact fun _ _ => rfl
      · exact fun _ _ => rfl
  | hasActed b =>
    rcases h.at b with ⟨e1, e2⟩ | ⟨e, a, e1, e2, he⟩
    · simp only [call, e1, spec_ok, Call.step, step, e2]; exact ⟨trivial, h⟩
    · simp only [call, e1, Call.step]
      apply spec_bind (has_acted_spec h.shows he e2)
      rintro e' ⟨h1, h2⟩
      refine (spec_ok _).2 ⟨by simp [step, e2], h.with e1 e2 h1 h2 ?_ ?_ ?_ ?_⟩ <;> simp only [step, e2]
      · rfl
      · exact batch_put e2
      · exact fun _ _ => rfl
      · exact fun _ _ => rfl
  | holdBack b =>
    rcases h.at b with ⟨e1, e2⟩ | ⟨e, a, e1, e2, he⟩
    · simp only [call, e1, spec_ok, Call.step, step, e2]; exact ⟨trivial, h⟩
    · simp only [call, e1, Call.step]
      apply spec_bind (hold_back_spec h.shows he e2 room)
      rintro ⟨t, e'⟩ ⟨h1, h2⟩
      refine (spec_ok _).2 ⟨by simp [step, e2], h.with e1 e2 h1 h2 ?_ ?_ ?_ ?_⟩ <;> simp only [step, e2]
      · rfl
      · exact batch_put e2
      · exact fun _ _ => rfl
      · exact fun _ _ => rfl
  | goOn b =>
    rcases h.at b with ⟨e1, e2⟩ | ⟨e, a, e1, e2, he⟩
    · simp only [call, e1, spec_ok, Call.step, step, e2]; exact ⟨trivial, h⟩
    · simp only [call, e1, Call.step]
      apply spec_bind (go_on_spec h.shows he e2 room)
      rintro ⟨t, e'⟩ ⟨h1, h2⟩
      refine (spec_ok _).2 ⟨by simp [step, e2], h.with e1 e2 h1 h2 ?_ ?_ ?_ ?_⟩ <;> simp only [step, e2]
      · rfl
      · exact batch_put e2
      · exact fun _ _ => rfl
      · exact fun _ _ => rfl
  | onlyHandsOn b =>
    rcases h.at b with ⟨e1, e2⟩ | ⟨e, a, e1, e2, he⟩
    · simp only [call, e1, spec_ok, Call.step, step, e2]; exact ⟨trivial, h⟩
    · simp only [call, e1, Call.step]
      apply spec_bind (only_hands_on_spec h.shows he e2 room)
      rintro ⟨t, e'⟩ ⟨h1, h2⟩
      refine (spec_ok _).2 ⟨by simp [step, e2], h.with e1 e2 h1 h2 ?_ ?_ ?_ ?_⟩ <;> simp only [step, e2]
      · rfl
      · exact batch_put e2
      · exact fun _ _ => rfl
      · exact fun _ _ => rfl
  | finish b how =>
    rcases h.at b with ⟨e1, e2⟩ | ⟨e, a, e1, e2, he⟩
    · simp only [call, e1, spec_ok, Call.step, step, e2]; exact ⟨trivial, h⟩
    · simp only [call, e1, Call.step]
      apply spec_bind (end_spec h.shows he e2 how room)
      intro t h1
      refine (spec_ok _).2 ⟨by simp [step, e2], h1, by simp only [step, e2]; exact h.started, fun c => ?_⟩
      have ha : (s.step limit (.finish b how.meant)).2.batch c = if c = b then none else s.batch c := by
        simp only [step, e2]
        simp only [batch, lookup_filter]
      rw [ha]
      simp only [lookup_filter]
      by_cases hc : c = b
      · simp only [hc, ite_true]
      · simp only [hc, ite_false]
        rcases h.at c with ⟨e1, e2'⟩ | ⟨e, a', e1, e2', he⟩
        · simp only [e1, e2']
        · simp only [e1, e2']
          refine ⟨he.acts, he.place, ?_, ?_⟩ <;> simp only [step, e2, moveAll]
          · rw [items_of_other (fate_cases _ _).1 (Nat.le_refl _) hc]; exact he.items
          · rw [results_of_other rfl (Nat.le_refl _) hc]; exact he.waiting
  | close =>
    simp only [call, Call.step]
    apply spec_bind (close_spec h.shows)
    intro t h1
    refine (spec_ok _).2 ⟨rfl, h.keep h1 rfl (fun _ => rfl) (fun _ => ?_) (fun _ => rfl)⟩
    simp only [step]; exact items_of_closed

end Office

open Office

theorem calls_spec {limit : Nat} : ∀ (cs : List Call) {o : Office} {s : Stage}, Stands limit o s →
    s.size + cs.length ≤ U64.max →
    o.calls cs ⦃ x => x.1 = (Stage.run limit s (cs.map Call.step)).1 ∧
      Stands limit x.2 (Stage.run limit s (cs.map Call.step)).2 ⦄
  | [], o, s, h, _ => by simp only [Office.calls, spec_ok]; exact ⟨rfl, h⟩
  | c :: cs, o, s, h, hc => by
    rw [List.length_cons] at hc
    simp only [Office.calls]
    apply spec_bind (call_spec h c (by omega))
    rintro ⟨x, o'⟩ ⟨h1, h2⟩
    have := Stage.size_step (limit := limit) s c.step
    apply spec_bind (calls_spec cs h2 (by omega))
    rintro ⟨xs, o''⟩ ⟨h3, h4⟩
    refine (spec_ok _).2 ?_
    exact ⟨by simp only [List.map_cons, Stage.run]; rw [← h1, ← h3], h4⟩

end bitmagnet_stage_ledger
