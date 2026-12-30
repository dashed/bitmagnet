module
public import StageLedger.Proof.Path
/-! From the calls of the translated code to the stage of `Spec.lean`. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet.Stage Bitmagnet.Stage.Stage

namespace bitmagnet_stage_ledger

open Office

variable {limit full : Nat} {o : Office} {s : Stage}

/-- The books and the entries are those of the stage `s`, one entry for each batch at work. -/
structure Same (limit full : Nat) (o : Office) (s : Stage) : Prop where
  stands : Stands limit full o s
  names : o.entries.map Prod.fst = s.batches.map Prod.fst

theorem Same.length (h : Same limit full o s) : o.entries.length = s.batches.length := by
  simpa using congrArg List.length h.names

theorem names_put {b : Nat} {e' : Entry} {t : Ledger} (n : o.entries.map Prod.fst = s.batches.map Prod.fst) :
    (o.put b t e').entries.map Prod.fst = s.batches.map Prod.fst := by
  simp only [Office.put, names_set]; exact n

theorem names_call (h : Stands limit full o s) (n : o.entries.map Prod.fst = s.batches.map Prod.fst)
    (c : Call) (room : s.size < U64.max) :
    o.call c ⦃ x => x.2.entries.map Prod.fst = (s.step limit full c.step).2.batches.map Prod.fst ⦄ := by
  cases c with
  | take =>
    apply spec_bind (take_spec h.shows room)
    rintro ⟨x, t⟩ _
    refine (spec_ok _).2 ?_
    simp only [Call.step, step]; split <;> exact n
  | start =>
    apply spec_bind (start_spec h.shows room)
    rintro ⟨x, t⟩ ⟨_, h2⟩
    cases x with
    | none =>
      have hr : ¬ s.Starts limit full := fun hr => by have := h2.1; simp [step, hr] at this
      refine (spec_ok _).2 ?_
      simpa [Call.step, step, hr] using n
    | some e =>
      have hr : s.Starts limit full := by
        by_cases hr : s.Starts limit full
        · exact hr
        · have := h2.1; simp [step, hr] at this
      refine (spec_ok _).2 ?_
      simp [Call.step, step, hr, n, h.started]
  | taskEnded p =>
    apply spec_bind (task_ended_spec h.shows p)
    rintro ⟨x, t⟩ _
    refine (spec_ok _).2 ?_
    simp only [Call.step, step]; split <;> exact n
  | nobodySends =>
    apply spec_bind (nobody_sends_spec h.shows)
    intro t _
    exact (spec_ok _).2 n
  | isDue =>
    apply spec_bind (is_due_spec h.shows)
    intro t _
    exact (spec_ok _).2 n
  | timeIsUp =>
    apply spec_bind (time_is_up_spec h.shows)
    intro t _
    exact (spec_ok _).2 n
  | close =>
    apply spec_bind (close_spec h.shows)
    intro t _
    exact (spec_ok _).2 n
  | find b =>
    rcases h.at b with ⟨e1, e2⟩ | ⟨e, a, e1, e2, he⟩
    · simp only [call, e1, spec_ok, Call.step, step, e2]; exact n
    · simp only [call, e1, Call.step]
      apply spec_bind (find_spec h.shows he e2 room)
      rintro ⟨t, e'⟩ _
      refine (spec_ok _).2 ?_
      simp only [step, e2]; exact names_put n
  | handOn b how =>
    rcases h.at b with ⟨e1, e2⟩ | ⟨e, a, e1, e2, he⟩
    · simp only [call, e1, spec_ok, Call.step, step, e2]; exact n
    · simp only [call, e1, Call.step]
      apply spec_bind (hand_on_spec h.shows he e2 how)
      rintro ⟨x, t, e'⟩ _
      refine (spec_ok _).2 ?_
      simp only [step, e2]; split <;> exact names_put n
  | leave b k reason =>
    rcases h.at b with ⟨e1, e2⟩ | ⟨e, a, e1, e2, he⟩
    · simp only [call, e1, spec_ok, Call.step, step, e2]; exact n
    · simp only [call, e1, Call.step]
      apply spec_bind (leave_spec h.shows he e2 k reason)
      rintro ⟨x, t, e'⟩ _
      refine (spec_ok _).2 ?_
      simp only [step, e2]; split <;> exact names_put n
  | pass b =>
    rcases h.at b with ⟨e1, e2⟩ | ⟨e, a, e1, e2, he⟩
    · simp only [call, e1, spec_ok, Call.step, step, e2]; exact n
    · simp only [call, e1, Call.step]
      apply spec_bind (pass_spec h.shows he e2)
      rintro ⟨x, t, e'⟩ _
      refine (spec_ok _).2 ?_
      simp only [step, e2]; split <;> exact names_put n
  | act b =>
    rcases h.at b with ⟨e1, e2⟩ | ⟨e, a, e1, e2, he⟩
    · simp only [call, e1, spec_ok, Call.step, step, e2]; exact n
    · simp only [call, e1, Call.step]
      apply spec_bind (act_spec h.shows he e2)
      intro e' _
      refine (spec_ok _).2 ?_
      simp only [step, e2, Stage.put, names_set]; exact names_put n
  | hasActed b =>
    rcases h.at b with ⟨e1, e2⟩ | ⟨e, a, e1, e2, he⟩
    · simp only [call, e1, spec_ok, Call.step, step, e2]; exact n
    · simp only [call, e1, Call.step]
      apply spec_bind (has_acted_spec h.shows he e2)
      intro e' _
      refine (spec_ok _).2 ?_
      simp only [step, e2, Stage.put, names_set]; exact names_put n
  | holdBack b =>
    rcases h.at b with ⟨e1, e2⟩ | ⟨e, a, e1, e2, he⟩
    · simp only [call, e1, spec_ok, Call.step, step, e2]; exact n
    · simp only [call, e1, Call.step]
      apply spec_bind (hold_back_spec h.shows he e2 room)
      rintro ⟨t, e'⟩ _
      refine (spec_ok _).2 ?_
      simp only [step, e2, Stage.put, names_set]; exact names_put n
  | goOn b =>
    rcases h.at b with ⟨e1, e2⟩ | ⟨e, a, e1, e2, he⟩
    · simp only [call, e1, spec_ok, Call.step, step, e2]; exact n
    · simp only [call, e1, Call.step]
      apply spec_bind (go_on_spec h.shows he e2 room)
      rintro ⟨t, e'⟩ _
      refine (spec_ok _).2 ?_
      simp only [step, e2, Stage.put, names_set]; exact names_put n
  | onlyHandsOn b =>
    rcases h.at b with ⟨e1, e2⟩ | ⟨e, a, e1, e2, he⟩
    · simp only [call, e1, spec_ok, Call.step, step, e2]; exact n
    · simp only [call, e1, Call.step]
      apply spec_bind (only_hands_on_spec h.shows he e2 room)
      rintro ⟨t, e'⟩ _
      refine (spec_ok _).2 ?_
      simp only [step, e2, Stage.put, names_set]; exact names_put n
  | finish b how =>
    rcases h.at b with ⟨e1, e2⟩ | ⟨e, a, e1, e2, he⟩
    · simp only [call, e1, spec_ok, Call.step, step, e2]; exact n
    · simp only [call, e1, Call.step]
      apply spec_bind (end_spec h.shows he e2 how room)
      intro t _
      refine (spec_ok _).2 ?_
      have cut {β : Type} (l : List (Nat × β)) :
          (l.filter fun x => x.1 ≠ b).map Prod.fst = (l.map Prod.fst).filter fun x => x ≠ b := by
        rw [List.filter_map]; rfl
      simp only [step, e2, cut, n]

/-- What is specified comes back with a value. -/
theorem comes_back {α : Type} {m : Result α} {p : α → Prop} (h : m ⦃ x => p x ⦄) : ∃ x, m = ok x ∧ p x := by
  cases m with
  | ret x => exact ⟨x, rfl, (spec_ok x).1 h⟩
  | vis e k => exact ((spec_vis e k).1 h).elim
  | div => exact (spec_div.1 h).elim

/-- Each call is made, answers like a step of the specification, and leads to what that leads to. -/
theorem call_same (h : Same limit full o s) (c : Call) (room : s.size < U64.max) :
    ∃ o', o.call c = ok ((s.step limit full c.step).1, o') ∧ Same limit full o' (s.step limit full c.step).2 := by
  have h1 := spec_and (call_spec h.stands c room) (names_call h.stands h.names c room)
  obtain ⟨⟨x1, x2⟩, e, ⟨a1, a2⟩, a3⟩ := comes_back h1
  exact ⟨x2, by rw [e, ← a1], a2, a3⟩

theorem turn_eq {t : Ledger} {n : Next} (hn : t.next = ok n) :
    t.turn = ok (n, !t.is_time_up) := by
  cases h : t.is_time_up <;> simp [Ledger.turn, hn, h]

/-- What the loop may call is what fits the stage. -/
theorem may (h : Same limit full o s) (hl : 0 < limit) (hf : 0 < full) {n : Next} {c : Call}
    (e : o.ledger.next = ok n) (a : o.Allows n c) : May limit full s c := by
  have turn := turn_eq e
  rw [next_eq h.stands.shows] at e
  have e : nextOf limit full s = n := by simpa using e
  have hs := h.stands.shows.sound
  have ready : ¬ s.IsReady full → s.items.count .filling < full := fun hr => by
    by_contra hc
    exact hr ⟨by omega, .inl (by omega)⟩
  cases c with
  | find | handOn | leave | pass | act | hasActed | holdBack | goOn | onlyHandsOn | finish => exact a.elim
  | start => exact at_start (e.trans a)
  | close => exact at_close (e.trans a)
  | take =>
    obtain ⟨w, hw, hi⟩ := a
    have f := at_wait hs hl (e.trans hw)
    rw [f.item] at hi
    have hi : s.nobodySends = false ∧ (s.isClosed = true ∨ s.batches.length < limit) := by simpa using hi
    refine ⟨hi.1, f.open_.imp id fun g => ⟨g.1, hi.2.resolve_left ?_, ready (g.2 (hi.2.resolve_left ?_))⟩⟩
    all_goals simp [g.1.1]
  | nobodySends =>
    obtain ⟨w, hw, hi⟩ := a
    have f := at_wait hs hl (e.trans hw)
    rw [f.item] at hi
    have hi : s.nobodySends = false ∧ (s.isClosed = true ∨ s.batches.length < limit) := by simpa using hi
    exact hi.1
  | isDue =>
    obtain ⟨w, hw, hi⟩ := a
    have f := at_wait hs hl (e.trans hw)
    rw [f.due] at hi
    have hi : s.nobodySends = false ∧ 0 < s.items.count .filling ∧ s.batches.length < limit := by
      simpa using hi
    have g : s.GoesOn ∧ (s.batches.length < limit → ¬ s.IsReady full) := f.open_.resolve_left fun hc => by
      have := hs.closed hc; omega
    refine ⟨g.1, ?_, hi.2.1⟩
    cases hd : s.isDue with
    | false => rfl
    | true => exact absurd ⟨hi.2.1, .inr (.inl hd)⟩ (g.2 hi.2.2)
  | taskEnded p =>
    obtain ⟨w, _, _, ht⟩ := a
    rw [h.length, h.stands.shows.told.tasks] at ht
    exact ht
  | timeIsUp =>
    obtain ⟨w, _, ht⟩ := a
    rw [turn, h.stands.shows.told.isTimeUp] at ht
    simpa [May] using ht

/-- Each history of the code is one of the specification. -/
theorem goes_path (hl : 0 < limit) (hf : 0 < full) {o₀ : Office} {s₀ : Stage} (h0 : Same limit full o₀ s₀)
    {calls : List Call} (h : Goes o₀ calls o) (room : s₀.size + calls.length ≤ U64.max) :
    ∃ s, Same limit full o s ∧ Path limit full s₀ calls s ∧ s.size ≤ s₀.size + calls.length := by
  induction h with
  | new => exact ⟨s₀, h0, .new, by simp⟩
  | @loop calls o n c answer o' _ hn ha hc ih =>
    rw [List.length_cons] at room ⊢
    obtain ⟨s, h1, h2, h3⟩ := ih (by omega)
    obtain ⟨o'', e, h4⟩ := call_same h1 c (by omega)
    rw [hc] at e
    simp only [ok.injEq, Prod.mk.injEq] at e
    have := size_step (limit := limit) (full := full) s c.step
    exact ⟨_, by rw [e.2]; exact h4, .loop h2 (may h1 hl hf hn ha), by omega⟩
  | @task calls o b c answer o' _ hb hc ih =>
    rw [List.length_cons] at room ⊢
    obtain ⟨s, h1, h2, h3⟩ := ih (by omega)
    obtain ⟨o'', e, h4⟩ := call_same h1 c (by omega)
    rw [hc] at e
    simp only [ok.injEq, Prod.mk.injEq] at e
    have := size_step (limit := limit) (full := full) s c.step
    exact ⟨_, by rw [e.2]; exact h4, .task h2 hb, by omega⟩

theorem same_new {limit size : U64} {t : Ledger} (h : Ledger.with_limit limit size = ok t) :
    Same limit.val size.val { ledger := t } {} := by
  have := with_limit_spec limit size
  rw [h] at this
  have shows : Shows limit.val size.val t {} := (spec_ok t).1 this
  exact ⟨⟨shows, rfl, fun b => by simp [Stage.batch]⟩, rfl⟩

end bitmagnet_stage_ledger
