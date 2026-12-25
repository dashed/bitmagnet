module
public import StageLedger.Proof.Books
/-! What the functions of the translated code do that the loop of a stage calls. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet.Stage Bitmagnet.Stage.Stage

namespace bitmagnet_stage_ledger

variable {limit full : Nat} {t : Ledger} {s : Stage} {e : Entry} {b : Nat} {a : Batch}

/-- `next` says `Start` exactly if the batch that fills up goes to work now. -/
theorem next_spec (h : Shows limit full t s) : t.next ⦃ r => r = Next.Start ↔ s.Starts limit full ⦄ := by
  have c := h.each
  have hp := h.places
  have k := h.told
  have hf : s.numbers.filling = s.items.count .filling := rfl
  have h1 : t.counts.free = 0#u64 ↔ ¬ s.batches.length < limit := by
    constructor <;> intro e
    · have : t.counts.free.val = 0 := by rw [e]; rfl
      omega
    · scalar_tac
  have h2 : t.counts.filling > 0#u64 ↔ 0 < s.items.count .filling := by
    rw [← hf]; constructor <;> intro e <;> scalar_tac
  have h3 : t.counts.filling = 0#u64 ↔ ¬ 0 < s.items.count .filling := by
    rw [← hf]; constructor <;> intro e <;> scalar_tac
  have h4 : t.counts.filling ≥ t.size ↔ full ≤ s.items.count .filling := by
    have := k.size
    rw [← hf]; constructor <;> intro e <;> scalar_tac
  have waits : t.what_can_happen ⦃ w => Next.Wait w ≠ Next.Start ⦄ := by
    unfold Ledger.what_can_happen
    repeat' split
    all_goals exact (spec_ok _).2 (by simp)
  have ends : t.how_it_ended ⦃ e => Next.End e ≠ Next.Start ⦄ := by
    unfold Ledger.how_it_ended
    repeat' split
    all_goals exact (spec_ok _).2 (by simp)
  have left : t.has_nothing_left ⦃ r => r = true → ¬ 0 < s.items.count .filling ⦄ := by
    unfold Ledger.has_nothing_left
    repeat' split
    all_goals refine (spec_ok _).2 ?_
    · rename_i e; exact fun _ => h3.1 e
    all_goals simp
  have ready : t.is_ready ⦃ r => r = true ↔ s.IsReady full ⦄ := by
    unfold Ledger.is_ready Stage.IsReady
    repeat' split
    all_goals refine (spec_ok _).2 ?_
    all_goals simp_all [k.isDue, k.nobodySends]
  unfold Ledger.next
  apply spec_bind left
  intro r hr
  split
  · rename_i e
    apply spec_bind ends
    intro e' he'
    refine (spec_ok _).2 ?_
    simp only [he', false_iff]
    exact fun hs => hr e hs.2.2.1
  have hc := h.closed; have ht := k.isTimeUp; have hq := k.hasPanicked
  split
  · rename_i e
    apply spec_bind waits
    intro w hw
    refine (spec_ok _).2 ?_
    simp only [hw, false_iff]
    exact fun hs => by have := hs.1.1; simp_all
  split
  · refine (spec_ok _).2 ?_
    simp only [reduceCtorEq, false_iff]
    exact fun hs => by have := hs.1.2.1; simp_all
  split
  · refine (spec_ok _).2 ?_
    simp only [reduceCtorEq, false_iff]
    exact fun hs => by have := hs.1.2.2; simp_all
  split
  · rename_i e
    refine (spec_ok _).2 ?_
    simp only [reduceCtorEq, false_iff]
    exact fun hs => h1.1 e hs.2.1
  apply spec_bind ready
  intro r' hr'
  have goes : s.GoesOn := ⟨by simp_all, by simp_all, by simp_all⟩
  have room : s.batches.length < limit := by
    by_contra e; exact absurd (h1.2 e) (by assumption)
  split
  · rename_i e
    exact (spec_ok _).2 ⟨fun _ => ⟨goes, room, hr'.1 e⟩, fun _ => rfl⟩
  · rename_i e
    apply spec_bind waits
    intro w hw
    refine (spec_ok _).2 ?_
    simp only [hw, false_iff]
    exact fun hs => e (hr'.2 hs.2.2)

theorem take_spec (h : Shows limit full t s) (room : s.size < U64.max) :
    t.take ⦃ x => x.1 = (s.step limit full .take).1 ∧ Shows limit full x.2 (s.step limit full .take).2 ⦄ := by
  have ⟨n1, n2, n3⟩ := numbers_sum s
  have c := h.each
  have hs := sound_step (full := full) h.sound .take
  unfold Ledger.take
  cases hc : t.is_closed
  · have hc' : s.isClosed = false := by rw [← h.closed, hc]
    simp only [Bool.false_eq_true, ite_false]
    step as ⟨i, hi⟩
    step as ⟨j, hj⟩
    refine ⟨by simp [step, hc'], hs, ?_, by simpa [step, hc'] using h.places, h.limit,
      by simp [step, hc'], h.told.keep ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩ (by simp [step, hc'])⟩
    rw [numbers_take hc', ← h.counts]
    simp [Counts.shown, hi, hj]
  · have hc' : s.isClosed = true := by rw [← h.closed, hc]
    simp only [ite_true]
    step as ⟨i, hi⟩
    refine ⟨by simp [step, hc'], hs, ?_, by simpa [step, hc'] using h.places, h.limit,
      by simp [step, hc'], h.told.keep ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩ (by simp [step, hc'])⟩
    rw [numbers_take_closed hc', ← h.counts]
    simp [Counts.shown, hi]

/-- `start` gives the entry of a new batch if one goes to work now, and nothing otherwise. -/
theorem start_spec (h : Shows limit full t s) (room : s.size < U64.max) :
    t.start ⦃ x => Shows limit full x.2 (s.step limit full .start).2 ∧
      match x.1 with
      | none => (s.step limit full .start).1 = false ∧ x.2 = t
      | some e => (s.step limit full .start).1 = true ∧ Of e (s.step limit full .start).2 s.started {} ⦄ := by
  have ⟨n1, n2, n3⟩ := numbers_sum s
  have c := h.each
  have hs := sound_step (full := full) h.sound .start
  unfold Ledger.start
  apply spec_bind (next_spec h)
  intro r start
  by_cases hr' : r = Next.Start
  · have hr := start.1 hr'
    subst hr'
    have hb := h.places; have hl := h.limit; have hr2 := hr.2.1
    have hp := places_sum h.sound
    have hg := h.sound.begun; have hj := h.sound.joined; have ht := h.told.tasks
    simp only
    step as ⟨u, hu⟩
    step as ⟨i, hi⟩
    step as ⟨j, hj'⟩
    step as ⟨k, hk⟩
    refine ⟨⟨hs, ?_, by simp only [step, hr, ite_true, List.length_cons]; omega, h.limit,
      by simp [step, hr, h.closed], ?_⟩, by simp [step, hr], rfl, rfl, ?_, ?_⟩
    · rw [numbers_start hr, ← h.counts]
      simp [Counts.shown, hi, hk]
    · exact ⟨h.told.size, by simp [step, hr, hu, ht], by simpa [step, hr] using h.told.nobodySends,
        by simp [step, hr], by simpa [step, hr] using h.told.isTimeUp,
        by simpa [step, hr] using h.told.hasPanicked⟩
    · have := h.sound.noItems _ (batch_new h.sound)
      simp only [step, hr, ite_true, items_of_new, this, Nat.zero_add]
      exact c.2.2.2.2.2.1
    · have := h.sound.noResults _ (batch_new h.sound)
      simp [step, hr, this]
  · have hr : ¬ s.Starts limit full := fun e => hr' (start.2 e)
    have no : (s.step limit full .start) = (false, s) := by simp [step, hr]
    rw [no]
    cases r <;> first
      | exact absurd rfl hr'
      | exact (spec_ok _).2 ⟨h, rfl, rfl⟩

theorem close_spec (h : Shows limit full t s) :
    t.close ⦃ x => Shows limit full x (s.step limit full .close).2 ⦄ := by
  have ⟨n1, n2, n3⟩ := numbers_sum s
  have c := h.each
  have hs := sound_step (full := full) h.sound .close
  unfold Ledger.close
  step as ⟨i, hi⟩
  refine ⟨hs, ?_, by simpa [step] using h.places, h.limit, by simp [step],
    ⟨h.told.size, h.told.tasks, h.told.nobodySends, rfl, h.told.isTimeUp, h.told.hasPanicked⟩⟩
  rw [numbers_close, ← h.counts]
  simp [Counts.shown, hi]

/-! What the loop tells. No number changes with that. -/

theorem task_ended_spec (h : Shows limit full t s) (p : Bool) :
    t.task_ended p ⦃ x => x.1 = (s.step limit full (.taskEnded p)).1 ∧
      Shows limit full x.2 (s.step limit full (.taskEnded p)).2 ⦄ := by
  have hp := h.places; have hl := h.limit; have ht := h.told.tasks
  have hs := sound_step (full := full) h.sound (.taskEnded p)
  unfold Ledger.task_ended
  step as ⟨i, hi⟩
  by_cases h0 : s.tasks ≤ s.batches.length
  · have : t.tasks ≤ i := by scalar_tac
    simp only [this, ite_true, spec_ok, step, h0]
    exact ⟨trivial, h⟩
  · have : ¬ t.tasks ≤ i := by scalar_tac
    simp only [this, ite_false]
    step as ⟨j, hj⟩
    cases p <;> simp only [Bool.false_eq_true, ite_false, ite_true] <;> refine (spec_ok _).2
      ⟨by simp [step, h0], hs, by simp only [step, h0, ite_false]; exact h.counts, by simpa [step, h0] using h.places, h.limit,
        by simpa [step, h0] using h.closed, ⟨h.told.size, by simp only [step, h0, ite_false]; omega,
          by simpa [step, h0] using h.told.nobodySends, by simpa [step, h0] using h.told.isDue,
          by simpa [step, h0] using h.told.isTimeUp, by simp [step, h0, h.told.hasPanicked]⟩⟩

theorem nobody_sends_spec (h : Shows limit full t s) :
    Ledger.impl.nobody_sends t ⦃ x => Shows limit full x (s.step limit full .nobodySends).2 ⦄ := by
  unfold Ledger.impl.nobody_sends
  exact (spec_ok _).2 ⟨sound_step h.sound _, h.counts, h.places, h.limit, h.closed,
    ⟨h.told.size, h.told.tasks, rfl, h.told.isDue, h.told.isTimeUp, h.told.hasPanicked⟩⟩

theorem is_due_spec (h : Shows limit full t s) :
    Ledger.impl.is_due t ⦃ x => Shows limit full x (s.step limit full .isDue).2 ⦄ := by
  have c := h.each
  have hf : s.numbers.filling = s.items.count .filling := rfl
  have hs := sound_step (full := full) h.sound .isDue
  unfold Ledger.impl.is_due
  split <;> rename_i e
  · have : 0 < s.items.count .filling := by rw [← hf]; scalar_tac
    exact (spec_ok _).2 ⟨hs, h.counts, h.places, h.limit, h.closed,
      ⟨h.told.size, h.told.tasks, h.told.nobodySends, by simp [step, this], h.told.isTimeUp, h.told.hasPanicked⟩⟩
  · have : ¬ 0 < s.items.count .filling := by rw [← hf]; intro e'; exact e (by scalar_tac)
    exact (spec_ok _).2 ⟨hs, h.counts, h.places, h.limit, h.closed,
      ⟨h.told.size, h.told.tasks, h.told.nobodySends, by simp [step, this, h.told.isDue], h.told.isTimeUp,
        h.told.hasPanicked⟩⟩

theorem time_is_up_spec (h : Shows limit full t s) :
    t.time_is_up ⦃ x => Shows limit full x (s.step limit full .timeIsUp).2 ⦄ := by
  unfold Ledger.time_is_up
  exact (spec_ok _).2 ⟨sound_step h.sound _, h.counts, h.places, h.limit, h.closed,
    ⟨h.told.size, h.told.tasks, h.told.nobodySends, h.told.isDue, rfl, h.told.hasPanicked⟩⟩

end bitmagnet_stage_ledger
