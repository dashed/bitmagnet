module
public import StageLedger.Proof.Goes
/-! From each state, a way to the end of the stage. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet.Stage Bitmagnet.Stage.Stage

namespace bitmagnet_stage_ledger

open Office

variable {limit full : Nat} {o : Office} {s : Stage}

theorem Office.Goes.trans {a b c : Office} {xs ys : List Call} (h : Goes a xs b) (h' : Goes b ys c) :
    Goes a (ys ++ xs) c := by
  induction h' with
  | new => exact h
  | loop _ hn ha hc ih => exact .loop ih hn ha hc
  | task _ hb hc ih => exact .task ih hb hc

/-- How far it is to the end if nobody sends any more, and each batch ends when it is waited for. -/
def distance (s : Stage) : Nat :=
  3 * s.items.count .filling + s.batches.length + s.tasks + (!s.nobodySends).toNat + (!s.isClosed).toNat

/-- Something can happen that brings the end closer. -/
theorem one_closer (h : Same limit full o s) (hl : 0 < limit) (e : ∀ how, nextOf limit full s ≠ .End how) :
    ∃ c, c.isTake = false ∧ ((∃ b, c.batch = some b) ∨ o.Allows (nextOf limit full s) c) ∧
      distance (s.step limit full c.step).2 < distance s := by
  have hs := h.stands.shows.sound
  cases hn : nextOf limit full s with
  | End how => exact absurd hn (e how)
  | Start =>
    have m := at_start hn
    have hf : 0 < s.items.count .filling := m.2.2.1
    refine ⟨.start, rfl, .inr rfl, ?_⟩
    simp only [distance, Call.step, step, m, ite_true, filling_new, List.length_cons]
    omega
  | Close =>
    have m := at_close hn
    refine ⟨.close, rfl, .inr rfl, ?_⟩
    simp only [distance, Call.step, step, filling_closed, m.1]
    simp
  | Wait w =>
    have f := at_wait hs hl hn
    cases hb : s.batches with
    | nil =>
      by_cases ht : 0 < s.tasks
      · refine ⟨.taskEnded false, rfl, .inr ⟨w, rfl, by rw [f.task]; simp [ht], ?_⟩, ?_⟩
        · rw [h.length, hb, h.stands.shows.told.tasks]; exact ht
        · have : ¬ s.tasks ≤ s.batches.length := by rw [hb]; simp; omega
          simp only [distance, Call.step, step, this, ite_false]; omega
      · have hi := f.something.resolve_left ht
        refine ⟨.nobodySends, rfl, .inr ⟨w, rfl, by rw [f.item]; simpa using hi⟩, ?_⟩
        simp only [distance, Call.step, step, hi.1]
        simp
    | cons x rest =>
      have hx : s.batch x.1 = some x.2 := by simp [Stage.batch, hb, List.lookup]
      refine ⟨.finish x.1 .Dropped, rfl, .inl ⟨x.1, rfl⟩, ?_⟩
      have same := task_step (limit := limit) (full := full) (c := .finish x.1 .Dropped) rfl s
      have fewer := length_filter_batch hs hx
      have hb' : (s.step limit full (Call.finish x.1 .Dropped).step).2.batches =
          s.batches.filter fun y => y.1 ≠ x.1 := by simp only [Call.step, step, hx]
      simp only [distance, same.1, same.2.1, same.2.2.1, same.2.2.2.2.2.2.1, hb']
      omega

theorem way (hl : 0 < limit) : ∀ (k : Nat) {o : Office} {s : Stage}, Same limit full o s → distance s ≤ k →
    s.size + k ≤ U64.max →
    ∃ later o' how, Goes o later o' ∧ o'.ledger.next = ok (.End how) ∧ items later = 0 := by
  intro k
  induction k with
  | zero =>
    intro o s h hd _
    by_cases e : ∃ how, nextOf limit full s = .End how
    · obtain ⟨how, e⟩ := e
      exact ⟨[], o, how, .new, by rw [next_eq h.stands.shows, e], rfl⟩
    · obtain ⟨c, _, _, hc⟩ := one_closer h hl fun how e' => e ⟨how, e'⟩
      omega
  | succ k ih =>
    intro o s h hd room
    by_cases e : ∃ how, nextOf limit full s = .End how
    · obtain ⟨how, e⟩ := e
      exact ⟨[], o, how, .new, by rw [next_eq h.stands.shows, e], rfl⟩
    · obtain ⟨c, ht, can, hc⟩ := one_closer h hl fun how e' => e ⟨how, e'⟩
      obtain ⟨o₁, called, h₁⟩ := call_same h c (by omega)
      have := size_step (limit := limit) (full := full) s c.step
      obtain ⟨later, o', how, g, e', hi⟩ := ih h₁ (by omega) (by omega)
      have first : Goes o [c] o₁ := can.elim (fun ⟨_, hb⟩ => .task .new hb called)
        fun a => .loop .new (next_eq h.stands.shows) a called
      refine ⟨later ++ [c], o', how, first.trans g, e', ?_⟩
      simp only [items, List.countP_append] at hi ⊢
      simp [hi, ht]

theorem distance_le (h : s.Sound limit) : distance s ≤ 5 * s.size + 2 := by
  have h1 : s.items.count .filling ≤ s.items.length := List.count_le_length
  have h2 := h.begun; have h3 := h.joined
  have h4 := Bool.toNat_le (!s.nobodySends); have h5 := Bool.toNat_le (!s.isClosed)
  simp only [distance, Stage.size]; omega

end bitmagnet_stage_ledger
