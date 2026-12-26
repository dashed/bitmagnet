module
public import SaveTries.Proof.Code
public import SaveTries.Proof.Tells
/-! A whole batch: the caller's items and the numbers of the code stay those of the rule. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet
open Bitmagnet.SaveTries (Part Batch Try Tells)

namespace bitmagnet_save_tries

variable {α : Type} {twice : Bool} {w : Writing α} {b : Batch α}

/-- The caller has what the rule has. It has returned exactly if no part is left. -/
structure Writing.Shows (w : Writing α) (twice : Bool) (b : Batch α) : Prop where
  ended : w.ended.map (fun x => (x.1, x.2.means)) = b.ended
  left : match w.trying, b.parts with
    | none, [] => w.current = [] ∧ w.open = []
    | some t, p :: rest => w.current = p.items ∧ w.open = rest.map (·.items) ∧
        p.failures < Bitmagnet.SaveTries.tries ∧ Of t twice p rest
    | _, _ => False
  told : b.all.Nodup → Tells twice b w.log

theorem turn_spec (h : w.Shows twice b) (now : Try) : w.turn now ⦃ w' => w'.Shows twice (b.step twice now) ⦄ := by
  obtain ⟨ended, current, «open», trying, log⟩ := w
  obtain ⟨h1, h2, told⟩ := h
  simp only at h1 h2 told
  cases trying with
  | none =>
    cases hp : b.parts with
    | nil =>
      rw [hp] at h2
      have e : b.step twice now = b := by simp [Batch.step, hp]
      rw [e]
      exact (spec_ok _).2 ⟨h1, by simp only [hp]; exact h2, told⟩
    | cons p rest => rw [hp] at h2; exact h2.elim
  | some t =>
    cases hp : b.parts with
    | nil => rw [hp] at h2; exact h2.elim
    | cons p rest =>
      rw [hp] at h2
      obtain ⟨e1, e2, few, h3⟩ := h2
      simp only [Writing.turn]
      apply spec_bind (after_spec h3 few now)
      intro n hn
      have hstep : b.step twice now = match (next p now).next twice now with
          | .again _ => { b with parts := next p now :: rest }
          | .halve => { b with parts := (next p now).halves ++ rest }
          | .ends how => { ended := b.ended ++ p.items.map (·, how), parts := rest } := by
        simp only [Batch.step, hp]
        rfl
      have told' : (b.step twice now).all.Nodup → Tells twice (b.step twice now) ((current, now) :: log) := fun once => by
        rw [Batch.all_step] at once
        rw [e1]; exact Bitmagnet.SaveTries.tells_step twice once (told once) hp now
      cases n with
      | Again t' busy =>
        obtain ⟨h4, h5⟩ := hn
        rw [h4] at hstep; rw [hstep] at told' ⊢
        exact (spec_ok _).2 ⟨h1, ⟨e1, e2, Part.again_left h4 few, h5⟩, told'⟩
      | Halve t' first =>
        obtain ⟨h4, h5, h6⟩ := hn
        rw [h4] at hstep; rw [hstep] at told' ⊢
        have h5 : first.val = p.items.length / 2 := h5
        refine (spec_ok _).2 ⟨h1, ⟨?_, ?_, by simp [Part.failures, Bitmagnet.SaveTries.tries], h6⟩, told'⟩
        · simp only [h5, e1]
        · simp only [List.append_eq, List.cons_append, List.nil_append, h5, e1, e2, List.map_cons]
      | Ended how next' =>
        obtain ⟨h4, h5⟩ := hn
        rw [h4] at hstep; rw [hstep] at told' ⊢
        have he : (ended ++ current.map (·, how)).map (fun x => (x.1, x.2.means)) =
            b.ended ++ p.items.map (·, how.means) := by
          rw [List.map_append, h1, e1, List.map_map]; rfl
        cases next' with
        | none =>
          cases rest with
          | nil => subst e2; exact (spec_ok _).2 ⟨he, ⟨rfl, rfl⟩, told'⟩
          | cons q rest => exact h5.elim
        | some t' =>
          cases rest with
          | nil => exact h5.elim
          | cons q rest =>
            subst e2
            have fresh : q.past = [] := h3.fresh q List.mem_cons_self
            exact (spec_ok _).2 ⟨he, ⟨rfl, rfl, by simp [Part.failures, fresh, Bitmagnet.SaveTries.tries], h5⟩, told'⟩

theorem turns_spec (h : w.Shows twice b) (ts : List Try) :
    w.turns ts ⦃ w' => w'.Shows twice (ts.foldl (Batch.step twice) b) ⦄ := by
  induction ts generalizing w b with
  | nil => exact (spec_ok _).2 h
  | cons now later ih => exact spec_bind (turn_spec h now) fun _ h' => ih h'

theorem new_spec (items : List α) (many : U64) (hm : many.val = items.length) (twice : Bool) :
    Trying.new many twice ⦃ t => Of t twice ({ items } : SaveTries.Part α) [] ⦄ := by
  unfold Trying.new
  apply spec_bind (part_spec many)
  rintro _ rfl
  apply spec_bind (current_spec _)
  rintro _ rfl
  apply spec_bind (part_spec 0#u64)
  rintro _ rfl
  refine (spec_ok _).2 ⟨⟨hm, rfl, rfl, rfl, rfl, ?_, ?_⟩, rfl⟩
  · intro q hq; cases hq
  · refine ⟨?_, by simp, trivial⟩
    have : many.val < 2 ^ 64 := by scalar_tac
    simpa [← hm] using this

/-- **Every history of the code is one of the rule.** -/
theorem write_spec (items : List α) (many : U64) (hm : many.val = items.length) (twice : Bool) (ts : List Try) :
    write items many twice ts ⦃ w => w.Shows twice (Batch.run twice items ts) ⦄ := by
  unfold write
  apply spec_bind (new_spec items many hm twice)
  intro t ht
  have begins : Writing.Shows { current := items, trying := some t } twice ({ parts := [{ items }] } : Batch α) := by
    refine ⟨rfl, ⟨rfl, rfl, by simp [Part.failures, Bitmagnet.SaveTries.tries], ht⟩, fun _ => ⟨fun p hp x _ => ?_, ?_, fun _ p hp => ?_, .nil⟩⟩
    · cases List.mem_singleton.1 hp
      exact ⟨fun e he => by simp at he, by simp [Part.maybeSaved]⟩
    · intro x how hx; simp at hx
    · cases List.mem_singleton.1 hp; rfl
  exact turns_spec begins ts

/-! What a call that came back has done. -/

theorem ok_inj {β : Type} {x y : β} (h : (ok x : Result β) = ok y) : x = y := by
  have : (ok y : Result β) ⦃ z => z = y ⦄ := (spec_ok y).2 rfl
  rw [← h] at this; exact (spec_ok x).1 this

theorem bind_ok {β γ : Type} {m : Result β} {f : β → Result γ} {y : γ} (h : (m >>= f) = ok y) :
    ∃ x, m = ok x ∧ f x = ok y := by
  cases m with
  | ret x => exact ⟨x, rfl, by simpa only [bind_tc_ok] using h⟩
  | vis e k => simp at h
  | div => simp at h

theorem turn_log {v v' : Writing α} {now : Try} {t : Trying} (ht : v.trying = some t) (h : v.turn now = ok v') :
    v'.log.map (·.2) = now :: v.log.map (·.2) := by
  simp only [Writing.turn, ht] at h
  obtain ⟨n, _, h⟩ := bind_ok h
  cases n with
  | Again t b => cases (ok_inj h); rfl
  | Halve t first => cases (ok_inj h); rfl
  | Ended how t =>
    simp only at h
    split at h <;> (cases (ok_inj h); rfl)

end bitmagnet_save_tries
