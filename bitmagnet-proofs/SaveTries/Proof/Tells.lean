module
public import SaveTries.Proof.Rule
/-! What a batch says about an item at its end is true of all tries that had the item. -/

@[expose] public section

namespace Bitmagnet.SaveTries

variable {α : Type}

/-- Each try with the items that it had, the last one first. -/
abbrev Log (α : Type) := List (List α × Try)

/-- `how` is what the tries of `x` have led to. -/
structure TrueOf (log : Log α) (x : α) (how : End) : Prop where
  saved : how = .saved ↔ ∃ e ∈ log, x ∈ e.1 ∧ e.2.answer = .saved
  unknown : how = .unknown → ∃ e ∈ log, x ∈ e.1 ∧ e.2.answer = .unknown
  given_up : how = .rejected ∨ how = .tooSlow → (∀ e ∈ log, x ∈ e.1 → e.2.answer ≠ .unknown) ∧
    ∃ e ∈ log, e.1 = [x] ∧ (e.2.answer = .rejected ∨ e.2.canSave = true)

theorem TrueOf.more {log : Log α} {x : α} {how : End} (h : TrueOf log x how) {e : List α × Try} (hx : x ∉ e.1) :
    TrueOf (e :: log) x how where
  saved := h.saved.trans ⟨fun ⟨f, hf, h⟩ => ⟨f, List.mem_cons_of_mem _ hf, h⟩, fun ⟨f, hf, h⟩ => by
    rcases List.mem_cons.1 hf with rfl | hf
    · exact absurd h.1 hx
    · exact ⟨f, hf, h⟩⟩
  unknown := fun e => let ⟨f, hf, h⟩ := h.unknown e; ⟨f, List.mem_cons_of_mem _ hf, h⟩
  given_up := fun e => by
    obtain ⟨h1, f, hf, h2⟩ := h.given_up e
    refine ⟨fun g hg hxg => ?_, f, List.mem_cons_of_mem _ hf, h2⟩
    rcases List.mem_cons.1 hg with rfl | hg
    · exact absurd hxg hx
    · exact h1 g hg hxg

/-- What the tries so far say about an item of the part `p`, which has not ended. -/
structure SoFar (log : Log α) (x : α) (p : Part α) : Prop where
  notSaved : ∀ e ∈ log, x ∈ e.1 → e.2.answer ≠ .saved
  doubt : p.maybeSaved = true ↔ ∃ e ∈ log, x ∈ e.1 ∧ e.2.answer = .unknown

theorem SoFar.more {log : Log α} {x : α} {p : Part α} (h : SoFar log x p) {e : List α × Try} (hx : x ∉ e.1) :
    SoFar (e :: log) x p where
  notSaved := fun f hf hxf => by
    rcases List.mem_cons.1 hf with rfl | hf
    · exact absurd hxf hx
    · exact h.notSaved f hf hxf
  doubt := h.doubt.trans ⟨fun ⟨f, hf, h⟩ => ⟨f, List.mem_cons_of_mem _ hf, h⟩, fun ⟨f, hf, h⟩ => by
    rcases List.mem_cons.1 hf with rfl | hf
    · exact absurd h.1 hx
    · exact ⟨f, hf, h⟩⟩

structure Tells (b : Batch α) (log : Log α) : Prop where
  parts : ∀ p ∈ b.parts, ∀ x ∈ p.items, SoFar log x p
  ended : ∀ x how, (x, how) ∈ b.ended → TrueOf log x how

theorem tells_step (twice : Bool) {b : Batch α} {log : Log α} (once : b.all.Nodup) (h : Tells b log)
    {p : Part α} {rest : List (Part α)} (hp : b.parts = p :: rest) (now : Try) :
    Tells (Batch.step twice b now) ((p.items, now) :: log) := by
  have once : (b.ended.map (·.1) ++ (p.items ++ rest.flatMap (·.items))).Nodup := by
    simpa [Batch.all, hp] using once
  obtain ⟨_, o2, o3⟩ := List.nodup_append.1 once
  obtain ⟨_, _, o4⟩ := List.nodup_append.1 o2
  have old {x : α} {how : End} (hx : (x, how) ∈ b.ended) : TrueOf ((p.items, now) :: log) x how :=
    (h.ended x how hx).more fun hm =>
      o3 x (List.mem_map_of_mem (f := Prod.fst) hx) x (List.mem_append_left _ hm) rfl
  have others {q : Part α} (hq : q ∈ rest) {x : α} (hx : x ∈ q.items) : SoFar ((p.items, now) :: log) x q :=
    (h.parts q (by rw [hp]; exact List.mem_cons_of_mem _ hq) x hx).more fun hm =>
      o4 x hm x (List.mem_flatMap.2 ⟨q, hq, hx⟩) rfl
  have mine {x : α} (hx : x ∈ p.items) := h.parts p (by rw [hp]; exact List.mem_cons_self) x hx
  let p' : Part α := { p with past := now :: p.past }
  have doubt {x : α} (hx : x ∈ p.items) :
      p'.maybeSaved = true ↔ ∃ e ∈ (p.items, now) :: log, x ∈ e.1 ∧ e.2.answer = .unknown := by
    simp only [p', Part.maybeSaved, List.any_cons, Bool.or_eq_true, decide_eq_true_eq]
    have := (mine hx).doubt
    simp only [Part.maybeSaved] at this
    rw [this]
    constructor
    · rintro (e | ⟨e, he, h⟩)
      · exact ⟨_, List.mem_cons_self, hx, e⟩
      · exact ⟨e, List.mem_cons_of_mem _ he, h⟩
    · rintro ⟨e, he, h⟩
      rcases List.mem_cons.1 he with rfl | he
      · exact .inl h.2
      · exact .inr ⟨e, he, h⟩
  have notSaved (hn : now.answer ≠ .saved) {x : α} (hx : x ∈ p.items) :
      ∀ e ∈ (p.items, now) :: log, x ∈ e.1 → e.2.answer ≠ .saved := by
    intro e he hxe
    rcases List.mem_cons.1 he with rfl | he
    · exact hn
    · exact (mine hx).notSaved e he hxe
  have saves := Batch.saved_is_saved (α := α) twice p' now
  rcases Batch.step_cases twice b now with ⟨e, _⟩ | ⟨q, rest', hq, hn⟩
  · rw [hp] at e; cases e
  · rw [hp] at hq
    cases hq
    rcases hn with ⟨busy, hn, e⟩ | ⟨hn, e⟩ | ⟨how, hn, e⟩ <;> rw [e]
    · have n : now.answer ≠ .saved := fun a => by have := saves.2 a; rw [hn] at this; cases this
      refine ⟨fun q hq x hx => ?_, fun x how hx => old hx⟩
      rcases List.mem_cons.1 hq with rfl | hq
      · exact ⟨notSaved n hx, doubt hx⟩
      · exact others hq hx
    · have n : now.answer ≠ .saved := fun a => by have := saves.2 a; rw [hn] at this; cases this
      have sure : ¬ p'.maybeSaved = true := fun m => (Batch.doubt_stays (α := α) twice p' now m).1 hn
      have half {items : List α} (hi : ∀ x ∈ items, x ∈ p.items) {x : α} (hx : x ∈ items) :
          SoFar ((p.items, now) :: log) x { items } :=
        ⟨notSaved n (hi x hx), fun m => by simp [Part.maybeSaved] at m, fun e => absurd ((doubt (hi x hx)).2 e) sure⟩
      refine ⟨fun q hq x hx => ?_, fun x how hx => old hx⟩
      rcases List.mem_cons.1 hq with rfl | hq
      · exact half (fun _ => List.mem_of_mem_take) hx
      · rcases List.mem_cons.1 hq with rfl | hq
        · exact half (fun _ => List.mem_of_mem_drop) hx
        · exact others hq hx
    · refine ⟨fun q hq x hx => others hq hx, fun x how' hx => ?_⟩
      rcases List.mem_append.1 hx with hx | hx
      · exact old hx
      · obtain ⟨y, hy, e⟩ := List.mem_map.1 hx
        cases e
        refine ⟨?_, ?_, ?_⟩
        · constructor
          · intro e; subst e
            exact ⟨_, List.mem_cons_self, hy, saves.1 hn⟩
          · intro he
            by_cases n : now.answer = .saved
            · have := saves.2 n; rw [hn] at this; cases this; rfl
            · obtain ⟨e, he, hx, ha⟩ := he; exact absurd ha (notSaved n hy e he hx)
        · intro e; subst e
          exact (doubt hy).1 (Batch.doubt_has_a_reason (α := α) twice p' now hn)
        · intro hw
          have gone : p'.next twice now = .ends .rejected ∨ p'.next twice now = .ends .tooSlow :=
            hw.imp (fun e => by rw [hn, e]) (fun e => by rw [hn, e])
          have sure : ¬ p'.maybeSaved = true := fun m =>
            have s := Batch.doubt_stays (α := α) twice p' now m
            gone.elim s.2.1 s.2.2
          refine ⟨fun e he hx ha => sure ((doubt hy).2 ⟨e, he, hx, ha⟩), _, List.mem_cons_self, ?_,
            Batch.nobody_is_blamed_for_the_database (α := α) twice p' now gone⟩
          have one : p.items.length ≤ 1 := Batch.only_one_is_given_up (α := α) twice p' now gone
          match hi : p.items with
          | [] => rw [hi] at hy; cases hy
          | [z] => rw [hi] at hy; rw [List.mem_singleton.1 hy]
          | _ :: _ :: _ => rw [hi] at one; simp at one

end Bitmagnet.SaveTries
