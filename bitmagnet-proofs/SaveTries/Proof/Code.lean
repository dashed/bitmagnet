module
public import SaveTries.Writing
public import SaveTries.Proof.Rule
/-! The translated code decides as the rule of `Spec.lean`. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet
open Bitmagnet.SaveTries (Part Batch Try)

namespace bitmagnet_save_tries

theorem comes_back {α : Type} {m : Result α} {p : α → Prop} (h : m ⦃ x => p x ⦄) : ∃ x, m = ok x ∧ p x := by
  cases m with
  | ret x => exact ⟨x, rfl, (spec_ok x).1 h⟩
  | vis e k => exact ((spec_vis e k).1 h).elim
  | div => exact (spec_div.1 h).elim

variable {α : Type} {t : Trying} {twice : Bool} {p : SaveTries.Part α} {rest : List (SaveTries.Part α)}

/-- What the code has about the parts that wait, the next one last. -/
def waits (rest : List (SaveTries.Part α)) : List (Nat × Bool) :=
  (rest.map fun q => (q.items.length, q.maybeSaved)).reverse

/-- The code has the number of items of each part, and whether it may be saved. -/
structure Has (t : Trying) (twice : Bool) (p : SaveTries.Part α) (rest : List (SaveTries.Part α)) : Prop where
  items : t.current.part.items.val = p.items.length
  doubt : t.current.part.maybe_saved = p.maybeSaved
  twice : t.may_be_saved_twice = twice
  count : t.are_open.val = rest.length
  waiting : (t.open.val.take rest.length).map (fun q => (q.items.val, q.maybe_saved)) = waits rest
  /-- None of the parts that wait was tried by itself yet. -/
  fresh : ∀ q ∈ rest, q.past = []
  few : Batch.Few (p :: rest)

/-- And how often the current part has failed. -/
structure Of (t : Trying) (twice : Bool) (p : SaveTries.Part α) (rest : List (SaveTries.Part α)) : Prop extends Has t twice p rest where
  failed : t.current.failed.val = p.failures

theorem take_set {β : Type} : ∀ (l : List β) (n : Nat) (x : β), n < l.length →
    (l.set n x).take (n + 1) = l.take n ++ [x]
  | [], n, _, h => by simp at h
  | _ :: _, 0, _, _ => by simp
  | y :: l, n + 1, x, h => by
    have := take_set l n x (by simpa using h)
    simpa using this

theorem take_next {β : Type} : ∀ (l : List β) (n : Nat) (h : n < l.length), l.take (n + 1) = l.take n ++ [l[n]]
  | [], n, h => by simp at h
  | _ :: _, 0, _ => by simp
  | y :: l, n + 1, h => by
    have := take_next l n (by simpa using h)
    simp

/-- What an answer of the code says about the part `p`, after the last try. -/
def Says (n : Next) (twice : Bool) (now : Try) (p : SaveTries.Part α) (rest : List (SaveTries.Part α)) : Prop :=
  match n with
  | .Again t busy => p.next twice now = .again busy ∧ Of t twice p rest
  | .Halve t first => p.next twice now = .halve ∧ first.val = p.items.length / 2 ∧
      match p.halves ++ rest with
      | q :: rest => Of t twice q rest
      | [] => False
  | .Ended how t => p.next twice now = .ends how.means ∧
      match t, rest with
      | none, [] => True
      | some t, q :: rest => Of t twice q rest
      | _, _ => False

theorem part_spec (items : U64) : bitmagnet_save_tries.Part.new items ⦃ q => q = { items, maybe_saved := false } ⦄ := by
  have no : maybe_saved.MaybeSaved.no ⦃ b => b = false ⦄ := (spec_ok _).2 rfl
  unfold bitmagnet_save_tries.Part.new
  apply spec_bind no
  rintro _ rfl
  exact (spec_ok _).2 rfl

theorem current_spec (q : bitmagnet_save_tries.Part) : Current.new q ⦃ c => c = { part := q, failed := 0#u32 } ⦄ :=
  (spec_ok _).2 rfl

theorem maybe_saved_spec (t : Trying) : t.maybe_saved ⦃ b => b = t.current.part.maybe_saved ⦄ := (spec_ok _).2 rfl

theorem doubt_spec (doubt : Bool) (a : Bitmagnet.SaveTries.Answer) :
    maybe_saved.MaybeSaved.after doubt (code a) ⦃ b => b = (decide (a = .unknown) || doubt) ⦄ := by
  cases a <;> exact (spec_ok _).2 (by simp)

theorem ended_spec (h : Has t twice p rest) (how : End) {now : Try} (e : p.next twice now = .ends how.means) :
    t.ended how ⦃ n => Says n twice now p rest ⦄ := by
  unfold Trying.ended
  have hc := h.count
  cases rest with
  | nil =>
    have : t.are_open = 0#usize := by simp only [List.length_nil] at hc; scalar_tac
    rw [ite_eq_left this]
    exact (spec_ok _).2 ⟨e, trivial⟩
  | cons q rest =>
    simp only [List.length_cons] at hc
    have : ¬ t.are_open = 0#usize := by intro e; rw [e] at hc; simp at hc
    rw [ite_eq_right this]
    apply spec_bind (Usize.sub_spec (x := t.are_open) (y := 1#usize) (by simp; omega))
    rintro i ⟨hi, _⟩
    have hi : i.val = rest.length := by simp at hi; omega
    have hf : rest.length + 1 ≤ 63 := by have := h.few.2.1; simpa using this
    have hl : 63 ≤ t.open.val.length := by simp
    apply spec_bind (Array.index_usize_spec t.open i (by simp; omega))
    intro n hn
    apply spec_bind (current_spec n)
    rintro _ rfl
    have ho := h.waiting
    have hlt : rest.length < t.open.val.length := by omega
    simp only [List.length_cons, waits, List.map_cons, List.reverse_cons] at ho
    rw [take_next _ _ hlt, List.map_append, List.map_singleton] at ho
    obtain ⟨h1, h2⟩ := List.append_inj' ho rfl
    have h2 : (t.open.val[rest.length]).items.val = q.items.length ∧ (t.open.val[rest.length]).maybe_saved = q.maybeSaved := by
      simpa using h2
    have hn : n = t.open.val[rest.length] := by subst hn; simp only [hi]
    have past := h.fresh q List.mem_cons_self
    exact (spec_ok _).2 ⟨e, ⟨⟨by rw [hn]; exact h2.1, by rw [hn]; exact h2.2, h.twice, hi, h1,
      fun r hr => h.fresh r (List.mem_cons_of_mem _ hr), Batch.few_next h.few⟩, by simp [Part.failures, past]⟩⟩

theorem given_up_spec (h : Has t twice p rest) (why : End) {now : Try} (e : p.next twice now = p.givenUp why.means) :
    t.given_up why ⦃ n => Says n twice now p rest ⦄ := by
  unfold Trying.given_up
  apply spec_bind (maybe_saved_spec t)
  rintro _ rfl
  rw [h.doubt]
  unfold Part.givenUp at e
  cases hm : p.maybeSaved with
  | true =>
    rw [hm] at e
    apply spec_bind (Pₘ := fun x => x = End.Unknown) (by simp)
    rintro _ rfl
    exact ended_spec h .Unknown e
  | false =>
    rw [hm] at e
    apply spec_bind (Pₘ := fun x => x = why) (by simp)
    rintro _ rfl
    exact ended_spec h _ e

theorem blamed_spec (h : Has t twice p rest) {now : Try} (e : p.next twice now = p.blamed) :
    t.blamed ⦃ n => Says n twice now p rest ⦄ := by
  unfold Trying.blamed
  have hi := h.items
  by_cases one : p.items.length ≤ 1
  · have : t.current.part.items ≤ 1#u64 := by scalar_tac
    rw [ite_eq_left this]
    exact given_up_spec h .Rejected (by rw [e, Part.blamed, ite_eq_left one]; rfl)
  · have : ¬ t.current.part.items ≤ 1#u64 := by scalar_tac
    rw [ite_eq_right this]
    have hh : p.next twice now = .halve := by rw [e, Part.blamed, ite_eq_right one]
    have few := Batch.few_halve h.few (by omega)
    have hr : rest.length + 1 ≤ 63 := by have := few.2.1; simpa using this
    have hc := h.count
    have hl : 63 ≤ t.open.val.length := by simp
    apply spec_bind (U64.div_spec t.current.part.items (y := 2#u64) (by simp))
    intro first hfirst
    have hfirst : first.val = p.items.length / 2 := by rw [hfirst, hi]; rfl
    apply spec_bind (U64.sub_spec (x := t.current.part.items) (y := first) (by omega))
    rintro other ⟨hother, _⟩
    apply spec_bind (Array.update_spec t.open t.are_open _ (by simp; omega))
    rintro a rfl
    apply spec_bind (Usize.add_spec (x := t.are_open) (y := 1#usize) (by scalar_tac))
    intro n hn
    apply spec_bind (current_spec _)
    rintro _ rfl
    refine (spec_ok _).2 ⟨hh, hfirst, ⟨⟨?_, h.doubt, h.twice, ?_, ?_, ?_, few⟩, rfl⟩⟩
    · simp only [List.length_take]; omega
    · simp only [List.append_eq, List.cons_append, List.nil_append, List.length_cons]; rw [hn, hc]; rfl
    · simp only [List.append_eq, List.cons_append, List.nil_append, List.length_cons, Array.set_val_eq, hc]
      rw [take_set _ _ _ (by omega), List.map_append, h.waiting]
      simp only [waits, List.map_cons, List.reverse_cons, List.map_nil, List.length_drop]
      rw [hother, hi, hfirst, h.doubt]
      rfl
    · intro q hq
      rcases List.mem_cons.1 hq with rfl | hq
      · rfl
      · exact h.fresh q hq

/-- What a step of the code says, whether it asks once more or not. -/
def Fits (s : Step) (twice : Bool) (now : Try) (p : SaveTries.Part α) (rest : List (SaveTries.Part α)) : Prop :=
  match s with
  | .Go n => Says n twice now p rest
  | .Ask a => a.answered now.canSave ⦃ n => Says n twice now p rest ⦄

theorem goes {m : Result Next} {now : Try} (h : m ⦃ n => Says n twice now p rest ⦄) :
    (do let n ← m; ok (Step.Go n)) ⦃ s => Fits s twice now p rest ⦄ :=
  spec_bind h fun _ hn => (spec_ok _).2 hn

variable {now : Try} {u : Trying}

/-- The part after the try `now`. -/
abbrev next (p : SaveTries.Part α) (now : Try) : SaveTries.Part α := { p with past := now :: p.past }

/-! The lines of the rule, in the order in which the code has them. After the second one, `d` holds: the part may go
on, as either no try has saved it for sure, or saving it twice makes no difference. -/

theorem next_saved (h : now.answer = .saved) : p.next twice now = .ends .saved := by
  unfold Part.next; rw [ite_eq_left h]

theorem next_enough (h : now.answer ≠ .saved) (d : (p.maybeSaved && !twice) = true) :
    p.next twice now = .ends .unknown := by
  unfold Part.next; rw [ite_eq_right h, ite_eq_left (by simpa using d)]

theorem next_busy (h : now.answer = .busy) (d : (p.maybeSaved && !twice) = false) : p.next twice now = .again true := by
  unfold Part.next
  rw [ite_eq_right (by rw [h]; intro e; cases e), ite_eq_right (by simpa using d), ite_eq_left h]

theorem next_refused (h : now.answer = .rejected) (d : (p.maybeSaved && !twice) = false) :
    p.next twice now = p.blamed := by
  unfold Part.next
  rw [ite_eq_right (by rw [h]; intro e; cases e), ite_eq_right (by simpa using d),
    ite_eq_right (by rw [h]; intro e; cases e), ite_eq_left h]

theorem next_too_much (h : now.answer = .tooMuch) (d : (p.maybeSaved && !twice) = false) :
    p.next twice now = if 1 < p.items.length then p.blamed
      else if now.canSave = false then .again true else p.givenUp .tooSlow := by
  unfold Part.next Part.blamed
  rw [ite_eq_right (by rw [h]; intro e; cases e), ite_eq_right (by simpa using d),
    ite_eq_right (by rw [h]; intro e; cases e), ite_eq_right (by rw [h]; intro e; cases e)]
  by_cases n : 1 < p.items.length
  · rw [ite_eq_left ⟨h, n⟩, ite_eq_left n, ite_eq_right (by omega)]
  · rw [ite_eq_right (fun e => n e.2), ite_eq_right n, ite_eq_left h]; simp

theorem next_unclear (h : now.answer = .failed ∨ now.answer = .unknown) (d : (p.maybeSaved && !twice) = false) :
    p.next twice now = if now.canSave = false then .again true
      else if p.failures < Bitmagnet.SaveTries.tries then .again false
      else p.blamed := by
  have d : ¬(p.maybeSaved = true ∧ ¬twice = true) := by simpa using d
  unfold Part.next
  rcases h with h | h <;>
    rw [ite_eq_right (by rw [h]; intro e; cases e), ite_eq_right d, ite_eq_right (by rw [h]; intro e; cases e),
      ite_eq_right (by rw [h]; intro e; cases e), ite_eq_right (by rw [h]; rintro ⟨e, _⟩; cases e),
      ite_eq_right (c := now.answer = .tooMuch) (by rw [h]; intro e; cases e)] <;> simp

/-! What the code does in each. -/

theorem waits_spec (h : Has u twice (next p now) rest) (hf : u.current.failed.val = p.failures)
    (no : now.counts = false) (hn : (next p now).next twice now = .again true) :
    u.waits ⦃ n => Says n twice now (next p now) rest ⦄ := by
  have hc := Part.failures_after p now
  refine (spec_ok _).2 ⟨hn, h, ?_⟩
  rw [hf]; rw [no] at hc; exact hc.symm

theorem asks_spec (h : Has u twice (next p now) rest) (hf : u.current.failed.val = p.failures)
    (few : p.failures < Bitmagnet.SaveTries.tries) (ha : now.answer = .failed ∨ now.answer = .unknown)
    (d : ((next p now).maybeSaved && !twice) = false) :
    Fits (.Ask { trying := u, was_too_much := false }) twice now (next p now) rest := by
  have hn := next_unclear ha d
  have hc := Part.failures_after p now
  simp only [Fits, Asking.answered]
  cases hs : now.canSave with
  | false =>
    simp only [Bool.false_eq_true, ite_false]
    exact waits_spec h hf (by simp [Try.counts, hs]) (by rw [hn, hs]; rfl)
  | true =>
    have one : now.counts = true := by rcases ha with ha | ha <;> simp [Try.counts, hs, ha]
    rw [one] at hc
    have hc : (next p now).failures = p.failures + 1 := hc
    simp only [Bool.false_eq_true, ite_false, ite_true]
    have few' : p.failures < 3 := few
    apply spec_bind (U32.add_spec (x := u.current.failed) (y := 1#u32) (by scalar_tac))
    intro i hi
    have hi : i.val = (next p now).failures := by rw [hi, hc, hf]; rfl
    have h' : Has { u with current := { u.current with failed := i } } twice (next p now) rest :=
      ⟨h.items, h.doubt, h.twice, h.count, h.waiting, h.fresh, h.few⟩
    by_cases lt : (next p now).failures < Bitmagnet.SaveTries.tries
    · have : i < TRIES := by
        have : (next p now).failures < 3 := lt
        simp only [TRIES]; scalar_tac
      rw [ite_eq_left this]
      exact (spec_ok _).2 ⟨by rw [hn, hs, ite_eq_left lt]; rfl, h', hi⟩
    · have : ¬ i < TRIES := by
        have : ¬ (next p now).failures < 3 := lt
        simp only [TRIES]; scalar_tac
      rw [ite_eq_right this]
      exact blamed_spec h' (by rw [hn, hs, ite_eq_right lt]; rfl)

theorem asks_about_one_spec (h : Has u twice (next p now) rest) (hf : u.current.failed.val = p.failures)
    (ha : now.answer = .tooMuch) (d : ((next p now).maybeSaved && !twice) = false) (one : ¬ 1 < p.items.length) :
    Fits (.Ask { trying := u, was_too_much := true }) twice now (next p now) rest := by
  have hn := next_too_much ha d
  rw [ite_eq_right one] at hn
  simp only [Fits, Asking.answered]
  cases hs : now.canSave with
  | false =>
    simp only [Bool.false_eq_true, ite_false]
    exact waits_spec h hf (by simp [Try.counts, hs]) (by rw [hn, hs]; rfl)
  | true =>
    simp only [ite_true]
    exact given_up_spec h .TooSlow (by rw [hn, hs]; rfl)

/-- **The code decides as the rule**, after any try. -/
theorem after_spec (h : Of t twice p rest) (few : p.failures < Bitmagnet.SaveTries.tries) (now : Try) :
    t.after now ⦃ n => Says n twice now (next p now) rest ⦄ := by
  unfold Trying.after
  refine spec_bind (Pₘ := fun s => Fits s twice now (next p now) rest) ?_ fun s hs => ?_
  · unfold Trying.answered
    apply spec_bind (doubt_spec t.current.part.maybe_saved now.answer)
    intro m hm
    have doubt : m = (next p now).maybeSaved := by rw [hm, h.doubt]; simp [Part.maybeSaved]
    clear hm
    have hu : Has { t with current := { t.current with part := { t.current.part with maybe_saved := m } } }
        twice (next p now) rest := ⟨h.items, doubt, h.twice, h.count, h.waiting, h.fresh, h.few⟩
    have hf := h.failed
    apply spec_bind (maybe_saved_spec _)
    intro b hb
    rw [show b = m from hb]
    apply spec_bind (Pₘ := fun x => x = ((next p now).maybeSaved && !twice))
      (by rw [← doubt, ← h.twice]; cases m <;> simp)
    rintro _ rfl
    cases ha : now.answer with
    | saved => exact goes (ended_spec (now := now) hu .Saved (next_saved ha))
    | busy | rejected | tooMuch | failed | unknown =>
      have no : now.answer ≠ .saved := by rw [ha]; intro e; cases e
      simp only [code]
      cases d : ((next p now).maybeSaved && !twice) with
      | true =>
        rw [ite_eq_left rfl]
        exact goes (ended_spec (now := now) hu .Unknown (next_enough no d))
      | false =>
        rw [ite_eq_right Bool.false_ne_true]
        first
        | exact goes (waits_spec hu hf (by simp [Try.counts, ha]) (next_busy ha d))
        | exact goes (blamed_spec (now := now) hu (next_refused ha d))
        | exact (spec_ok _).2 (asks_spec hu hf few (.inl ha) d)
        | exact (spec_ok _).2 (asks_spec hu hf few (.inr ha) d)
        | have hi : t.current.part.items.val = p.items.length := h.items
          by_cases many : 1 < p.items.length
          · have : t.current.part.items > 1#u64 := by scalar_tac
            rw [ite_eq_left this]
            exact goes (blamed_spec (now := now) hu (by rw [next_too_much ha d, ite_eq_left many]))
          · have : ¬ t.current.part.items > 1#u64 := by scalar_tac
            rw [ite_eq_right this]
            exact (spec_ok _).2 (asks_about_one_spec hu hf ha d many)
  · cases s with
    | Go n => exact (spec_ok _).2 hs
    | Ask a => exact hs

end bitmagnet_save_tries
