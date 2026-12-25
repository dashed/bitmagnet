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

/-- The numbers of the open parts, the next one last. -/
def sizes (rest : List (SaveTries.Part α)) : List Nat := (rest.map fun q => q.items.length).reverse

/-- The numbers of the items in the code are those of the parts. -/
structure Has (t : Trying) (twice : Bool) (p : SaveTries.Part α) (rest : List (SaveTries.Part α)) : Prop where
  items : t.current.items.val = p.items.length
  twice : t.may_be_saved_twice = twice
  count : t.are_open.val = rest.length
  waiting : (t.open.val.take rest.length).map (·.val) = sizes rest
  /-- Nothing was said yet about a part that waits. -/
  fresh : ∀ q ∈ rest, q.past = []
  few : Batch.Few (p :: rest)

/-- And so is what was said about the current part. -/
structure Of (t : Trying) (twice : Bool) (p : SaveTries.Part α) (rest : List (SaveTries.Part α)) : Prop extends Has t twice p rest where
  doubt : t.current.maybe_saved = p.maybeSaved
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
      Of t twice { items := p.items.take (p.items.length / 2) }
        ({ items := p.items.drop (p.items.length / 2) } :: rest)
  | .Ended how t => p.next twice now = .ends how.means ∧
      match t, rest with
      | none, [] => True
      | some t, q :: rest => Of t twice q rest
      | _, _ => False

theorem current_spec (items : U64) :
    Current.new items ⦃ c => c = { items, maybe_saved := false, failed := 0#u32 } ⦄ := by
  have no : maybe_saved.MaybeSaved.no ⦃ b => b = false ⦄ := (spec_ok _).2 rfl
  unfold Current.new
  apply spec_bind no
  rintro _ rfl
  exact (spec_ok _).2 rfl

theorem maybe_saved_spec (t : Trying) : t.maybe_saved ⦃ b => b = t.current.maybe_saved ⦄ := (spec_ok _).2 rfl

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
    simp only [List.length_cons, sizes, List.map_cons, List.reverse_cons] at ho
    rw [take_next _ _ hlt, List.map_append, List.map_singleton] at ho
    obtain ⟨h1, h2⟩ := List.append_inj' ho rfl
    have h2 : (t.open.val[rest.length]).val = q.items.length := by simpa using h2
    have past := h.fresh q List.mem_cons_self
    refine (spec_ok _).2 ⟨e, ⟨⟨?_, h.twice, hi, h1, fun r hr => h.fresh r (List.mem_cons_of_mem _ hr),
      Batch.few_next h.few⟩, by simp [Part.maybeSaved, past], by simp [Part.failures, past]⟩⟩
    subst hn; simpa only [hi] using h2

theorem blamed_spec (h : Has t twice p rest) {now : Try} (e : p.next twice now = p.blamed) :
    t.blamed ⦃ n => Says n twice now p rest ⦄ := by
  unfold Trying.blamed
  have hi := h.items
  by_cases one : p.items.length ≤ 1
  · have : t.current.items ≤ 1#u64 := by scalar_tac
    rw [ite_eq_left this]
    exact ended_spec h .Rejected (by rw [e, Part.blamed, ite_eq_left one]; rfl)
  · have : ¬ t.current.items ≤ 1#u64 := by scalar_tac
    rw [ite_eq_right this]
    have hh : p.next twice now = .halve := by rw [e, Part.blamed, ite_eq_right one]
    have few := Batch.few_halve h.few (by omega)
    have hr : rest.length + 1 ≤ 63 := by have := few.2.1; simpa using this
    have hc := h.count
    have hl : 63 ≤ t.open.val.length := by simp
    apply spec_bind (U64.div_spec t.current.items (y := 2#u64) (by simp))
    intro first hfirst
    have hfirst : first.val = p.items.length / 2 := by rw [hfirst, hi]; rfl
    apply spec_bind (U64.sub_spec (x := t.current.items) (y := first) (by omega))
    rintro other ⟨hother, _⟩
    apply spec_bind (Array.update_spec t.open t.are_open other (by simp; omega))
    rintro a rfl
    apply spec_bind (Usize.add_spec (x := t.are_open) (y := 1#usize) (by scalar_tac))
    intro n hn
    apply spec_bind (current_spec first)
    rintro _ rfl
    refine (spec_ok _).2 ⟨hh, hfirst, ⟨⟨?_, h.twice, ?_, ?_, ?_, few⟩, by simp [Part.maybeSaved], by simp [Part.failures]⟩⟩
    · simp only [List.length_take]; omega
    · simp only [List.length_cons]; rw [hn, hc]; rfl
    · simp only [List.length_cons, Array.set_val_eq, hc]
      rw [take_set _ _ _ (by omega), List.map_append, h.waiting]
      simp only [sizes, List.map_cons, List.reverse_cons, List.map_nil, List.length_drop]
      rw [hother, hi, hfirst]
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

/-- The rule for a part of which the last try says little. -/
theorem unclear {now : Try} (h1 : now.answer ≠ .saved) (h2 : now.answer ≠ .busy)
    (h3 : p.maybeSaved = true ∧ twice = true ∨ p.maybeSaved = false ∧ now.answer = .failed) :
    p.next twice now = if now.canSave = false then .again true
      else if p.failures < Bitmagnet.SaveTries.tries then .again false
      else if p.maybeSaved = true then .ends .unknown
      else p.blamed := by
  unfold Part.next
  rcases h3 with ⟨a, b⟩ | ⟨a, b⟩
  · simp only [h1, h2, a, b]; cases now.canSave <;> simp
  · simp only [b, a]; cases now.canSave <;> simp

variable {now : Try} {u : Trying}

/-- The part after the try `now`. -/
abbrev next (p : SaveTries.Part α) (now : Try) : SaveTries.Part α := { p with past := now :: p.past }

theorem asks_spec (h : Has u twice (next p now) rest) (hd : u.current.maybe_saved = (next p now).maybeSaved)
    (hf : u.current.failed.val = p.failures) (few : p.failures < Bitmagnet.SaveTries.tries)
    (h1 : now.answer ≠ .saved) (h2 : now.answer ≠ .busy)
    (h3 : (next p now).maybeSaved = true ∧ twice = true ∨ (next p now).maybeSaved = false ∧ now.answer = .failed) :
    Fits (.Ask { trying := u, was_too_much := false }) twice now (next p now) rest := by
  have hn := unclear h1 h2 h3
  have hc := Part.failures_after p now
  simp only [Fits, Asking.answered]
  cases hs : now.canSave with
  | false =>
    have none : now.counts = false := by simp [Try.counts, hs]
    simp only [Trying.waits, Bool.false_eq_true, ite_false]
    refine (spec_ok _).2 ⟨by rw [hn, hs]; rfl, h, hd, ?_⟩
    rw [hf]; rw [none] at hc; exact hc.symm
  | true =>
    have one : now.counts = true := by simp [Try.counts, hs, h2]
    rw [one] at hc
    have hc : (next p now).failures = p.failures + 1 := hc
    simp only [Bool.false_eq_true, ite_false, ite_true]
    have few' : p.failures < 3 := few
    apply spec_bind (U32.add_spec (x := u.current.failed) (y := 1#u32) (by scalar_tac))
    intro i hi
    have hi : i.val = (next p now).failures := by rw [hi, hc, hf]; rfl
    by_cases lt : (next p now).failures < Bitmagnet.SaveTries.tries
    · have : i < TRIES := by
        have : (next p now).failures < 3 := lt
        simp only [TRIES]; scalar_tac
      rw [ite_eq_left this]
      refine (spec_ok _).2 ⟨by rw [hn, hs, ite_eq_left lt]; rfl, ⟨h.items, h.twice, h.count, h.waiting, h.fresh, h.few⟩, hd, hi⟩
    · have : ¬ i < TRIES := by
        have : ¬ (next p now).failures < 3 := lt
        simp only [TRIES]; scalar_tac
      rw [ite_eq_right this]
      have h' : Has { u with current := { u.current with failed := i } } twice (next p now) rest :=
        ⟨h.items, h.twice, h.count, h.waiting, h.fresh, h.few⟩
      apply spec_bind (maybe_saved_spec _)
      rintro _ rfl
      simp only [hd]
      cases hm : (next p now).maybeSaved with
      | true =>
        simp only [ite_true]
        exact ended_spec h' .Unknown (by rw [hn, hs, ite_eq_right lt, hm]; rfl)
      | false =>
        simp only [Bool.false_eq_true, ite_false]
        exact blamed_spec h' (by rw [hn, hs, ite_eq_right lt, hm]; rfl)

theorem asks_about_one_spec (h : Has u twice (next p now) rest) (hd : u.current.maybe_saved = (next p now).maybeSaved)
    (hf : u.current.failed.val = p.failures) (h1 : now.answer = .tooMuch)
    (h2 : (next p now).maybeSaved = false) (h3 : ¬ 1 < p.items.length) :
    Fits (.Ask { trying := u, was_too_much := true }) twice now (next p now) rest := by
  have hc := Part.failures_after p now
  have hn : (next p now).next twice now = if now.canSave = false then .again true else .ends .tooSlow := by
    unfold Part.next
    simp only [h1, h2, h3]; cases now.canSave <;> simp
  simp only [Fits, Asking.answered]
  cases hs : now.canSave with
  | false =>
    have none : now.counts = false := by simp [Try.counts, hs]
    simp only [Trying.waits, Bool.false_eq_true, ite_false]
    refine (spec_ok _).2 ⟨by rw [hn, hs]; rfl, h, hd, ?_⟩
    rw [hf]; rw [none] at hc; exact hc.symm
  | true =>
    simp only [ite_true]
    exact ended_spec h .TooSlow (by rw [hn, hs]; rfl)

theorem waits_spec (h : Has u twice (next p now) rest) (hd : u.current.maybe_saved = (next p now).maybeSaved)
    (hf : u.current.failed.val = p.failures) (h1 : now.answer = .busy)
    (h2 : (next p now).maybeSaved = true → twice = true) :
    u.waits ⦃ n => Says n twice now (next p now) rest ⦄ := by
  have hc := Part.failures_after p now
  have none : now.counts = false := by simp [Try.counts, h1]
  have hn : (next p now).next twice now = .again true := by
    unfold Part.next
    simp only [h1]
    cases hm : (next p now).maybeSaved with
    | false => simp
    | true => simp [h2 hm]
  refine (spec_ok _).2 ⟨hn, h, hd, ?_⟩
  rw [hf]; rw [none] at hc; exact hc.symm

/-! The lines of the rule that the code goes through without a question. -/

theorem next_saved (h : now.answer = .saved) : p.next twice now = .ends .saved := by
  unfold Part.next; rw [ite_eq_left h]

theorem next_once (h : now.answer ≠ .saved) (d : p.maybeSaved = true) : p.next false now = .ends .unknown := by
  unfold Part.next; rw [ite_eq_right h, ite_eq_left ⟨d, Bool.false_ne_true⟩]

theorem next_refused (h : now.answer = .rejected) (d : p.maybeSaved = false) : p.next twice now = p.blamed := by
  have sure : ¬p.maybeSaved = true := by rw [d]; exact Bool.false_ne_true
  unfold Part.next
  rw [ite_eq_right (by rw [h]; intro e; cases e), ite_eq_right fun b => sure b.1,
    ite_eq_right (by rw [h]; intro e; cases e), ite_eq_left ⟨sure, h⟩]

theorem next_too_much (h : now.answer = .tooMuch) (d : p.maybeSaved = false) (n : 1 < p.items.length) :
    p.next twice now = p.blamed := by
  have sure : ¬p.maybeSaved = true := by rw [d]; exact Bool.false_ne_true
  unfold Part.next Part.blamed
  rw [ite_eq_right (by rw [h]; intro e; cases e), ite_eq_right fun b => sure b.1,
    ite_eq_right (by rw [h]; intro e; cases e), ite_eq_right (by rw [h]; rintro ⟨_, e⟩; cases e),
    ite_eq_left ⟨sure, h, n⟩, ite_eq_right (by omega)]

/-- After the code has noted whether the part may be saved. -/
theorem noted_spec (hu : Has u twice (next p now) rest) (hd : u.current.maybe_saved = (next p now).maybeSaved)
    (hf : u.current.failed.val = p.failures) (few : p.failures < Bitmagnet.SaveTries.tries)
    (doubt : now.answer = .unknown → (next p now).maybeSaved = true) :
    (if u.current.maybe_saved = true then u.answered_in_doubt (code now.answer)
      else u.answered_for_sure (code now.answer)) ⦃ s => Fits s twice now (next p now) rest ⦄ := by
  have ht := hu.twice
  cases hm : (next p now).maybeSaved with
  | true =>
    rw [hd, hm, ite_eq_left rfl]
    unfold Trying.answered_in_doubt
    cases ha : now.answer with
    | saved => exact goes (ended_spec (now := now) hu .Saved (next_saved ha))
    | busy =>
      have no : now.answer ≠ .saved := by rw [ha]; intro e; cases e
      simp only [code]
      rw [ht]
      cases twice with
      | true => rw [ite_eq_left rfl]; exact goes (waits_spec hu hd hf ha fun _ => rfl)
      | false =>
        rw [ite_eq_right Bool.false_ne_true]
        exact goes (ended_spec (now := now) hu .Unknown (next_once no hm))
    | rejected | tooMuch | failed | unknown =>
      have no : now.answer ≠ .saved := by rw [ha]; intro e; cases e
      have nb : now.answer ≠ .busy := by rw [ha]; intro e; cases e
      simp only [code]
      rw [ht]
      cases twice with
      | true => rw [ite_eq_left rfl]; exact (spec_ok _).2 (asks_spec hu hd hf few no nb (.inl ⟨hm, rfl⟩))
      | false =>
        rw [ite_eq_right Bool.false_ne_true]
        exact goes (ended_spec (now := now) hu .Unknown (next_once no hm))
  | false =>
    rw [hd, hm, ite_eq_right Bool.false_ne_true]
    unfold Trying.answered_for_sure
    cases ha : now.answer with
    | saved => exact goes (ended_spec (now := now) hu .Saved (next_saved ha))
    | busy => exact goes (waits_spec hu hd hf ha fun e => by rw [hm] at e; cases e)
    | rejected => exact goes (blamed_spec (now := now) hu (next_refused ha hm))
    | tooMuch =>
      simp only [code]
      have hi : u.current.items.val = p.items.length := hu.items
      by_cases many : 1 < p.items.length
      · have : u.current.items > 1#u64 := by scalar_tac
        rw [ite_eq_left this]
        exact goes (blamed_spec (now := now) hu (next_too_much ha hm many))
      · have : ¬ u.current.items > 1#u64 := by scalar_tac
        rw [ite_eq_right this]
        exact (spec_ok _).2 (asks_about_one_spec hu hd hf ha hm many)
    | failed =>
      have no : now.answer ≠ .saved := by rw [ha]; intro e; cases e
      have nb : now.answer ≠ .busy := by rw [ha]; intro e; cases e
      exact (spec_ok _).2 (asks_spec hu hd hf few no nb (.inr ⟨hm, ha⟩))
    | unknown => rw [doubt ha] at hm; cases hm

/-- **The code decides as the rule**, after any try. -/
theorem after_spec (h : Of t twice p rest) (few : p.failures < Bitmagnet.SaveTries.tries) (now : Try) :
    t.after now ⦃ n => Says n twice now (next p now) rest ⦄ := by
  have doubt : (decide (now.answer = .unknown) || t.current.maybe_saved) = (next p now).maybeSaved := by
    rw [h.doubt]; simp [Part.maybeSaved]
  unfold Trying.after
  refine spec_bind (Pₘ := fun s => Fits s twice now (next p now) rest) ?_ fun s hs => ?_
  · unfold Trying.answered
    apply spec_bind (doubt_spec t.current.maybe_saved now.answer)
    rintro _ rfl
    rw [doubt]
    apply spec_bind (maybe_saved_spec _)
    rintro _ rfl
    exact noted_spec ⟨h.items, h.twice, h.count, h.waiting, h.fresh, h.few⟩ rfl h.failed few
      fun a => by rw [← doubt, a]; simp
  · cases s with
    | Go n => exact (spec_ok _).2 hs
    | Ask a => exact hs

end bitmagnet_save_tries
