module
public import StageLedger.Proof.Move
/-! What is always so of a stage, whatever happens to it. This is about `Spec.lean` alone. -/

@[expose] public section

namespace Bitmagnet.Stage

/-! What a list says about a batch, by its number. -/

variable {β : Type}

theorem lookup_none_iff {l : List (Nat × β)} {b : Nat} :
    l.lookup b = none ↔ ∀ x ∈ l, x.1 ≠ b := by
  induction l with
  | nil => simp
  | cons x l ih =>
    obtain ⟨n, v⟩ := x
    by_cases h : b = n
    · subst h; simp [List.lookup]
    · have h' : ¬ n = b := fun e => h e.symm
      simp [List.lookup, beq_eq_false_iff_ne.2 h, ih, h']

theorem lookup_filter {l : List (Nat × β)} {b c : Nat} :
    (l.filter fun x => x.1 ≠ b).lookup c = if c = b then none else l.lookup c := by
  induction l with
  | nil => simp
  | cons x l ih =>
    obtain ⟨n, v⟩ := x
    by_cases h : n = b
    · subst h
      by_cases hc : c = n
      · subst hc; simpa using ih
      · simp only [hc, ite_false] at ih
        simp only [hc, ite_false, List.lookup, beq_eq_false_iff_ne.2 hc]
        rw [List.filter_cons_of_neg (by simp)]
        exact ih
    · by_cases hc : c = n
      · subst hc; simp [h, List.lookup]
      · simp only [ne_eq, h, not_false_eq_true, decide_true, List.filter_cons_of_pos, List.lookup,
          beq_eq_false_iff_ne.2 hc]
        exact ih

theorem lookup_set {l : List (Nat × β)} {b c : Nat} {v : β} :
    (l.map fun x => if x.1 = b then (b, v) else x).lookup c
      = if c = b then (l.lookup b).map fun _ => v else l.lookup c := by
  induction l with
  | nil => simp
  | cons x l ih =>
    obtain ⟨n, w⟩ := x
    by_cases h : n = b
    · subst h
      by_cases hc : c = n
      · subst hc; simp [List.lookup]
      · simp only [hc, ite_false] at ih
        simp [hc, List.lookup, beq_eq_false_iff_ne.2 hc, ih]
    · by_cases hc : c = n
      · subst hc; simp [h, List.lookup]
      · have h' : ¬ b = n := fun e => h e.symm
        simp only [List.map_cons, h, ite_false, List.lookup, beq_eq_false_iff_ne.2 hc, beq_eq_false_iff_ne.2 h']
        exact ih

theorem names_set (l : List (Nat × β)) (b : Nat) (v : β) :
    (l.map fun x => if x.1 = b then (b, v) else x).map Prod.fst = l.map Prod.fst := by
  rw [List.map_map]
  apply List.map_congr_left
  intro x _
  simp only [Function.comp]
  split <;> simp_all

namespace Stage

/-- What is always so. -/
structure Sound (limit : Nat) (s : Stage) : Prop where
  /-- No two batches have the same number, and new ones get new numbers. -/
  names : (s.batches.map Prod.fst).Nodup
  old : ∀ x ∈ s.batches, x.1 < s.started
  /-- Only a batch at work has items and results that wait. -/
  noItems : ∀ b, s.acts b = none → s.items.count (.atWork b) = 0
  noResults : ∀ b, s.acts b = none → s.results.count (.waiting b) = 0
  room : s.batches.length ≤ limit
  closed : s.isClosed = true → s.items.count .filling = 0

theorem sound_new (limit : Nat) : Sound limit {} := by
  constructor <;> simp

theorem acts_new {limit s} (h : Sound limit s) : s.acts s.started = none :=
  lookup_none_iff.2 fun x hx => Nat.ne_of_lt (h.old x hx)

variable {limit : Nat} {s : Stage}

/-- The end of a batch frees one place. -/
theorem length_filter_batch {a : Bool} {b : Nat} (h : Sound limit s) (hb : s.acts b = some a) :
    (s.batches.filter fun x => x.1 ≠ b).length + 1 = s.batches.length := by
  have hn := h.names
  simp only [acts] at hb
  generalize s.batches = l at hn hb
  induction l with
  | nil => simp at hb
  | cons x l ih =>
    obtain ⟨n, v⟩ := x
    simp only [List.map_cons, List.nodup_cons] at hn
    by_cases h : n = b
    · subst h
      have : l.filter (fun x => x.1 ≠ n) = l := by
        apply List.filter_eq_self.2
        intro x hx
        simp only [ne_eq, decide_not, Bool.not_eq_true', decide_eq_false_iff_not]
        rintro rfl
        exact hn.1 (List.mem_map.2 ⟨x, hx, rfl⟩)
      rw [List.filter_cons_of_neg (by simp), this, List.length_cons]
    · have h' : ¬ b = n := fun e => h e.symm
      simp only [List.lookup, beq_eq_false_iff_ne.2 h'] at hb
      rw [List.filter_cons_of_pos (by simp [h]), List.length_cons, List.length_cons, ih hn.2 hb]

theorem fate_cases (acts : Bool) (how : Ending) :
    (fate acts how).isAtWork = false ∧ fate acts how ≠ .filling := by
  cases acts <;> cases how <;> simp [fate, Item.isAtWork]

theorem fate_ne (acts : Bool) (how : Ending) (b : Nat) : fate acts how ≠ .atWork b := by
  cases acts <;> cases how <;> simp [fate]

theorem sound_step (h : Sound limit s) (x : Step) : Sound limit (s.step limit x).2 := by
  cases x with
  | take =>
    simp only [step]
    split
    · exact ⟨h.names, h.old, h.noItems, h.noResults, h.room, h.closed⟩
    · rename_i hc
      refine ⟨h.names, h.old, fun b hb => ?_, h.noResults, h.room, fun h' => absurd h' hc⟩
      simpa [List.count_append, List.count_cons] using h.noItems b hb
  | start =>
    simp only [step]
    split
    · exact h
    · rename_i hc
      have hn := acts_new h
      refine ⟨?_, ?_, fun b hb => ?_, fun b hb => ?_, ?_, fun h' => absurd (Or.inl h') hc⟩
      · simp only [List.map_cons, List.nodup_cons]
        refine ⟨?_, h.names⟩
        intro hm
        obtain ⟨x, hx, e⟩ := List.mem_map.1 hm
        exact Nat.ne_of_lt (h.old x hx) e
      · intro x hx
        rcases List.mem_cons.1 hx with rfl | hx
        · exact Nat.lt_succ_self _
        · exact Nat.lt_succ_of_lt (h.old x hx)
      · simp only [acts, List.lookup] at hb
        split at hb
        · cases hb
        · rename_i hne
          have hne : b ≠ s.started := by simpa using hne
          have := count_moveAll (a := Item.filling) (b := .atWork s.started) (.atWork b) s.items
          have hz := h.noItems b hb
          have hne' : ¬ s.started = b := fun e => hne e.symm
          simp [hne', hz] at this
          exact this
      · simp only [acts, List.lookup] at hb
        split at hb
        · cases hb
        · exact h.noResults b hb
      · simp only [List.length_cons]; omega
  | find b =>
    simp only [step]
    split
    · exact h
    · rename_i hb
      refine ⟨h.names, h.old, h.noItems, fun c hc => ?_, h.room, h.closed⟩
      have hne : b ≠ c := by rintro rfl; simp only [acts] at hc hb; rw [hc] at hb; cases hb
      simpa [List.count_append, List.count_cons, hne] using h.noResults c hc
  | handOn b t =>
    simp only [step]
    split
    · exact h
    · split
      · exact h
      · rename_i hb hz
        refine ⟨h.names, h.old, h.noItems, fun c hc => ?_, h.room, h.closed⟩
        have hne : b ≠ c := by rintro rfl; simp only [acts] at hc hb; rw [hc] at hb; cases hb
        have := count_move (a := Found.waiting b) (b := if t then .handedOn else .refused) (.waiting c)
          s.results 1 (by omega)
        have hz := h.noResults c hc
        cases t <;> simp [hne, hz] at this ⊢ <;> exact this
  | done b n =>
    simp only [step]
    split
    · exact h
    · split
      · exact h
      · rename_i hb hz
        refine ⟨h.names, h.old, fun c hc => ?_, h.noResults, h.room, fun hc => ?_⟩
        · have hne : b ≠ c := by rintro rfl; simp only [acts] at hc hb; rw [hc] at hb; cases hb
          have := count_move (a := Item.atWork b) (b := .worked) (.atWork c) s.items n (by omega)
          have hz := h.noItems c hc
          simp [hne, hz] at this
          exact this
        · have := count_move (a := Item.atWork b) (b := .worked) .filling s.items n (by omega)
          have hz := h.closed hc
          simp [hz] at this
          exact this
  | act b =>
    simp only [step]
    split
    · exact h
    · refine ⟨?_, ?_, fun c hc => ?_, fun c hc => ?_, by simpa using h.room, h.closed⟩
      · simp only [names_set]; exact h.names
      · intro x hx
        obtain ⟨y, hy, rfl⟩ := List.mem_map.1 hx
        have := h.old y hy
        split <;> simp_all
      · apply h.noItems; simp only [acts, lookup_set] at hc ⊢; split at hc <;> simp_all
      · apply h.noResults; simp only [acts, lookup_set] at hc ⊢; split at hc <;> simp_all
  | hasActed b =>
    simp only [step]
    split
    · exact h
    · refine ⟨?_, ?_, fun c hc => ?_, fun c hc => ?_, by simpa using h.room, h.closed⟩
      · simp only [names_set]; exact h.names
      · intro x hx
        obtain ⟨y, hy, rfl⟩ := List.mem_map.1 hx
        have := h.old y hy
        split <;> simp_all
      · apply h.noItems; simp only [acts, lookup_set] at hc ⊢; split at hc <;> simp_all
      · apply h.noResults; simp only [acts, lookup_set] at hc ⊢; split at hc <;> simp_all
  | finish b how =>
    simp only [step]
    split
    · exact h
    · rename_i a hb
      have hf := fate_cases a how
      refine ⟨?_, ?_, fun c hc => ?_, fun c hc => ?_, ?_, fun hc => ?_⟩
      · exact h.names.sublist (List.filter_sublist.map _)
      · intro x hx; exact h.old x (List.mem_filter.1 hx).1
      · have := count_moveAll (a := Item.atWork b) (b := fate a how) (.atWork c) s.items
        have hn := fate_ne a how c
        by_cases e : b = c
        · subst e; simp [hn] at this; exact this
        · have hz := h.noItems c (by simp only [acts, lookup_filter] at hc ⊢; split at hc <;> simp_all)
          simp [hn, e, hz] at this; exact this
      · have := count_moveAll (a := Found.waiting b) (b := .dropped) (.waiting c) s.results
        by_cases e : b = c
        · subst e; simp at this; exact this
        · have hz := h.noResults c (by simp only [acts, lookup_filter] at hc ⊢; split at hc <;> simp_all)
          simp [e, hz] at this; exact this
      · exact Nat.le_trans (List.length_filter_le _ _) h.room
      · have := count_moveAll (a := Item.atWork b) (b := fate a how) .filling s.items
        have hz := h.closed hc
        simp [hf.2, hz] at this; exact this
  | close =>
    simp only [step]
    refine ⟨h.names, h.old, fun c hc => ?_, h.noResults, h.room, fun _ => ?_⟩
    · have := count_moveAll (a := Item.filling) (b := .dropped) (.atWork c) s.items
      have hz := h.noItems c hc
      simp [hz] at this; exact this
    · have := count_moveAll (a := Item.filling) (b := .dropped) .filling s.items
      simp at this; exact this

end Stage

end Bitmagnet.Stage
