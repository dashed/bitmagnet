module
public import ImportLines.Spec.Fates
/-! Lines that wait end in their order, so the unknown ones come before those that wait. -/

@[expose] public section

namespace Bitmagnet.Import

/-- The numbers of the lines that wait, if the first line has the number `first`. -/
def places (first : Nat) : List Fate → List Nat
  | [] => []
  | line :: lines => if line = .waits then first :: places (first + 1) lines else places (first + 1) lines

/-- No line waits before one that is unknown. -/
def InOrder (lines : List Fate) : Prop :=
  ∃ before after, lines = before ++ after ∧ Fate.waits ∉ before ∧ Fate.unknown ∉ after

variable {lines : List Fate} {fate : Fate} {n first : Nat}

@[simp] theorem settle_zero : settle fate 0 lines = lines := by cases lines <;> rfl

theorem length_settle : (settle fate n lines).length = lines.length := by
  induction lines generalizing n with
  | nil => cases n <;> rfl
  | cons line lines ih => cases n <;> cases line <;> simp [settle, ih]

theorem length_places : (places first lines).length = lines.count .waits := by
  induction lines generalizing first with
  | nil => rfl
  | cons line lines ih => cases line <;> simp [places, ih]

theorem places_append {more : List Fate} :
    places first (lines ++ more) = places first lines ++ places (first + lines.length) more := by
  induction lines generalizing first with
  | nil => simp [places]
  | cons line lines ih =>
    cases line <;> simp [places, ih, Nat.add_assoc, Nat.add_comm 1]

/-- The first ones no longer wait. -/
theorem places_settle (ends : fate ≠ .waits) : places first (settle fate n lines) = (places first lines).drop n := by
  induction lines generalizing first n with
  | nil => cases n <;> simp [settle, places]
  | cons line lines ih =>
    cases n with
    | zero => simp
    | succ n => cases line <;> simp [settle, places, ih, ends]

/-- So many lines more have the fate, and as many lines less wait. -/
theorem count_settle (ends : fate ≠ .waits) (enough : n ≤ lines.count .waits) :
    (settle fate n lines).count fate = lines.count fate + n := by
  induction lines generalizing n with
  | nil => simp at enough; simp [enough]
  | cons line lines ih =>
    cases n with
    | zero => simp
    | succ n =>
      by_cases waits : line = .waits
      · subst waits
        have : n ≤ lines.count .waits := by simpa using enough
        simp [settle, ih this, ends.symm]
        omega
      · have : n + 1 ≤ lines.count .waits := by simpa [List.count_cons, waits] using enough
        have step : settle fate (n + 1) (line :: lines) = line :: settle fate (n + 1) lines := by
          cases line <;> simp_all [settle]
        rw [step, List.count_cons, List.count_cons, ih this]
        omega

theorem count_settle_other {other : Fate} (differs : other ≠ fate) (ended : other ≠ .waits) :
    (settle fate n lines).count other = lines.count other := by
  induction lines generalizing n with
  | nil => cases n <;> rfl
  | cons line lines ih =>
    cases n with
    | zero => simp
    | succ n => cases line <;> simp [settle, List.count_cons, ih, differs.symm, ended.symm]

/-- A line that was open and is unknown now is still open. -/
theorem goesOnFrom_settle_unknown : goesOnFrom (settle .unknown n lines) = goesOnFrom lines := by
  have : (settle .unknown n lines).map Fate.isOpen = lines.map Fate.isOpen := by
    induction lines generalizing n with
    | nil => cases n <;> rfl
    | cons line lines ih => cases n <;> cases line <;> simp [settle, ih, Fate.isOpen]
  have at_map (l : List Fate) : l.findIdx Fate.isOpen = (l.map Fate.isOpen).findIdx id := by
    simp [List.findIdx_map]
  simp only [goesOnFrom, at_map, this]

theorem settle_append {before after : List Fate} (none_waits : Fate.waits ∉ before) :
    settle fate n (before ++ after) = before ++ settle fate n after := by
  induction before with
  | nil => rfl
  | cons line before ih =>
    simp only [List.mem_cons, not_or] at none_waits
    cases n with
    | zero => simp
    | succ n => cases line <;> simp_all [settle]

/-- Once a line is unknown, the first open line stays the same, whatever comes behind it. -/
theorem goesOnFrom_append {before after after' : List Fate} (is_unknown : Fate.unknown ∈ before) :
    goesOnFrom (before ++ after) = goesOnFrom (before ++ after') := by
  have found : before.findIdx Fate.isOpen < before.length :=
    List.findIdx_lt_length_of_exists ⟨_, is_unknown, rfl⟩
  simp [goesOnFrom, List.findIdx_append, found]

/-- If none is unknown, the first open line is the first one that waits. -/
theorem goesOnFrom_of_none_unknown (none : Fate.unknown ∉ lines) :
    first + goesOnFrom lines = (places (first + 1) lines).headD (first + lines.length + 1) := by
  induction lines generalizing first with
  | nil => simp [goesOnFrom, places]
  | cons line lines ih =>
    simp only [List.mem_cons, not_or] at none
    have next := ih (first := first + 1) none.2
    have step : goesOnFrom (line :: lines) = if line.isOpen then 1 else goesOnFrom lines + 1 := by
      cases line <;> simp [goesOnFrom, List.findIdx_cons, Fate.isOpen]
    rw [step, List.length_cons, show first + (lines.length + 1) + 1 = first + 1 + lines.length + 1 by omega]
    cases line with
    | unknown => exact absurd rfl none.1
    | waits => simp [places, Fate.isOpen]
    | nothing | saved | refused =>
      simp only [places, Fate.isOpen, reduceCtorEq, ite_false, Bool.false_eq_true]
      omega

theorem InOrder.nil : InOrder [] := ⟨[], [], by simp⟩

theorem InOrder.read (h : InOrder lines) (is_read : fate ≠ .unknown) : InOrder (lines ++ [fate]) := by
  obtain ⟨before, after, rfl, none_waits, none_unknown⟩ := h
  exact ⟨before, after ++ [fate], by simp, none_waits, by simp [none_unknown, is_read.symm]⟩

private theorem exists_settled (ends : fate ≠ .waits) (enough : n ≤ lines.count .waits) (none : Fate.unknown ∉ lines) :
    ∃ before after, settle fate n lines = before ++ after ∧ Fate.waits ∉ before ∧ Fate.unknown ∉ after := by
  induction lines generalizing n with
  | nil => exact ⟨[], [], by cases n <;> simp [settle]⟩
  | cons line lines ih =>
    cases n with
    | zero => exact ⟨[], line :: lines, by simpa using none⟩
    | succ n =>
      simp only [List.mem_cons, not_or] at none
      by_cases waits : line = .waits
      · subst waits
        obtain ⟨before, after, eq, h, h'⟩ := ih (n := n) (by simpa using enough) none.2
        exact ⟨fate :: before, after, by simp [settle, eq], by simp [h, ends.symm], h'⟩
      · obtain ⟨before, after, eq, h, h'⟩ := ih (n := n + 1) (by simpa [List.count_cons, waits] using enough) none.2
        refine ⟨line :: before, after, ?_, by simp [h, Ne.symm waits], h'⟩
        cases line <;> simp_all [settle]

theorem InOrder.settle (h : InOrder lines) (ends : fate ≠ .waits) (enough : n ≤ lines.count .waits) :
    InOrder (settle fate n lines) := by
  obtain ⟨before, after, rfl, none_waits, none_unknown⟩ := h
  have enough : n ≤ after.count .waits := by
    simpa [List.count_append, List.count_eq_zero.2 none_waits] using enough
  obtain ⟨before', after', eq, h, h'⟩ := exists_settled ends enough none_unknown
  exact ⟨before ++ before', after', by simp [settle_append none_waits, eq], by simp [none_waits, h], h'⟩

/-- Once a line is unknown, no end of another one changes where to go on. -/
theorem goesOnFrom_settle (h : InOrder lines) (is_unknown : Fate.unknown ∈ lines) :
    goesOnFrom (Import.settle fate n lines) = goesOnFrom lines := by
  obtain ⟨before, after, rfl, none_waits, none_unknown⟩ := h
  have : Fate.unknown ∈ before := (List.mem_append.1 is_unknown).resolve_right none_unknown
  rw [settle_append none_waits]
  exact goesOnFrom_append this

theorem goesOnFrom_read (is_unknown : Fate.unknown ∈ lines) : goesOnFrom (lines ++ [fate]) = goesOnFrom lines := by
  simpa using goesOnFrom_append (after := [fate]) (after' := []) is_unknown

end Bitmagnet.Import
