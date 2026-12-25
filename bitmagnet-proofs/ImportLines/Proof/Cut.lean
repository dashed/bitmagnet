module
public import ImportLines.Spec
/-! The one way to cut a text into lines. -/

@[expose] public section

namespace Bitmagnet.Import

variable {text : List Nat} {lines : List (List Nat)} {rest : List Nat}

theorem IsCut.empty : IsCut [] [] [] := ⟨rfl, by simp, by simp⟩

/-- A newline ends the line that was open. -/
theorem IsCut.ended (cut : IsCut text lines rest) : IsCut (text ++ [newline]) (lines ++ [rest]) [] := by
  refine ⟨by simp [cut.whole], fun line mem => ?_, by simp⟩
  rcases List.mem_append.1 mem with mem | mem
  · exact cut.lines_have_none line mem
  · rw [List.mem_singleton.1 mem]
    exact cut.rest_has_none

/-- Any other byte belongs to it. -/
theorem IsCut.other (cut : IsCut text lines rest) {byte : Nat} (other : byte ≠ newline) :
    IsCut (text ++ [byte]) lines (rest ++ [byte]) := by
  refine ⟨by simp [cut.whole], cut.lines_have_none, fun mem => ?_⟩
  rcases List.mem_append.1 mem with mem | mem
  · exact cut.rest_has_none mem
  · exact other (List.mem_singleton.1 mem).symm

theorem IsCut.append (cut : IsCut text lines rest) (more : List Nat) :
    ∃ lines rest, IsCut (text ++ more) lines rest := by
  induction more generalizing text lines rest with
  | nil => exact ⟨lines, rest, by simpa using cut⟩
  | cons byte more ih =>
    rw [← List.singleton_append, ← List.append_assoc]
    by_cases h : byte = newline
    · exact h ▸ ih cut.ended
    · exact ih (cut.other h)

theorem exists_cut (text : List Nat) : ∃ lines rest, IsCut text lines rest := IsCut.empty.append text

/-- What comes before the first newline of a text is one part of it, and what comes after it another. -/
theorem append_newline_inj {a b s t : List Nat} (ha : newline ∉ a) (hb : newline ∉ b)
    (eq : a ++ newline :: s = b ++ newline :: t) : a = b ∧ s = t := by
  induction a generalizing b with
  | nil =>
    cases b with
    | nil => exact ⟨rfl, (List.cons.inj eq).2⟩
    | cons y b => exact absurd (by rw [(List.cons.inj eq).1]; exact List.mem_cons_self) hb
  | cons x a ih =>
    cases b with
    | nil => exact absurd (by rw [← (List.cons.inj eq).1]; exact List.mem_cons_self) ha
    | cons y b =>
      obtain ⟨rfl, tails⟩ := List.cons.inj eq
      obtain ⟨rfl, rfl⟩ := ih (fun h => ha (List.mem_cons_of_mem _ h)) (fun h => hb (List.mem_cons_of_mem _ h)) tails
      exact ⟨rfl, rfl⟩

theorem IsCut.first {line : List Nat} (cut : IsCut text (line :: lines) rest) :
    text = line ++ newline :: (lines.flatMap (· ++ [newline]) ++ rest) := by simp [cut.whole]

theorem IsCut.after_first {line : List Nat} (cut : IsCut text (line :: lines) rest) :
    IsCut (lines.flatMap (· ++ [newline]) ++ rest) lines rest :=
  ⟨rfl, fun l h => cut.lines_have_none l (List.mem_cons_of_mem _ h), cut.rest_has_none⟩

/-- A text without a line has no newline. -/
theorem IsCut.not_first {line : List Nat} {lines' : List (List Nat)} {rest' : List Nat} (one : IsCut text [] rest)
    (other : IsCut text (line :: lines') rest') : False := by
  apply one.rest_has_none
  rw [show rest = text from one.whole.symm, other.first]
  exact List.mem_append_right _ List.mem_cons_self

theorem IsCut.unique {lines' : List (List Nat)} {rest' : List Nat} (one : IsCut text lines rest)
    (other : IsCut text lines' rest') : lines = lines' ∧ rest = rest' := by
  induction lines generalizing text lines' with
  | nil =>
    cases lines' with
    | nil => exact ⟨rfl, one.whole.symm.trans other.whole⟩
    | cons => exact (one.not_first other).elim
  | cons line lines ih =>
    cases lines' with
    | nil => exact (other.not_first one).elim
    | cons line' lines' =>
      obtain ⟨rfl, eq⟩ := append_newline_inj (one.lines_have_none _ List.mem_cons_self)
        (other.lines_have_none _ List.mem_cons_self) (one.first.symm.trans other.first)
      obtain ⟨rfl, rfl⟩ := ih one.after_first (eq ▸ other.after_first)
      exact ⟨rfl, rfl⟩

end Bitmagnet.Import
