module
public import ImportLines.Proof.Cutter
public import ImportLines.Proof.Books
/-!
# The code cuts a text into its lines, and says what has become of each

`bitmagnet_import_lines` is the Rust crate, translated by Aeneas. `f x ⦃ r => P r ⦄` says that the call `f x`
ends, without a panic and without an overflow, and that its result has the property `P`. `numbers` and `means`
only read the bytes and the lines of the code. A text has any length, and a line too.

`Step.after [] steps` is what has become of each line after these steps, by `Spec/Fates.lean`. A step reads a line, or
ends the first lines of those that wait. `Step.Possible` says that no more lines end than wait.
-/

@[expose] public section

namespace Bitmagnet.Import

/-- **There is one way to cut a text into lines.** So what follows is about the lines of the text, whatever they
are. -/
theorem every_text_has_one_cut (text : List Nat) :
    ∃! cut : List (List Nat) × List Nat, IsCut text cut.1 cut.2 := by
  obtain ⟨lines, rest, cut⟩ := exists_cut text
  refine ⟨(lines, rest), cut, ?_⟩
  rintro ⟨lines', rest'⟩ other
  obtain ⟨rfl, rfl⟩ := other.unique cut
  rfl

end Bitmagnet.Import

open Aeneas Aeneas.Std Result WP
open Bitmagnet

namespace bitmagnet_import_lines

open Cutter

private theorem regroup {α β γ δ : Type} (x : Result α) (f : α → Result β) (g : α → β → γ) (h : γ → Result δ) :
    ((x >>= fun a => f a >>= fun b => ok (g a b)) >>= h) = x >>= fun a => f a >>= fun b => h (g a b) := by
  simp only [bind_assoc_eq, bind_tc_ok]

/-- Calls the Rust code for a whole text. -/
def cutAll (longest : Usize) (bytes : List U8) : Result (List Line) := do
  let c ← Cutter.new longest
  let (lines, c) ← c.pushAll bytes
  let last ← c.end
  ok (lines ++ last.toList)

/-- **Each line of a text comes out once, in order, as it is or as one that is too long.** What comes after the last
newline is a line too, unless it is empty. -/
theorem the_lines_are_those_of_the_text (longest : Usize) (bytes : List U8) :
    cutAll longest bytes ⦃ out => ∀ lines rest, Import.IsCut (numbers bytes) lines rest →
      out.map Line.means = lines.map (.of longest.val) ++ (Import.Line.last longest.val rest).toList ⦄ := by
  unfold cutAll
  apply spec_bind (new_spec longest)
  intro c h
  apply spec_bind (pushAll_spec bytes .empty h)
  rintro ⟨out, c'⟩ ⟨more, rest', cut', eq, h'⟩
  apply spec_bind (end_spec h')
  intro last means
  refine (spec_ok _).2 fun lines rest cut => ?_
  obtain ⟨rfl, rfl⟩ := cut.unique (by simpa using cut')
  rw [List.map_append, eq, ← means]
  cases last <;> rfl

/-- **A line comes out as soon as its newline is there,** and nothing comes out before. -/
theorem a_line_comes_out_with_its_newline (longest : Usize) (bytes : List U8) :
    (do let c ← Cutter.new longest; c.pushAll bytes) ⦃ out => ∀ lines rest, Import.IsCut (numbers bytes) lines rest →
      out.1.map Line.means = lines.map (.of longest.val) ⦄ := by
  apply spec_bind (new_spec longest)
  intro c h
  refine spec_mono (pushAll_spec bytes .empty h) ?_
  rintro ⟨out, c'⟩ ⟨more, rest', cut', eq, _⟩ lines rest cut
  obtain ⟨rfl, rfl⟩ := cut.unique (by simpa using cut')
  exact eq

/-- **No more is held than the limit,** whatever has come so far. -/
theorem no_more_is_held_than_the_limit (longest : Usize) (bytes : List U8) :
    (do let c ← Cutter.new longest; c.pushAll bytes) ⦃ out => out.2.held.val.length ≤ longest.val ⦄ := by
  apply spec_bind (new_spec longest)
  intro c h
  refine spec_mono (pushAll_spec bytes .empty h) ?_
  rintro ⟨out, c'⟩ ⟨more, rest', _, _, h'⟩
  exact h'.length ▸ Nat.min_le_left ..

/-- **Where a piece of the text ends doesn't matter:** two pieces give the lines that they give together. -/
theorem where_a_piece_ends_does_not_matter (c : Cutter) (first second : List U8) :
    c.pushAll (first ++ second) = (do
      let (lines, c) ← c.pushAll first
      let (more, c) ← c.pushAll second
      ok (lines ++ more, c)) := by
  change _ = c.pushAll first >>= fun one => one.2.pushAll second >>= fun other => ok (one.1 ++ other.1, other.2)
  induction first generalizing c with
  | nil =>
    change c.pushAll second = ok (([] : List Line), c) >>= fun one => one.2.pushAll second >>= fun other =>
      ok (one.1 ++ other.1, other.2)
    rw [bind_tc_ok]
    exact (bind_pure (c.pushAll second)).symm
  | cons byte first ih =>
    refine .trans ?_ (regroup (c.push byte) (fun one => one.2.pushAll first)
      (fun one more => (one.1.toList ++ more.1, more.2)) _).symm
    change (c.push byte >>= fun one => one.2.pushAll (first ++ second) >>= fun more =>
      ok (one.1.toList ++ more.1, more.2)) = _
    simp only [ih, bind_assoc_eq, bind_tc_ok, List.append_assoc]

end bitmagnet_import_lines

open Bitmagnet.Import

namespace bitmagnet_import_lines.books

/-- Calls the Rust code for a whole import. -/
def Books.of (steps : List Step) : Result Books := do
  let b ← Books.new
  b.takeAll steps

private theorem of_spec {steps : List Step} (few : steps.length + 2 ≤ Usize.max) (possible : Step.Possible [] steps) :
    Books.of steps ⦃ b => b.Keeps (Step.after [] steps) ⦄ := by
  unfold Books.of
  apply spec_bind Books.new_spec
  intro b h
  exact Books.takeAll_spec steps h (by simpa using few) possible

/-- **The counts are those of the lines.** Each line that was read counts once at most, as what has become of it. -/
theorem the_counts_are_those_of_the_lines (steps : List Step) (few : steps.length + 2 ≤ Usize.max)
    (possible : Step.Possible [] steps) :
    Books.of steps ⦃ b => b.saved.val = (Step.after [] steps).count .saved ∧
      b.refused.val = (Step.after [] steps).count .refused ∧ b.unknown.val = (Step.after [] steps).count .unknown ∧
      b.next.val = (Step.after [] steps).length + 1 ⦄ :=
  spec_mono (of_spec few possible) fun _ h => ⟨h.saved, h.refused, h.unknown, h.next⟩

/-- **Whoever goes on from the line that the books name leaves none out.** Each line before it has ended, and it is
known how. -/
theorem going_on_leaves_no_line_out (steps : List Step) (few : steps.length + 2 ≤ Usize.max)
    (possible : Step.Possible [] steps) :
    (do let b ← Books.of steps; b.goes_on_from) ⦃ number => ∀ i line, (Step.after [] steps)[i]? = some line →
      i + 1 < number.val → line = .nothing ∨ line = .saved ∨ line = .refused ⦄ := by
  apply spec_bind (of_spec few possible)
  intro b h
  refine spec_mono (Books.goes_on_from_spec h) ?_
  intro number eq i line there before
  obtain ⟨inside, rfl⟩ := List.getElem?_eq_some_iff.1 there
  rw [eq] at before
  have ended := List.not_of_lt_findIdx (p := Fate.isOpen) (xs := Step.after [] steps) (i := i)
    (by simpa [goesOnFrom] using before)
  generalize (Step.after [] steps)[i] = line at ended ⊢
  cases line <;> simp_all [Fate.isOpen]

/-- **No line is sent again for nothing.** The line that the books name waits or is unknown, or it is the next one
that has not been read. -/
theorem going_on_begins_as_late_as_it_can (steps : List Step) (few : steps.length + 2 ≤ Usize.max)
    (possible : Step.Possible [] steps) :
    (do let b ← Books.of steps; b.goes_on_from) ⦃ number =>
      (∃ i, number.val = i + 1 ∧
        ((Step.after [] steps)[i]? = some .waits ∨ (Step.after [] steps)[i]? = some .unknown)) ∨
      number.val = (Step.after [] steps).length + 1 ⦄ := by
  apply spec_bind (of_spec few possible)
  intro b h
  refine spec_mono (Books.goes_on_from_spec h) ?_
  intro number eq
  rw [eq, goesOnFrom]
  by_cases inside : (Step.after [] steps).findIdx Fate.isOpen < (Step.after [] steps).length
  · left
    refine ⟨_, rfl, ?_⟩
    have is_open := List.findIdx_getElem (w := inside)
    rw [List.getElem?_eq_getElem inside]
    generalize (Step.after [] steps)[(Step.after [] steps).findIdx Fate.isOpen] = line at is_open ⊢
    cases line <;> simp_all [Fate.isOpen]
  · right
    have := List.findIdx_le_length (p := Fate.isOpen) (xs := Step.after [] steps)
    omega

end bitmagnet_import_lines.books
