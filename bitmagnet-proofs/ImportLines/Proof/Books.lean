module
public import ImportLines.Translated
public import ImportLines.Proof.Fates
/-! The books beside the list of what has become of each line. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet Bitmagnet.Import

namespace bitmagnet_import_lines.books

def Read.means : Read → Fate
  | .Nothing => .nothing
  | .Refused => .refused
  | .Waits => .waits

def End.means : End → Fate
  | .Saved => .saved
  | .Refused => .refused
  | .Unknown => .unknown

theorem Read.not_unknown (r : Read) : r.means ≠ .unknown := by cases r <;> simp [Read.means]
theorem End.not_waits (e : End) : e.means ≠ .waits := by cases e <;> simp [End.means]

namespace Books

/-- The books say of `lines` what is so. -/
structure Keeps (b : Books) (lines : List Fate) : Prop where
  next : b.next.val = lines.length + 1
  waiting : (b.waiting.val.drop b.ended.val).map (·.val) = places 1 lines
  ended : b.ended.val ≤ b.waiting.val.length
  fits : b.waiting.val.length ≤ lines.length
  first_unknown : b.first_unknown.map (·.val) = if Fate.unknown ∈ lines then some (goesOnFrom lines) else none
  saved : b.saved.val = lines.count .saved
  refused : b.refused.val = lines.count .refused
  unknown : b.unknown.val = lines.count .unknown
  order : InOrder lines

variable {b : Books} {lines : List Fate}

/-- So many wait. -/
theorem Keeps.waits (h : Keeps b lines) : lines.count .waits = b.waiting.val.length - b.ended.val := by
  rw [← length_places (first := 1), ← h.waiting, List.length_map, List.length_drop]

theorem new_spec : Books.new ⦃ b => Keeps b [] ⦄ := by
  unfold Books.new
  exact (spec_ok _).2 ⟨rfl, by simp [places], by simp, by simp, by simp, by simp, by simp, by simp, InOrder.nil⟩

theorem goes_on_from_spec (h : Keeps b lines) : b.goes_on_from ⦃ line => line.val = goesOnFrom lines ⦄ := by
  unfold Books.goes_on_from
  have said := h.first_unknown
  cases found : b.first_unknown with
  | some line =>
    rw [found] at said
    by_cases is_unknown : Fate.unknown ∈ lines
    · rw [ite_eq_left is_unknown] at said
      exact (spec_ok _).2 (by simpa using said)
    · rw [ite_eq_right is_unknown] at said
      simp at said
  | none =>
    rw [found] at said
    have none_unknown : Fate.unknown ∉ lines := by
      intro is_unknown
      rw [ite_eq_left is_unknown] at said
      simp at said
    have first := goesOnFrom_of_none_unknown (first := 0) none_unknown
    rw [Nat.zero_add, Nat.zero_add, Nat.zero_add, ← h.waiting] at first
    by_cases more : b.ended < alloc.vec.Vec.len b.waiting
    · have more' : b.ended.val < b.waiting.val.length := by scalar_tac
      simp only [more, ite_true, alloc.vec.Vec.index_slice_index]
      apply spec_mono (alloc.vec.Vec.index_usize_spec b.waiting b.ended more')
      intro line eq
      rw [first, List.drop_eq_getElem_cons more', eq]
      rfl
    · have all : b.waiting.val.length ≤ b.ended.val := by scalar_tac
      simp only [more, ite_false]
      refine (spec_ok _).2 ?_
      rw [first, List.drop_of_length_le all, h.next]
      rfl

/-- How many lines end, as the code counts them. -/
theorem lines_val (n : Usize) : (UScalar.cast .U64 n).val = n.val := by
  have : n.val < 2 ^ 64 :=
    lt_of_lt_of_le n.hBounds
      (Nat.pow_le_pow_right (by decide) (by cases System.Platform.numBits_eq <;> simp [*]))
  exact UScalar.cast_val_mod_pow_of_inBounds_eq _ _ (by simpa using this)

theorem usize_fits : Usize.max ≤ U64.max := by
  have eq := lines_val core.num.Usize.MAX
  generalize UScalar.cast .U64 core.num.Usize.MAX = m at eq
  have most : (core.num.Usize.MAX).val = Usize.max := by simp
  rw [← most, ← eq]
  scalar_tac

theorem read_spec (h : Keeps b lines) (few : lines.length + 2 ≤ Usize.max) (line : Read) :
    b.read line ⦃ out => out.1.val = lines.length + 1 ∧ Keeps out.2 (lines ++ [line.means]) ⦄ := by
  unfold Books.read
  have next := h.next
  have refused := h.refused
  have fits := h.fits
  have fits64 := usize_fits
  have := List.count_le_length (a := Fate.refused) (l := lines)
  apply spec_bind (U64.add_spec (x := b.next) (y := 1#u64) (by scalar_tac))
  intro next' eq
  have next' : next'.val = (lines ++ [line.means]).length + 1 := by simp; scalar_tac
  have places' : places 1 (lines ++ [line.means]) = places 1 lines ++ places (1 + lines.length) [line.means] :=
    places_append
  have unknown' : b.first_unknown.map (·.val)
      = if Fate.unknown ∈ lines ++ [line.means] then some (goesOnFrom (lines ++ [line.means])) else none := by
    rw [h.first_unknown]
    by_cases is_unknown : Fate.unknown ∈ lines
    · simp [is_unknown, goesOnFrom_read is_unknown]
    · simp [is_unknown, line.not_unknown.symm]
  have order := h.order.read line.not_unknown
  cases line with
  | Nothing =>
    refine (spec_ok _).2 ⟨next, next', ?_, h.ended, by simp; omega, unknown', ?_, ?_, ?_, order⟩
    · rw [places', h.waiting]; simp [Read.means, places]
    · simpa [Read.means] using h.saved
    · simpa [Read.means] using h.refused
    · simpa [Read.means] using h.unknown
  | Refused =>
    apply spec_bind (U64.add_spec (x := b.refused) (y := 1#u64) (by scalar_tac))
    intro refused' eq'
    refine (spec_ok _).2 ⟨next, next', ?_, h.ended, by simp; omega, unknown', ?_, ?_, ?_, order⟩
    · rw [places', h.waiting]; simp [Read.means, places]
    · simpa [Read.means] using h.saved
    · simp [Read.means, eq', refused]
    · simpa [Read.means] using h.unknown
  | Waits =>
    apply spec_bind (alloc.vec.Vec.push_spec b.waiting b.next (by scalar_tac))
    intro waiting eq'
    refine (spec_ok _).2 ⟨next, next', ?_, ?_, ?_, unknown', ?_, ?_, ?_, order⟩
    · rw [places', ← h.waiting]
      simp only [eq', List.drop_append_of_le_length h.ended, List.map_append]
      simp [Read.means, places, next, Nat.add_comm]
    · have := h.ended
      simp [eq']; omega
    · simp [eq']; omega
    · simpa [Read.means] using h.saved
    · simpa [Read.means] using h.refused
    · simpa [Read.means] using h.unknown

theorem count_with_waits {fate : Fate} (ends : fate ≠ .waits) :
    lines.count fate + lines.count .waits ≤ lines.length := by
  induction lines with
  | nil => simp
  | cons line lines ih =>
    simp only [List.count_cons, List.length_cons]
    by_cases is_fate : line = fate
    · subst is_fate; simp [ends]; omega
    · by_cases waits : line = .waits <;> simp [is_fate, waits, ends.symm] <;> omega

/-- What is left to show once the counts are right: the lines that end leave the front of those that wait. -/
theorem ended_spec {b' : Books} {n : Usize} {fate : Fate} (h : Keeps b lines) (ends : fate ≠ .waits)
    (enough : n.val ≤ lines.count .waits)
    (next : b'.next = b.next) (waiting : b'.waiting = b.waiting) (ended : b'.ended = b.ended)
    (first_unknown : b'.first_unknown.map (·.val)
      = if Fate.unknown ∈ settle fate n.val lines then some (goesOnFrom (settle fate n.val lines)) else none)
    (saved : b'.saved.val = (settle fate n.val lines).count .saved)
    (refused : b'.refused.val = (settle fate n.val lines).count .refused)
    (unknown : b'.unknown.val = (settle fate n.val lines).count .unknown) :
    (do
      let i ← b'.ended + n
      if i = alloc.vec.Vec.len b'.waiting
      then ok { b' with waiting := alloc.vec.Vec.new U64, ended := 0#usize }
      else ok { b' with ended := i } : Result Books) ⦃ b'' => Keeps b'' (settle fate n.val lines) ⦄ := by
  have waits := h.waits
  have all := h.ended
  have fits := h.fits
  have size : b.waiting.val.length ≤ Usize.max := b.waiting.property
  rw [ended, waiting]
  apply spec_bind (Usize.add_spec (x := b.ended) (y := n) (by omega))
  intro i eq
  have left : (b.waiting.val.drop i.val).map (·.val) = places 1 (settle fate n.val lines) := by
    rw [places_settle ends, ← h.waiting, ← List.map_drop, List.drop_drop, eq]
  have next' : b'.next.val = (settle fate n.val lines).length + 1 := by rw [next, length_settle, h.next]
  have order := h.order.settle ends enough
  by_cases last : i = alloc.vec.Vec.len b.waiting
  · simp only [last, ite_true]
    have last' : b.waiting.val.length ≤ i.val := by rw [last]; simp
    rw [List.drop_of_length_le last'] at left
    exact (spec_ok _).2 ⟨next', by simpa using left, by simp, by simp, first_unknown, saved, refused, unknown, order⟩
  · simp only [last, ite_false]
    refine (spec_ok _).2 ⟨next', by simpa [waiting] using left, ?_, ?_, first_unknown, saved, refused, unknown, order⟩
    · show i.val ≤ b.waiting.val.length
      omega
    · rw [length_settle]; exact fits

theorem end_spec (h : Keeps b lines) (few : lines.length + 2 ≤ Usize.max) {n : Usize} (e : End)
    (enough : n.val ≤ lines.count .waits) :
    b.end n e ⦃ b' => Keeps b' (settle e.means n.val lines) ⦄ := by
  unfold Books.end
  have ends := e.not_waits
  have room := count_with_waits (lines := lines) ends
  have fits64 := usize_fits
  have cast := lines_val n
  have here := count_settle ends enough
  have others : ∀ other, other ≠ e.means → other ≠ .waits →
      (settle e.means n.val lines).count other = lines.count other := fun _ => count_settle_other
  -- Whoever is unknown was so before, unless that is what these lines end as.
  have as_before : e.means ≠ .unknown → b.first_unknown.map (·.val)
      = if Fate.unknown ∈ settle e.means n.val lines then some (goesOnFrom (settle e.means n.val lines)) else none := by
    intro differs
    have same : Fate.unknown ∈ settle e.means n.val lines ↔ Fate.unknown ∈ lines := by
      rw [← List.count_pos_iff, ← List.count_pos_iff, others _ differs.symm (by simp)]
    rw [h.first_unknown]
    by_cases is_unknown : Fate.unknown ∈ lines
    · rw [ite_eq_left is_unknown, ite_eq_left (same.2 is_unknown), goesOnFrom_settle h.order is_unknown]
    · rw [ite_eq_right is_unknown, ite_eq_right (fun now => is_unknown (same.1 now))]
  have saved := h.saved
  have refused := h.refused
  have unknown := h.unknown
  simp only [lift]
  generalize UScalar.cast .U64 n = m at cast ⊢
  cases e with
  | Saved =>
    simp only [End.means] at *
    refine spec_bind (Pₘ := fun out => ∃ sum : U64, out = (b.next, b.waiting, b.ended, b.first_unknown, sum, b.refused, b.unknown) ∧
      sum.val = b.saved.val + m.val) ?_ ?_
    · refine spec_bind ((spec_ok m).2 rfl) ?_
      rintro _ rfl
      refine spec_bind (U64.add_spec (by omega)) ?_
      intro sum eq
      exact (spec_ok _).2 ⟨sum, rfl, eq⟩
    rintro _ ⟨sum, rfl, eq⟩
    exact ended_spec (b' := { b with saved := sum }) h ends enough rfl rfl rfl (as_before (by simp)) (by simp only [eq]; omega)
      (by rw [others _ (by simp) (by simp)]; exact refused) (by rw [others _ (by simp) (by simp)]; exact unknown)
  | Refused =>
    simp only [End.means] at *
    refine spec_bind (Pₘ := fun out => ∃ sum : U64, out = (b.next, b.waiting, b.ended, b.first_unknown, b.saved, sum, b.unknown) ∧
      sum.val = b.refused.val + m.val) ?_ ?_
    · refine spec_bind ((spec_ok m).2 rfl) ?_
      rintro _ rfl
      refine spec_bind (U64.add_spec (by omega)) ?_
      intro sum eq
      exact (spec_ok _).2 ⟨sum, rfl, eq⟩
    rintro _ ⟨sum, rfl, eq⟩
    exact ended_spec (b' := { b with refused := sum }) h ends enough rfl rfl rfl (as_before (by simp)) (by rw [others _ (by simp) (by simp)]; exact saved)
      (by simp only [eq]; omega) (by rw [others _ (by simp) (by simp)]; exact unknown)
  | Unknown =>
    simp only [End.means] at *
    refine spec_bind (Pₘ := fun out => ∃ (first : Option U64) (sum : U64),
      out = (b.next, b.waiting, b.ended, first, b.saved, b.refused, sum) ∧ sum.val = b.unknown.val + m.val ∧
      first.map (·.val) = if Fate.unknown ∈ settle .unknown n.val lines
        then some (goesOnFrom (settle .unknown n.val lines)) else none) ?_ ?_
    · refine spec_bind (Pₘ := fun b' => ∃ first : Option U64, b' = { b with first_unknown := first } ∧
        first.map (·.val) = if Fate.unknown ∈ settle .unknown n.val lines
          then some (goesOnFrom (settle .unknown n.val lines)) else none) ?_ ?_
      · by_cases some_end : n > 0#usize
        · have some_end' : 0 < n.val := by scalar_tac
          have now : Fate.unknown ∈ settle .unknown n.val lines := by
            rw [← List.count_pos_iff, here]; omega
          simp only [some_end, ite_true]
          apply spec_bind (goes_on_from_spec h)
          intro line eq
          exact (spec_ok _).2 ⟨some line, rfl, by rw [ite_eq_left now, goesOnFrom_settle_unknown]; simp [eq]⟩
        · have zero : n.val = 0 := by scalar_tac
          simp only [some_end, ite_false]
          exact (spec_ok _).2 ⟨b.first_unknown, rfl, by rw [zero, settle_zero]; exact h.first_unknown⟩
      rintro _ ⟨first, rfl, first_unknown⟩
      refine spec_bind ((spec_ok m).2 rfl) ?_
      rintro _ rfl
      refine spec_bind (U64.add_spec (by simp only; omega)) ?_
      intro sum eq
      exact (spec_ok _).2 ⟨first, sum, rfl, eq, first_unknown⟩
    rintro _ ⟨first, sum, rfl, eq, first_unknown⟩
    exact ended_spec (b' := { b with first_unknown := first, unknown := sum }) h ends enough rfl rfl rfl first_unknown
      (by rw [others _ (by simp) (by simp)]; exact saved)
      (by rw [others _ (by simp) (by simp)]; exact refused) (by simp only [eq]; omega)

end Books

/-- What an import does with its books. -/
inductive Step where
  | read (line : Read)
  /-- The first `lines` of those that wait have ended. -/
  | ended (lines : Usize) (how : End)

/-- What has become of the lines after these steps. -/
def Step.after (lines : List Fate) : List Step → List Fate
  | [] => lines
  | .read line :: steps => Step.after (lines ++ [line.means]) steps
  | .ended n how :: steps => Step.after (settle how.means n.val lines) steps

/-- No more lines end than wait. -/
def Step.Possible (lines : List Fate) : List Step → Prop
  | [] => True
  | .read line :: steps => Step.Possible (lines ++ [line.means]) steps
  | .ended n how :: steps => n.val ≤ lines.count .waits ∧ Step.Possible (settle how.means n.val lines) steps

/-- Has the Rust code take all steps. -/
def Books.takeAll (b : Books) : List Step → Result Books
  | [] => ok b
  | .read line :: steps => do
    let (_, b) ← b.read line
    b.takeAll steps
  | .ended n how :: steps => do
    let b ← b.end n how
    b.takeAll steps

theorem Books.takeAll_spec {b : Books} {lines : List Fate} (steps : List Step) (h : b.Keeps lines)
    (few : lines.length + steps.length + 2 ≤ Usize.max) (possible : Step.Possible lines steps) :
    b.takeAll steps ⦃ b => b.Keeps (Step.after lines steps) ⦄ := by
  induction steps generalizing b lines with
  | nil => exact (spec_ok _).2 h
  | cons step steps ih =>
    simp only [List.length_cons] at few
    cases step with
    | read line =>
      unfold Books.takeAll
      apply spec_bind (Books.read_spec h (by omega) line)
      rintro ⟨_, b'⟩ ⟨_, h'⟩
      exact ih h' (by simp; omega) possible
    | ended n how =>
      unfold Books.takeAll
      apply spec_bind (Books.end_spec h (by omega) how possible.1)
      intro b' h'
      exact ih h' (by rw [length_settle]; omega) possible.2

end bitmagnet_import_lines.books
