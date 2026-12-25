module
public import MemoryBudget.Translated
public import MemoryBudget.Proof.Books
/-! The translated functions change the four numbers as `Books.lean` says. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet Bitmagnet.Memory

namespace bitmagnet_memory_budget

def Limits.shown (l : Limits) : Memory.Limits := ⟨l.all.val, l.growing.val, l.part.val, l.small.val⟩

def Answer.shown : Answer → Memory.Reply
  | .Taken => .taken
  | .Waits => .waits
  | .NoRoom => .noRoom
  | .NeverFits => .neverFits

/-- The books are those of these parts. -/
structure Shows (l : Limits) (t : Books) (s : State) : Prop where
  limits : t.limits = l
  good : l.shown.Good
  sound : s.Sound l.shown
  keeps : s.Keeps l.shown t.has.val t.parts.val t.small_waits.val t.large_waits.val

/-- Whoever has this part has the one with this number. -/
structure IsPart (s : State) (number : Nat) (p : Part) : Prop where
  first : 1 ≤ number
  last : number ≤ s.parts
  number_eq : p.number.val = number
  has_eq : p.has.val = s.has number

variable {l : Limits} {t : Books} {s : State} {number : Nat} {p : Part}

theorem new_spec (good : l.shown.Good) : Books.new l ⦃ t => Shows l t {} ⦄ := by
  unfold Books.new
  simp only [spec_ok]
  exact ⟨rfl, good, .empty, .empty⟩

theorem part_spec (h : Shows l t s) (room : s.parts < U64.max) :
    t.part ⦃ x => Shows l x.2 (s.after .part (.made (s.parts + 1))) ∧
      IsPart (s.after .part (.made (s.parts + 1))) (s.parts + 1) x.1 ⦄ := by
  unfold Books.part
  have parts := h.keeps.parts_eq
  apply spec_bind (UScalar.add_spec (x := t.parts) (y := 1#u64) (by scalar_tac))
  intro i hi
  have hi : i.val = s.parts + 1 := by rw [hi, parts]; rfl
  have sound : (s.after .part (.made (s.parts + 1))).Sound l.shown := h.sound.after h.good trivial rfl
  have none_yet : s.has (s.parts + 1) = 0 := by
    by_contra e
    have := h.sound.made _ e
    omega
  simp only [spec_ok]
  refine ⟨⟨h.limits, h.good, sound, ?_⟩, by omega, by simp [State.after], hi, by simp [State.after, none_yet]⟩
  have := h.keeps.part h.sound (.made (s.parts + 1))
  simpa [hi, parts] using this

theorem stops_waiting_spec (t : Books) (p : Part) :
    t.stops_waiting p ⦃ t' => t'.limits = t.limits ∧ t'.has = t.has ∧ t'.parts = t.parts ∧
      t'.small_waits.val = (if t.small_waits.val = p.number.val then 0 else t.small_waits.val) ∧
      t'.large_waits.val = (if t.large_waits.val = p.number.val then 0 else t.large_waits.val) ⦄ := by
  unfold Books.stops_waiting
  apply spec_bind (Pₘ := fun i : Std.U64 => i.val = if t.small_waits.val = p.number.val then 0 else t.small_waits.val)
  · by_cases e : t.small_waits = p.number
    · simp [e]
    · have : ¬ t.small_waits.val = p.number.val := by scalar_tac
      simp [e, this]
  intro i hi
  by_cases e : t.large_waits = p.number
  · simp [e, hi]
  · have : ¬ t.large_waits.val = p.number.val := by scalar_tac
    simp [e, this, hi]

theorem stopsWaiting_spec (h : Shows l t s) (hp : IsPart s number p) :
    t.stops_waiting p ⦃ t' => Shows l t' (s.after (.stopsWaiting number) .done) ∧
      IsPart (s.after (.stopsWaiting number) .done) number p ⦄ := by
  apply spec_mono (stops_waiting_spec t p)
  rintro t' ⟨h1, h2, h3, h4, h5⟩
  have pos : number ≠ 0 := by have := hp.first; omega
  refine ⟨⟨h1.trans h.limits, h.good, h.sound.after h.good ⟨hp.first, hp.last⟩ rfl, ?_⟩,
    hp.first, hp.last, hp.number_eq, hp.has_eq⟩
  rw [h2, h3, h4, h5, hp.number_eq]
  exact h.keeps.stopsWaiting pos .done

theorem now_has_spec (h : Shows l t s) (hp : IsPart s number p) (size : Std.U64)
    (right : s.fits l.shown number size.val) :
    t.now_has p size ⦃ x => Shows l x.1 (s.after (.take number size.val) .taken) ∧
      IsPart (s.after (.take number size.val) .taken) number x.2 ⦄ := by
  unfold Books.now_has
  have known : s.knows (.take number size.val) := ⟨hp.first, hp.last⟩
  have sound : (s.after (.take number size.val) .taken).Sound l.shown := h.sound.after h.good known right
  have sum := State.sum_eq hp.last
  have has := h.keeps.has_eq
  have part := hp.has_eq
  have top : size.val + s.others number ≤ l.all.val := by
    have := sound.sum_le
    rwa [State.sum_taken hp.last] at this
  apply spec_bind (UScalar.sub_spec (x := t.has) (y := p.has) (by scalar_tac))
  rintro i ⟨hi, -⟩
  apply spec_bind (UScalar.add_spec (x := i) (y := size) (by scalar_tac))
  intro i1 hi1
  apply spec_bind (stops_waiting_spec _ _)
  rintro t' ⟨h1, h2, h3, h4, h5⟩
  simp only at h1 h2 h3 h4 h5
  simp only [spec_ok]
  refine ⟨⟨h1.trans h.limits, h.good, sound, ?_⟩, hp.first, hp.last, hp.number_eq, by simp [State.after]⟩
  have := h.keeps.taken known
  rw [h2, h3, h4, h5, hp.number_eq, show i1.val = t.has.val - s.has number + size.val by omega]
  exact this

/-- What `take` does if there is no room. -/
theorem no_room_spec (h : Shows l t s) (hp : IsPart s number p) (size : Std.U64)
    (full : ¬ s.fits l.shown number size.val) (le : size.val ≤ l.part.val) :
    (if p.has = 0#u64
      then ok (Answer.Waits, t, p)
      else do
        let waits ←
          if size <= t.limits.small
          then ok t.small_waits
          else ok t.large_waits
        if waits != 0#u64
        then
          if waits != p.number
          then ok (Answer.NoRoom, t, p)
          else
            let self1 ← Books.stops_waiting t p
            if size <= t.limits.small
            then ok (Answer.Waits, { self1 with small_waits := p.number }, p)
            else ok (Answer.Waits, { self1 with large_waits := p.number }, p)
        else
          let self1 ← Books.stops_waiting t p
          if size <= t.limits.small
          then ok (Answer.Waits, { self1 with small_waits := p.number }, p)
          else ok (Answer.Waits, { self1 with large_waits := p.number }, p) : Result (Answer × Books × Part)) ⦃ x =>
      s.allows l.shown (.take number size.val) x.1.shown ∧
      Shows l x.2.1 (s.after (.take number size.val) x.1.shown) ∧
      IsPart (s.after (.take number size.val) x.1.shown) number x.2.2 ⦄ := by
  have known : s.knows (.take number size.val) := ⟨hp.first, hp.last⟩
  have has := hp.has_eq
  have same : IsPart s number p := hp
  by_cases zero : p.has = 0#u64
  · have none_yet : s.has number = 0 := by rw [← has, zero]; rfl
    simp only [zero, ite_true, spec_ok]
    have after_eq : s.after (.take number size.val) .waits = s := by simp [State.after, none_yet]
    simp only [Answer.shown, after_eq]
    exact ⟨⟨full, le, .inl none_yet⟩, h, hp⟩
  have some_ : s.has number ≠ 0 := by rw [← has]; scalar_tac
  simp only [zero, ite_false]
  have small_iff : size ≤ t.limits.small ↔ size.val ≤ l.shown.small := by rw [h.limits]; exact Iff.rfl
  have alone_iff := h.keeps.anotherWaits_iff (number := number) (size := size.val) h.sound
  -- It takes the place of its kind.
  have waits (alone : ¬ s.anotherWaits l.shown number size.val) :
      (do
        let self1 ← Books.stops_waiting t p
        if size <= t.limits.small
        then ok (Answer.Waits, { self1 with small_waits := p.number }, p)
        else ok (Answer.Waits, { self1 with large_waits := p.number }, p) : Result (Answer × Books × Part)) ⦃ x =>
      s.allows l.shown (.take number size.val) x.1.shown ∧
      Shows l x.2.1 (s.after (.take number size.val) x.1.shown) ∧
      IsPart (s.after (.take number size.val) x.1.shown) number x.2.2 ⦄ := by
    have right : s.allows l.shown (.take number size.val) .waits := ⟨full, le, .inr alone⟩
    have sound := h.sound.after h.good known right
    have keeps := h.keeps.waits h.sound known some_ alone
    have part : IsPart (s.after (.take number size.val) .waits) number p := by
      refine ⟨hp.first, ?_, hp.number_eq, ?_⟩ <;> simp only [State.after, some_, ite_false]
      · exact hp.last
      · exact has
    apply spec_bind (stops_waiting_spec t p)
    rintro t' ⟨h1, h2, h3, h4, h5⟩
    by_cases is : size ≤ t.limits.small
    · simp only [is, ite_true, spec_ok, Answer.shown]
      refine ⟨right, ⟨h1.trans h.limits, h.good, sound, ?_⟩, part⟩
      simp only [small_iff.1 is, ite_true] at keeps
      simpa [h2, h3, h5, hp.number_eq] using keeps
    · have large : ¬ size.val ≤ l.shown.small := fun e => is (small_iff.2 e)
      simp only [is, ite_false, spec_ok, Answer.shown]
      refine ⟨right, ⟨h1.trans h.limits, h.good, sound, ?_⟩, part⟩
      simp only [large, ite_false] at keeps
      simpa [h2, h3, h4, hp.number_eq] using keeps
  apply spec_bind (Pₘ := fun w : Std.U64 =>
    w.val = if size.val ≤ l.shown.small then t.small_waits.val else t.large_waits.val)
  · by_cases is : size ≤ t.limits.small
    · simp [is, small_iff.1 is]
    · have large : ¬ size.val ≤ l.shown.small := fun e => is (small_iff.2 e)
      simp [is, large]
  intro w hw
  rw [← hw] at alone_iff
  by_cases somebody : w = 0#u64
  · have : ¬ (w.val ≠ 0 ∧ w.val ≠ number) := by simp [somebody]
    simp only [somebody, bne_self_eq_false, Bool.false_eq_true, ite_false]
    exact waits (by rwa [alone_iff])
  · have pos : w.val ≠ 0 := by scalar_tac
    simp only [bne_iff_ne, ne_eq, somebody, not_false_eq_true, ite_true]
    by_cases mine : w = p.number
    · have : ¬ (w.val ≠ 0 ∧ w.val ≠ number) := by simp [mine, hp.number_eq]
      simp only [mine, not_true_eq_false, ite_false]
      exact waits (by rwa [alone_iff])
    · have other : w.val ≠ number := by rw [← hp.number_eq]; scalar_tac
      simp only [mine, not_false_eq_true, ite_true, spec_ok, Answer.shown]
      exact ⟨⟨full, le, some_, alone_iff.2 ⟨pos, other⟩⟩, h, hp⟩

/-- Each answer of `take` is right, and the books and the part are right after it. -/
theorem take_spec (h : Shows l t s) (hp : IsPart s number p) (size : Std.U64) :
    t.take p size ⦃ x => s.allows l.shown (.take number size.val) x.1.shown ∧
      Shows l x.2.1 (s.after (.take number size.val) x.1.shown) ∧
      IsPart (s.after (.take number size.val) x.1.shown) number x.2.2 ⦄ := by
  unfold Books.take
  have has := hp.has_eq
  have sum := State.sum_eq hp.last
  have all := h.keeps.has_eq
  have small_iff : size ≤ t.limits.small ↔ size.val ≤ l.shown.small := by rw [h.limits]; exact Iff.rfl
  -- What both ways to more room come to.
  have taken (right : s.fits l.shown number size.val) :
      (do
        let (self1, part1) ← Books.now_has t p size
        ok (Answer.Taken, self1, part1) : Result (Answer × Books × Part)) ⦃ x =>
      s.allows l.shown (.take number size.val) x.1.shown ∧
      Shows l x.2.1 (s.after (.take number size.val) x.1.shown) ∧
      IsPart (s.after (.take number size.val) x.1.shown) number x.2.2 ⦄ := by
    apply spec_bind (now_has_spec h hp size right)
    rintro ⟨t', p'⟩ ⟨h1, h2⟩
    simp only [uncurry_apply_pair, spec_ok, Answer.shown]
    exact ⟨right, h1, h2⟩
  by_cases less : size ≤ p.has
  · simp only [less, ite_true]
    exact taken (.inl (by rw [← has]; scalar_tac))
  have more : s.has number < size.val := by rw [← has]; scalar_tac
  simp only [less, ite_false]
  by_cases never : size > t.limits.part
  · simp only [never, ite_true, spec_ok, Answer.shown]
    have never : l.part.val < size.val := by rw [h.limits] at never; scalar_tac
    exact ⟨⟨more, never⟩, h, hp⟩
  have le : size.val ≤ l.part.val := by rw [h.limits] at never; scalar_tac
  simp only [never, ite_false]
  apply spec_bind (Pₘ := fun x : Std.U64 => x.val = State.limitFor l.shown size.val)
  · unfold State.limitFor
    by_cases is : size ≤ t.limits.small
    · simp only [is, small_iff.1 is, ite_true, spec_ok]; rw [h.limits]; rfl
    · have large : ¬ size.val ≤ l.shown.small := fun e => is (small_iff.2 e)
      simp only [is, large, ite_false, spec_ok]; rw [h.limits]; rfl
  intro limit hlimit
  apply spec_bind (UScalar.sub_spec (x := t.has) (y := p.has) (by scalar_tac))
  rintro others ⟨hothers, -⟩
  have hothers : others.val = s.others number := by omega
  have full_or (no : ¬ s.others number + size.val ≤ State.limitFor l.shown size.val) :
      ¬ s.fits l.shown number size.val := by
    rintro (h | ⟨_, h⟩)
    · omega
    · exact no h
  by_cases under : others ≤ limit
  · have under' : others.val ≤ limit.val := under
    simp only [under, ite_true]
    apply spec_bind (UScalar.sub_spec (x := limit) (y := others) under')
    rintro i ⟨hi, -⟩
    by_cases enough : size ≤ i
    · have enough' : size.val ≤ i.val := enough
      simp only [enough, ite_true]
      exact taken (.inr ⟨le, by omega⟩)
    · have : i.val < size.val := Nat.lt_of_not_le enough
      simp only [enough, ite_false]
      exact no_room_spec h hp size (full_or (by omega)) le
  · have : limit.val < others.val := Nat.lt_of_not_le under
    simp only [under, ite_false]
    exact no_room_spec h hp size (full_or (by omega)) le

end bitmagnet_memory_budget
