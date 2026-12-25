module
public import MetadataRules.Spec
/-! The specification of a lookup allows one way for it to go, whatever the peers have, and only one. -/

@[expose] public section

namespace MetadataRules

/-- Every gift has an end, and only one. -/
theorem Gift.has_one_end (g : Gift) : ∃! e, g.Ends e := by
  cases g with
  | nothing | tooMuch | busy | unreadable => exact ⟨_, rfl, fun _ h => h⟩
  | metadata m =>
    obtain ⟨e, h⟩ := m.has_an_end
    exact ⟨e, h, fun _ h' => Metadata.has_one_end h' h⟩

/-- The first one of a list that has a property. -/
theorem first_of {turns : List Turn} (h : ∃ t ∈ turns, t.gift.HasTheHash) : ∃ before turn after,
    turns = before ++ turn :: after ∧ (∀ t ∈ before, ¬ t.gift.HasTheHash) ∧ turn.gift.HasTheHash := by
  induction turns with
  | nil => simp at h
  | cons t rest ih =>
    by_cases has : t.gift.HasTheHash
    · exact ⟨[], t, rest, rfl, by simp, has⟩
    · obtain ⟨before, turn, after, e, without, it⟩ := ih (by simpa [has] using h)
      exact ⟨t :: before, turn, after, by rw [e]; rfl, by simpa [has] using without, it⟩

/-- Whatever comes of the turns, there is one way for a lookup to go. -/
theorem looks_somehow (turns : List Turn) : ∃ had close, Looks turns had close := by
  by_cases some_ : ∃ t ∈ turns, t.gift.HasTheHash
  · obtain ⟨before, turn, after, e, without, has⟩ := first_of some_
    obtain ⟨x, h, _⟩ := turn.gift.has_one_end
    exact ⟨_, .settled x, before, turn, after, e, without, has, h, rfl⟩
  · have none_ : ∀ t ∈ turns, ¬ t.gift.HasTheHash := fun t ht has => some_ ⟨t, ht, has⟩
    by_cases much : ∃ t ∈ turns, t.gift = .tooMuch
    · exact ⟨_, .noRoom, none_, much, rfl⟩
    · have room : ∀ t ∈ turns, t.gift ≠ .tooMuch := fun t ht x => much ⟨t, ht, x⟩
      by_cases busy : ∃ t ∈ turns, t.isSecond ∧ t.gift = .busy
      · exact ⟨_, .busy, fun t ht => ⟨none_ t ht, room t ht⟩, busy, rfl⟩
      · exact ⟨_, .nobody, fun t ht => ⟨none_ t ht, room t ht, fun x => busy ⟨t, ht, x⟩⟩, rfl⟩

/-- Without the hash, the first one that has it can't be in the list. -/
theorem Looks.settled_has {turns had : List Turn} {e : End} (h : Looks turns had (.settled e)) :
    ∃ t ∈ turns, t.gift.HasTheHash := by
  obtain ⟨before, turn, after, q, _, has, _⟩ := h
  exact ⟨turn, by rw [q]; simp, has⟩

/-- The first one with a property is always the same. -/
theorem first_is_one {b b' a a' : List Turn} {t t' : Turn} (q : b ++ t :: a = b' ++ t' :: a')
    (w : ∀ x ∈ b, ¬ x.gift.HasTheHash) (w' : ∀ x ∈ b', ¬ x.gift.HasTheHash) (has : t.gift.HasTheHash)
    (has' : t'.gift.HasTheHash) : b = b' ∧ t = t' := by
  induction b generalizing b' with
  | nil =>
    cases b' with
    | nil => simp_all
    | cons y _ =>
      simp only [List.nil_append, List.cons_append, List.cons.injEq] at q
      exact absurd (q.1 ▸ has) (w' y (by simp))
  | cons y b ih =>
    cases b' with
    | nil =>
      simp only [List.nil_append, List.cons_append, List.cons.injEq] at q
      exact absurd (q.1 ▸ has') (w y (by simp))
    | cons z b' =>
      simp only [List.cons_append, List.cons.injEq] at q
      obtain ⟨rfl, rfl⟩ := ih q.2 (fun x hx => w x (by simp [hx])) (fun x hx => w' x (by simp [hx]))
      exact ⟨by rw [q.1], rfl⟩

/-- There is no second one. -/
theorem looks_one_way {turns had had' : List Turn} {close close' : Close}
    (h : Looks turns had close) (h' : Looks turns had' close') : had = had' ∧ close = close' := by
  have no {e : End} {l : List Turn} (s : Looks turns l (.settled e)) (none_ : ∀ t ∈ turns, ¬ t.gift.HasTheHash) :
      False := by
    obtain ⟨t, ht, has⟩ := s.settled_has
    exact none_ t ht has
  cases close <;> cases close'
  case settled.settled e e' =>
    obtain ⟨b, t, a, q, w, has, x, rfl⟩ := h
    obtain ⟨b', t', a', q', w', has', x', rfl⟩ := h'
    obtain ⟨rfl, rfl⟩ := first_is_one (q ▸ q') w w' has has'
    exact ⟨rfl, by rw [t.gift.has_one_end.unique x x']⟩
  case nobody.nobody => exact ⟨h.2.trans h'.2.symm, rfl⟩
  case noRoom.noRoom => exact ⟨h.2.2.trans h'.2.2.symm, rfl⟩
  case busy.busy => exact ⟨h.2.2.trans h'.2.2.symm, rfl⟩
  case nobody.noRoom => obtain ⟨t, ht, x⟩ := h'.2.1; exact absurd x (h.1 t ht).2.1
  case noRoom.nobody => obtain ⟨t, ht, x⟩ := h.2.1; exact absurd x (h'.1 t ht).2.1
  case nobody.busy => obtain ⟨t, ht, x⟩ := h'.2.1; exact absurd x (h.1 t ht).2.2
  case busy.nobody => obtain ⟨t, ht, x⟩ := h.2.1; exact absurd x (h'.1 t ht).2.2
  case noRoom.busy => obtain ⟨t, ht, x⟩ := h.2.1; exact absurd x (h'.1 t ht).2
  case busy.noRoom => obtain ⟨t, ht, x⟩ := h'.2.1; exact absurd x (h.1 t ht).2
  case settled.nobody => exact (no h fun t ht => (h'.1 t ht).1).elim
  case settled.noRoom => exact (no h h'.1).elim
  case settled.busy => exact (no h fun t ht => (h'.1 t ht).1).elim
  case nobody.settled => exact (no h' fun t ht => (h.1 t ht).1).elim
  case noRoom.settled => exact (no h' h.1).elim
  case busy.settled => exact (no h' fun t ht => (h.1 t ht).1).elim

end MetadataRules
