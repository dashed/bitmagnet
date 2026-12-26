module
public import MetadataRules.Spec
/-! The specification of a lookup allows one way for it to go, whatever the peers have, and only one. -/

@[expose] public section

namespace MetadataRules

/-- Every gift has an end, and only one. -/
theorem Gift.has_one_end (g : Gift) : ∃! e, g.Ends e := by
  cases g with
  | nothing | tooMuch | unreadable => exact ⟨_, rfl, fun _ h => h⟩
  | metadata m =>
    obtain ⟨e, h⟩ := m.has_an_end
    exact ⟨e, h, fun _ h' => Metadata.has_one_end h' h⟩

/-- The first one of a list that has a property. -/
theorem first_of {peers : List Gift} (h : ∃ g ∈ peers, g.HasTheHash) : ∃ before gift after,
    peers = before ++ gift :: after ∧ (∀ g ∈ before, ¬ g.HasTheHash) ∧ gift.HasTheHash := by
  induction peers with
  | nil => simp at h
  | cons g rest ih =>
    by_cases has : g.HasTheHash
    · exact ⟨[], g, rest, rfl, by simp, has⟩
    · obtain ⟨before, gift, after, e, without, it⟩ := ih (by simpa [has] using h)
      exact ⟨g :: before, gift, after, by rw [e]; rfl, by simpa [has] using without, it⟩

/-- Whatever the peers have, there is one way for a lookup to go. -/
theorem looks_somehow (peers : List Gift) : ∃ asked close, Looks peers asked close := by
  by_cases some_ : ∃ g ∈ peers, g.HasTheHash
  · obtain ⟨before, gift, after, e, without, has⟩ := first_of some_
    obtain ⟨x, h, _⟩ := gift.has_one_end
    exact ⟨_, .settled x, before, gift, after, e, without, has, h, rfl⟩
  · have none_ : ∀ g ∈ peers, ¬ g.HasTheHash := fun g hg has => some_ ⟨g, hg, has⟩
    by_cases much : .tooMuch ∈ peers
    · exact ⟨_, .noRoom, none_, much, rfl⟩
    · exact ⟨_, .nobody, none_, much, rfl⟩

/-- There is no second one. -/
theorem looks_one_way {peers : List Gift} {asked asked' : List Nat} {close close' : Close}
    (h : Looks peers asked close) (h' : Looks peers asked' close') : asked = asked' ∧ close = close' := by
  have no {g : Gift} {before after : List Gift} (e : peers = before ++ g :: after)
      (none_ : ∀ g ∈ peers, ¬ g.HasTheHash) (has : g.HasTheHash) : False := none_ g (by rw [e]; simp) has
  cases close <;> cases close'
  case settled.settled e e' =>
    obtain ⟨b, g, a, q, w, has, x, rfl⟩ := h
    obtain ⟨b', g', a', q', w', has', x', rfl⟩ := h'
    have same : b = b' ∧ g = g' := by
      rw [q] at q'
      clear q
      induction b generalizing b' with
      | nil =>
        cases b' with
        | nil => simp_all
        | cons y _ => simp only [List.nil_append, List.cons_append, List.cons.injEq] at q'
                      exact absurd (q'.1 ▸ has) (w' y (by simp))
      | cons y b ih =>
        cases b' with
        | nil => simp only [List.nil_append, List.cons_append, List.cons.injEq] at q'
                 exact absurd (q'.1 ▸ has') (w y (by simp))
        | cons z b' =>
          simp only [List.cons_append, List.cons.injEq] at q'
          obtain ⟨rfl, rfl⟩ := ih (fun g hg => w g (by simp [hg])) b' q'.2 (fun g hg => w' g (by simp [hg]))
          exact ⟨by rw [q'.1], rfl⟩
    obtain ⟨rfl, rfl⟩ := same
    exact ⟨rfl, by rw [g.has_one_end.unique x x']⟩
  case nobody.nobody => exact ⟨h.2.2.trans h'.2.2.symm, rfl⟩
  case noRoom.noRoom => exact ⟨h.2.2.trans h'.2.2.symm, rfl⟩
  case nobody.noRoom => exact absurd h'.2.1 h.2.1
  case noRoom.nobody => exact absurd h.2.1 h'.2.1
  case settled.nobody | settled.noRoom => obtain ⟨_, _, _, q, _, has, _⟩ := h; exact (no q h'.1 has).elim
  case nobody.settled | noRoom.settled => obtain ⟨_, _, _, q, _, has, _⟩ := h'; exact (no q h.1 has).elim

end MetadataRules
