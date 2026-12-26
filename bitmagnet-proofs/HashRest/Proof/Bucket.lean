module
public import HashRest.Spec
/-! A bucket as a list of places, and what the end of a lookup does to it. -/

@[expose] public section

namespace HashRest

/-- A free place, or a hash with what is remembered of it. -/
abbrev Place := Option (Nat × Entry)

/-- Each hash has at most one place. -/
def Unique (b : List Place) : Prop :=
  ∀ (i j p : Nat) (e f : Entry), b[i]? = some (some (p, e)) → b[j]? = some (some (p, f)) → i = j

/-- What the bucket has about a hash. -/
def Says (b : List Place) (p : Nat) : Option Entry → Prop
  | some e => ∃ i : Nat, b[i]? = some (some (p, e))
  | none => ∀ (i : Nat) e, b[i]? ≠ some (some (p, e))

/-- A free place goes first, and then the one whose rest is over first. -/
def goesBefore : Place → Place → Bool
  | _, none => false
  | none, some _ => true
  | some a, some b => a.2.over < b.2.over

def GoesFirst (b : List Place) (r : Nat) : Prop :=
  ∃ first, b[r]? = some first ∧ ∀ (i : Nat) other, b[i]? = some other → goesBefore other first = false

/-- What the end of a lookup makes of a bucket. -/
inductive Step (b : List Place) (l : Lookup) : List Place → Prop
  | unknown (h : Says b l.print none) (h' : after l.mayRest l.minute none l.ended = none) : Step b l b
  | known {i : Nat} {e : Entry} (h : b[i]? = some (some (l.print, e))) :
      Step b l (b.set i ((after l.mayRest l.minute (some e) l.ended).map (l.print, ·)))
  | new {r : Nat} {e : Entry} (h : Says b l.print none) (h' : after l.mayRest l.minute none l.ended = some e)
      (first : GoesFirst b r) : Step b l (b.set r (some (l.print, e)))

variable {b b' : List Place} {l : Lookup} {p : Nat} {k k' : Option Entry}

theorem Says.same (u : Unique b) (h : Says b p k) (h' : Says b p k') : k = k' := by
  match k, k', h, h' with
  | none, none, _, _ => rfl
  | none, some e, h, ⟨i, hi⟩ => exact absurd hi (h i e)
  | some e, none, ⟨i, hi⟩, h => exact absurd hi (h i e)
  | some e, some f, ⟨i, hi⟩, ⟨j, hj⟩ =>
    obtain rfl := u i j p e f hi hj
    rw [hi] at hj
    simpa using hj

theorem says_exists (b : List Place) (p : Nat) : ∃ k, Says b p k := by
  by_cases h : ∃ e, ∃ i : Nat, b[i]? = some (some (p, e))
  · obtain ⟨e, h⟩ := h; exact ⟨some e, h⟩
  · exact ⟨none, fun i e hi => h ⟨e, i, hi⟩⟩

theorem get_set (b : List Place) (i j : Nat) (x : Place) (h : i < b.length) :
    (b.set i x)[j]? = if i = j then some x else b[j]? := by
  by_cases same : i = j
  · subst same; simp [h]
  · simp [same]

theorem lt_of_get {i : Nat} {x : Place} (h : b[i]? = some x) : i < b.length := (List.getElem?_eq_some_iff.1 h).1

theorem Step.length (s : Step b l b') : b'.length = b.length := by cases s <;> simp

theorem Step.unique (u : Unique b) (s : Step b l b') : Unique b' := by
  cases s with
  | unknown => exact u
  | @known i e h =>
    intro x y p f g hx hy
    rw [get_set _ _ _ _ (lt_of_get h)] at hx hy
    have own (z : Nat) (f : Entry) (hz : b[z]? = some (some (l.print, f))) : i = z := u i z _ _ _ h hz
    split at hx <;> split at hy
    · omega
    · simp only [Option.some.injEq, Option.map_eq_some_iff, Prod.mk.injEq] at hx
      obtain ⟨_, _, rfl, _⟩ := hx
      exact absurd (own y g hy) (by assumption)
    · simp only [Option.some.injEq, Option.map_eq_some_iff, Prod.mk.injEq] at hy
      obtain ⟨_, _, rfl, _⟩ := hy
      exact absurd (own x f hx) (by assumption)
    · exact u x y p f g hx hy
  | @new r e h _ first =>
    obtain ⟨x, hr, _⟩ := first
    intro x y p f g hx hy
    rw [get_set _ _ _ _ (lt_of_get hr)] at hx hy
    split at hx <;> split at hy
    · omega
    · simp only [Option.some.injEq, Prod.mk.injEq] at hx
      obtain ⟨rfl, _⟩ := hx
      exact absurd hy (h y g)
    · simp only [Option.some.injEq, Prod.mk.injEq] at hy
      obtain ⟨rfl, _⟩ := hy
      exact absurd hx (h x f)
    · exact u x y p f g hx hy

/-- Of its own hash the bucket then has what the specification says. -/
theorem Step.own (u : Unique b) (s : Step b l b') (h : Says b l.print k) :
    Says b' l.print (after l.mayRest l.minute k l.ended) := by
  cases s with
  | unknown none' same => rw [h.same u none', same]; exact none'
  | @known i e at' =>
    rw [h.same u (k' := some e) ⟨i, at'⟩]
    cases hk : after l.mayRest l.minute (some e) l.ended with
    | none =>
      intro j f hj
      rw [get_set _ _ _ _ (lt_of_get at')] at hj
      split at hj
      · simp at hj
      · exact absurd (u i j _ _ _ at' hj) (by assumption)
    | some f => exact ⟨i, by rw [get_set _ _ _ _ (lt_of_get at')]; simp⟩
  | @new r e none' some' first =>
    obtain ⟨x, hr, _⟩ := first
    rw [h.same u none', some']
    exact ⟨r, by rw [get_set _ _ _ _ (lt_of_get hr)]; simp⟩

/-- Of another hash it has what it had. Or no place was free, and this one's rest was over first. -/
theorem Step.others (u : Unique b) (s : Step b l b') (other : p ≠ l.print) (h : Says b p k) :
    Says b' p k ∨ Says b' p none ∧ Says b l.print none ∧
      ∃ e, k = some e ∧ ∀ (i : Nat) x, b[i]? = some x → ∃ (q : Nat) (f : Entry), x = some (q, f) ∧ e.over ≤ f.over := by
  have keeps {r : Nat} {x : Place} (hr : b[r]? = some x) (y : Option Entry) (gone : ∀ e, x ≠ some (p, e)) :
      Says (b.set r (y.map (l.print, ·))) p k := by
    match k, h with
    | none, h =>
      intro j f hj
      rw [get_set _ _ _ _ (lt_of_get hr)] at hj
      split at hj
      · simp only [Option.some.injEq, Option.map_eq_some_iff, Prod.mk.injEq] at hj
        obtain ⟨_, _, same, _⟩ := hj
        exact other same.symm
      · exact h j f hj
    | some e, ⟨j, hj⟩ =>
      refine ⟨j, ?_⟩
      rw [get_set _ _ _ _ (lt_of_get hr)]
      split
      · subst_vars
        rw [hr] at hj
        exact absurd (Option.some.inj hj) (gone e)
      · exact hj
  cases s with
  | unknown => exact .inl h
  | @known i e at' => exact .inl (keeps at' _ fun f same => other (by simp at same; exact same.1.symm))
  | @new r e none' some' first =>
    obtain ⟨x, hr, least⟩ := first
    by_cases gone : ∃ e, x = some (p, e)
    · obtain ⟨f, rfl⟩ := gone
      match k, h with
      | none, h => exact absurd hr (h r f)
      | some g, ⟨j, hj⟩ =>
        by_cases same : r = j
        · subst same
          rw [hr] at hj
          simp only [Option.some.injEq, Prod.mk.injEq, true_and] at hj
          subst hj
          refine .inr ⟨fun j g hj => ?_, none', f, rfl, fun i x hx => ?_⟩
          · rw [get_set _ _ _ _ (lt_of_get hr)] at hj
            split at hj
            · simp only [Option.some.injEq, Prod.mk.injEq] at hj
              exact other hj.1.symm
            · exact absurd (u r j _ _ _ hr hj) (by assumption)
          · have := least i x hx
            match x with
            | none => simp [goesBefore] at this
            | some (q, g) => exact ⟨q, g, rfl, by simpa [goesBefore] using this⟩
        · exact .inl ⟨j, by rw [get_set _ _ _ _ (lt_of_get hr)]; simp [same, hj]⟩
    · exact .inl (keeps hr (some e) fun f same => gone ⟨f, same⟩)

end HashRest
