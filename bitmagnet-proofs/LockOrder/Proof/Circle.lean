module
public import LockOrder.Spec
/-! Along a chain of programs that wait for each other, what they ask for comes later and later. -/

@[expose] public section

namespace LockOrder

variable {Kind Key P : Type} {before : Kind → Kind → Prop} {less : Key → Key → Prop}

/-- The order of all locks: by kind, and within one kind by key. -/
def Lock.Before (before : Kind → Kind → Prop) (less : Key → Key → Prop) (a b : Lock Kind Key) : Prop :=
  before a.kind b.kind ∨ a.kind = b.kind ∧ less a.key b.key

theorem Strict.locks (kinds : Strict before) (keys : Strict less) :
    Strict (Lock.Before before less) where
  irrefl a h := h.elim (kinds.irrefl _) fun h => keys.irrefl _ h.2
  trans := by
    rintro a b c (h | ⟨h, h'⟩) (i | ⟨i, i'⟩)
    · exact .inl (kinds.trans h i)
    · exact .inl (i ▸ h)
    · exact .inl (h ▸ i)
    · exact .inr ⟨h.trans i, keys.trans h' i'⟩

/-- What is true of a program after any number of steps. -/
structure Program.InOrder (before : Kind → Kind → Prop) (less : Key → Key → Prop) (p : Program Kind Key) :
    Prop where
  /-- Nothing that it holds comes after its place. -/
  held : ∀ l ∈ p.held, ∃ here, p.place = some here ∧ l.UpTo before here
  asks : ∀ l ∈ p.asks, p.place = some l.kind
  sorted : p.asks.Pairwise (Lock.Before before less)
  /-- All that it will ask for comes after all that it holds. -/
  later : ∀ l ∈ p.asks, ∀ h ∈ p.held, h.Before before less l

theorem Step.inOrder (kinds : Strict before) {p p' : Program Kind Key} (h : p.InOrder before less)
    (step : Step before less p p') : p'.InOrder before less := by
  cases step with
  | ask idle later sorted =>
    refine ⟨fun l hl => ?_, fun l hl => ?_, ?_, fun l hl a ha => ?_⟩
    · obtain ⟨here, h1, h2⟩ := h.held l hl
      refine ⟨_, rfl, .inr ?_⟩
      rcases h2 with h2 | h2
      · exact h2 ▸ later _ h1
      · exact kinds.trans h2 (later _ h1)
    · obtain ⟨_, _, rfl⟩ := List.mem_map.1 hl; rfl
    · exact List.pairwise_map.2 (sorted.imp fun h => .inr ⟨rfl, h⟩)
    · obtain ⟨_, _, rfl⟩ := List.mem_map.1 hl
      obtain ⟨here, h1, h2⟩ := h.held a ha
      rcases h2 with h2 | h2
      · exact .inl (h2 ▸ later _ h1)
      · exact .inl (kinds.trans h2 (later _ h1))
  | get asks =>
    have sorted := asks ▸ h.sorted
    refine ⟨fun a ha => ?_, fun a ha => h.asks a (asks ▸ .tail _ ha), (List.pairwise_cons.1 sorted).2,
      fun a ha b hb => ?_⟩
    · rcases List.mem_cons.1 ha with rfl | ha
      · exact ⟨_, h.asks _ (asks ▸ .head _), .inl rfl⟩
      · exact h.held a ha
    · rcases List.mem_cons.1 hb with rfl | hb
      · exact (List.pairwise_cons.1 sorted).1 a ha
      · exact h.later a (asks ▸ .tail _ ha) b hb
  | leaveOut asks =>
    exact ⟨h.held, fun a ha => h.asks a (asks ▸ .tail _ ha), (List.pairwise_cons.1 (asks ▸ h.sorted)).2,
      fun a ha => h.later a (asks ▸ .tail _ ha)⟩
  | take idle forward counts =>
    refine ⟨fun a ha => ?_, fun a ha => ?_, ?_, fun a ha => ?_⟩
    · rcases List.mem_cons.1 ha with rfl | ha
      · exact ⟨_, rfl, counts⟩
      · obtain ⟨here, h1, h2⟩ := h.held a ha
        refine ⟨_, rfl, ?_⟩
        rcases forward _ h1 with rfl | h3
        · exact h2
        · rcases h2 with h2 | h2
          · exact .inr (h2 ▸ h3)
          · exact .inr (kinds.trans h2 h3)
    · simp [idle] at ha
    · simp [idle]
    · simp [idle] at ha
  | giveUp fewer counts =>
    exact ⟨counts, fun _ h => (nomatch h), .nil, fun _ h => (nomatch h)⟩

theorem Reachable.inOrder (kinds : Strict before) {s : P → Program Kind Key} (h : Reachable before less s) (p : P) :
    (s p).InOrder before less := by
  induction h generalizing p with
  | start => exact ⟨fun _ h => (nomatch h), fun _ h => (nomatch h), .nil, fun _ h => (nomatch h)⟩
  | step q _ one others ih =>
    by_cases hp : p = q
    · exact hp ▸ one.inOrder kinds (ih q)
    · exact others p hp ▸ ih p

variable {queue : Lock Kind Key → P → Nat} {s : P → Program Kind Key} {p q : P}

theorem mem_of_next {p : Program Kind Key} {l : Lock Kind Key} (h : p.next = some l) : l ∈ p.asks :=
  List.mem_of_mem_head? h

/-- If `p` waits for `q`, and `q` asks for something too, that comes later. Or it is the same, and `q` is ahead. -/
theorem Waits.later (h : ∀ p, (s p).InOrder before less) (w : Waits queue s p q) :
    ∃ l, (s p).next = some l ∧ ∀ m, (s q).next = some m →
      l.Before before less m ∨ l = m ∧ queue l q < queue l p := by
  obtain ⟨l, h1, h2⟩ := w
  refine ⟨l, h1, fun m hm => ?_⟩
  rcases h2 with h2 | ⟨h2, h3⟩
  · exact .inl ((h q).later m (mem_of_next hm) l h2)
  · exact .inr ⟨Option.some.inj (h2.symm.trans hm), h3⟩

theorem chain_later (kinds : Strict before) (keys : Strict less) (h : ∀ p, (s p).InOrder before less)
    (chain : Relation.TransGen (Waits queue s) p q) :
    ∃ l, (s p).next = some l ∧ ∀ m, (s q).next = some m →
      l.Before before less m ∨ l = m ∧ queue l q < queue l p := by
  induction chain with
  | single w => exact w.later h
  | tail _ w ih =>
    obtain ⟨l, h1, ih⟩ := ih
    obtain ⟨m, h2, w⟩ := w.later h
    refine ⟨l, h1, fun n hn => ?_⟩
    rcases ih m h2 with a | ⟨rfl, a⟩ <;> rcases w n hn with b | ⟨rfl, b⟩
    · exact .inl ((kinds.locks keys).trans a b)
    · exact .inl a
    · exact .inl b
    · exact .inr ⟨rfl, Nat.lt_trans b a⟩

/-- Nobody is in a circle. -/
theorem Reachable.no_circle (kinds : Strict before) (keys : Strict less) (h : Reachable before less s) :
    ¬InACircle queue s p := by
  intro circle
  obtain ⟨l, h1, h2⟩ := chain_later kinds keys (fun p => h.inOrder kinds p) circle
  rcases h2 l h1 with h | ⟨_, h⟩
  · exact (kinds.locks keys).irrefl l h
  · exact Nat.lt_irrefl _ h

end LockOrder
