module
public import QueryIds.Spec
/-! What follows for the queries of `Spec.lean`, whoever answers as it says. -/

@[expose] public section

namespace Bitmagnet.Queries

variable {Node Way : Type}

@[simp] theorem Query.isOpen_iff {q : Query Node Way} : q.isOpen = true ↔ q.ended = none := by
  simp [Query.isOpen, Option.isNone_iff_eq_none]

theorem Query.keepsId_open {q : Query Node Way} (h : q.isOpen = true) (now : Nat) : q.keepsId now := by
  simp only [isOpen_iff] at h; simp [keepsId, h]

/-- What holds for the queries after every history. -/
structure Log.Sound (last : Nat) (l : Log Node Way) : Prop where
  numbers : ∀ i (h : i < l.length), l[i].number + i + 1 = l.length
  ids : ∀ q ∈ l, q.id ≤ last
  /-- Whoever is open is the last one that got its ID. -/
  open_is_latest : ∀ q ∈ l, q.isOpen = true → l.latest q.id = some q

namespace Log

variable {last : Nat} {l : Log Node Way}

theorem sound_nil : Sound last ([] : Log Node Way) :=
  ⟨fun i h => absurd h (Nat.not_lt_zero i), by simp, by simp⟩

theorem latest_mem {id : Nat} {q : Query Node Way} (h : l.latest id = some q) : q ∈ l ∧ q.id = id := by
  refine ⟨List.mem_of_find?_eq_some h, ?_⟩
  simpa using List.find?_some h

theorem latest_cons (q : Query Node Way) (id : Nat) :
    latest (q :: l) id = if q.id = id then some q else l.latest id := by
  simp only [latest, List.find?_cons]
  by_cases h : q.id = id <;> simp [h]

/-- If only one ever has the number, whoever has it is the same. -/
theorem Sound.number_inj (h : Sound last l) {p q : Query Node Way} (hp : p ∈ l) (hq : q ∈ l)
    (e : p.number = q.number) : p = q := by
  obtain ⟨i, hi, rfl⟩ := List.mem_iff_getElem.1 hp
  obtain ⟨j, hj, rfl⟩ := List.mem_iff_getElem.1 hq
  have h1 := h.numbers i hi
  have h2 := h.numbers j hj
  have : i = j := by omega
  subst this; rfl

theorem Sound.number_lt (h : Sound last l) {q : Query Node Way} (hq : q ∈ l) : q.number < l.length := by
  obtain ⟨i, hi, rfl⟩ := List.mem_iff_getElem.1 hq
  have := h.numbers i hi; omega

theorem Sound.openOne_iff (h : Sound last l) {n : Nat} {q : Query Node Way} :
    l.openOne n = some q ↔ q ∈ l ∧ q.number = n ∧ q.isOpen = true := by
  constructor
  · intro e
    have h1 := List.mem_of_find?_eq_some e
    have h2 := List.find?_some e
    simp only [decide_eq_true_eq] at h2
    exact ⟨h1, h2⟩
  · rintro ⟨h1, h2, h3⟩
    cases e : l.openOne n with
    | none =>
      have := (List.find?_eq_none.1 e) q h1
      simp [h2, h3] at this
    | some p =>
      have p1 := List.mem_of_find?_eq_some e
      have p2 := List.find?_some e
      simp only [decide_eq_true_eq] at p2
      rw [h.number_inj p1 h1 (p2.1.trans h2.symm)]

/-- **An ID belongs to one open query at most.** -/
theorem Sound.one_open (h : Sound last l) {p q : Query Node Way} (hp : p ∈ l) (hq : q ∈ l)
    (op : p.isOpen = true) (oq : q.isOpen = true) (e : p.id = q.id) : p = q := by
  have h1 := h.open_is_latest p hp op
  have h2 := h.open_is_latest q hq oq
  rw [e, h2] at h1
  exact (Option.some.inj h1).symm

section Change

/-- A change that leaves number and ID of each query as they are. -/
theorem latest_map (f : Query Node Way → Query Node Way) (hf : ∀ q, (f q).id = q.id) (id : Nat) :
    latest (l.map f) id = (l.latest id).map f := by
  induction l with
  | nil => rfl
  | cons q l ih => simp only [List.map_cons, latest_cons, hf, ih]; split <;> rfl

theorem Sound.map (h : Sound last l) (f : Query Node Way → Query Node Way) (h1 : ∀ q, (f q).number = q.number)
    (h2 : ∀ q, (f q).id = q.id) (h3 : ∀ q, (f q).isOpen = true → q.isOpen = true) :
    Sound last (l.map f) := by
  refine ⟨fun i hi => ?_, ?_, ?_⟩
  · have hi' : i < l.length := by simpa using hi
    simp only [List.getElem_map, h1, List.length_map]
    exact h.numbers i hi'
  · simp only [List.mem_map]
    rintro _ ⟨q, hq, rfl⟩
    rw [h2]; exact h.ids q hq
  · simp only [List.mem_map]
    rintro _ ⟨q, hq, rfl⟩ ho
    rw [latest_map f h2, h2, h.open_is_latest q hq (h3 q ho)]; rfl

end Change

variable [DecidableEq Node]

theorem Sound.after (h : Sound last l) {c : Call Node Way} {r : Reply Node Way} (ha : l.allows last c r) :
    Sound last (l.after c r) := by
  cases c with
  | «open» now node way first =>
    cases r <;> try exact h
    rename_i id
    obtain ⟨h1, h2, _⟩ := ha
    refine ⟨fun i hi => ?_, ?_, ?_⟩
    · cases i with
      | zero => simp [Log.after]
      | succ i =>
        have hi' : i < l.length := by simpa [Log.after] using hi
        have := h.numbers i hi'
        simp only [Log.after, List.getElem_cons_succ, List.length_cons]; omega
    · simp only [Log.after, List.mem_cons]
      rintro q (rfl | hq)
      · exact h1
      · exact h.ids q hq
    · simp only [Log.after, List.mem_cons]
      rintro q (rfl | hq) ho
      · simp [latest_cons]
      · have hl := h.open_is_latest q hq ho
        have : ¬ id = q.id := by
          rintro rfl
          exact h2 ⟨q, hl, q.keepsId_open ho now⟩
        simp only [latest_cons, this, ite_false, hl]
  | answer now id node =>
    cases r <;> try exact h
    refine h.map _ (fun q => ?_) (fun q => ?_) (fun q => ?_) <;> split <;> simp_all [Query.isOpen]
  | finish number rest =>
    cases r <;> try exact h
    refine h.map _ (fun q => ?_) (fun q => ?_) (fun q => ?_) <;> split <;> simp_all [Query.isOpen]

theorem Sound.afterAll {cs : List (Call Node Way)} {rs : List (Reply Node Way)} (h : Sound last l)
    (ha : l.allowsAll last cs rs) : Sound last (l.afterAll cs rs) := by
  induction cs generalizing l rs with
  | nil => cases rs <;> exact h
  | cons c cs ih =>
    cases rs with
    | nil => exact h
    | cons r rs => exact ih (h.after ha.1) ha.2

end Log

/-! ## Each answer counts once -/

/-- The way that an answer was sent. -/
def Reply.way? : Reply Node Way → Option Way
  | .first way => some way
  | _ => none

namespace Log

/-- The ways to those whose answer has come. -/
def answeredWays (l : Log Node Way) : List Way := (l.filter (·.isAnswered)).map (·.way)

variable {last : Nat} {l : Log Node Way}

theorem answeredWays_cons (q : Query Node Way) (l : Log Node Way) :
    answeredWays (q :: l) = if q.isAnswered then q.way :: answeredWays l else answeredWays l := by
  simp only [answeredWays, List.filter_cons]; split <;> simp

theorem answeredWays_map (f : Query Node Way → Query Node Way) (h1 : ∀ q, (f q).isAnswered = q.isAnswered)
    (h2 : ∀ q, (f q).way = q.way) : answeredWays (l.map f) = answeredWays l := by
  induction l with
  | nil => rfl
  | cons q l ih => simp only [List.map_cons, answeredWays_cons, h1, h2, ih]

theorem Sound.nodup (h : Sound last l) : (l.map (·.number)).Nodup := by
  rw [List.nodup_iff_pairwise_ne, List.pairwise_map, List.pairwise_iff_getElem]
  intro i j hi hj hij e
  have h1 := h.numbers i hi
  have h2 := h.numbers j hj
  omega

theorem answeredWays_set {n : Nat} {q : Query Node Way} (nodup : (l.map (·.number)).Nodup) (hq : q ∈ l)
    (hn : q.number = n) (ha : q.isAnswered = false) :
    (answeredWays (l.map fun p => if p.number = n then { p with isAnswered := true } else p)).Perm
      (q.way :: answeredWays l) := by
  induction l with
  | nil => simp at hq
  | cons p l ih =>
    have np := List.nodup_cons.1 (by simpa using nodup : (p.number :: l.map (·.number)).Nodup)
    by_cases e : p.number = n
    · -- It is the first one, and none of the others.
      have hpq : q = p := by
        rcases List.mem_cons.1 hq with rfl | hq'
        · rfl
        · exact absurd (by rw [e, ← hn]; exact List.mem_map_of_mem hq') np.1
      subst hpq
      have rest : (l.map fun r => if r.number = n then { r with isAnswered := true } else r) = l := by
        refine (List.map_congr_left (g := id) fun r hr => ?_).trans (List.map_id l)
        have : ¬ r.number = n := fun er => np.1 (by rw [e, ← er]; exact List.mem_map_of_mem hr)
        simp [this]
      simp only [List.map_cons, rest, e, ite_true, answeredWays_cons, ha]
      exact List.Perm.refl _
    · have hq' : q ∈ l := by
        rcases List.mem_cons.1 hq with rfl | hq'
        · exact absurd hn e
        · exact hq'
      have := ih np.2 hq'
      simp only [List.map_cons, e, ite_false, answeredWays_cons]
      split
      · exact (this.cons _).trans (List.Perm.swap _ _ _)
      · exact this

variable [DecidableEq Node]

/-- What an answer is told if its way is given out: it is for the open query with this ID, from the node that
was asked, and the first one. -/
theorem meets_first {now id : Nat} {node : Node} {way : Way} (h : l.meets now id node = .first way) :
    ∃ q, l.latest id = some q ∧ q.isOpen = true ∧ q.isAnswered = false ∧ q.node = node ∧ q.way = way := by
  unfold meets at h
  split at h
  · cases h
  · rename_i q hq
    split at h
    · rename_i ho
      split at h
      · cases h
      · split at h
        · cases h
        · refine ⟨q, hq, by simp [ho], by simp_all, by simp_all, by simpa using h⟩
    · cases h
    · split at h <;> cases h

theorem answeredWays_after (h : Sound last l) {c : Call Node Way} {r : Reply Node Way} (ha : l.allows last c r) :
    (answeredWays (l.after c r)).Perm (r.way?.toList ++ answeredWays l) := by
  cases c with
  | «open» now node way first =>
    cases r <;> first | exact absurd ha id | skip
    · simp [Log.after, answeredWays_cons, Reply.way?]
    · simp [Log.after, Reply.way?]
  | answer now id node =>
    cases r with
    | first way =>
      obtain ⟨q, h1, h2, h3, _, rfl⟩ := meets_first (Eq.symm ha)
      obtain ⟨hq, rfl⟩ := latest_mem h1
      have : l.after (.answer now q.id node) (.first q.way) =
          l.map fun p => if p.number = q.number then { p with isAnswered := true } else p := by
        refine List.map_congr_left fun p hp => ?_
        have : (p.id = q.id ∧ p.isOpen = true) ↔ p.number = q.number := by
          constructor
          · rintro ⟨h4, h5⟩; rw [h.one_open hp hq h5 h2 h4]
          · intro e; rw [h.number_inj hp hq e]; exact ⟨rfl, h2⟩
        simp only [this]
      rw [this]
      exact answeredWays_set h.nodup hq rfl h3
    | _ => simp [Log.after, Reply.way?]
  | finish number rest =>
    cases r <;> try simp [Log.after, Reply.way?]
    · -- Only the end of a query says this.
      simp only [allows] at ha; split at ha <;> cases ha
    · rw [answeredWays_map] <;> intro q <;> split <;> rfl

theorem answeredWays_afterAll {cs : List (Call Node Way)} {rs : List (Reply Node Way)} (h : Sound last l)
    (ha : l.allowsAll last cs rs) :
    (answeredWays (l.afterAll cs rs)).Perm (rs.filterMap Reply.way? ++ answeredWays l) := by
  induction cs generalizing l rs with
  | nil => cases rs with
    | nil => simp [Log.afterAll]
    | cons => exact absurd ha id
  | cons c cs ih =>
    cases rs with
    | nil => exact absurd ha id
    | cons r rs =>
      refine (ih (h.after ha.1) ha.2).trans ?_
      refine ((answeredWays_after h ha.1).append_left _).trans ?_
      cases e : r.way? with
      | none => simp [e]
      | some w =>
        simp only [List.filterMap_cons, e, Option.toList_some, List.cons_append, List.nil_append]
        exact List.perm_middle

end Log

end Bitmagnet.Queries
