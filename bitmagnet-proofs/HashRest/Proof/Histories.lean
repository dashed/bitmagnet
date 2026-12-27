module
public import HashRest.Proof.Bucket
import Mathlib.Data.Fintype.Card
/-! What a bucket has after any number of lookups. -/

@[expose] public section

namespace HashRest

/-- The bucket after these lookups, which was free at first and has `n` places. -/
inductive Run (n : Nat) : List Lookup → List Place → Prop
  | start : Run n [] (List.replicate n none)
  | step {past : List Lookup} {b b' : List Place} {l : Lookup} :
      Run n past b → Step b l b' → Run n (past ++ [l]) b'

variable {n p now : Nat} {past : List Lookup} {b b' : List Place} {l : Lookup} {e : Entry} {k : Option Entry}

theorem Run.length (r : Run n past b) : b.length = n := by
  induction r with
  | start => simp
  | step _ s ih => rw [s.length, ih]

theorem free_says (n p : Nat) : Says (List.replicate n none) p none := by
  intro i e hi
  simp [List.getElem?_replicate] at hi

theorem Run.unique (r : Run n past b) : Unique b := by
  induction r with
  | start => intro i _ p e _ hi _; exact absurd hi (free_says n p i e)
  | step _ s ih => exact s.unique ih

/-- What is remembered after a lookup was there before, or this lookup is the reason. -/
theorem after_cases {mayRest : Bool} {ended : End} (h : after mayRest now k ended = some e) :
    (k = some e ∧ ended ≠ .found) ∨
      (ended.isReason ∧ now < e.over ∧ e.over ≤ now + 360 ∧ (failuresOf k ≤ 4 → e.failures ≤ 4)) := by
  have long (f : Nat) : 0 < restAfter f ∧ restAfter f ≤ 360 := by
    unfold restAfter; split <;> omega
  have := long (failuresOf k)
  cases ended <;> simp only [after] at h
  · simp at h
  all_goals first
    | exact .inl ⟨h, by simp⟩
    | split at h
      · exact .inl ⟨h, by simp⟩
      · obtain rfl := Option.some.inj h
        refine .inr ⟨rfl, ?_⟩
        simp only
        omega

/-- A lookup of this hash is why it rests for so long, and no later one has found it. -/
def HasReason (past : List Lookup) (p : Nat) (e : Entry) : Prop :=
  ∃ before l later, past = before ++ l :: later ∧ l.print = p ∧ l.ended.isReason ∧ e.over ≤ l.minute + 360 ∧
    ∀ m ∈ later, m.print = p → m.ended ≠ .found

theorem HasReason.goes_on (h : HasReason past p e) (l : Lookup) (still : l.print = p → l.ended ≠ .found) :
    HasReason (past ++ [l]) p e := by
  obtain ⟨before, m, later, rfl, h1, h2, h3, h4⟩ := h
  refine ⟨before, m, later ++ [l], by simp, h1, h2, h3, fun q hq => ?_⟩
  simp only [List.mem_append, List.mem_singleton] at hq
  rcases hq with hq | rfl
  · exact h4 q hq
  · exact still

theorem Run.reason (r : Run n past b) (h : Says b p (some e)) : HasReason past p e ∧ e.failures ≤ 4 := by
  induction r generalizing p e with
  | start => obtain ⟨i, hi⟩ := h; exact absurd hi (free_says n p i e)
  | @step past b b' l r s ih =>
    by_cases same : p = l.print
    · subst same
      obtain ⟨k, hk⟩ := says_exists b l.print
      have now' := (s.own r.unique hk).same (s.unique r.unique) h
      rcases after_cases now' with ⟨rfl, still⟩ | ⟨reason, _, over, few⟩
      · exact ⟨(ih hk).1.goes_on l fun _ => still, (ih hk).2⟩
      · refine ⟨⟨past, l, [], by simp, rfl, reason, over, by simp⟩, few ?_⟩
        cases k with
        | none => simp [failuresOf]
        | some f => exact (ih hk).2
    · obtain ⟨k, hk⟩ := says_exists b p
      rcases s.others r.unique same hk with h' | ⟨h', _⟩
      · obtain rfl := h'.same (s.unique r.unique) h
        exact ⟨(ih hk).1.goes_on l fun h => absurd h.symm same, (ih hk).2⟩
      · exact absurd (h'.same (s.unique r.unique) h) (by simp)

theorem HasReason.mem (h : HasReason past p e) : p ∈ (past.map (·.print)).toFinset := by
  obtain ⟨before, l, later, rfl, rfl, _⟩ := h
  simp

theorem remembered_append (p : Nat) (past : List Lookup) (l : Lookup) : remembered p (past ++ [l]) =
    if l.print = p then after l.mayRest l.minute (remembered p past) l.ended else remembered p past := by
  simp [remembered]

/-- As long as there is a place for each hash, nothing is forgotten. -/
theorem Run.exact (r : Run n past b) (room : hashes past ≤ n) (p : Nat) : Says b p (remembered p past) := by
  induction r generalizing p with
  | start => exact free_says n p
  | @step past b b' l r s ih =>
    have fewer : hashes past ≤ hashes (past ++ [l]) := by
      refine Finset.card_le_card fun x hx => ?_
      simp only [List.map_append, List.toFinset_append, Finset.mem_union]
      exact .inl hx
    have ih := ih (fewer.trans room)
    rw [remembered_append]
    split
    · rename_i same
      subst same
      exact s.own r.unique (ih _)
    · rename_i other
      rcases s.others r.unique (fun h => other h.symm) (ih p) with h | ⟨_, unknown, e, _, all⟩
      · exact h
      · exfalso
        -- Each of the `n` places has another hash, and none of them is that of `l`.
        have used (i : Fin n) : ∃ (q : Nat) (f : Entry), b[i.val]? = some (some (q, f)) := by
          have lt : i.val < b.length := by rw [r.length]; exact i.isLt
          obtain ⟨q, f, h, _⟩ := all i.val b[i.val] (List.getElem?_eq_getElem lt)
          exact ⟨q, f, by rw [List.getElem?_eq_getElem lt, h]⟩
        choose print entry has using used
        have others : (Finset.univ.image print) ⊆ ((past ++ [l]).map (·.print)).toFinset.erase l.print := by
          intro q hq
          obtain ⟨i, _, rfl⟩ := Finset.mem_image.1 hq
          have mem := (r.reason (p := print i) (e := entry i) ⟨i.val, has i⟩).1.mem
          refine Finset.mem_erase.2 ⟨fun same => ?_, ?_⟩
          · exact unknown i.val (entry i) (by rw [has i, same])
          · simp only [List.map_append, List.toFinset_append, Finset.mem_union]
            exact .inl mem
        have distinct : Function.Injective print := by
          intro i j same
          have hj := has j
          rw [← same] at hj
          exact Fin.ext (r.unique i.val j.val _ _ _ (has i) hj)
        have card := Finset.card_le_card others
        rw [Finset.card_image_of_injective _ distinct, Finset.card_univ, Fintype.card_fin,
          Finset.card_erase_of_mem (by simp)] at card
        have : 0 < ((past ++ [l]).map (·.print)).toFinset.card := Finset.card_pos.2 ⟨l.print, by simp⟩
        unfold hashes at room
        omega

end HashRest
