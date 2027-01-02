module
public import JobPlan.Spec
public import Mathlib.Data.List.Nodup
/-! What follows from the specification alone: nothing is lost, splits end, and what is fine goes through. -/

@[expose] public section

namespace Bitmagnet.JobPlan

variable {Hash : Type} [DecidableEq Hash]

/-! ## Where a torrent is -/

/-- Where `x` is in a list, or the list's length if it isn't there. -/
def indexOf (l : List Hash) (x : Hash) : Nat := l.idxOf x

theorem indexOf_absent {l : List Hash} {x : Hash} (h : x ∉ l) : indexOf l x = l.length :=
  List.idxOf_eq_length h

theorem indexOf_lt {l : List Hash} {x : Hash} : indexOf l x < l.length ↔ x ∈ l := List.idxOf_lt_length_iff

theorem indexOf_snoc_old {l : List Hash} {x : Hash} (h : x ∈ l) (y : Hash) :
    indexOf (l ++ [y]) x = indexOf l x := List.idxOf_append_of_mem h

theorem indexOf_snoc_new {l : List Hash} {x : Hash} (h : x ∉ l) : indexOf (l ++ [x]) x = l.length := by
  rw [indexOf, List.idxOf_append_of_notMem h, List.idxOf_cons_self, Nat.add_zero]

theorem indexOf_getElem {l : List Hash} (h : l.Nodup) {i : Nat} (hi : i < l.length) : indexOf l l[i] = i :=
  h.idxOf_getElem i hi

theorem getElem_indexOf {l : List Hash} {x : Hash} (h : indexOf l x < l.length) : l[indexOf l x] = x :=
  List.getElem_idxOf h

/-- The first place of `x` is its index. -/
theorem indexOf_first {l : List Hash} {x : Hash} {i : Nat} (hi : i < l.length) (here : l[i] = x)
    (before : x ∉ l.take i) : indexOf l x = i := by
  have split_ : l = l.take i ++ x :: l.drop (i + 1) := by
    rw [← here, ← List.drop_eq_getElem_cons hi, List.take_append_drop]
  rw [indexOf, split_, List.idxOf_append_of_notMem before, List.idxOf_cons_self, List.length_take]
  omega

/-! ## Each torrent once -/

omit [DecidableEq Hash] in
/-- What holds for a list still holds with one more at its end. -/
theorem from_the_end {P : List Hash → Prop} (none_ : P []) (more : ∀ l x, P l → P (l ++ [x])) (l : List Hash) :
    P l := by
  rw [← l.reverse_reverse]
  induction l.reverse with
  | nil => exact none_
  | cons x l ih => rw [List.reverse_cons]; exact more _ _ ih

theorem torrents_snoc (l : List Hash) (x : Hash) :
    torrents (l ++ [x]) = if x ∈ l then torrents l else torrents l ++ [x] := by
  unfold torrents
  rw [List.eraseDups_append]
  by_cases h : x ∈ l <;> simp [h, List.removeAll, List.eraseDups_cons]

theorem mem_torrents {l : List Hash} {x : Hash} : x ∈ torrents l ↔ x ∈ l := List.mem_eraseDups

theorem nodup_torrents (l : List Hash) : (torrents l).Nodup := by
  induction l using from_the_end with
  | none_ => simp [torrents]
  | more l x ih =>
    rw [torrents_snoc]
    split
    · exact ih
    · rename_i h
      rw [List.nodup_append]
      refine ⟨ih, by simp, ?_⟩
      rintro a ha b hb rfl
      exact h (by simpa [mem_torrents, List.mem_singleton.1 hb] using ha)

theorem torrents_eq_nil {l : List Hash} : torrents l = [] ↔ l = [] := by
  constructor
  · intro h
    apply List.eq_nil_iff_forall_not_mem.2
    intro x hx
    rw [← mem_torrents, h] at hx
    simp at hx
  · rintro rfl; rfl

theorem length_torrents_le (l : List Hash) : (torrents l).length ≤ l.length := by
  induction l using from_the_end with
  | none_ => simp [torrents]
  | more l x ih =>
    rw [torrents_snoc]; split <;> simp <;> omega

/-- A list without repeats is its own list of torrents. -/
theorem torrents_of_nodup {l : List Hash} (h : l.Nodup) : torrents l = l := by
  induction l using from_the_end with
  | none_ => rfl
  | more l x ih =>
    rw [List.nodup_append] at h
    have hx : x ∉ l := fun hx => h.2.2 x hx x (by simp) rfl
    rw [torrents_snoc, ite_eq_right hx, ih h.1]

/-! ## Every plan accounts for the whole job -/

variable {named : List Hash}

theorem mem_zip_map {α β : Type} {l : List α} {f : α → β} {x : α × β} (h : x ∈ l.zip (l.map f)) :
    x.1 ∈ l ∧ x.2 = f x.1 := by
  induction l with
  | nil => simp at h
  | cons a l ih =>
    simp only [List.map_cons, List.zip_cons_cons, List.mem_cons] at h
    rcases h with rfl | h
    · simp
    · exact ⟨List.mem_cons_of_mem _ (ih h).1, (ih h).2⟩

omit [DecidableEq Hash] in
theorem accounts_of {v : Verdict Hash} {f : Hash → Fate}
    (holds : ∀ h ∈ named, (Plan.mk v (named.map f)).Holds h (f h))
    (children : ∀ c ∈ v.children, c.torrents ≠ [] ∧ c.torrents.Nodup ∧ ∀ h ∈ c.torrents, h ∈ named) :
    (Plan.mk v (named.map f)).Accounts named where
  one_each := by simp
  holds x hx := by
    obtain ⟨h1, h2⟩ := mem_zip_map hx
    rw [h2]; exact holds _ h1
  children := children

omit [DecidableEq Hash] in
theorem whole_again : (whole named .again .inParent).Accounts named :=
  accounts_of (fun _ _ => .inl rfl) (by simp [Verdict.children])

omit [DecidableEq Hash] in
theorem whole_leave : (whole named .leave .inParent).Accounts named :=
  accounts_of (fun _ _ => .inr rfl) (by simp [Verdict.children])

omit [DecidableEq Hash] in
theorem whole_failed : (whole named .failed .failedForGood).Accounts named :=
  accounts_of (fun _ _ => rfl) (by simp [Verdict.children])

/-- What is picked from the torrents is there once, and is in the job. -/
theorem picked_ok (p : Hash → Bool) :
    ((torrents named).filter p).Nodup ∧ ∀ h ∈ (torrents named).filter p, h ∈ named :=
  ⟨(nodup_torrents named).filter _, fun _ h => mem_torrents.1 (List.mem_filter.1 h).1⟩

theorem afterWrite_accounts (seen : Hash → Seen) : (afterWrite named seen).Accounts named := by
  unfold afterWrite
  split
  · exact whole_again
  dsimp only
  -- The torrents that failed, and those that had changed.
  generalize hF : ((torrents named).filter fun h => seen h = .missing) ++
    (torrents named).filter (fun h => seen h = .failed) = F
  generalize hC : ((torrents named).filter fun h => seen h = .changed) = C
  have inF (h : Hash) : h ∈ F ↔ h ∈ named ∧ (seen h).hasFailed := by
    rw [← hF]
    simp only [List.mem_append, List.mem_filter, mem_torrents, decide_eq_true_eq]
    cases seen h <;> simp [Seen.hasFailed]
  have inC (h : Hash) : h ∈ C ↔ h ∈ named ∧ seen h = .changed := by
    rw [← hC]; simp [mem_torrents]
  have nodupF : F.Nodup := by
    rw [← hF, List.nodup_append]
    refine ⟨(picked_ok _).1, (picked_ok _).1, ?_⟩
    rintro a ha b hb rfl
    simp only [List.mem_filter, decide_eq_true_eq] at ha hb
    rw [ha.2] at hb; simp at hb
  have nodupC : C.Nodup := by rw [← hC]; exact (picked_ok _).1
  have hasF : (∃ h ∈ named, (seen h).hasFailed) ↔ F ≠ [] := by
    constructor
    · rintro ⟨h, hh⟩; exact List.ne_nil_of_mem ((inF h).2 hh)
    · intro h; obtain ⟨x, hx⟩ := List.exists_mem_of_ne_nil F h; exact ⟨x, (inF x).1 hx⟩
  simp only [hasF]
  refine accounts_of ?_ ?_
  · intro h hh
    have f := inF h
    have c := inC h
    simp only [hh, true_and] at f c
    -- Where the two children are.
    have two (i : Nat) : (∃ x, (children [⟨.failed, F⟩, ⟨.changed, C⟩])[i]? = some x ∧ h ∈ x.torrents) ↔
        (h ∈ F ∧ i = 0) ∨ (h ∈ C ∧ i = if F ≠ [] then 1 else 0) := by
      by_cases eF : F = []
      · by_cases eC : C = []
        · subst eF eC; simp [children]
        · have : children [⟨.failed, F⟩, ⟨.changed, C⟩] = [⟨.changed, C⟩] := by simp [children, eF, eC]
          rw [this]; subst eF
          rcases i with _ | i <;> simp
      · by_cases eC : C = []
        · have : children [⟨.failed, F⟩, ⟨.changed, C⟩] = [⟨.failed, F⟩] := by simp [children, eF, eC]
          rw [this]; subst eC
          rcases i with _ | i <;> simp
        · have : children [⟨.failed, F⟩, ⟨.changed, C⟩] = [⟨.failed, F⟩, ⟨.changed, C⟩] := by
            simp [children, eF, eC]
          rw [this]
          rcases i with _ | _ | i <;> simp [eF]
    have none_ (nF : h ∉ F) (nC : h ∉ C) :
        ∀ x ∈ children [⟨.failed, F⟩, ⟨.changed, C⟩], h ∉ x.torrents := by
      simp only [children, List.mem_filter, List.mem_cons, List.not_mem_nil, or_false]
      rintro x ⟨rfl | rfl, _⟩
      · exact nF
      · exact nC
    cases hs : seen h <;> rw [hs] at f c <;>
      simp only [Seen.hasFailed, Bool.false_eq_true, reduceCtorEq, iff_true, iff_false] at f c
    · exact ⟨⟨_, rfl⟩, none_ f c⟩
    · exact ⟨⟨_, rfl⟩, none_ f c⟩
    · exact ⟨⟨_, rfl⟩, none_ f c⟩
    · intro i; rw [Verdict.children, two]; simp [f, c]
    · intro i; rw [Verdict.children, two]; simp [f, c]
    · intro i; rw [Verdict.children, two]; simp [f, c]
  · simp only [Verdict.children, children, List.mem_filter, List.mem_cons, List.not_mem_nil, or_false]
    rintro c ⟨rfl | rfl, h⟩
    · exact ⟨by simpa using h, nodupF, fun h hh => ((inF h).1 hh).1⟩
    · exact ⟨by simpa using h, nodupC, fun h hh => ((inC h).1 hh).1⟩

theorem oneByOne_accounts : (oneByOne named).Accounts named := by
  unfold oneByOne
  split
  · exact whole_failed
  refine accounts_of ?_ ?_
  · intro h hh i
    have mem := mem_torrents.2 hh
    simp only [Verdict.children, List.getElem?_map]
    constructor
    · rintro ⟨c, hc, hm⟩
      simp only [Option.map_eq_some_iff] at hc
      obtain ⟨a, ha, rfl⟩ := hc
      obtain rfl : h = a := by simpa using hm
      obtain ⟨hi, rfl⟩ := List.getElem?_eq_some_iff.1 ha
      exact (List.Nodup.idxOf_getElem (nodup_torrents named) i hi).symm
    · rintro rfl
      exact ⟨⟨.single, [h]⟩, by simp [List.getElem?_idxOf mem], by simp⟩
  · simp only [Verdict.children, List.mem_map]
    rintro c ⟨h, hh, rfl⟩
    simpa using mem_torrents.1 hh

theorem without_accounts (refused : Hash → Bool) : (without named refused).Accounts named := by
  unfold without
  split
  · exact oneByOne_accounts
  split
  · exact whole_failed
  rename_i some_ rest
  refine accounts_of ?_ ?_
  · intro h hh i
    have mem := mem_torrents.2 hh
    cases hr : refused h <;> rcases i with _ | _ | i <;>
      simp [Verdict.children, List.mem_filter, mem, hr]
  · simp only [Verdict.children, List.mem_cons, List.not_mem_nil, or_false]
    simp only [not_forall, Bool.not_eq_false, Bool.not_eq_true] at some_ rest
    rintro c (rfl | rfl)
    · obtain ⟨h, hh, hr⟩ := some_
      exact ⟨List.ne_nil_of_mem (List.mem_filter.2 ⟨mem_torrents.2 hh, hr⟩), picked_ok _⟩
    · obtain ⟨h, hh, hr⟩ := rest
      exact ⟨List.ne_nil_of_mem (List.mem_filter.2 ⟨mem_torrents.2 hh, by simp [hr]⟩), picked_ok _⟩

theorem stopped_accounts (sole : Bool) (stop : Stop Hash) : (stopped named sole stop).Accounts named := by
  unfold stopped
  split
  · exact whole_again
  · exact whole_again
  · exact whole_leave
  split
  · split
    · exact whole_failed
    · exact without_accounts _
    · exact oneByOne_accounts
  · exact whole_leave

/-! ## Splits end -/

/-- Each child of a split has fewer torrents than the job, and there are at least two. -/
def Splits (p : Plan Hash) (named : List Hash) : Prop :=
  ∀ cs, p.verdict = .done cs →
    2 ≤ cs.length ∧ (∀ c ∈ cs, c.torrents.length < (torrents named).length) ∧
    (cs.flatMap Child.torrents).Perm (torrents named)

theorem oneByOne_splits : Splits (oneByOne named) named := by
  unfold oneByOne
  split
  · intro cs h; simp [whole] at h
  rename_i two
  intro cs h
  simp only [Verdict.done.injEq] at h
  subst h
  refine ⟨by simpa using two, ?_, ?_⟩
  · simp only [List.mem_map]
    rintro c ⟨_, _, rfl⟩
    simp; omega
  · simp [List.flatMap_map]

theorem without_splits (refused : Hash → Bool) : Splits (without named refused) named := by
  unfold without
  split
  · exact oneByOne_splits
  split
  · intro cs h; simp [whole] at h
  rename_i some_ rest
  intro cs h
  simp only [Verdict.done.injEq] at h
  subst h
  simp only [not_forall, Bool.not_eq_false, Bool.not_eq_true] at some_ rest
  have perm := List.filter_append_perm refused (torrents named)
  refine ⟨by simp, ?_, by simpa using perm⟩
  have sum := perm.length_eq
  rw [List.length_append] at sum
  obtain ⟨a, ha, hr⟩ := some_
  obtain ⟨b, hb, hs⟩ := rest
  have pa := List.length_pos_of_mem (List.mem_filter.2 ⟨mem_torrents.2 ha, hr⟩)
  have pb : 0 < ((torrents named).filter fun h => !refused h).length :=
    List.length_pos_of_mem (List.mem_filter.2 ⟨mem_torrents.2 hb, by simp [hs]⟩)
  simp only [List.mem_cons, List.not_mem_nil, or_false]
  rintro c (rfl | rfl) <;> simp only <;> omega

theorem stopped_splits (sole : Bool) (stop : Stop Hash) : Splits (stopped named sole stop) named := by
  have no (v : Verdict Hash) (f : Fate) (h : ∀ cs, v ≠ .done cs) : Splits (whole named v f) named :=
    fun cs hc => absurd hc (h cs)
  unfold stopped
  split
  · exact no _ _ (by simp)
  · exact no _ _ (by simp)
  · exact no _ _ (by simp)
  split
  · split
    · exact no _ _ (by simp)
    · exact without_splits _
    · exact oneByOne_splits
  · exact no _ _ (by simp)

/-! ## After a write -/

/-- Only the child for torrents that had changed can be as large as the job. -/
theorem afterWrite_smaller (seen : Hash → Seen) :
    ∀ c ∈ (afterWrite named seen).verdict.children, c.why ≠ .changed →
      c.torrents.length < (torrents named).length := by
  unfold afterWrite
  split
  · simp [whole, Verdict.children]
  rename_i some_
  simp only [Verdict.children, children, List.mem_filter, List.mem_cons, List.not_mem_nil, or_false]
  rintro c ⟨rfl | rfl, h⟩ why
  swap
  · simp at why
  simp only at h ⊢
  -- One of them has not failed.
  have : ∃ h ∈ torrents named, ¬ (seen h).hasFailed := by
    by_contra no
    simp only [not_exists, not_and, not_not, mem_torrents] at no
    refine some_ ⟨?_, no⟩
    rintro rfl
    simp [torrents] at h
  obtain ⟨x, hx, hs⟩ := this
  rw [List.length_append]
  have sum (l : List Hash) : (l.filter fun h => seen h = .missing).length +
      (l.filter fun h => seen h = .failed).length + (l.filter fun h => !(seen h).hasFailed).length = l.length := by
    induction l with
    | nil => rfl
    | cons h l ih =>
      cases hs : seen h <;> simp only [List.filter_cons, hs, Seen.hasFailed] <;> simp <;>
        simp only [Seen.hasFailed] at ih <;> omega
  have all := sum (torrents named)
  have one := List.length_pos_of_mem (List.mem_filter.2 ⟨hx, by simpa using hs⟩ :
    x ∈ (torrents named).filter fun h => !(seen h).hasFailed)
  omega

/-! ## Order preservation, coalescing by identity, and single-identity jobs -/

/-- If every name in a job is the same hash, there is at most one distinct torrent. -/
theorem torrents_length_le_one_of_const {a : Hash} (same : ∀ h ∈ named, h = a) :
    (torrents named).length ≤ 1 := by
  have nodup := nodup_torrents named
  match ht : torrents named with
  | [] => simp
  | [_] => simp
  | x :: y :: rest =>
    have hx : x = a := same x (mem_torrents.1 (by simp [ht]))
    have hy : y = a := same y (mem_torrents.1 (by simp [ht]))
    rw [ht, List.nodup_cons] at nodup
    exact absurd (by simp [hx, hy]) nodup.1

theorem oneByOne_child_sublist :
    ∀ c ∈ (oneByOne named).verdict.children, c.torrents.Sublist (torrents named) := by
  unfold oneByOne
  split
  · simp [whole, Verdict.children]
  · simp only [Verdict.children, List.mem_map]
    rintro c ⟨h, hh, rfl⟩
    exact List.singleton_sublist.2 hh

theorem oneByOne_children_flatMap (two : ¬ (torrents named).length < 2) :
    ((oneByOne named).verdict.children.flatMap Child.torrents) = torrents named := by
  unfold oneByOne
  rw [ite_eq_right two]
  simp [Verdict.children, List.flatMap_map]

theorem without_child_sublist (refused : Hash → Bool) :
    ∀ c ∈ (without named refused).verdict.children, c.torrents.Sublist (torrents named) := by
  unfold without
  split
  · exact oneByOne_child_sublist
  split
  · simp [whole, Verdict.children]
  · simp only [Verdict.children, List.mem_cons, List.not_mem_nil, or_false]
    rintro c (rfl | rfl)
    · exact List.filter_sublist
    · exact List.filter_sublist

theorem stopped_child_sublist (sole : Bool) (stop : Stop Hash) :
    ∀ c ∈ (stopped named sole stop).verdict.children, c.torrents.Sublist (torrents named) := by
  unfold stopped
  split
  · simp [whole, Verdict.children]
  · simp [whole, Verdict.children]
  · simp [whole, Verdict.children]
  split
  · split
    · simp [whole, Verdict.children]
    · exact without_child_sublist _
    · exact oneByOne_child_sublist
  · simp [whole, Verdict.children]

omit [DecidableEq Hash] in
/-- Duplicate occurrences of the same hash receive the exact same fate whenever fates are mapped by hash. -/
theorem map_same_hash_same_fate {f : Hash → Fate} {i j : Nat}
    (hi : i < named.length) (hj : j < named.length) (same : named[i] = named[j]) :
    (named.map f)[i]? = (named.map f)[j]? := by
  rw [List.getElem?_map, List.getElem?_map, List.getElem?_eq_getElem hi, List.getElem?_eq_getElem hj, same]

theorem afterWrite_same_hash_same_fate (seen : Hash → Seen) {i j : Nat}
    (hi : i < named.length) (hj : j < named.length) (same : named[i] = named[j]) :
    (afterWrite named seen).fates[i]? = (afterWrite named seen).fates[j]? := by
  unfold afterWrite whole
  split
  · exact map_same_hash_same_fate hi hj same
  · exact map_same_hash_same_fate hi hj same

theorem stopped_same_hash_same_fate (sole : Bool) (stop : Stop Hash) {i j : Nat}
    (hi : i < named.length) (hj : j < named.length) (same : named[i] = named[j]) :
    (stopped named sole stop).fates[i]? = (stopped named sole stop).fates[j]? := by
  unfold stopped without oneByOne whole
  repeat' split
  all_goals exact map_same_hash_same_fate hi hj same

end Bitmagnet.JobPlan
