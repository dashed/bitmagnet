module
public import Triage.Spec
public import Mathlib.Data.List.Perm.Basic
public import Mathlib.Data.List.Induction
import Mathlib.Order.Basic
/-! Lemmas about the specification alone. -/

@[expose] public section

namespace Triage

variable {Hash : Type}

/-! ## A hash becomes one thing -/

/-- What a row lacks of the counts, as a function. -/
def Row.lacksOfCounts (rules : Rules) (row : Row Hash) : Option Lacks :=
  if row.hasCounts then
    match row.countedAt with
    | none => some .newCounts
    | some moment => if moment < rules.oldBefore then some .newCounts else none
  else some .counts

/-- What it lacks of the files. -/
def Row.lacksOfFiles (rules : Rules) (row : Row Hash) : Option Lacks :=
  match row.files, row.numberOfFiles with
  | .nothing, _ => some .files
  | .single, _ => none
  | .several, none => some .numberOfFiles
  | .several, some _ => none
  | .tooMany, none => some .numberOfFiles
  | .tooMany, some n => if n ≤ rules.filesSaved then some .savedFiles else none

/-- What becomes of a hash, as a function. -/
def what (rules : Rules) (row : Option (Row Hash)) (underOther : Bool) : Becomes :=
  match row with
  | none => if underOther then .knownOtherName else .goesOn .torrent
  | some row => match row.lacksOfFiles rules with
    | some lacks => .goesOn lacks
    | none => match row.lacksOfCounts rules with
      | some lacks => .goesOn lacks
      | none => .known

theorem Row.lacksOfFiles_eq_none {rules : Rules} {row : Row Hash} :
    row.lacksOfFiles rules = none ↔ row.HasFiles rules := by
  rcases row with ⟨_, files, number, _, _⟩
  cases files <;> cases number <;> simp [lacksOfFiles, HasFiles]

theorem Row.lacksOfCounts_eq_none {rules : Rules} {row : Row Hash} :
    row.lacksOfCounts rules = none ↔ row.HasNewCounts rules := by
  rcases row with ⟨_, _, _, has, at_⟩
  cases has <;> cases at_ <;> simp [lacksOfCounts, HasNewCounts]

theorem Row.lacksOfFiles_eq_some {rules : Rules} {row : Row Hash} {lacks : Lacks} :
    row.lacksOfFiles rules = some lacks ↔ lacks.NeedsAPeer ∧ row.Is rules lacks := by
  rcases row with ⟨_, files, number, _, _⟩
  cases files <;> cases number <;> cases lacks <;> simp [lacksOfFiles, Is, Lacks.NeedsAPeer]

theorem Row.lacksOfCounts_eq_some {rules : Rules} {row : Row Hash} {lacks : Lacks} (has : row.HasFiles rules) :
    row.lacksOfCounts rules = some lacks ↔ ¬ lacks.NeedsAPeer ∧ row.Is rules lacks := by
  have files : row.files ≠ .nothing := by intro h; simp [HasFiles, h] at has
  by_cases counts : row.hasCounts = true
  · by_cases new : row.HasNewCounts rules
    · have := lacksOfCounts_eq_none.2 new
      cases lacks <;> simp [Is, Lacks.NeedsAPeer, this, counts, new, files]
    · have some' : row.lacksOfCounts rules = some .newCounts := by
        have ne := mt lacksOfCounts_eq_none.1 new
        rcases row with ⟨_, _, _, _, at_⟩
        cases at_ with
        | none => simp_all [lacksOfCounts]
        | some moment =>
          by_cases old : moment < rules.oldBefore
          · simp_all [lacksOfCounts]
          · simp_all [lacksOfCounts]
      cases lacks <;> simp [Is, Lacks.NeedsAPeer, some', counts, new, files, has]
  · have : row.lacksOfCounts rules = some .counts := by simp [lacksOfCounts, counts]
    cases lacks <;> simp [Is, Lacks.NeedsAPeer, this, counts, files, has]

/-- Nothing but what the function says fits, and that does. -/
theorem fits_iff {rules : Rules} {row : Option (Row Hash)} {underOther : Bool} {becomes : Becomes} :
    Fits rules row (underOther = true) becomes ↔ becomes = what rules row underOther := by
  cases row with
  | none => cases underOther <;> cases becomes <;> simp [Fits, what]
  | some row =>
    by_cases files : row.HasFiles rules
    · have none' := Row.lacksOfFiles_eq_none.2 files
      by_cases counts : row.HasNewCounts rules
      · have none'' := Row.lacksOfCounts_eq_none.2 counts
        cases becomes with
        | goesOn lacks =>
          have h1 := (Row.lacksOfFiles_eq_some (rules := rules) (row := row) (lacks := lacks))
          have h2 := (Row.lacksOfCounts_eq_some (lacks := lacks) files)
          rw [none'] at h1; rw [none''] at h2
          simp only [reduceCtorEq, false_iff, not_and] at h1 h2
          have : ¬ row.Is rules lacks := by by_cases n : lacks.NeedsAPeer; exacts [h1 n, h2 n]
          simp [Fits, what, none', none'', this]
        | known => simp [Fits, what, none', none'', files, counts]
        | knownOtherName => simp [Fits, what, none', none'']
      · obtain ⟨found, eq⟩ := Option.ne_none_iff_exists'.1 (mt Row.lacksOfCounts_eq_none.1 counts)
        cases becomes with
        | goesOn lacks =>
          have h1 := (Row.lacksOfFiles_eq_some (rules := rules) (row := row) (lacks := lacks))
          have h2 := (Row.lacksOfCounts_eq_some (lacks := lacks) files)
          rw [none'] at h1; rw [eq] at h2
          simp only [reduceCtorEq, false_iff, not_and] at h1
          simp only [Fits, what, none', eq, Becomes.goesOn.injEq]
          constructor
          · intro h
            have : ¬ lacks.NeedsAPeer := fun n => h1 n h
            exact (Option.some.inj (h2.2 ⟨this, h⟩)).symm
          · rintro rfl; exact (h2.1 rfl).2
        | known => simp [Fits, what, none', eq, counts]
        | knownOtherName => simp [Fits, what, none', eq]
    · obtain ⟨found, eq⟩ := Option.ne_none_iff_exists'.1 (mt Row.lacksOfFiles_eq_none.1 files)
      cases becomes with
      | goesOn lacks =>
        have h1 := (Row.lacksOfFiles_eq_some (rules := rules) (row := row) (lacks := lacks))
        rw [eq] at h1
        simp only [Fits, what, eq, Becomes.goesOn.injEq]
        constructor
        · intro h
          have : lacks.NeedsAPeer := by
            by_contra n
            cases lacks <;> simp_all [Row.Is, Lacks.NeedsAPeer]
          exact (Option.some.inj (h1.2 ⟨this, h⟩)).symm
        · rintro rfl; exact (h1.1 rfl).2
      | known => simp [Fits, what, eq, files]
      | knownOtherName => simp [Fits, what, eq]

/-! ## The hashes of a batch, each once -/

variable [DecidableEq Hash]

theorem mem_firsts {batch : List Hash} {hash : Hash} {place : Nat} :
    (hash, place) ∈ firsts batch ↔ batch[place]? = some hash ∧ hash ∉ batch.take place := by
  simp [firsts, List.mem_zipIdx_iff_getElem?]

theorem firsts_concat (batch : List Hash) (hash : Hash) :
    firsts (batch ++ [hash]) = firsts batch ++ if hash ∈ batch then [] else [(hash, batch.length)] := by
  unfold firsts
  rw [List.zipIdx_append, List.filter_append]
  congr 1
  · refine List.filter_congr fun ⟨h, p⟩ mem => ?_
    have lt : p < batch.length := by
      have := List.mem_zipIdx mem
      simpa using this.2.1
    simp only [List.take_append_of_le_length (Nat.le_of_lt lt)]
  · by_cases mem : hash ∈ batch <;> simp [mem]

theorem hashes_of_firsts {batch : List Hash} {hash : Hash} :
    hash ∈ (firsts batch).map (·.1) ↔ hash ∈ batch := by
  induction batch using List.reverseRecOn with
  | nil => simp [firsts]
  | append_singleton batch last ih =>
    rw [firsts_concat, List.map_append, List.mem_append, ih]
    by_cases mem : last ∈ batch
    · simp only [mem, ite_true, List.map_nil, List.not_mem_nil, or_false, List.mem_append, List.mem_singleton]
      constructor
      · exact Or.inl
      · rintro (h | rfl); exacts [h, mem]
    · simp [mem]

theorem firsts_nodup (batch : List Hash) : ((firsts batch).map (·.1)).Nodup := by
  induction batch using List.reverseRecOn with
  | nil => simp [firsts]
  | append_singleton batch last ih =>
    rw [firsts_concat, List.map_append]
    by_cases mem : last ∈ batch
    · simpa [mem] using ih
    · refine List.Nodup.append ih (by simp [mem]) ?_
      simp only [mem, ite_false, List.map_cons, List.map_nil, List.disjoint_singleton]
      exact fun h => mem (hashes_of_firsts.1 h)

/-- They come in the order of the batch. -/
theorem firsts_in_order (batch : List Hash) : ((firsts batch).map (·.2)).Pairwise (· < ·) := by
  have all : (batch.zipIdx.map (·.2)).Pairwise (· < ·) := by
    rw [List.zipIdx_map_snd]; simpa using List.pairwise_lt_range' (s := 0) (n := batch.length)
  exact all.sublist (List.filter_sublist.map _)

theorem firsts_length_le (batch : List Hash) : (firsts batch).length ≤ batch.length := by
  simpa [firsts] using List.length_filter_le (fun (hash, place) => decide (hash ∉ batch.take place)) batch.zipIdx

/-! ## What the database has of a hash -/

theorem rowOf_nil (hash : Hash) : rowOf [] hash = none := rfl

theorem rowOf_concat (rows : List (Row Hash)) (row : Row Hash) (hash : Hash) :
    rowOf (rows ++ [row]) hash = if row.hash = hash then some row else rowOf rows hash := by
  by_cases eq : row.hash = hash <;> simp [rowOf, List.filter_append, eq]

theorem rowOf_eq_none {rows : List (Row Hash)} {hash : Hash} :
    rowOf rows hash = none ↔ ∀ row ∈ rows, row.hash ≠ hash := by
  simp [rowOf]

/-- The order of the rows doesn't matter, if there is one for a hash. -/
theorem rowOf_perm {rows others : List (Row Hash)} (perm : rows.Perm others) (one : (rows.map (·.hash)).Nodup)
    (hash : Hash) : rowOf rows hash = rowOf others hash := by
  have few : (rows.filter (·.hash = hash)).length ≤ 1 := by
    have nodup : ((rows.filter (·.hash = hash)).map (·.hash)).Nodup := one.sublist (List.filter_sublist.map _)
    have same : (rows.filter (·.hash = hash)).map (·.hash) =
        List.replicate (rows.filter (·.hash = hash)).length hash := by
      refine List.eq_replicate_iff.2 ⟨by simp, fun h mem => ?_⟩
      obtain ⟨row, kept, rfl⟩ := List.mem_map.1 mem
      simpa using (List.mem_filter.1 kept).2
    rw [same, List.nodup_replicate] at nodup
    exact nodup
  have perm' := perm.filter (·.hash = hash)
  unfold rowOf
  match eq : rows.filter (·.hash = hash) with
  | [] => rw [eq] at perm'; rw [eq, ← perm'.nil_eq]
  | [row] => rw [eq] at perm'; rw [eq, ← List.singleton_perm.1 perm']
  | _ :: _ :: _ => simp [eq] at few

/-- Rows of other hashes don't matter. -/
theorem rowOf_filter {rows : List (Row Hash)} {keep : Row Hash → Bool} {hash : Hash}
    (kept : ∀ row ∈ rows, row.hash = hash → keep row = true) :
    rowOf (rows.filter keep) hash = rowOf rows hash := by
  unfold rowOf
  rw [List.filter_filter]
  congr 1
  refine List.filter_congr fun row mem => ?_
  by_cases eq : row.hash = hash <;> simp [eq, kept row mem]

end Triage
