module
public import Triage.Translated
public import Triage.Proof.Lists
/-! What each function of the translated code does, in the words of the specification. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP

namespace bitmagnet_triage

abbrev RawHash := Array U8 20#usize

/-! ## How the code writes what the specification talks about -/

def Files.read : Files → Triage.Files
  | .Nothing => .nothing
  | .Single => .single
  | .Several => .several
  | .TooMany => .tooMany

def Row.read (row : Row) : Triage.Row RawHash where
  hash := row.hash
  files := row.files.read
  numberOfFiles := row.number_of_files.map (·.val)
  hasCounts := row.has_counts
  countedAt := row.counted_at.map (·.val)

def Rules.read (rules : Rules) : Triage.Rules where
  filesSaved := rules.files_saved.val
  oldBefore := rules.old_before.val

def Lacks.read : Lacks → Triage.Lacks
  | .Torrent => .torrent
  | .Files => .files
  | .NumberOfFiles => .numberOfFiles
  | .SavedFiles => .savedFiles
  | .Counts => .counts
  | .NewCounts => .newCounts

def Becomes.read : Becomes → Triage.Becomes
  | .GoesOn lacks => .goesOn lacks.read
  | .Known => .known
  | .KnownOtherName => .knownOtherName

def Placed.read (placed : Placed) : RawHash × Nat := (placed.hash, placed.place.val)

def rowsOf (rows : Slice Row) : List (Triage.Row RawHash) := rows.val.map Row.read

/-- The hashes that a batch holds, with their places. -/
def Batch.read (batch : Batch) : List (RawHash × Nat) := batch.firsts.val.map Placed.read

def Allowed.read (allowed : Allowed) : List (RawHash × Nat) := allowed.hashes.val.map Placed.read

/-! ## Small steps -/

/-- `==` on two hashes. -/
theorem same_spec (a b : RawHash) :
    core.array.equality.PartialEqArray.eq core.cmp.PartialEqU8 a b ⦃ e => e = decide (a = b) ⦄ := by
  have h := core.slice.cmp.PartialEqSlice.eq_homo_spec core.cmp.PartialEqU8 a.to_slice b.to_slice
    (by intro x y; simp)
  have e : core.array.equality.PartialEqArray.eq core.cmp.PartialEqU8 a b =
      core.slice.cmp.PartialEqSlice.eq core.cmp.PartialEqU8 a.to_slice b.to_slice := by
    simp [core.array.equality.PartialEqArray.eq, core.slice.cmp.PartialEqSlice.eq]
  rw [e]
  apply spec_mono h
  intro r hr
  have : a.to_slice = b.to_slice ↔ a = b := by
    rw [Slice.eq_iff, Array.val_to_slice, Array.val_to_slice, Array.eq_iff]
  rw [this] at hr
  cases r <;> simp_all

theorem next_spec {n : Nat} (i : Usize) (lt : i.val < n) (le : n ≤ Usize.max) :
    (i + 1#usize) ⦃ j => j.val = i.val + 1 ⦄ :=
  spec_mono (Usize.add_spec (by scalar_tac)) (by simp)

theorem slice_length {α : Type} (s : Slice α) : s.val.length ≤ Usize.max := s.property

theorem vec_length {α : Type} (v : alloc.vec.Vec α) : v.val.length ≤ Usize.max := v.property

theorem take_next {α : Type} {list : List α} {i : Nat} (lt : i < list.length) :
    list.take (i + 1) = list.take i ++ [list[i]] := by simp

/-! ## The loops -/

theorem is_among_spec (hash : RawHash) (hashes : Slice RawHash) (count : Usize)
    (fits : count.val ≤ hashes.val.length) :
    is_among hash hashes count ⦃ b => b = decide (hash ∈ hashes.val.take count.val) ⦄ := by
  unfold is_among is_among_loop
  apply loop.spec_decr_nat (fun i => count.val - i.val)
    (fun i => i.val ≤ count.val ∧ hash ∉ hashes.val.take i.val)
  · rintro i ⟨le, before⟩
    unfold is_among_loop.body
    split <;> rename_i more
    · have lt : i.val < count.val := more
      have lt' : i.val < hashes.val.length := by omega
      apply spec_bind (Slice.index_usize_spec hashes i lt')
      rintro a rfl
      apply spec_bind (same_spec _ hash)
      rintro _ rfl
      by_cases eq : hashes.val[i.val] = hash
      · simp only [eq, decide_true, ite_true, spec_ok]
        symm; rw [decide_eq_true_iff]
        exact List.mem_take_iff_getElem.2 ⟨i.val, by omega, eq⟩
      · simp only [eq, decide_false, Bool.false_eq_true, ite_false]
        apply spec_bind (next_spec i lt' (slice_length hashes))
        intro j hj
        simp only [spec_ok, hj]
        refine ⟨⟨by omega, ?_⟩, by omega⟩
        rw [take_next lt', List.mem_append, not_or]
        exact ⟨before, by simpa using fun h => eq h.symm⟩
    · have : i.val = count.val := by have : ¬ i.val < count.val := more; omega
      simp only [spec_ok]
      rw [← this]; simp [before]
  · simp

theorem was_asked_spec (hash : RawHash) (asked : Slice Placed) :
    was_asked hash asked ⦃ b => b = decide (hash ∈ asked.val.map (·.hash)) ⦄ := by
  unfold was_asked was_asked_loop
  apply loop.spec_decr_nat (fun i => asked.val.length - i.val)
    (fun i => i.val ≤ asked.val.length ∧ hash ∉ (asked.val.take i.val).map (·.hash))
  · rintro i ⟨le, before⟩
    unfold was_asked_loop.body
    dsimp only
    split <;> rename_i more
    · have lt : i.val < asked.val.length := by simpa using more
      apply spec_bind (Slice.index_usize_spec asked i lt)
      rintro a rfl
      apply spec_bind (same_spec _ hash)
      rintro _ rfl
      by_cases eq : (asked.val[i.val]).hash = hash
      · simp only [eq, decide_true, ite_true, spec_ok]
        symm; rw [decide_eq_true_iff]
        exact List.mem_map.2 ⟨_, List.getElem_mem lt, eq⟩
      · simp only [eq, decide_false, Bool.false_eq_true, ite_false]
        apply spec_bind (next_spec i lt (slice_length asked))
        intro j hj
        simp only [spec_ok, hj]
        refine ⟨⟨by omega, ?_⟩, by omega⟩
        rw [take_next lt, List.map_append, List.mem_append, not_or]
        exact ⟨before, by simpa using fun h => eq h.symm⟩
    · have : ¬ i.val < asked.val.length := by simpa using more
      simp only [spec_ok]
      rw [List.take_of_length_le (by omega)] at before
      simp only [before, decide_false]
  · simp

theorem foreign_spec (answer : Slice RawHash) (asked : Slice Placed) :
    foreign answer asked ⦃ n => n.val = answer.val.countP (fun hash => hash ∉ asked.val.map (·.hash)) ⦄ := by
  unfold foreign foreign_loop
  apply loop.spec_decr_nat (fun (_, i) => answer.val.length - i.val)
    (fun (n, i) => i.val ≤ answer.val.length ∧
      n.val = (answer.val.take i.val).countP (fun hash => hash ∉ asked.val.map (·.hash)))
  · rintro ⟨n, i⟩ ⟨le, before⟩
    dsimp only at le before ⊢
    unfold foreign_loop.body
    dsimp only
    split <;> rename_i more
    · have lt : i.val < answer.val.length := by simpa using more
      have few : n.val ≤ i.val := by
        rw [before]; exact List.countP_le_length.trans (List.length_take_le _ _)
      apply spec_bind (Slice.index_usize_spec answer i lt)
      rintro a rfl
      apply spec_bind (was_asked_spec _ asked)
      rintro _ rfl
      by_cases known : answer.val[i.val] ∈ asked.val.map (·.hash)
      · simp only [known, decide_true, ite_true, bind_ok]
        apply spec_bind (next_spec i lt (slice_length answer))
        intro j hj
        simp only [spec_ok, hj]
        refine ⟨⟨by omega, ?_⟩, by omega⟩
        rw [take_next lt, List.countP_append, before]
        simp only [List.countP_cons, List.countP_nil, known, not_true_eq_false, decide_false,
          Bool.false_eq_true, ite_false, Nat.add_zero]
      · simp only [known, decide_false, Bool.false_eq_true, ite_false]
        apply spec_bind (next_spec n (by omega : n.val < answer.val.length) (slice_length answer))
        intro m hm
        apply spec_bind (next_spec i lt (slice_length answer))
        intro j hj
        simp only [spec_ok, hj]
        refine ⟨⟨by omega, ?_⟩, by omega⟩
        rw [take_next lt, List.countP_append, hm, before]
        simp only [List.countP_cons, List.countP_nil, known, not_false_eq_true, decide_true, ite_true,
          Nat.zero_add]
    · have : ¬ i.val < answer.val.length := by simpa using more
      simp only [spec_ok]
      rw [List.take_of_length_le (by omega)] at before
      exact before
  · simp

theorem row_of_spec (hash : RawHash) (rows : Slice Row) :
    row_of hash rows ⦃ row => row.map Row.read = Triage.rowOf (rowsOf rows) hash ⦄ := by
  unfold row_of row_of_loop
  -- None of the rows after the first `left` has the hash.
  apply loop.spec_decr_nat (fun left => left.val)
    (fun left => left.val ≤ rows.val.length ∧
      Triage.rowOf ((rows.val.take left.val).map Row.read) hash = Triage.rowOf (rowsOf rows) hash)
  · rintro left ⟨le, before⟩
    unfold row_of_loop.body
    split <;> rename_i more
    · have some_left : 0 < left.val := by simpa using more
      apply spec_bind (Usize.sub_spec (x := left) (y := 1#usize) (by simp; omega))
      intro last hlast
      have less : last.val + 1 = left.val := by simp at hlast; omega
      have lt : last.val < rows.val.length := by omega
      apply spec_bind (Slice.index_usize_spec rows last lt)
      rintro _ rfl
      apply spec_bind (same_spec _ hash)
      rintro _ rfl
      rw [← less, take_next lt, List.map_append, List.map_singleton, Triage.rowOf_concat] at before
      by_cases eq : (rows.val[last.val]).hash = hash
      · have there : (rows.val[last.val]).read.hash = hash := eq
        simp only [eq, decide_true, ite_true, spec_ok, there] at before ⊢
        simpa using before
      · have there : ¬ (rows.val[last.val]).read.hash = hash := eq
        simp only [eq, decide_false, Bool.false_eq_true, ite_false, spec_ok, there] at before ⊢
        exact ⟨⟨by omega, before⟩, by omega⟩
    · have : left.val = 0 := by simpa using more
      simp only [this, List.take_zero, List.map_nil, Triage.rowOf_nil] at before
      simpa only [spec_ok, Option.map_none] using before
  · exact ⟨by simp, by simp [rowsOf]⟩

theorem hashes_of_spec (placed : Slice Placed) :
    hashes_of placed ⦃ hashes => hashes.val = placed.val.map (·.hash) ⦄ := by
  unfold hashes_of hashes_of_loop
  apply loop.spec_decr_nat (fun (_, i) => placed.val.length - i.val)
    (fun (hashes, i) => i.val ≤ placed.val.length ∧ hashes.val = (placed.val.take i.val).map (·.hash))
  · rintro ⟨hashes, i⟩ ⟨le, before⟩
    dsimp only at le before ⊢
    unfold hashes_of_loop.body
    dsimp only
    split <;> rename_i more
    · have lt : i.val < placed.val.length := by simpa using more
      have room : hashes.val.length < Usize.max := by
        have := slice_length placed
        rw [before, List.length_map, List.length_take]; omega
      apply spec_bind (Slice.index_usize_spec placed i lt)
      rintro a rfl
      apply spec_bind (alloc.vec.Vec.push_spec hashes _ room)
      intro more' hmore
      apply spec_bind (next_spec i lt (slice_length placed))
      intro j hj
      simp only [spec_ok, hj]
      exact ⟨⟨by omega, by rw [hmore, before, take_next lt, List.map_append]; rfl⟩, by omega⟩
    · have : ¬ i.val < placed.val.length := by simpa using more
      simp only [spec_ok]
      rw [List.take_of_length_le (by omega)] at before
      exact before
  · simp [alloc.vec.Vec.new]

/-- **A batch has each of its hashes once, with the place where it comes first.** -/
theorem Batch.of_spec (hashes : Slice RawHash) :
    Batch.of hashes ⦃ batch => batch.read = Triage.firsts hashes.val ⦄ := by
  unfold Batch.of
  have walk : Batch.of_loop hashes (alloc.vec.Vec.new Placed) 0#usize
      ⦃ firsts => firsts.val.map Placed.read = Triage.firsts hashes.val ⦄ := by
    unfold Batch.of_loop
    apply loop.spec_decr_nat (fun (_, i) => hashes.val.length - i.val)
      (fun (firsts, i) => i.val ≤ hashes.val.length ∧
        firsts.val.map Placed.read = Triage.firsts (hashes.val.take i.val))
    · rintro ⟨firsts, i⟩ ⟨le, before⟩
      dsimp only at le before ⊢
      unfold Batch.of_loop.body
      dsimp only
      split <;> rename_i more
      · have lt : i.val < hashes.val.length := by simpa using more
        have room : firsts.val.length < Usize.max := by
          have few := Triage.firsts_length_le (hashes.val.take i.val)
          rw [← before, List.length_map, List.length_take] at few
          have := slice_length hashes
          omega
        have step := Triage.firsts_concat (hashes.val.take i.val) hashes.val[i.val]
        rw [← take_next lt, List.length_take, Nat.min_eq_left (by omega)] at step
        apply spec_bind (Slice.index_usize_spec hashes i lt)
        rintro a rfl
        apply spec_bind (is_among_spec _ hashes i (by omega))
        rintro _ rfl
        by_cases mem : hashes.val[i.val] ∈ hashes.val.take i.val
        · simp only [mem, decide_true, ite_true, List.append_nil, bind_ok] at step ⊢
          apply spec_bind (next_spec i lt (slice_length hashes))
          intro j hj
          simp only [spec_ok, hj]
          exact ⟨⟨by omega, by rw [step]; exact before⟩, by omega⟩
        · simp only [mem, decide_false, Bool.false_eq_true, ite_false] at step ⊢
          apply spec_bind (alloc.vec.Vec.push_spec firsts _ room)
          intro more' hmore
          apply spec_bind (next_spec i lt (slice_length hashes))
          intro j hj
          simp only [spec_ok, hj]
          exact ⟨⟨by omega, by rw [hmore, step, List.map_append, before]; rfl⟩, by omega⟩
      · have : ¬ i.val < hashes.val.length := by simpa using more
        simp only [spec_ok]
        rw [List.take_of_length_le (by omega)] at before
        exact before
    · simp [alloc.vec.Vec.new, Triage.firsts]
  apply spec_bind walk
  intro firsts h
  simpa [spec_ok, Batch.read] using h

theorem Batch.count_spec (batch : Batch) : batch.count ⦃ n => n.val = batch.read.length ⦄ := by
  simp [Batch.count, Batch.read, spec_ok]

theorem Batch.hashes_spec (batch : Batch) : batch.hashes ⦃ h => h.val = batch.read.map (·.1) ⦄ := by
  unfold Batch.hashes
  apply spec_mono (hashes_of_spec _)
  intro h eq
  rw [eq]; simp [Batch.read, Placed.read, alloc.vec.Vec.deref]

theorem Batch.allow_spec (batch : Batch) (answer : Slice RawHash) :
    batch.allow answer ⦃ allowed => match allowed with
      | .Ok allowed => (∀ hash ∈ answer.val, hash ∈ batch.read.map (·.1)) ∧
          allowed.read = batch.read.filter (·.1 ∈ answer.val)
      | .Err n => 0 < n.val ∧ n.val = answer.val.countP (fun hash => hash ∉ batch.read.map (·.1)) ⦄ := by
  unfold Batch.allow
  have hashes : (alloc.vec.Vec.deref batch.firsts).val.map (·.hash) = batch.read.map (·.1) := by
    simp [Batch.read, Placed.read, alloc.vec.Vec.deref]
  apply spec_bind (foreign_spec answer _)
  intro n hn
  rw [hashes] at hn
  split <;> rename_i some'
  · have : 0 < n.val := by simpa using some'
    simp only [spec_ok]; exact ⟨this, hn⟩
  · have zero : n.val = 0 := by have : ¬ 0 < n.val := by simpa using some'
                                omega
    rw [zero] at hn
    have all : ∀ hash ∈ answer.val, hash ∈ batch.read.map (·.1) := by
      simpa using List.countP_eq_zero.1 hn.symm
    have walk : Batch.allow_loop batch.firsts answer (alloc.vec.Vec.new Placed) 0#usize
        ⦃ hashes => hashes.val.map Placed.read = batch.read.filter (·.1 ∈ answer.val) ⦄ := by
      unfold Batch.allow_loop
      apply loop.spec_decr_nat (fun (_, i) => batch.firsts.val.length - i.val)
        (fun (hashes, i) => i.val ≤ batch.firsts.val.length ∧ hashes.val.length ≤ i.val ∧
          hashes.val.map Placed.read =
            ((batch.firsts.val.take i.val).map Placed.read).filter (·.1 ∈ answer.val))
      · rintro ⟨hashes, i⟩ ⟨le, few, before⟩
        dsimp only at le few before ⊢
        unfold Batch.allow_loop.body
        dsimp only
        split <;> rename_i more
        · have lt : i.val < batch.firsts.val.length := by simpa using more
          have room : hashes.val.length < Usize.max := by have := vec_length batch.firsts; omega
          simp only [alloc.vec.Vec.index_slice_index]
          apply spec_bind (alloc.vec.Vec.index_usize_spec batch.firsts i lt)
          rintro a rfl
          apply spec_bind (is_among_spec _ answer _ (by simp))
          rintro _ rfl
          simp only [Slice.len_val, Slice.length, List.take_length]
          by_cases mem : (batch.firsts.val[i.val]).hash ∈ answer.val
          · simp only [mem, decide_true, ite_true]
            apply spec_bind (alloc.vec.Vec.push_spec hashes _ room)
            intro more' hmore
            apply spec_bind (next_spec i lt (vec_length batch.firsts))
            intro j hj
            simp only [spec_ok, hj]
            refine ⟨⟨by omega, by rw [hmore]; simpa using few, ?_⟩, by omega⟩
            rw [hmore, take_next lt, List.map_append, List.map_append, List.filter_append, before]
            simp [Placed.read, mem]
          · simp only [mem, decide_false, Bool.false_eq_true, ite_false, bind_ok]
            apply spec_bind (next_spec i lt (vec_length batch.firsts))
            intro j hj
            simp only [spec_ok, hj]
            refine ⟨⟨by omega, by omega, ?_⟩, by omega⟩
            rw [take_next lt, List.map_append, List.filter_append, before]
            simp [Placed.read, mem]
        · have : ¬ i.val < batch.firsts.val.length := by simpa using more
          simp only [spec_ok]
          rw [List.take_of_length_le (by omega)] at before
          exact before
      · simp [alloc.vec.Vec.new]
    apply spec_bind walk
    intro hashes h
    simp only [spec_ok]
    exact ⟨all, h⟩

/-! ## One hash -/

theorem keeps_file_list_spec (files limit : U64) :
    keeps_file_list files limit ⦃ b => b = decide (files.val ≤ limit.val) ⦄ := by
  simp [keeps_file_list, spec_ok]

theorem lacks_of_files_spec (row : Row) (rules : Rules) :
    lacks_of_files row.files row.number_of_files rules.files_saved
      ⦃ lacks => lacks.map Lacks.read = row.read.lacksOfFiles rules.read ⦄ := by
  rcases row with ⟨hash, files, number, has, at_⟩
  unfold lacks_of_files Triage.Row.lacksOfFiles
  cases files <;> cases number <;>
    simp only [spec_ok, Row.read, Files.read, Option.map_some, Option.map_none, Lacks.read]
  rename_i n
  apply spec_bind (keeps_file_list_spec n rules.files_saved)
  rintro _ rfl
  by_cases le : n.val ≤ rules.files_saved.val <;> simp [le, spec_ok, Rules.read, Lacks.read]

theorem lacks_of_counts_spec (row : Row) (rules : Rules) :
    lacks_of_counts row.has_counts row.counted_at rules.old_before
      ⦃ lacks => lacks.map Lacks.read = row.read.lacksOfCounts rules.read ⦄ := by
  rcases row with ⟨hash, files, number, has, at_⟩
  unfold lacks_of_counts Triage.Row.lacksOfCounts
  cases has <;> cases at_ <;> simp only [spec_ok, Row.read, Option.map_some, Option.map_none, Lacks.read,
    Bool.false_eq_true, ite_false, ite_true]
  rename_i moment
  by_cases lt : moment.val < rules.old_before.val
  · have : moment < rules.old_before := lt
    simp [this, lt, spec_ok, Rules.read, Lacks.read]
  · have : ¬ moment < rules.old_before := lt
    simp [this, lt, spec_ok, Rules.read]

theorem becomes_spec (hash : RawHash) (rows : Slice Row) (others : Slice RawHash) (rules : Rules) :
    becomes hash rows others rules ⦃ b => b.read =
      Triage.what rules.read (Triage.rowOf (rowsOf rows) hash) (decide (hash ∈ others.val)) ⦄ := by
  unfold becomes
  apply spec_bind (row_of_spec hash rows)
  intro found hfound
  rw [← hfound]
  cases found with
  | none =>
    simp only [Option.map_none, Triage.what]
    apply spec_bind (is_among_spec hash others _ (by simp))
    rintro _ rfl
    simp only [Slice.len_val, Slice.length, List.take_length]
    by_cases mem : hash ∈ others.val <;> simp [mem, spec_ok, Becomes.read, Lacks.read]
  | some row =>
    simp only [Option.map_some, Triage.what]
    have both : lacks row rules ⦃ l => l.map Lacks.read =
        (row.read.lacksOfFiles rules.read).or (row.read.lacksOfCounts rules.read) ⦄ := by
      unfold lacks
      apply spec_bind (lacks_of_files_spec row rules)
      intro files hfiles
      rw [← hfiles]
      cases files with
      | none => apply spec_mono (lacks_of_counts_spec row rules); intro l hl; simpa using hl
      | some _ => simp [spec_ok]
    apply spec_bind both
    intro l hl
    cases files : row.read.lacksOfFiles rules.read with
    | some _ => rw [files] at hl; cases l <;> simp_all [spec_ok, Becomes.read]
    | none =>
      rw [files] at hl
      cases counts : row.read.lacksOfCounts rules.read <;> rw [counts] at hl <;>
        cases l <;> simp_all [spec_ok, Becomes.read]

theorem Lacks.needs_a_peer_spec (lacks : Lacks) :
    lacks.needs_a_peer ⦃ b => b = true ↔ lacks.read.NeedsAPeer ⦄ := by
  cases lacks <;> simp [Lacks.needs_a_peer, spec_ok, Lacks.read, Triage.Lacks.NeedsAPeer]

theorem fits_what {rules : Triage.Rules} {row : Option (Triage.Row RawHash)} {hash : RawHash}
    {others : List RawHash} {any : Triage.Becomes} :
    Triage.Fits rules row (hash ∈ others) any ↔ any = Triage.what rules row (decide (hash ∈ others)) := by
  have := Triage.fits_iff (rules := rules) (row := row) (underOther := decide (hash ∈ others))
    (becomes := any)
  rwa [decide_eq_true_eq] at this

/-! ## The whole batch -/

theorem Allowed.sort_out_spec (allowed : Allowed) (rows : Slice Row) (others : Slice RawHash) (rules : Rules) :
    allowed.sort_out rows others rules ⦃ sorted =>
      sorted.val.map (fun (place, b) => (place.val, b.read)) = allowed.read.map (fun (hash, place) =>
        (place, Triage.what rules.read (Triage.rowOf (rowsOf rows) hash) (decide (hash ∈ others.val)))) ⦄ := by
  unfold Allowed.sort_out Allowed.sort_out_loop
  apply loop.spec_decr_nat (fun (_, i) => allowed.hashes.val.length - i.val)
    (fun (sorted, i) => i.val ≤ allowed.hashes.val.length ∧
      sorted.val.map (fun (place, b) => (place.val, b.read)) =
        ((allowed.hashes.val.take i.val).map Placed.read).map (fun (hash, place) =>
          (place, Triage.what rules.read (Triage.rowOf (rowsOf rows) hash) (decide (hash ∈ others.val)))))
  · rintro ⟨sorted, i⟩ ⟨le, before⟩
    dsimp only at le before ⊢
    unfold Allowed.sort_out_loop.body
    dsimp only
    split <;> rename_i more
    · have lt : i.val < allowed.hashes.val.length := by simpa using more
      have room : sorted.val.length < Usize.max := by
        have len := congrArg List.length before
        simp only [List.length_map, List.length_take] at len
        have := vec_length allowed.hashes; omega
      simp only [alloc.vec.Vec.index_slice_index]
      apply spec_bind (alloc.vec.Vec.index_usize_spec allowed.hashes i lt)
      rintro a rfl
      apply spec_bind (becomes_spec _ rows others rules)
      intro b hb
      apply spec_bind (alloc.vec.Vec.push_spec sorted _ room)
      intro more' hmore
      apply spec_bind (next_spec i lt (vec_length allowed.hashes))
      intro j hj
      simp only [spec_ok, hj]
      refine ⟨⟨by omega, ?_⟩, by omega⟩
      rw [hmore, take_next lt, List.map_append, List.map_append, List.map_append, before]
      simp only [List.map_cons, List.map_nil, hb, Placed.read]
    · have : ¬ i.val < allowed.hashes.val.length := by simpa using more
      simp only [spec_ok]
      rw [List.take_of_length_le (by omega)] at before
      exact before
  · simp [alloc.vec.Vec.new]

theorem Allowed.without_row_spec (allowed : Allowed) (rows : Slice Row) :
    allowed.without_row rows ⦃ without => without.val =
      (allowed.read.map (·.1)).filter (fun hash => Triage.rowOf (rowsOf rows) hash = none) ⦄ := by
  unfold Allowed.without_row Allowed.without_row_loop
  apply loop.spec_decr_nat (fun (_, i) => allowed.hashes.val.length - i.val)
    (fun (without, i) => i.val ≤ allowed.hashes.val.length ∧ without.val.length ≤ i.val ∧ without.val =
      (((allowed.hashes.val.take i.val).map Placed.read).map (·.1)).filter
        (fun hash => Triage.rowOf (rowsOf rows) hash = none))
  · rintro ⟨without, i⟩ ⟨le, few, before⟩
    dsimp only at le few before ⊢
    unfold Allowed.without_row_loop.body
    dsimp only
    split <;> rename_i more
    · have lt : i.val < allowed.hashes.val.length := by simpa using more
      have room : without.val.length < Usize.max := by have := vec_length allowed.hashes; omega
      simp only [alloc.vec.Vec.index_slice_index]
      apply spec_bind (alloc.vec.Vec.index_usize_spec allowed.hashes i lt)
      rintro a rfl
      apply spec_bind (row_of_spec _ rows)
      intro found hfound
      cases found with
      | none =>
        simp only [Option.map_none] at hfound
        dsimp only
        apply spec_bind (alloc.vec.Vec.push_spec without _ room)
        intro more' hmore
        apply spec_bind (next_spec i lt (vec_length allowed.hashes))
        intro j hj
        simp only [spec_ok, hj]
        refine ⟨⟨by omega, by rw [hmore]; simpa using few, ?_⟩, by omega⟩
        rw [hmore, take_next lt, List.map_append, List.map_append, List.filter_append, ← before]
        simp [Placed.read, ← hfound]
      | some row =>
        simp only [Option.map_some] at hfound
        simp only [bind_ok]
        apply spec_bind (next_spec i lt (vec_length allowed.hashes))
        intro j hj
        simp only [spec_ok, hj]
        refine ⟨⟨by omega, by omega, ?_⟩, by omega⟩
        rw [take_next lt, List.map_append, List.map_append, List.filter_append, ← before]
        simp [Placed.read, ← hfound]
    · have : ¬ i.val < allowed.hashes.val.length := by simpa using more
      simp only [spec_ok]
      rw [List.take_of_length_le (by omega)] at before
      exact before
  · simp [alloc.vec.Vec.new]

end bitmagnet_triage
