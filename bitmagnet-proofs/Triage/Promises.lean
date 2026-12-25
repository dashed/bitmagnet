module
public import Triage.Proof.Code
/-! What the stage relies on, for every batch and every answer of the database. The hashes of a batch
are any list, with repeats. What the database says is any list too: rows of other hashes, in any
order, none, or several for one hash. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP

namespace bitmagnet_triage

/-! ## The batch -/

/-- **A batch has each of its hashes once, with the place where it comes first,** in their order. -/
theorem a_batch_has_each_hash_once (hashes : Slice RawHash) :
    Batch.of hashes ⦃ batch => batch.read = Triage.firsts hashes.val ∧
      (batch.read.map (·.1)).Nodup ∧
      (∀ hash place, (hash, place) ∈ batch.read ↔
        hashes.val[place]? = some hash ∧ hash ∉ hashes.val.take place) ∧
      (∀ hash, hash ∈ batch.read.map (·.1) ↔ hash ∈ hashes.val) ⦄ := by
  apply spec_mono (Batch.of_spec hashes)
  intro batch h
  rw [h]
  exact ⟨rfl, Triage.firsts_nodup _, fun _ _ => Triage.mem_firsts, fun _ => Triage.hashes_of_firsts⟩

/-- What the filter is asked about is what the batch has. -/
theorem the_filter_is_asked_about_each (batch : Batch) :
    batch.hashes ⦃ hashes => hashes.val = batch.read.map (·.1) ⦄ := Batch.hashes_spec batch

/-- **If the filter answers with a hash that nobody asked about, its answer doesn't count.**
Otherwise the hashes that go on are those that it named, each with its place in the batch. -/
theorem a_foreign_hash_refuses_the_answer (batch : Batch) (answer : Slice RawHash) :
    batch.allow answer ⦃ allowed => match allowed with
      | .Ok allowed => (∀ hash ∈ answer.val, hash ∈ batch.read.map (·.1)) ∧
          allowed.read = batch.read.filter (·.1 ∈ answer.val)
      | .Err n => 0 < n.val ∧ ∃ hash ∈ answer.val, hash ∉ batch.read.map (·.1) ⦄ := by
  apply spec_mono (Batch.allow_spec batch answer)
  intro allowed h
  cases allowed with
  | Ok allowed => exact h
  | Err n =>
    obtain ⟨some', count⟩ := h
    refine ⟨some', ?_⟩
    have := List.countP_pos_iff.1 (count ▸ some')
    simpa using this

/-! ## One hash -/

theorem fits_what {rules : Triage.Rules} {row : Option (Triage.Row RawHash)} {hash : RawHash}
    {others : List RawHash} {any : Triage.Becomes} :
    Triage.Fits rules row (hash ∈ others) any ↔ any = Triage.what rules row (decide (hash ∈ others)) := by
  have := Triage.fits_iff (rules := rules) (row := row) (underOther := decide (hash ∈ others))
    (becomes := any)
  rwa [decide_eq_true_eq] at this

/-- **What a hash becomes is what fits its row, and nothing else fits.** -/
theorem a_hash_becomes_what_fits (hash : RawHash) (rows : Slice Row) (others : Slice RawHash) (rules : Rules) :
    becomes hash rows others rules ⦃ b => ∀ any, any = b.read ↔
      Triage.Fits rules.read (Triage.rowOf (rowsOf rows) hash) (hash ∈ others.val) any ⦄ := by
  apply spec_mono (becomes_spec hash rows others rules)
  intro b h any
  rw [h, fits_what]

/-- **A hash that the database doesn't know goes on, and a peer is asked for its torrent.** -/
theorem a_new_hash_goes_on (hash : RawHash) (rows : Slice Row) (others : Slice RawHash) (rules : Rules)
    (no_row : ∀ row ∈ rows.val, row.hash ≠ hash) (no_other : hash ∉ others.val) :
    becomes hash rows others rules ⦃ b => b.read = .goesOn .torrent ⦄ := by
  apply spec_mono (becomes_spec hash rows others rules)
  intro b h
  have none' : Triage.rowOf (rowsOf rows) hash = none := by
    rw [Triage.rowOf_eq_none]
    intro row mem
    obtain ⟨raw, among, rfl⟩ := List.mem_map.1 mem
    exact no_row raw among
  rw [h, none']; simp [Triage.what, no_other]

/-- The rows of other hashes don't matter, nor does the order of the rows as long as a hash has one. -/
theorem only_its_own_row_matters (hash : RawHash) (rows rows' : Slice Row) (others : Slice RawHash)
    (rules : Rules) (one : ((rowsOf rows).map (·.hash)).Nodup)
    (same : ((rowsOf rows).filter (·.hash = hash)).Perm ((rowsOf rows').filter (·.hash = hash))) :
    becomes hash rows others rules ⦃ b => becomes hash rows' others rules ⦃ b' => b.read = b'.read ⦄ ⦄ := by
  apply spec_mono (becomes_spec hash rows others rules)
  intro b h
  apply spec_mono (becomes_spec hash rows' others rules)
  intro b' h'
  have eq : Triage.rowOf (rowsOf rows) hash = Triage.rowOf (rowsOf rows') hash := by
    have own (all : List (Triage.Row RawHash)) :
        Triage.rowOf (all.filter (·.hash = hash)) hash = Triage.rowOf all hash :=
      Triage.rowOf_filter fun _ _ eq => by simp [eq]
    rw [← own (rowsOf rows), ← own (rowsOf rows')]
    exact Triage.rowOf_perm same (one.sublist (List.filter_sublist.map _)) hash
  rw [h, h', eq]

/-- A peer is asked unless only the numbers of seeders and leechers are missing. -/
theorem only_counts_need_no_peer (lacks : Lacks) :
    lacks.needs_a_peer ⦃ b => b = true ↔ lacks.read.NeedsAPeer ⦄ := Lacks.needs_a_peer_spec lacks

/-! ## The whole batch -/

theorem sort_out_spec (allowed : Allowed) (rows : Slice Row) (others : Slice RawHash) (rules : Rules) :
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

/-- The database is asked under other hashes about exactly the ones that have no row. -/
theorem asked_about_those_without_a_row (allowed : Allowed) (rows : Slice Row) :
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
        dsimp only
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

/-- What becomes of one place in the batch. -/
inductive End where
  /-- The same hash stands further ahead. -/
  | double
  /-- The filter knows it. -/
  | blocked
  | becomes (what : Triage.Becomes)

/-- What has to become of each place, from what stands in the batch, what the filter lets through and
what the database says. -/
def EndsAs (hashes answer others : List RawHash) (rows : List (Triage.Row RawHash)) (rules : Triage.Rules)
    (place : Nat) (hash : RawHash) : End → Prop
  | .double => hash ∈ hashes.take place
  | .blocked => hash ∉ hashes.take place ∧ hash ∉ answer
  | .becomes what => hash ∉ hashes.take place ∧ hash ∈ answer ∧
      Triage.Fits rules (Triage.rowOf rows hash) (hash ∈ others) what

/-- **Each hash of a batch ends in exactly one way.** -/
theorem exactly_one_end (hashes answer others : List RawHash) (rows : List (Triage.Row RawHash))
    (rules : Triage.Rules) (place : Nat) (hash : RawHash) :
    ∃ e, EndsAs hashes answer others rows rules place hash e ∧
      ∀ e', EndsAs hashes answer others rows rules place hash e' → e' = e := by
  by_cases double : hash ∈ hashes.take place
  · refine ⟨.double, double, ?_⟩
    rintro (_ | _ | w) h
    · rfl
    · exact (h.1 double).elim
    · exact (h.1 double).elim
  · by_cases allowed : hash ∈ answer
    · refine ⟨.becomes (Triage.what rules (Triage.rowOf rows hash) (decide (hash ∈ others))),
        ⟨double, allowed, fits_what.2 rfl⟩, ?_⟩
      rintro (_ | _ | w) h
      · exact (double h).elim
      · exact (h.2 allowed).elim
      · rw [fits_what.1 h.2.2]
    · refine ⟨.blocked, ⟨double, allowed⟩, ?_⟩
      rintro (_ | _ | w) h
      · exact (double h).elim
      · rfl
      · exact (allowed h.2.1).elim

/-- **Nothing is lost, and nothing is made up.** Whatever comes in, the code ends without a panic. A
place of the batch is in what it returns exactly if its hash stands there first and the filter let it
through, once, and with the outcome that fits its row. All other places are doubles or blocked. -/
theorem every_batch (hashes answer others : Slice RawHash) (rows : Slice Row) (rules : Rules)
    (known : ∀ hash ∈ answer.val, hash ∈ hashes.val) :
    Batch.of hashes ⦃ batch => batch.allow answer ⦃ allowed => ∃ a, allowed = .Ok a ∧
      a.sort_out rows others rules ⦃ sorted =>
        (sorted.val.map (·.1.val)).Nodup ∧
        ∀ place b, (∃ raw ∈ sorted.val, raw.1.val = place ∧ raw.2.read = b) ↔
          ∃ hash, hashes.val[place]? = some hash ∧
            EndsAs hashes.val answer.val others.val (rowsOf rows) rules.read place hash (.becomes b) ⦄ ⦄ ⦄ := by
  apply spec_mono (Batch.of_spec hashes)
  intro batch hbatch
  apply spec_mono (Batch.allow_spec batch answer)
  intro allowed hallowed
  cases allowed with
  | Err n =>
    exfalso
    obtain ⟨some', count⟩ := hallowed
    obtain ⟨hash, mem, foreign⟩ := List.countP_pos_iff.1 (count ▸ some')
    rw [hbatch] at foreign
    exact of_decide_eq_true foreign (Triage.hashes_of_firsts.2 (known hash mem))
  | Ok a =>
    refine ⟨a, rfl, ?_⟩
    obtain ⟨_, ha⟩ := hallowed
    rw [hbatch] at ha
    apply spec_mono (sort_out_spec a rows others rules)
    intro sorted hsorted
    rw [ha] at hsorted
    constructor
    · have places := congrArg (List.map (·.1)) hsorted
      simp only [List.map_map, Function.comp_def] at places
      rw [places]
      exact ((Triage.firsts_in_order hashes.val).sublist (List.filter_sublist.map _)).imp fun h => Nat.ne_of_lt h
    · intro place b
      have mem : (∃ raw ∈ sorted.val, raw.1.val = place ∧ raw.2.read = b) ↔
          (place, b) ∈ sorted.val.map (fun (place, b) => (place.val, b.read)) := by
        simp [List.mem_map, Prod.ext_iff]
      rw [mem, hsorted]
      simp only [List.mem_map, List.mem_filter, Prod.exists, Prod.mk.injEq, decide_eq_true_eq]
      constructor
      · rintro ⟨hash, place', ⟨first, let'⟩, rfl, rfl⟩
        obtain ⟨here, before⟩ := Triage.mem_firsts.1 first
        exact ⟨hash, here, before, let', fits_what.2 rfl⟩
      · rintro ⟨hash, here, before, let', fits⟩
        refine ⟨hash, place, ⟨Triage.mem_firsts.2 ⟨here, before⟩, let'⟩, rfl, ?_⟩
        exact (fits_what.1 fits).symm

end bitmagnet_triage
