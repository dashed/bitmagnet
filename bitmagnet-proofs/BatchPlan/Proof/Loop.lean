module
public import Bitmagnet.Queue.BatchPlanner
/-! The loops around a chunk, and that the planner of `bitmagnet-lean` does the same as they do. -/

@[expose] public section

namespace Bitmagnet.Queue.BatchPlan

/-- What the database answers when it is asked for the page after a torrent. The questions of a batch are
counted, because a table can change. Nothing is assumed about the answers here. -/
abbrev Answers := Nat → InfoHash → List InfoHash

inductive Unfinished where
  | refused
  /-- There was still a page or a chunk to come after the given number of them. -/
  | wantsMore
  deriving DecidableEq

/-- Gives a chunk one page after the other for as long as it wants one, but at most `pages`. -/
def Chunk.fill (ask : Answers) : (pages asked : Nat) → Chunk → Except Unfinished (List Plan × Nat × Chunk)
  | 0, asked, c => if c.wantsAPage then .error .wantsMore else .ok ([], asked, c)
  | pages + 1, asked, c =>
    if c.wantsAPage then
      match c.page (ask asked c.after) with
      | none => .error .refused
      | some (plan, next) =>
        match next.fill ask pages (asked + 1) with
        | .error why => .error why
        | .ok (plans, last) => .ok (plan.toList ++ plans, last)
    else .ok ([], asked, c)

/-- No chunk takes more pages than this, whatever the database answers. -/
def Request.pages (r : Request) : Nat := max 1 r.chunkSize.toNat

/-- A chunk after the other, each from the last torrent of the one before it. -/
def batch (ask : Answers) : (chunks asked : Nat) → Request → Except Unfinished (List (List Plan))
  | 0, _, _ => .error .wantsMore
  | chunks + 1, asked, r =>
    match (Chunk.new r).fill ask r.pages asked with
    | .error why => .error why
    | .ok (plans, asked, last) =>
      if last.ended then .ok [plans]
      else match batch ask chunks asked { r with after := last.after } with
        | .error why => .error why
        | .ok rest => .ok (plans :: rest)

/-! ## Progress -/

/-- How many pages a chunk may still take. -/
def Chunk.left (c : Chunk) : Nat :=
  if c.ended then 0
  else if c.selected = 0 then c.request.pages
  else c.request.chunkSize.toNat - c.selected.toNat

theorem toNat_ofNatClamp (n : Nat) : (UInt64.ofNatClamp n).toNat = min n (2 ^ 64 - 1) :=
  BitVec.toNat_ofNatClamp (w := 64)

theorem Chunk.page_request {c next : Chunk} {hashes : List InfoHash} {plan : Option Plan}
    (taken : c.page hashes = some (plan, next)) : next.request = c.request := by
  unfold Chunk.page at taken
  split at taken
  · simp only [Option.some.injEq, Prod.mk.injEq] at taken; rw [← taken.2]
  split at taken
  · simp at taken
  split at taken
  · simp at taken
  · simp only [Option.some.injEq, Prod.mk.injEq] at taken; rw [← taken.2]

theorem Chunk.left_pos {c : Chunk} (wants : c.wantsAPage = true) : 0 < c.left := by
  have := c.request.chunkSize.toNat_lt
  simp only [Chunk.wantsAPage, Bool.and_eq_true, Bool.not_eq_true', Bool.or_eq_true, decide_eq_true_eq,
    UInt64.lt_iff_toNat_lt] at wants
  simp only [Chunk.left, wants.1, Bool.false_eq_true, ite_false, Request.pages]
  split <;> rcases wants.2 with h | h <;> first | omega | contradiction

theorem Chunk.left_lt {c next : Chunk} {hashes : List InfoHash} {plan : Option Plan}
    (wants : c.wantsAPage = true) (taken : c.page hashes = some (plan, next)) : next.left < c.left := by
  have more := Chunk.left_pos wants
  have top := c.request.chunkSize.toNat_lt
  have same := Chunk.page_request taken
  unfold Chunk.page at taken
  split at taken
  · simp only [Option.some.injEq, Prod.mk.injEq] at taken
    rw [← taken.2]; simpa [Chunk.left] using more
  split at taken
  · simp at taken
  split at taken
  · simp at taken
  rename_i some_ _ _
  have some_ := List.length_pos_iff.mpr some_
  simp only [Option.some.injEq, Prod.mk.injEq] at taken
  simp only [Chunk.wantsAPage, Bool.and_eq_true, Bool.not_eq_true', Bool.or_eq_true, decide_eq_true_eq,
    UInt64.lt_iff_toNat_lt, ← UInt64.toNat_inj, UInt64.toNat_zero] at wants
  have selected : next.selected.toNat = min (c.selected.toNat + hashes.length) (2 ^ 64 - 1) := by
    rw [← taken.2, toNat_ofNatClamp]
  simp only [Chunk.left, same, wants.1, Request.pages, ← UInt64.toNat_inj, UInt64.toNat_zero, selected,
    Bool.false_eq_true, ite_false]
  split
  · split <;> omega
  · repeat' split
    all_goals omega

/-- A chunk stops wanting pages in time. -/
theorem Chunk.fill_ends (ask : Answers) (pages asked : Nat) (c : Chunk) (enough : c.left ≤ pages) :
    c.fill ask pages asked ≠ .error .wantsMore := by
  induction pages generalizing asked c with
  | zero =>
    unfold Chunk.fill
    split
    · rename_i wants; have := Chunk.left_pos wants; omega
    · simp
  | succ pages ih =>
    unfold Chunk.fill
    split
    · rename_i wants
      split
      · simp
      · rename_i plan next taken
        have := ih (asked + 1) next (by have := Chunk.left_lt wants taken; omega)
        split <;> simp_all
    · simp

theorem left_new (r : Request) : (Chunk.new r).left = r.pages := by simp [Chunk.left, Chunk.new]

/-! ## The planner does the same -/

/-- What the planner asks the kernel for. -/
def requestOf (m : BatchMessage) : Request where
  after := m.infoHashGreaterThan
  pageSize := m.batchSize
  chunkSize := m.chunkSize
  apisDisabled := m.apisDisabled

/-- The selection of a message, after a torrent. -/
def answersOf (db : Database) (m : BatchMessage) : Answers := fun asked after =>
  db asked { toFilter := m.filter, afterExclusive := after, orderBy := "info_hash_asc", limit := m.batchSize }

def plannerOf (m : BatchMessage) (jobs : List Job) (c : Chunk) : Planner where
  message := m
  jobs := jobs
  maxInfoHash := c.after
  chunkSize := c.selected
  done := c.ended
  finalized := false

theorem chunk_plannerOf {m : BatchMessage} {jobs : List Job} {c : Chunk} (same : c.request = requestOf m) :
    (plannerOf m jobs c).chunk = c := by
  cases c; simp only at same; subst same; rfl

theorem fill_plannerOf (db : Database) {m : BatchMessage} (pages asked : Nat) (jobs : List Job) (c : Chunk)
    (same : c.request = requestOf m) (enough : c.left ≤ pages) :
    (plannerOf m jobs c).fill db asked =
      match c.fill (answersOf db m) pages asked with
      | .error _ => .error .invalidPage
      | .ok (plans, asked, last) => .ok (asked, plannerOf m (jobs ++ plans.map (jobFor m)) last) := by
  induction pages generalizing asked jobs c with
  | zero =>
    have stops : c.wantsAPage = false := by
      cases wants : c.wantsAPage
      · rfl
      · have := Chunk.left_pos wants; omega
    rw [Planner.fill, Chunk.fill]
    simp [Planner.shouldQuery, chunk_plannerOf same, stops]
  | succ pages ih =>
    rw [Planner.fill, Chunk.fill]
    cases wants : c.wantsAPage
    · simp [Planner.shouldQuery, chunk_plannerOf same, wants]
    have asks : (plannerOf m jobs c).shouldQuery = true := by
      rw [Planner.shouldQuery, chunk_plannerOf same, wants]
    have question : db asked (plannerOf m jobs c).selection = answersOf db m asked c.after := rfl
    rw [dite_eq_left asks, question]
    simp only [ite_true]
    cases taken : c.page (answersOf db m asked c.after) with
    | none =>
      have : (plannerOf m jobs c).addPage (answersOf db m asked c.after) =
          (.error .invalidPage, plannerOf m jobs c) := by
        unfold Planner.addPage
        rw [chunk_plannerOf same, taken]
        rfl
      split <;> rename_i added <;> rw [this] at added <;> simp_all
    | some answer =>
      obtain ⟨plan, next⟩ := answer
      have : (plannerOf m jobs c).addPage (answersOf db m asked c.after) =
          (.ok (), plannerOf m (jobs ++ plan.toList.map (jobFor m)) next) := by
        unfold Planner.addPage
        rw [chunk_plannerOf same, taken]
        cases plan <;> rfl
      split <;> rename_i added <;> rw [this] at added
      · obtain ⟨-, rfl⟩ := Prod.mk.inj added
        rw [ih (asked + 1) _ next ((Chunk.page_request taken).trans same)
          (by have := Chunk.left_lt wants taken; omega)]
        dsimp only
        cases next.fill (answersOf db m) pages (asked + 1) with
        | error why => rfl
        | ok last => simp only [List.map_append, List.append_assoc]
      · simp at added

/-- The plan that `finalize` makes. -/
def planOf (m : BatchMessage) (plans : List Plan) (last : Chunk) : Queue.Plan where
  jobs := plans.map (jobFor m) ++
    if last.ended then [] else [batchJob { m with infoHashGreaterThan := last.after }]
  maxInfoHash := last.after
  chunkSize := last.selected
  done := last.ended

theorem handle_eq (db : Database) (asked : Nat) (m : BatchMessage) (sizeB : m.batchSize ≠ 0)
    (sizeC : m.chunkSize ≠ 0) :
    handle db asked m =
      match (Chunk.new (requestOf m)).fill (answersOf db m) (requestOf m).pages asked with
      | .error _ => .error (.plan .invalidPage)
      | .ok (plans, asked, last) => .ok (asked, planOf m plans last) := by
  have start : Planner.new m = plannerOf m [] (Chunk.new (requestOf m)) := rfl
  rw [handle, ite_eq_right sizeB, ite_eq_right sizeC, start,
    fill_plannerOf db _ asked [] (Chunk.new (requestOf m)) rfl (Nat.le_of_eq (left_new _))]
  cases (Chunk.new (requestOf m)).fill (answersOf db m) (requestOf m).pages asked with
  | error why => rfl
  | ok made =>
    obtain ⟨plans, asked, last⟩ := made
    cases ended : last.ended <;> simp [Planner.finalize, plannerOf, planOf, ended]

/-- The torrents of some plans, in order. -/
def hashesOf (plans : List Plan) : List InfoHash := plans.flatMap Plan.hashes

theorem infoHashes_planOf (m : BatchMessage) (plans : List Plan) (last : Chunk) :
    infoHashes (planOf m plans last).jobs = hashesOf plans := by
  have torrents : infoHashes (plans.map (jobFor m)) = hashesOf plans := by
    induction plans with
    | nil => rfl
    | cons plan plans ih =>
      simp only [infoHashes, hashesOf, List.map_cons, List.flatMap_cons] at ih ⊢
      rw [ih]; rfl
  simp only [planOf, infoHashes, List.flatMap_append] at torrents ⊢
  rw [torrents]
  cases last.ended <;> simp [Job.infoHashes, batchJob]

/-- Some message that asks for this. -/
def messageOf (r : Request) : BatchMessage where
  infoHashGreaterThan := r.after
  batchSize := r.pageSize
  chunkSize := r.chunkSize
  classifierFlags := if r.apisDisabled then some [("apis_enabled", .bool false)] else none

theorem requestOf_messageOf (r : Request) : requestOf (messageOf r) = r := by
  obtain ⟨after, pageSize, chunkSize, apis⟩ := r
  cases apis <;> rfl

/-- A database that looks at nothing but the torrent. -/
def databaseOf (ask : Answers) : Database := fun asked selection => ask asked selection.afterExclusive

/-! ## What the planner promises, for the loops around a chunk

The theorems of `BatchPlanner.lean`, carried over. -/

section Chunk

variable {ask : Answers} {asked asked' : Nat} {r : Request} {plans : List Plan} {last : Chunk}

private theorem handle_of_fill (sizeB : r.pageSize ≠ 0) (sizeC : r.chunkSize ≠ 0)
    (made : (Chunk.new r).fill ask r.pages asked = .ok (plans, asked', last)) :
    handle (databaseOf ask) asked (messageOf r) = .ok (asked', planOf (messageOf r) plans last) := by
  rw [handle_eq _ _ _ sizeB sizeC, requestOf_messageOf]
  have : answersOf (databaseOf ask) (messageOf r) = ask := rfl
  rw [this, made]

variable (sizeB : r.pageSize ≠ 0) (sizeC : r.chunkSize ≠ 0)
  (made : (Chunk.new r).fill ask r.pages asked = .ok (plans, asked', last))
include sizeB sizeC made

theorem fill_ascends : (r.after :: hashesOf plans).Pairwise (· < ·) := by
  have := chunk_ascends (handle_of_fill sizeB sizeC made)
  rwa [infoHashes_planOf] at this

theorem fill_is_bounded :
    (hashesOf plans).length ≤ r.chunkSize.toNat + r.pageSize.toNat - 1 := by
  have := chunk_is_bounded (handle_of_fill sizeB sizeC made)
  rwa [infoHashes_planOf] at this

theorem fill_is_counted : last.selected = .ofNatClamp (hashesOf plans).length := by
  have := chunk_is_counted (handle_of_fill sizeB sizeC made)
  rwa [infoHashes_planOf] at this

theorem fill_ends_at_its_last_torrent :
    last.after = (r.after :: hashesOf plans).getLast (List.cons_ne_nil _ _) := by
  have := chunk_cursor_is_its_last_torrent (handle_of_fill sizeB sizeC made)
  simp only [infoHashes_planOf] at this
  exact this

theorem fill_before_the_last_is_full (more : last.ended = false) :
    r.chunkSize.toNat ≤ (hashesOf plans).length ∧ r.after < last.after := by
  have := chunk_before_the_last_is_full (handle_of_fill sizeB sizeC made) more
  rwa [infoHashes_planOf] at this

end Chunk

/-- A whole batch is what the queue makes of the handler. -/
theorem run_eq (db : Database) (chunks asked : Nat) (m : BatchMessage) (sizeB : m.batchSize ≠ 0)
    (sizeC : m.chunkSize ≠ 0) :
    match batch (answersOf db m) chunks asked (requestOf m), run db chunks asked m with
    | .ok parts, .ok plans => infoHashes (plans.flatMap Queue.Plan.jobs) = hashesOf parts.flatten
    | .error _, .error _ => True
    | _, _ => False := by
  induction chunks generalizing asked m with
  | zero => simp [batch, run]
  | succ chunks ih =>
    have made := handle_eq db asked m sizeB sizeC
    unfold batch run
    cases filled : (Chunk.new (requestOf m)).fill (answersOf db m) (requestOf m).pages asked with
    | error why => rw [filled] at made; rw [made]; trivial
    | ok result =>
      obtain ⟨plans, asked', last⟩ := result
      rw [filled] at made
      have next := chunk_leaves_the_rest made
      rw [made]
      cases ended : last.ended with
      | true =>
        rw [show (planOf m plans last).done = true from ended, ite_eq_left rfl] at next
        simp [next, ended, infoHashes_planOf]
      | false =>
        rw [show (planOf m plans last).done = false from ended, ite_eq_right (by simp)] at next
        simp only [next, ended, Bool.false_eq_true, ite_false]
        have rest := ih asked' { m with infoHashGreaterThan := last.after } sizeB sizeC
        have same : answersOf db { m with infoHashGreaterThan := last.after } = answersOf db m := rfl
        have there : requestOf { m with infoHashGreaterThan := last.after } =
            { requestOf m with after := last.after } := rfl
        rw [same, there] at rest
        have at_ : (planOf m plans last).maxInfoHash = last.after := rfl
        rw [at_]
        cases batched : batch (answersOf db m) chunks asked' { requestOf m with after := last.after } <;>
          cases ran : run db chunks asked' { m with infoHashGreaterThan := last.after } <;>
          rw [batched, ran] at rest <;> simp_all [infoHashes, hashesOf]
        have first := infoHashes_planOf m plans last
        simp_all [infoHashes, hashesOf]

/-- **A selection that does not change goes through as a whole.** -/
theorem batch_goes_through (torrents : List InfoHash) (ascends : torrents.Pairwise (· < ·)) (asked : Nat)
    (r : Request) (sizeB : r.pageSize ≠ 0) (sizeC : r.chunkSize ≠ 0) :
    ∃ chunks parts,
      batch (fun _ after => (torrents.filter (after < ·)).take r.pageSize.toNat) chunks asked r = .ok parts ∧
      hashesOf parts.flatten = torrents.filter (r.after < ·) := by
  let table : Table := ⟨fun _ => torrents, fun _ => ascends⟩
  have pos {n : UInt64} (some_ : n ≠ 0) : 0 < n := by
    rw [UInt64.lt_iff_toNat_lt]
    exact Nat.pos_of_ne_zero fun zero => some_ (UInt64.toNat_inj.mp zero)
  have ⟨chunks, plans, ran, all⟩ :=
    batch_of_an_unchanging_table table asked (messageOf r) (pos sizeB) (pos sizeC)
  have same := run_eq (tablesOver fun _ => table) chunks asked (messageOf r) sizeB sizeC
  rw [requestOf_messageOf, ran] at same
  refine ⟨chunks, ?_⟩
  have asks : answersOf (tablesOver fun _ => table) (messageOf r) =
      fun _ after => (torrents.filter (after < ·)).take r.pageSize.toNat := rfl
  rw [asks] at same
  split at same
  · rename_i parts plans' batched ran'
    obtain rfl : plans = plans' := by simpa using ran'
    exact ⟨parts, batched, same.symm.trans all⟩
  · simp_all
  · exact same.elim

end Bitmagnet.Queue.BatchPlan
