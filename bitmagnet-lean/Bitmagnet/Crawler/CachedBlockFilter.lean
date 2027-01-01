/-!
# Authoritative in-memory cached blocked-torrents filter

Unbounded inductive proofs over arbitrary `Nat` info-hash identifiers, arbitrary
`ttl` and `maxLocal` bounds, unbounded logical time (`now : Nat`), and arbitrary
finite operation histories:

1. Local committed blocks are never lost across concurrent stale refreshes or
   cap-overflow evictions (`run_local_blocks_never_lost`).
2. Failed local writes never pollute the cache (`local_block_fail_preserves_cache`,
   `run_no_uncommitted_override`).
3. Refresh errors always fail closed without publishing an empty snapshot or
   extending snapshot freshness (`refresh_fail_preserves_snapshot`).
4. In-memory local overrides remain strictly bounded by `maxLocal`
   (`run_local_overrides_bounded`).
5. Capture-time freshness is enforced unboundedly:
   - A refresh that completes after `ttl` has already elapsed from capture start
     (`now - refreshStartedAt ≥ ttl`) is discarded and fails closed without
     installing or extending any snapshot (`refresh_ok_expired_fails_closed`).
   - A refresh that completes within `ttl` installs with `snapshotCapturedAt =
     refreshStartedAt`, so elapsed time from capture is strictly `< ttl`
     (`refresh_ok_fresh_clocks_from_capture`).
   - Fast-path RAM hits are only enabled while `now - snapshotCapturedAt < ttl`
     (`filter_fast_within_capture_ttl`).
6. A refresh started after any committed block and completing within `ttl`
   observes that block upon completion (`refresh_after_commit_observes_block`).
7. Monotonicity of committed DB state, epochs, and logical clock (`step_monotone`).
8. Decidable runtime trace conformance (`Snapshot.fits`, `Snapshot.follows`,
   `checkHistory`) proved sound with respect to local-block retention, bounded
   overrides, fail-closed errors, no uncommitted overrides, and capture-time
   snapshot age equality.
-/

namespace Bitmagnet.Crawler.CachedBlockFilter

/-- Upsert `(h, ep)` into an association list without duplicating keys. -/
def upsert (m : List (Nat × Nat)) (h ep : Nat) : List (Nat × Nat) :=
  match m with
  | [] => [(h, ep)]
  | (k, v) :: rest =>
    if k = h then (h, ep) :: rest
    else (k, v) :: upsert rest h ep

def hasKey (m : List (Nat × Nat)) (h : Nat) : Bool :=
  m.any (fun p => p.1 == h)

def hasOverride (m : List (Nat × Nat)) (h : Nat) : Prop :=
  ∃ ep, (h, ep) ∈ m

private theorem hasKey_eq_true_iff (m : List (Nat × Nat)) (h : Nat) :
    hasKey m h = true ↔ hasOverride m h := by
  unfold hasKey hasOverride
  induction m with
  | nil => simp
  | cons p rest ih =>
    rcases p with ⟨k, v⟩
    simp only [List.any_cons, Bool.or_eq_true, beq_iff_eq, List.mem_cons, Prod.mk.injEq]
    constructor
    · intro h'
      rcases h' with rfl | hrest
      · exact ⟨v, Or.inl ⟨rfl, rfl⟩⟩
      · rcases ih.mp hrest with ⟨ep, hep⟩
        exact ⟨ep, Or.inr hep⟩
    · intro ⟨ep, hep⟩
      rcases hep with ⟨rfl, rfl⟩ | hrest
      · exact Or.inl rfl
      · exact Or.inr (ih.mpr ⟨ep, hrest⟩)

private theorem upsert_mem_self (m : List (Nat × Nat)) (h ep : Nat) :
    (h, ep) ∈ upsert m h ep := by
  induction m with
  | nil => simp [upsert]
  | cons p rest ih =>
    rcases p with ⟨k, v⟩
    simp only [upsert]
    split
    · simp
    · exact List.mem_cons_of_mem _ ih

private theorem upsert_mem_of_ne {m : List (Nat × Nat)} {h ep k v : Nat}
    (hne : k ≠ h) (hmem : (k, v) ∈ m) :
    (k, v) ∈ upsert m h ep := by
  induction m with
  | nil => cases hmem
  | cons p rest ih =>
    rcases p with ⟨k', v'⟩
    simp only [upsert]
    simp only [List.mem_cons, Prod.mk.injEq] at hmem
    split
    · rename_i heq
      rcases hmem with ⟨rfl, rfl⟩ | hrest
      · exact absurd heq hne
      · exact List.mem_cons_of_mem _ hrest
    · rcases hmem with ⟨rfl, rfl⟩ | hrest
      · exact List.mem_cons_self
      · exact List.mem_cons_of_mem _ (ih hrest)

private theorem mem_upsert_weak {m : List (Nat × Nat)} {h ep k v : Nat}
    (hmem : (k, v) ∈ upsert m h ep) :
    (k = h ∧ v = ep) ∨ (k, v) ∈ m := by
  induction m with
  | nil =>
    simp only [upsert, List.mem_singleton, Prod.mk.injEq] at hmem
    exact Or.inl hmem
  | cons p rest ih =>
    rcases p with ⟨k', v'⟩
    simp only [upsert] at hmem
    split at hmem
    · simp only [List.mem_cons, Prod.mk.injEq] at hmem
      rcases hmem with h1 | h2
      · exact Or.inl h1
      · exact Or.inr (List.mem_cons_of_mem _ h2)
    · simp only [List.mem_cons, Prod.mk.injEq] at hmem
      rcases hmem with ⟨rfl, rfl⟩ | h2
      · exact Or.inr List.mem_cons_self
      · rcases ih h2 with h1 | h3
        · exact Or.inl h1
        · exact Or.inr (List.mem_cons_of_mem _ h3)

private theorem upsert_len_of_hasKey {m : List (Nat × Nat)} {h ep : Nat}
    (hk : hasKey m h = true) :
    (upsert m h ep).length = m.length := by
  induction m with
  | nil => simp [hasKey] at hk
  | cons p rest ih =>
    rcases p with ⟨k, v⟩
    simp only [hasKey, List.any_cons, Bool.or_eq_true, beq_iff_eq] at hk
    simp only [upsert]
    split
    · simp
    · rename_i hne
      rcases hk with rfl | hrest
      · exact absurd rfl hne
      · simp [ih hrest]

private theorem upsert_len_le (m : List (Nat × Nat)) (h ep : Nat) :
    (upsert m h ep).length ≤ m.length + 1 := by
  induction m with
  | nil => simp [upsert]
  | cons p rest ih =>
    rcases p with ⟨k, v⟩
    simp only [upsert]
    split
    · simp
    · simp; omega

structure State where
  ttl : Nat
  maxLocal : Nat
  now : Nat
  dbBlocked : List Nat
  commitEpoch : Nat → Nat
  epoch : Nat
  evictedAtEpoch : Nat
  locallyBlocked : List (Nat × Nat)
  hasSnapshot : Bool
  snapshotBlocked : List Nat
  snapshotCapturedAt : Nat
  snapshotEpoch : Nat
  refreshInflight : Bool
  refreshStartEpoch : Nat
  refreshStartedAt : Nat
  refreshSnapshot : List Nat

def State.init (ttl maxLocal : Nat) : State := {
  ttl := ttl
  maxLocal := maxLocal
  now := 0
  dbBlocked := []
  commitEpoch := fun _ => 0
  epoch := 0
  evictedAtEpoch := 0
  locallyBlocked := []
  hasSnapshot := false
  snapshotBlocked := []
  snapshotCapturedAt := 0
  snapshotEpoch := 0
  refreshInflight := false
  refreshStartEpoch := 0
  refreshStartedAt := 0
  refreshSnapshot := []
}

/-- Fast-path RAM lookup guard: snapshot installed and strictly within capture-time TTL. -/
def canFilterFast (s : State) : Bool :=
  !s.refreshInflight && s.hasSnapshot && decide (s.now - s.snapshotCapturedAt < s.ttl)

inductive Op where
  | filterFast
  | refreshStart
  | refreshOk
  | refreshFail
  | localBlockCommit (h : Nat)
  | localBlockFail (h : Nat)
  | externalBlockCommit (h : Nat)
  | tick
  deriving Repr, DecidableEq

def step (s : State) : Op → State
  | .filterFast => s
  | .refreshStart =>
    if s.refreshInflight then s
    else if s.hasSnapshot && decide (s.now - s.snapshotCapturedAt < s.ttl) then s
    else
      { s with
        refreshInflight := true
        refreshStartEpoch := s.epoch
        refreshStartedAt := s.now
        refreshSnapshot := s.dbBlocked }
  | .refreshOk =>
    if !s.refreshInflight then s
    else if s.now - s.refreshStartedAt ≥ s.ttl then
      { s with
        refreshInflight := false
        refreshStartEpoch := 0
        refreshStartedAt := 0
        refreshSnapshot := [] }
    else if s.refreshStartEpoch < s.evictedAtEpoch then
      { s with
        refreshInflight := true
        refreshStartEpoch := s.epoch
        refreshStartedAt := s.now
        refreshSnapshot := s.dbBlocked }
    else
      { s with
        hasSnapshot := true
        snapshotBlocked := s.refreshSnapshot
        snapshotCapturedAt := s.refreshStartedAt
        snapshotEpoch := s.refreshStartEpoch
        locallyBlocked := s.locallyBlocked.filter (fun p => decide (p.2 > s.refreshStartEpoch))
        refreshInflight := false
        refreshStartEpoch := 0
        refreshStartedAt := 0
        refreshSnapshot := [] }
  | .refreshFail =>
    if !s.refreshInflight then s
    else
      { s with
        refreshInflight := false
        refreshStartEpoch := 0
        refreshStartedAt := 0
        refreshSnapshot := [] }
  | .localBlockCommit h =>
    let nextEpoch := s.epoch + 1
    let nextDb := h :: s.dbBlocked
    let nextCommit := fun x => if x = h then nextEpoch else s.commitEpoch x
    if hasKey s.locallyBlocked h then
      { s with
        dbBlocked := nextDb
        commitEpoch := nextCommit
        epoch := nextEpoch
        locallyBlocked := upsert s.locallyBlocked h nextEpoch }
    else if s.locallyBlocked.length ≥ s.maxLocal then
      { s with
        dbBlocked := nextDb
        commitEpoch := nextCommit
        epoch := nextEpoch
        evictedAtEpoch := nextEpoch
        locallyBlocked := []
        hasSnapshot := false
        snapshotBlocked := []
        snapshotCapturedAt := 0
        snapshotEpoch := 0 }
    else
      { s with
        dbBlocked := nextDb
        commitEpoch := nextCommit
        epoch := nextEpoch
        locallyBlocked := upsert s.locallyBlocked h nextEpoch }
  | .localBlockFail _ => s
  | .externalBlockCommit h =>
    { s with dbBlocked := h :: s.dbBlocked }
  | .tick =>
    { s with now := s.now + 1 }

def run (s : State) (ops : List Op) : State :=
  ops.foldl step s

/-- Core inductive safety invariant across arbitrary `ttl`, `maxLocal`, `now`, hashes, and histories. -/
def Inv (s : State) : Prop :=
  s.evictedAtEpoch ≤ s.epoch ∧
  s.locallyBlocked.length ≤ s.maxLocal ∧
  (s.hasSnapshot = true → s.snapshotCapturedAt ≤ s.now) ∧
  (∀ h ep, (h, ep) ∈ s.locallyBlocked → h ∈ s.dbBlocked ∧ ep ≤ s.epoch) ∧
  (∀ h, h ∈ s.snapshotBlocked → h ∈ s.dbBlocked) ∧
  (∀ h, s.commitEpoch h > 0 → h ∈ s.dbBlocked ∧ s.commitEpoch h ≤ s.epoch) ∧
  (s.hasSnapshot = true →
    s.evictedAtEpoch ≤ s.snapshotEpoch ∧
    s.snapshotEpoch ≤ s.epoch ∧
    (∀ h, s.commitEpoch h > 0 →
      (s.commitEpoch h ≤ s.snapshotEpoch → h ∈ s.snapshotBlocked) ∧
      (s.commitEpoch h > s.snapshotEpoch → ∃ ep, (h, ep) ∈ s.locallyBlocked ∧ ep ≥ s.commitEpoch h))) ∧
  (s.hasSnapshot = false →
    ∀ h, s.commitEpoch h > s.evictedAtEpoch → ∃ ep, (h, ep) ∈ s.locallyBlocked ∧ ep ≥ s.commitEpoch h) ∧
  (s.refreshInflight = true →
    s.refreshStartEpoch ≤ s.epoch ∧
    s.refreshStartedAt ≤ s.now ∧
    (s.hasSnapshot = true → s.snapshotEpoch ≤ s.refreshStartEpoch) ∧
    (∀ h, h ∈ s.refreshSnapshot → h ∈ s.dbBlocked) ∧
    (∀ h, s.commitEpoch h > 0 → s.commitEpoch h ≤ s.refreshStartEpoch → h ∈ s.refreshSnapshot))

theorem init_inv (ttl maxLocal : Nat) :
    Inv (State.init ttl maxLocal) := by
  simp [Inv, State.init]

theorem step_preserves_inv (s : State) (op : Op) (hinv : Inv s) :
    Inv (step s op) := by
  rcases hinv with ⟨hev, hlen, hcap, hloc, hsnapdb, hcomm, hhas, hnohas, hinf⟩
  cases op with
  | filterFast =>
    exact ⟨hev, hlen, hcap, hloc, hsnapdb, hcomm, hhas, hnohas, hinf⟩
  | refreshStart =>
    simp only [step]
    by_cases hri : s.refreshInflight = true
    · simp only [hri, ↓reduceIte]
      exact ⟨hev, hlen, hcap, hloc, hsnapdb, hcomm, hhas, hnohas, hinf⟩
    · simp only [hri, Bool.false_eq_true, ↓reduceIte]
      by_cases hfresh : (s.hasSnapshot && decide (s.now - s.snapshotCapturedAt < s.ttl)) = true
      · simp only [hfresh, ↓reduceIte]
        exact ⟨hev, hlen, hcap, hloc, hsnapdb, hcomm, hhas, hnohas, hinf⟩
      · simp only [hfresh, Bool.false_eq_true, ↓reduceIte, Inv]
        refine ⟨hev, hlen, hcap, hloc, hsnapdb, hcomm, hhas, hnohas, ?_⟩
        intro _
        refine ⟨Nat.le_refl _, Nat.le_refl _, fun hs => (hhas hs).2.1, fun _ hx => hx, fun h hc _ => (hcomm h hc).1⟩
  | refreshOk =>
    simp only [step]
    by_cases hri : s.refreshInflight = true
    · simp only [hri, Bool.not_true, Bool.false_eq_true, ↓reduceIte]
      rcases hinf hri with ⟨hrse, hrsa, hrsnap, hrdb, hrcomm⟩
      by_cases hexp : s.now - s.refreshStartedAt ≥ s.ttl
      · simp only [hexp, ↓reduceIte, Inv]
        exact ⟨hev, hlen, hcap, hloc, hsnapdb, hcomm, hhas, hnohas, by simp⟩
      · simp only [hexp, ↓reduceIte]
        by_cases hstale : s.refreshStartEpoch < s.evictedAtEpoch
        · simp only [hstale, ↓reduceIte, Inv]
          refine ⟨hev, hlen, hcap, hloc, hsnapdb, hcomm, hhas, hnohas, ?_⟩
          intro _
          refine ⟨Nat.le_refl _, Nat.le_refl _, fun hs => (hhas hs).2.1, fun _ hx => hx, fun h hc _ => (hcomm h hc).1⟩
        · simp only [hstale, ↓reduceIte, Inv]
          have hevle : s.evictedAtEpoch ≤ s.refreshStartEpoch := by omega
          refine ⟨hev, ?_, fun _ => hrsa, ?_, hrdb, hcomm, ?_, by simp, by simp⟩
          · exact Nat.le_trans (List.length_filter_le _ _) hlen
          · intro h ep hmem
            simp only [List.mem_filter, decide_eq_true_eq] at hmem
            exact hloc h ep hmem.1
          · intro _
            refine ⟨hevle, hrse, ?_⟩
            intro h hc
            refine ⟨fun hle => hrcomm h hc hle, fun hgt => ?_⟩
            have hpre : ∃ ep, (h, ep) ∈ s.locallyBlocked ∧ ep ≥ s.commitEpoch h := by
              cases hs : s.hasSnapshot with
              | true =>
                have hsle := hrsnap hs
                exact ((hhas hs).2.2 h hc).2 (by omega)
              | false =>
                exact hnohas hs h (by omega)
            rcases hpre with ⟨ep, hmem, hep⟩
            refine ⟨ep, ?_, hep⟩
            simp only [List.mem_filter, decide_eq_true_eq]
            exact ⟨hmem, by omega⟩
    · simp only [hri, Bool.not_false, ↓reduceIte]
      exact ⟨hev, hlen, hcap, hloc, hsnapdb, hcomm, hhas, hnohas, hinf⟩
  | refreshFail =>
    simp only [step]
    by_cases hri : s.refreshInflight = true
    · simp only [hri, Bool.not_true, Bool.false_eq_true, ↓reduceIte, Inv]
      exact ⟨hev, hlen, hcap, hloc, hsnapdb, hcomm, hhas, hnohas, by simp⟩
    · simp only [hri, Bool.not_false, ↓reduceIte]
      exact ⟨hev, hlen, hcap, hloc, hsnapdb, hcomm, hhas, hnohas, hinf⟩
  | localBlockCommit h =>
    simp only [step]
    by_cases hhk : hasKey s.locallyBlocked h = true
    · simp only [hhk, ↓reduceIte, Inv]
      refine ⟨by omega, by rw [upsert_len_of_hasKey hhk]; exact hlen, hcap, ?_, ?_, ?_, ?_, ?_, ?_⟩
      · intro k ep hmem
        rcases mem_upsert_weak hmem with ⟨rfl, rfl⟩ | hold
        · exact ⟨List.mem_cons_self, Nat.le_refl _⟩
        · have ⟨hdb, hep⟩ := hloc k ep hold
          exact ⟨List.mem_cons_of_mem _ hdb, by omega⟩
      · intro k hk
        exact List.mem_cons_of_mem _ (hsnapdb k hk)
      · intro k hc
        by_cases hkh : k = h
        · subst hkh
          simp only [↓reduceIte]
          exact ⟨List.mem_cons_self, Nat.le_refl _⟩
        · simp only [hkh, ↓reduceIte] at hc ⊢
          have ⟨hdb, hep⟩ := hcomm k hc
          exact ⟨List.mem_cons_of_mem _ hdb, by omega⟩
      · intro hs
        rcases hhas hs with ⟨h1, h2, h3⟩
        refine ⟨h1, by omega, ?_⟩
        intro k hc
        by_cases hkh : k = h
        · subst hkh
          simp only [↓reduceIte]
          refine ⟨fun hle => by omega, fun _ => ⟨s.epoch + 1, upsert_mem_self _ _ _, Nat.le_refl _⟩⟩
        · simp only [hkh, ↓reduceIte] at hc ⊢
          refine ⟨(h3 k hc).1, fun hgt => ?_⟩
          rcases (h3 k hc).2 hgt with ⟨ep, hmem, hep⟩
          exact ⟨ep, upsert_mem_of_ne hkh hmem, hep⟩
      · intro hs k hgt
        by_cases hkh : k = h
        · subst hkh
          simp only [↓reduceIte]
          exact ⟨s.epoch + 1, upsert_mem_self _ _ _, Nat.le_refl _⟩
        · simp only [hkh, ↓reduceIte] at hgt ⊢
          rcases hnohas hs k hgt with ⟨ep, hmem, hep⟩
          exact ⟨ep, upsert_mem_of_ne hkh hmem, hep⟩
      · intro hri
        rcases hinf hri with ⟨h1, h2, h3, h4, h5⟩
        refine ⟨by omega, h2, h3, fun k hk => List.mem_cons_of_mem _ (h4 k hk), ?_⟩
        intro k hc hle
        by_cases hkh : k = h
        · subst hkh
          simp only [↓reduceIte] at hle
          omega
        · simp only [hkh, ↓reduceIte] at hc hle
          exact h5 k hc hle
    · simp only [hhk, Bool.false_eq_true, ↓reduceIte]
      by_cases hfull : s.locallyBlocked.length ≥ s.maxLocal
      · simp only [hfull, ↓reduceIte, Inv]
        refine ⟨Nat.le_refl _, Nat.zero_le _, by simp, by simp, by simp, ?_, by simp, ?_, ?_⟩
        · intro k hc
          by_cases hkh : k = h
          · subst hkh
            simp only [↓reduceIte]
            exact ⟨List.mem_cons_self, Nat.le_refl _⟩
          · simp only [hkh, ↓reduceIte] at hc ⊢
            have ⟨hdb, hep⟩ := hcomm k hc
            exact ⟨List.mem_cons_of_mem _ hdb, by omega⟩
        · intro _ k hgt
          by_cases hkh : k = h
          · subst hkh
            simp only [↓reduceIte] at hgt
            omega
          · simp only [hkh, ↓reduceIte] at hgt
            have hc : s.commitEpoch k > 0 := by omega
            have hep := (hcomm k hc).2
            omega
        · intro hri
          rcases hinf hri with ⟨h1, h2, _, h4, h5⟩
          refine ⟨by omega, h2, by simp, fun k hk => List.mem_cons_of_mem _ (h4 k hk), ?_⟩
          intro k hc hle
          by_cases hkh : k = h
          · subst hkh
            simp only [↓reduceIte] at hle
            omega
          · simp only [hkh, ↓reduceIte] at hc hle
            exact h5 k hc hle
      · simp only [hfull, ↓reduceIte, Inv]
        have hlen' : (upsert s.locallyBlocked h (s.epoch + 1)).length ≤ s.maxLocal := by
          have := upsert_len_le s.locallyBlocked h (s.epoch + 1)
          omega
        refine ⟨by omega, hlen', hcap, ?_, ?_, ?_, ?_, ?_, ?_⟩
        · intro k ep hmem
          rcases mem_upsert_weak hmem with ⟨rfl, rfl⟩ | hold
          · exact ⟨List.mem_cons_self, Nat.le_refl _⟩
          · have ⟨hdb, hep⟩ := hloc k ep hold
            exact ⟨List.mem_cons_of_mem _ hdb, by omega⟩
        · intro k hk
          exact List.mem_cons_of_mem _ (hsnapdb k hk)
        · intro k hc
          by_cases hkh : k = h
          · subst hkh
            simp only [↓reduceIte]
            exact ⟨List.mem_cons_self, Nat.le_refl _⟩
          · simp only [hkh, ↓reduceIte] at hc ⊢
            have ⟨hdb, hep⟩ := hcomm k hc
            exact ⟨List.mem_cons_of_mem _ hdb, by omega⟩
        · intro hs
          rcases hhas hs with ⟨h1, h2, h3⟩
          refine ⟨h1, by omega, ?_⟩
          intro k hc
          by_cases hkh : k = h
          · subst hkh
            simp only [↓reduceIte]
            refine ⟨fun hle => by omega, fun _ => ⟨s.epoch + 1, upsert_mem_self _ _ _, Nat.le_refl _⟩⟩
          · simp only [hkh, ↓reduceIte] at hc ⊢
            refine ⟨(h3 k hc).1, fun hgt => ?_⟩
            rcases (h3 k hc).2 hgt with ⟨ep, hmem, hep⟩
            exact ⟨ep, upsert_mem_of_ne hkh hmem, hep⟩
        · intro hs k hgt
          by_cases hkh : k = h
          · subst hkh
            simp only [↓reduceIte]
            exact ⟨s.epoch + 1, upsert_mem_self _ _ _, Nat.le_refl _⟩
          · simp only [hkh, ↓reduceIte] at hgt ⊢
            rcases hnohas hs k hgt with ⟨ep, hmem, hep⟩
            exact ⟨ep, upsert_mem_of_ne hkh hmem, hep⟩
        · intro hri
          rcases hinf hri with ⟨h1, h2, h3, h4, h5⟩
          refine ⟨by omega, h2, h3, fun k hk => List.mem_cons_of_mem _ (h4 k hk), ?_⟩
          intro k hc hle
          by_cases hkh : k = h
          · subst hkh
            simp only [↓reduceIte] at hle
            omega
          · simp only [hkh, ↓reduceIte] at hc hle
            exact h5 k hc hle
  | localBlockFail _ =>
    exact ⟨hev, hlen, hcap, hloc, hsnapdb, hcomm, hhas, hnohas, hinf⟩
  | externalBlockCommit h =>
    simp only [step, Inv]
    refine ⟨hev, hlen, hcap,
      fun k ep hm => ⟨List.mem_cons_of_mem _ (hloc k ep hm).1, (hloc k ep hm).2⟩,
      fun k hk => List.mem_cons_of_mem _ (hsnapdb k hk),
      fun k hc => ⟨List.mem_cons_of_mem _ (hcomm k hc).1, (hcomm k hc).2⟩,
      hhas, hnohas, ?_⟩
    intro hri
    rcases hinf hri with ⟨h1, h2, h3, h4, h5⟩
    exact ⟨h1, h2, h3, fun k hk => List.mem_cons_of_mem _ (h4 k hk), h5⟩
  | tick =>
    simp only [step, Inv]
    refine ⟨hev, hlen, fun hs => Nat.le_succ_of_le (hcap hs), hloc, hsnapdb, hcomm, hhas, hnohas, ?_⟩
    intro hri
    rcases hinf hri with ⟨h1, h2, h3, h4, h5⟩
    exact ⟨h1, Nat.le_succ_of_le h2, h3, h4, h5⟩

theorem run_preserves_inv (s : State) (ops : List Op) (hinv : Inv s) :
    Inv (run s ops) := by
  induction ops generalizing s with
  | nil => exact hinv
  | cons op rest ih => exact ih (step s op) (step_preserves_inv s op hinv)

/-- Every locally committed block is always observed whenever a snapshot is installed,
for arbitrary TTL, override cap, hashes, and interleavings of refreshes and evictions. -/
theorem run_local_blocks_never_lost (ttl maxLocal : Nat) (ops : List Op) :
    let final := run (State.init ttl maxLocal) ops
    final.hasSnapshot = true →
      ∀ h, final.commitEpoch h > 0 →
        h ∈ final.snapshotBlocked ∨ hasOverride final.locallyBlocked h := by
  dsimp only
  have hinv := run_preserves_inv (State.init ttl maxLocal) ops (init_inv ttl maxLocal)
  intro hs h hc
  have hpart := (hinv.2.2.2.2.2.2.1 hs).2.2 h hc
  by_cases hle : (run (State.init ttl maxLocal) ops).commitEpoch h ≤
      (run (State.init ttl maxLocal) ops).snapshotEpoch
  · exact Or.inl (hpart.1 hle)
  · rcases hpart.2 (by omega) with ⟨ep, hmem, _⟩
    exact Or.inr ⟨ep, hmem⟩

/-- No uncommitted hash ever appears in `locallyBlocked` or `snapshotBlocked`. -/
theorem run_no_uncommitted_override (ttl maxLocal : Nat) (ops : List Op) :
    let final := run (State.init ttl maxLocal) ops
    (∀ h ep, (h, ep) ∈ final.locallyBlocked → h ∈ final.dbBlocked) ∧
    (∀ h, h ∈ final.snapshotBlocked → h ∈ final.dbBlocked) := by
  have hinv := run_preserves_inv (State.init ttl maxLocal) ops (init_inv ttl maxLocal)
  exact ⟨fun h ep hm => (hinv.2.2.2.1 h ep hm).1, hinv.2.2.2.2.1⟩

private theorem step_preserves_maxLocal (s : State) (op : Op) :
    (step s op).maxLocal = s.maxLocal := by
  cases op with
  | filterFast => rfl
  | refreshStart =>
    simp only [step]
    split <;> try rfl
    split <;> rfl
  | refreshOk =>
    simp only [step]
    split <;> try rfl
    split <;> try rfl
    split <;> rfl
  | refreshFail =>
    simp only [step]
    split <;> rfl
  | localBlockCommit h =>
    simp only [step]
    split <;> try rfl
    split <;> rfl
  | localBlockFail _ => rfl
  | externalBlockCommit _ => rfl
  | tick => rfl

/-- Local overrides never exceed `maxLocal` for any cap and any operation sequence. -/
theorem run_local_overrides_bounded (ttl maxLocal : Nat) (ops : List Op) :
    (run (State.init ttl maxLocal) ops).locallyBlocked.length ≤ maxLocal := by
  have hinv := run_preserves_inv (State.init ttl maxLocal) ops (init_inv ttl maxLocal)
  have hmax : ∀ (s : State) (os : List Op), (run s os).maxLocal = s.maxLocal := by
    intro s os
    induction os generalizing s with
    | nil => rfl
    | cons o tl ih =>
      rw [run, List.foldl_cons]
      simpa [run, step_preserves_maxLocal s o] using ih (step s o)
  have hm := hmax (State.init ttl maxLocal) ops
  have hb := hinv.2.1
  rw [hm] at hb
  exact hb

/-- A failed DB refresh fails closed: snapshot presence, contents, capture time, and local
overrides remain completely unchanged. -/
theorem refresh_fail_preserves_snapshot (s : State) :
    let after := step s .refreshFail
    after.hasSnapshot = s.hasSnapshot ∧
    after.snapshotBlocked = s.snapshotBlocked ∧
    after.snapshotCapturedAt = s.snapshotCapturedAt ∧
    after.locallyBlocked = s.locallyBlocked ∧
    after.refreshInflight = false := by
  simp only [step]
  by_cases hri : s.refreshInflight = true
  · simp [hri]
  · simp [hri]

/-- A slow DB read that arrives already at or past `ttl` measured from capture start is discarded
and fails closed without installing or extending any cached snapshot. -/
theorem refresh_ok_expired_fails_closed (s : State)
    (hri : s.refreshInflight = true)
    (hexp : s.now - s.refreshStartedAt ≥ s.ttl) :
    let after := step s .refreshOk
    after.hasSnapshot = s.hasSnapshot ∧
    after.snapshotBlocked = s.snapshotBlocked ∧
    after.snapshotCapturedAt = s.snapshotCapturedAt ∧
    after.locallyBlocked = s.locallyBlocked ∧
    after.refreshInflight = false := by
  simp [step, hri, hexp]

/-- A DB read that completes within `ttl` measured from capture start (without a concurrent cap
eviction) installs a snapshot clocked from `refreshStartedAt`, strictly fresher than `ttl`. -/
theorem refresh_ok_fresh_clocks_from_capture (s : State)
    (hri : s.refreshInflight = true)
    (hfresh : s.now - s.refreshStartedAt < s.ttl)
    (hnoevict : s.evictedAtEpoch ≤ s.refreshStartEpoch) :
    let after := step s .refreshOk
    after.hasSnapshot = true ∧
    after.snapshotCapturedAt = s.refreshStartedAt ∧
    after.now - after.snapshotCapturedAt < s.ttl ∧
    after.refreshInflight = false := by
  have hnotexp : ¬ (s.now - s.refreshStartedAt ≥ s.ttl) := by omega
  have hnotlt : ¬ (s.refreshStartEpoch < s.evictedAtEpoch) := by omega
  simp [step, hri, hnotexp, hnotlt, hfresh]

/-- Fast-path RAM hits are only permitted while elapsed time from capture is strictly `< ttl`. -/
theorem filter_fast_within_capture_ttl (s : State) (hok : canFilterFast s = true) :
    s.hasSnapshot = true ∧ s.now - s.snapshotCapturedAt < s.ttl := by
  simp only [canFilterFast, Bool.and_eq_true, decide_eq_true_eq] at hok
  exact ⟨hok.1.2, hok.2⟩

/-- A failed local block write leaves all cache and DB state unchanged. -/
theorem local_block_fail_preserves_cache (s : State) (h : Nat) :
    step s (.localBlockFail h) = s := rfl

/-- A refresh started (when eligible) and completed immediately (within positive `ttl`) after
`h` is committed in `dbBlocked` observes `h` in the installed snapshot clocked at `s.now`. -/
theorem refresh_after_commit_observes_block (s : State) (h : Nat)
    (hinv : Inv s)
    (httl : s.ttl > 0)
    (hdb : h ∈ s.dbBlocked)
    (hnotinf : s.refreshInflight = false)
    (hneed : s.hasSnapshot = false ∨ s.now - s.snapshotCapturedAt ≥ s.ttl) :
    let after := step (step s .refreshStart) .refreshOk
    after.hasSnapshot = true ∧ after.snapshotCapturedAt = s.now ∧ h ∈ after.snapshotBlocked := by
  have hev := hinv.1
  have hguard : (s.hasSnapshot && decide (s.now - s.snapshotCapturedAt < s.ttl)) = false := by
    rcases hneed with hns | hge
    · simp [hns]
    · simp [Nat.not_lt.mpr hge]
  have httl_ne : s.ttl ≠ 0 := by omega
  have hnotlt : ¬ (s.epoch < s.evictedAtEpoch) := by omega
  simp [step, hnotinf, hguard, httl_ne, hnotlt, hdb]

/-- Monotonicity of committed DB hashes, epochs, and logical clock across every single step. -/
def Monotone (a b : State) : Prop :=
  (∀ h, h ∈ a.dbBlocked → h ∈ b.dbBlocked) ∧
  a.epoch ≤ b.epoch ∧
  a.evictedAtEpoch ≤ b.evictedAtEpoch ∧
  a.now ≤ b.now

theorem step_monotone (s : State) (op : Op) (hinv : Inv s) :
    Monotone s (step s op) := by
  have hev := hinv.1
  cases op with
  | filterFast =>
    exact ⟨fun _ hx => hx, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _⟩
  | refreshStart =>
    simp only [step, Monotone]
    split
    · exact ⟨fun _ hx => hx, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _⟩
    · split <;> exact ⟨fun _ hx => hx, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _⟩
  | refreshOk =>
    simp only [step, Monotone]
    split
    · exact ⟨fun _ hx => hx, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _⟩
    · split
      · exact ⟨fun _ hx => hx, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _⟩
      · split <;> exact ⟨fun _ hx => hx, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _⟩
  | refreshFail =>
    simp only [step, Monotone]
    split <;> exact ⟨fun _ hx => hx, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _⟩
  | localBlockCommit h =>
    simp only [step, Monotone]
    split
    · exact ⟨fun _ hx => List.mem_cons_of_mem _ hx, Nat.le_add_right _ _, Nat.le_refl _, Nat.le_refl _⟩
    · split
      · refine ⟨fun _ hx => List.mem_cons_of_mem _ hx, Nat.le_add_right _ _, ?_, Nat.le_refl _⟩
        dsimp only
        omega
      · exact ⟨fun _ hx => List.mem_cons_of_mem _ hx, Nat.le_add_right _ _, Nat.le_refl _, Nat.le_refl _⟩
  | localBlockFail _ =>
    exact ⟨fun _ hx => hx, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _⟩
  | externalBlockCommit h =>
    exact ⟨fun _ hx => List.mem_cons_of_mem _ hx, Nat.le_refl _, Nat.le_refl _, Nat.le_refl _⟩
  | tick =>
    exact ⟨fun _ hx => hx, Nat.le_refl _, Nat.le_refl _, Nat.le_add_right _ _⟩

/-!
## Executable conformance checking over runtime JSON snapshots
-/

structure Snapshot where
  ttl : Nat
  maxLocal : Nat
  dbBlocked : List Nat
  localCommitted : List Nat
  epoch : Nat
  evictedAtEpoch : Nat
  locallyBlocked : List (Nat × Nat)
  hasSnapshot : Bool
  snapshotBlocked : List Nat
  snapshotAge : Nat
  snapshotCaptureAge : Nat
  refreshInflight : Bool
  refreshAge : Nat
  lastFilterOk : Bool
  failedOpen : Bool
  servedExpired : Bool
  refusedValid : Bool
  deriving Repr, DecidableEq

def Snapshot.fits (s : Snapshot) : Bool :=
  decide (
    s.evictedAtEpoch ≤ s.epoch ∧
    s.locallyBlocked.length ≤ s.maxLocal ∧
    s.snapshotAge ≤ s.ttl ∧
    s.snapshotCaptureAge ≤ s.ttl ∧
    s.refreshAge ≤ s.ttl ∧
    (s.hasSnapshot = true → s.snapshotAge = s.snapshotCaptureAge) ∧
    s.failedOpen = false ∧
    s.servedExpired = false ∧
    s.refusedValid = false ∧
    (∀ p ∈ s.locallyBlocked, p.1 ∈ s.dbBlocked ∧ p.2 ≤ s.epoch) ∧
    (∀ h ∈ s.snapshotBlocked, h ∈ s.dbBlocked) ∧
    (∀ h ∈ s.localCommitted, h ∈ s.dbBlocked) ∧
    (s.hasSnapshot = true →
      ∀ h ∈ s.localCommitted,
        h ∈ s.snapshotBlocked ∨ hasKey s.locallyBlocked h = true)
  )

def Snapshot.follows (a b : Snapshot) : Bool :=
  decide (
    a.ttl = b.ttl ∧
    a.maxLocal = b.maxLocal ∧
    a.epoch ≤ b.epoch ∧
    a.evictedAtEpoch ≤ b.evictedAtEpoch ∧
    (∀ h ∈ a.dbBlocked, h ∈ b.dbBlocked) ∧
    (∀ h ∈ a.localCommitted, h ∈ b.localCommitted) ∧
    (a.refreshInflight = true ∧ b.refreshInflight = false ∧ b.lastFilterOk = true →
      a.refreshAge < a.ttl ∧ b.hasSnapshot = true ∧ b.snapshotAge = a.refreshAge)
  )

theorem Snapshot.fits_implies_safe (s : Snapshot) (ok : s.fits = true) :
    s.locallyBlocked.length ≤ s.maxLocal ∧
    (s.hasSnapshot = true → s.snapshotAge = s.snapshotCaptureAge) ∧
    s.failedOpen = false ∧
    s.servedExpired = false ∧
    s.refusedValid = false ∧
    (∀ p ∈ s.locallyBlocked, p.1 ∈ s.dbBlocked) ∧
    (s.hasSnapshot = true →
      ∀ h ∈ s.localCommitted,
        h ∈ s.snapshotBlocked ∨ hasOverride s.locallyBlocked h) := by
  simp only [Snapshot.fits, decide_eq_true_eq] at ok
  rcases ok with ⟨_, hlen, _, _, _, hcap, hfo, hse, hrv, hloc, _, _, hlocal⟩
  refine ⟨hlen, hcap, hfo, hse, hrv, fun p hp => (hloc p hp).1, fun hs h hc => ?_⟩
  rcases hlocal hs h hc with hsnap | hkey
  · exact Or.inl hsnap
  · exact Or.inr ((hasKey_eq_true_iff s.locallyBlocked h).mp hkey)

def checkHistory : List Snapshot → Bool
  | [] => false
  | [s] => s.fits
  | s :: t :: rest => s.fits && s.follows t && checkHistory (t :: rest)

theorem checkHistory_sound (xs : List Snapshot) (ok : checkHistory xs = true) :
    ∀ s ∈ xs,
      s.locallyBlocked.length ≤ s.maxLocal ∧
      (s.hasSnapshot = true → s.snapshotAge = s.snapshotCaptureAge) ∧
      s.failedOpen = false ∧
      s.servedExpired = false ∧
      s.refusedValid = false ∧
      (∀ p ∈ s.locallyBlocked, p.1 ∈ s.dbBlocked) ∧
      (s.hasSnapshot = true →
        ∀ h ∈ s.localCommitted,
          h ∈ s.snapshotBlocked ∨ hasOverride s.locallyBlocked h) := by
  induction xs with
  | nil => simp [checkHistory] at ok
  | cons s rest ih =>
    cases rest with
    | nil =>
      simp only [checkHistory] at ok
      have h := Snapshot.fits_implies_safe s ok
      intro x hx
      simp only [List.mem_singleton] at hx
      subst hx
      exact h
    | cons t tl =>
      simp only [checkHistory, Bool.and_eq_true] at ok
      rcases ok with ⟨⟨hfit, _⟩, hrest⟩
      have h := Snapshot.fits_implies_safe s hfit
      intro x hx
      simp only [List.mem_cons] at hx
      rcases hx with rfl | hx
      · exact h
      · exact ih hrest x (List.mem_cons.mpr hx)

end Bitmagnet.Crawler.CachedBlockFilter
