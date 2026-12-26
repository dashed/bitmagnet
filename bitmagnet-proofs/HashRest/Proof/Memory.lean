module
public import HashRest.Proof.Made
public import HashRest.Proof.Histories
/-! A bucket of the translated code after any number of lookups. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open HashRest

namespace bitmagnet_hash_rest

/-- The end of a lookup, as the code hears of it. -/
structure Call where
  key : Key
  minute : U64
  ended : End

def Call.lookup (c : Call) : Lookup := lookupOf c.key c.minute c.ended

/-- A bucket with so many places, all of them free. -/
def freeBucket (places : Usize) : Slice Entry :=
  Slice.from (List.replicate places.val Entry.FREE) (by rw [List.length_replicate]; scalar_tac)

theorem freeBucket_val (places : Usize) : (freeBucket places).val = List.replicate places.val Entry.FREE :=
  Slice.from_val _ _

/-- What the code makes of a bucket, one call after the other. -/
def afterCalls (bucket : Slice Entry) : List Call → Result (Slice Entry)
  | [] => ok bucket
  | c :: calls => do
    let next ← ended bucket c.key c.minute c.ended
    afterCalls next calls

variable {now later : Nat} {bucket : Slice Entry} {b : List Place} {places : Nat} {past : List Lookup}

theorem Looks.goes_on {l : List Entry} (looks : Looks now l b) (from' : now ≤ later)
    (young : later + 360 < 1048576) : Looks later l b := by
  refine List.Forall₂.imp (fun e x h => ?_) looks
  match x, h with
  | none, h => exact h
  | some _, h => exact And.intro h.1 (h.2.goes_on from' young)

theorem free_looks (places : Usize) (now : Nat) :
    Looks now (freeBucket places).val (List.replicate places.val none) := by
  unfold Looks
  rw [freeBucket_val, List.forall₂_iff_get]
  refine ⟨by simp, fun i h h' => ?_⟩
  simp [Holds, Entry.FREE]

theorem Run.few (r : Run places past b) (i p : Nat) (e : HashRest.Entry) (h : b[i]? = some (some (p, e))) :
    e.failures ≤ 4 := (HashRest.Run.reason r ⟨i, h⟩).2

/-- The bucket always has what the specification lets it have. -/
theorem afterCalls_spec (some' : 0 < places) (young : later + 360 < 1048576) : ∀ (calls : List Call) (now : Nat)
    (past : List Lookup) (bucket : Slice Entry) (b : List Place), Run places past b → Looks now bucket.val b →
    (∀ c ∈ calls, now ≤ c.minute.val) → InOrder (calls.map (·.lookup)) later → now ≤ later →
    afterCalls bucket calls ⦃ r =>
      ∃ b', Run places (past ++ calls.map (·.lookup)) b' ∧ Looks later r.val b' ⦄ := by
  intro calls
  induction calls with
  | nil =>
    intro now past bucket b run looks _ _ from'
    simp only [afterCalls, spec_ok, List.map_nil, List.append_nil]
    exact ⟨b, run, looks.goes_on from' young⟩
  | cons c calls ih =>
    intro now past bucket b run looks since order from'
    obtain ⟨up, top⟩ := order
    simp only [List.map_cons, List.pairwise_cons, List.mem_cons, forall_eq_or_imp] at up top since
    have here : c.minute.val ≤ later := top.1
    have looks := looks.goes_on since.1 (by omega : c.minute.val + 360 < 1048576)
    unfold afterCalls
    apply spec_bind (ended_spec looks run.unique (by rw [looks.length_eq, run.length]; exact some') (Run.few run)
      c.key c.minute rfl c.ended)
    rintro next ⟨b', looks', step⟩
    have run' := HashRest.Run.step run step
    apply spec_mono (ih c.minute.val _ next b' run' looks' ?_ ⟨up.2, top.2⟩ here)
    · rintro r ⟨b'', run'', looks''⟩
      exact ⟨b'', by simpa [Call.lookup] using run'', looks''⟩
    · intro d hd
      exact up.1 _ (List.mem_map_of_mem hd)

theorem memory_spec (places : Usize) (some' : 0 < places.val) (calls : List Call) (now : Nat)
    (order : InOrder (calls.map (·.lookup)) now) (young : now + 360 < 1048576) :
    afterCalls (freeBucket places) calls ⦃ r =>
      ∃ b, Run places.val (calls.map (·.lookup)) b ∧ Looks now r.val b ⦄ := by
  have h := afterCalls_spec some' young calls 0 [] (freeBucket places) _ .start (free_looks places 0) (by simp) order
    (Nat.zero_le _)
  simpa using h

/-- For any minutes at all. -/
theorem afterCalls_made : ∀ (calls : List Call) (bucket : Slice Entry), AllSound bucket.val →
    afterCalls bucket calls ⦃ r => AllSound r.val ⦄ := by
  intro calls
  induction calls with
  | nil => intro bucket h; simpa [afterCalls] using h
  | cons c calls ih =>
    intro bucket h
    unfold afterCalls
    apply spec_bind (ended_made h c.key c.minute c.ended)
    rintro next ⟨h, _⟩
    exact ih next h

theorem free_made (places : Usize) : AllSound (freeBucket places).val := by
  intro e he
  rw [freeBucket_val] at he
  obtain rfl := List.eq_of_mem_replicate he
  exact .inl (by simp [Entry.FREE])

/-- At some point in the next six hours nothing rests any more. -/
theorem known_ends (made : AllSound bucket.val) (key : Key) (now : U64) (room : now.val + 360 ≤ U64.max) :
    ∃ later : U64, now.val ≤ later.val ∧ later.val ≤ now.val + 360 ∧
      known bucket key later ⦃ r => r.rests = false ⦄ := by
  rcases known_made made key _ rfl with h | ⟨i, lt, _, h⟩
  · exact ⟨now, by omega, by omega, spec_mono (h now) fun r h => h.2⟩
  · obtain ⟨d, short, over⟩ := over_in_time (bucket.val[i].bits.val / 8) now.val
    refine ⟨UScalar.ofNatCore (now.val + d) (by scalar_tac), by simp, by simpa using short, ?_⟩
    refine spec_mono (h _) fun r h => ?_
    have h := h.2
    simp only [UScalar.ofNatCore_val_eq] at h
    cases hr : r.rests with
    | false => rfl
    | true => have := (h.1 hr).2; omega

end bitmagnet_hash_rest
