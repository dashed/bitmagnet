module
public import HashRest.Proof.Memory
/-!
# A hash that wasn't found rests, but not for long, and no other hash does

About `bitmagnet_hash_rest`, the Rust crate, translated by Aeneas. `f x ⦃ r => P r ⦄` says that the call `f x` ends,
without a panic and without an overflow, and that its result has the property `P`.

`freeBucket` is a bucket in which every place is free, and `afterCalls` calls `ended` for one lookup after the other.
So most of this is about any number of lookups of any hashes, in the order in which they end. `Spec.lean` says what
there is to know of a hash after them, which is `remembered`.

**What tells hashes apart.** The code only sees a `Key`, and of its mark only the first 41 bits (`Key.print`). Two
hashes with the same bits are one to it. That the mark comes from the hash is up to whoever calls it.

**The time.** `now` is a number of minutes. Where a theorem asks for `now + 360 < 1048576`, it is about the first two
years of a process, less a few hours.
-/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open HashRest

namespace bitmagnet_hash_rest

/-- What tells a hash from others. -/
def Key.print (key : Key) : Nat := key.mark.val / 8388608

variable {places : Usize} {calls : List Call} {now : U64}

/-- **A hash rests only for a reason:** less than six hours ago a lookup of it has failed, or its metadata couldn't be
read, or its peers were too busy, and no later lookup has found it. The hashes that are there to compare with never
rest. That holds however many hashes there are, and however few places. -/
theorem a_rest_has_a_reason (some' : 0 < places.val) (order : InOrder (calls.map (·.lookup)) now.val)
    (young : now.val + 360 < 1048576) (key : Key) :
    afterCalls (freeBucket places) calls ⦃ bucket => known bucket key now ⦃ k => k.rests = true →
      key.group ≠ .AsBefore ∧ ∃ before c later, calls = before ++ c :: later ∧ c.key.print = key.print ∧
        (c.ended = .Failed ∨ c.ended = .Unreadable ∨ c.ended = .Busy) ∧ now.val < c.minute.val + 360 ∧
        ∀ d ∈ later, d.key.print = key.print → d.ended ≠ .Found ⦄ ⦄ := by
  apply spec_mono (memory_spec places some' calls now.val order young)
  rintro bucket ⟨b, run, looks⟩
  obtain ⟨k, has⟩ := says_exists b key.print
  apply spec_mono (known_spec looks run.unique key now rfl has)
  rintro r ⟨_, rests⟩ yes
  rw [yes] at rests
  match k, has, rests with
  | none, _, rests => simp [restsAt] at rests
  | some e, has, rests =>
    simp only [restsAt, Option.elim, Bool.true_eq, Bool.and_eq_true, decide_eq_true_eq] at rests
    obtain ⟨may, still⟩ := rests
    refine ⟨fun h => by simp [h, mayRest] at may, ?_⟩
    obtain ⟨before, l, later, eq, own, reason, soon, none'⟩ := (HashRest.Run.reason run has).1
    obtain ⟨before', rest, rfl, rfl, eq'⟩ := List.map_eq_append_iff.1 eq
    obtain ⟨c, later', rfl, rfl, rfl⟩ := List.map_eq_cons_iff.1 eq'
    refine ⟨before', c, later', rfl, own, ?_, ?_, fun d hd same found => ?_⟩
    · have : (endOf c.ended).isReason = true := reason
      cases h : c.ended <;> simp_all [endOf, End.isReason]
    · have : e.over ≤ c.minute.val + 360 := soon
      omega
    · refine none' _ (List.mem_map_of_mem hd) same ?_
      show endOf d.ended = .found
      rw [found]; rfl

/-- **If there is a place for each hash, nothing is forgotten:** the code knows of every hash exactly what the
specification does, its failures and its rest. -/
theorem with_a_place_for_each_hash_nothing_is_forgotten (some' : 0 < places.val)
    (order : InOrder (calls.map (·.lookup)) now.val) (young : now.val + 360 < 1048576)
    (room : hashes (calls.map (·.lookup)) ≤ places.val) (key : Key) :
    afterCalls (freeBucket places) calls ⦃ bucket => known bucket key now ⦃ k =>
      k.failures.val = failuresOf (remembered key.print (calls.map (·.lookup))) ∧
      k.rests = restsAt (mayRest key.group) now.val (remembered key.print (calls.map (·.lookup))) ⦄ ⦄ := by
  apply spec_mono (memory_spec places some' calls now.val order young)
  rintro bucket ⟨b, run, looks⟩
  exact known_spec looks run.unique key now rfl (run.exact room key.print)

/-- **No rest is longer than six hours.** Here the minutes of the lookups may be any numbers in any order, so it also
holds if a clock was wrong, and after any number of years. -/
theorem no_rest_is_longer_than_six_hours (places : Usize) (calls : List Call) (key : Key) (now : U64)
    (room : now.val + 360 ≤ U64.max) :
    afterCalls (freeBucket places) calls ⦃ bucket => ∃ later : U64, now.val ≤ later.val ∧
      later.val ≤ now.val + 360 ∧ known bucket key later ⦃ k => k.rests = false ⦄ ⦄ :=
  spec_mono (afterCalls_made calls _ (free_made places)) fun _ made => known_ends made key now room

/-- **The end of a lookup changes nothing for any other hash, or it needs its place.** Then no place is free, and the
hash that is forgotten is one whose rest is over first: as long as it would have rested, all others that have a place
do. It is as if no lookup of it had failed, so it is only looked up sooner. -/
theorem whose_rest_is_over_first_makes_room (some' : 0 < places.val) (c : Call)
    (order : InOrder (calls.map (·.lookup)) c.minute.val) (other : Key) (apart : other.print ≠ c.key.print) :
    c.minute.val + 360 < 1048576 →
    afterCalls (freeBucket places) calls ⦃ bucket => ended bucket c.key c.minute c.ended ⦃ next =>
      (∀ m : U64, c.minute.val ≤ m.val → m.val + 360 < 1048576 → known next other m = known bucket other m) ∨
      (∀ m : U64, c.minute.val ≤ m.val → m.val + 360 < 1048576 →
        known next other m ⦃ k => k.failures.val = 0 ∧ k.rests = false ⦄) ∧
      ∃ has : Fin places.val → Nat, Function.Injective has ∧
        ∀ (i : Fin places.val) (key : Key) (m : U64), key.print = has i → key.group ≠ .AsBefore →
          c.minute.val ≤ m.val → m.val + 360 < 1048576 →
          known bucket other m ⦃ k => k.rests = true ⦄ → known bucket key m ⦃ k => k.rests = true ⦄ ⦄ ⦄ := by
  intro young
  apply spec_mono (memory_spec places some' calls c.minute.val order young)
  rintro bucket ⟨b, run, looks⟩
  have length : bucket.val.length = places.val := by rw [looks.length_eq, run.length]
  apply spec_mono (ended_spec looks run.unique (by omega) (Run.few run) c.key c.minute rfl c.ended)
  rintro next ⟨b', looks', step⟩
  have unique' := step.unique run.unique
  obtain ⟨k, has⟩ := says_exists b other.print
  rcases step.others run.unique apart has with same | ⟨gone, _, e, rfl, all⟩
  · refine .inl fun m from' young' => ?_
    obtain ⟨x, hx, fx, rx⟩ := value_of (known_spec (looks'.goes_on from' young') unique' other m rfl same)
    obtain ⟨y, hy, fy, ry⟩ := value_of (known_spec (looks.goes_on from' young') run.unique other m rfl has)
    rw [hx, hy]
    congr 1
    cases x; cases y
    simp only [Known.mk.injEq] at *
    exact ⟨by scalar_tac, by rw [rx, ry]⟩
  · refine .inr ⟨fun m from' young' => ?_, ?_⟩
    · refine spec_mono (known_spec (looks'.goes_on from' young') unique' other m rfl gone) ?_
      rintro r ⟨h, h'⟩
      exact ⟨by simpa [failuresOf] using h, by simpa [restsAt] using h'⟩
    · have used (i : Fin places.val) :
          ∃ (q : Nat) (f : HashRest.Entry), b[i.val]? = some (some (q, f)) ∧ e.over ≤ f.over := by
        have lt : i.val < b.length := by rw [run.length]; exact i.isLt
        obtain ⟨q, f, h, le⟩ := all i.val b[i.val] (List.getElem?_eq_getElem lt)
        exact ⟨q, f, by rw [List.getElem?_eq_getElem lt, h], le⟩
      choose print entry at' longer using used
      refine ⟨print, fun i j same => ?_, fun i key m own rests from' young' h => ?_⟩
      · have hj := at' j
        rw [← same] at hj
        exact Fin.ext (run.unique i.val j.val _ _ _ (at' i) hj)
      · obtain ⟨x, hx, _, rx⟩ := value_of (known_spec (looks.goes_on from' young') run.unique other m rfl has)
        rw [hx, spec_ok] at h
        rw [h] at rx
        refine spec_mono (known_spec (looks.goes_on from' young') run.unique key m rfl
          (k := some (entry i)) ⟨i.val, by rw [at' i, ← own]; rfl⟩) ?_
        rintro r ⟨_, hr⟩
        rw [hr]
        simp only [restsAt, Option.elim, Bool.true_eq, Bool.and_eq_true, decide_eq_true_eq] at rx ⊢
        have := longer i
        refine ⟨?_, by omega⟩
        cases hg : key.group <;> simp_all [mayRest]

/-- How a hash rests with each setting, if its last two bits are this number. -/
def groupOf : Which → Nat → Group
  | .Count, _ => .AsBefore
  | .Half, 0 => .ByHash
  | .Half, 2 => .ByAddress
  | .Half, _ => .AsBefore
  | .All, _ => .ByHash
  | .AllByAddress, _ => .ByAddress

/-- **How a hash rests is up to the setting and its last two bits,** and to nothing else. -/
theorem the_last_two_bits_decide (which : Which) (hash : Aeneas.Std.Array U8 20#usize) {last : U8}
    (last' : hash.val[19]? = some last) : group_of which hash = ok (groupOf which (last.val % 4)) := by
  have h : group_of which hash ⦃ r => r = groupOf which (last.val % 4) ⦄ := by
    unfold group_of
    step as ⟨i, hi⟩
    have own : i = last := by
      rw [List.getElem?_eq_getElem (by simp)] at last'
      simpa [hi] using last'
    subst own
    step as ⟨j, hj⟩
    cases which with
    | Count => simp [groupOf]
    | All => simp [groupOf]
    | AllByAddress => simp [groupOf]
    | Half =>
      have small : i.val % 4 < 4 := Nat.mod_lt _ (by omega)
      by_cases h0 : j = 0#u8
      · have : i.val % 4 = 0 := by rw [← hj, h0]; simp
        simp [h0, this, groupOf]
      by_cases h2 : j = 2#u8
      · have : i.val % 4 = 2 := by rw [← hj, h2]; simp
        simp [h2, this, groupOf]
      · have a0 : i.val % 4 ≠ 0 := fun h => h0 (by scalar_tac)
        have a2 : i.val % 4 ≠ 2 := fun h => h2 (by scalar_tac)
        simp only [h0, h2, ite_false, spec_ok]
        generalize i.val % 4 = n at *
        match n, small, a0, a2 with
        | 1, _, _, _ => rfl
        | 3, _, _, _ => rfl
  obtain ⟨r, eq, rfl⟩ := value_of h
  exact eq

end bitmagnet_hash_rest
