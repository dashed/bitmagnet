module
public import HashRest.Proof.Code
/-! What the end of a lookup does to a bucket in the translated code. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open HashRest

namespace bitmagnet_hash_rest

variable {now : Nat} {bucket : Slice Entry} {b : List Place}

/-- The word of the specification for an end. -/
def endOf : End → HashRest.End
  | .Found => .found
  | .Failed => .failed
  | .Unreadable => .unreadable
  | .Busy => .busy
  | .NoAnswer => .noAnswer
  | .NoRoom => .noRoom

theorem after_failures_spec (before : U64) : after_failures before ⦃ c =>
    ∃ m f, c = .Rest m f ∧ m.val = restAfter before.val ∧ f.val = min (before.val + 1) 4 ⦄ := by
  unfold after_failures LONGEST MOST_FAILURES
  by_cases h0 : before = 0#u64
  · subst h0; simp [restAfter]
  by_cases h1 : before = 1#u64
  · subst h1; simp [restAfter]
  by_cases h2 : before = 2#u64
  · subst h2; simp [restAfter]
  simp only [h0, h1, h2, ite_false, spec_ok]
  have h0 : before.val ≠ 0 := fun h => h0 (by scalar_tac)
  have h1 : before.val ≠ 1 := fun h => h1 (by scalar_tac)
  have h2 : before.val ≠ 2 := fun h => h2 (by scalar_tac)
  refine ⟨_, _, rfl, ?_, ?_⟩
  · have : before.val = before.val - 3 + 3 := by omega
    rw [this]; simp [restAfter]
  · simp; omega

theorem restAfter_le (n : Nat) : restAfter n ≤ 360 := by unfold restAfter; split <;> omega

/-- The rule of the code is that of the specification. -/
theorem change_spec (before : Known) (ended : End) (may : Bool) (k : Option HashRest.Entry)
    (fails : before.failures.val = failuresOf k) (rests : before.rests = restsAt may now k) (few : failuresOf k ≤ 4) :
    change before ended ⦃ c => match c with
      | .Nothing => after may now k (endOf ended) = k
      | .Forget => after may now k (endOf ended) = none
      | .Rest m f => m.val ≤ 360 ∧ f.val ≤ 4 ∧ after may now k (endOf ended) = some ⟨f.val, now + m.val⟩ ⦄ := by
  unfold change LONGEST MOST_FAILURES AFTER_BUSY
  cases ended with
  | Found => simp [after, endOf]
  | NoAnswer => simp [after, endOf]
  | NoRoom => simp [after, endOf]
  | Failed =>
    cases hr : before.rests with
    | true => simp [after, endOf, ← rests, hr]
    | false =>
      simp only [Bool.false_eq_true, ite_false]
      apply spec_mono (after_failures_spec before.failures)
      rintro _ ⟨m, f, rfl, hm, hf⟩
      rw [fails] at hm hf
      refine ⟨by rw [hm]; exact restAfter_le _, by omega, ?_⟩
      simp [after, endOf, ← rests, hr, hm, hf]
  | Unreadable =>
    cases hr : before.rests with
    | true => simp [after, endOf, ← rests, hr]
    | false => simp [after, endOf, ← rests, hr]
  | Busy =>
    cases hr : before.rests with
    | true => simp [after, endOf, ← rests, hr]
    | false => simp [after, endOf, ← rests, hr, fails, few]

theorem leaves_before_spec {one other : Entry} {x y : Place} (hx : Holds now one x) (hy : Holds now other y)
    (now' : U64) (same : now'.val = now) : leaves_before one other now' ⦃ r => r = goesBefore x y ⦄ := by
  unfold leaves_before
  apply spec_bind (is_free_spec other)
  intro f hf
  match y, hy with
  | none, hy =>
    have hy : other.bits.val = 0 := hy
    simp only [hy, eq_iff_iff, iff_true] at hf
    simp [hf, goesBefore]
  | some (q, v), ⟨hq, fq⟩ =>
    have : other.bits.val ≠ 0 := by rw [hq]; exact fq.number_ne
    have : f = false := by simpa [this] using hf
    simp only [this, Bool.false_eq_true, ite_false]
    apply spec_bind (is_free_spec one)
    intro g hg
    match x, hx with
    | none, hx =>
      have hx : one.bits.val = 0 := hx
      simp only [hx, eq_iff_iff, iff_true] at hg
      simp [hg, goesBefore]
    | some (p, u), ⟨hp, fp⟩ =>
      have : one.bits.val ≠ 0 := by rw [hp]; exact fp.number_ne
      have : g = false := by simpa [this] using hg
      simp only [this, Bool.false_eq_true, ite_false]
      apply spec_bind (ends_spec one now')
      intro m hm
      apply spec_bind (ends_spec other now')
      intro n hn
      rw [hp, same, fp.ends_of] at hm
      rw [hq, same, fq.ends_of] at hn
      simp only [spec_ok, goesBefore, decide_eq_decide]
      have := fp.lately; have := fq.lately
      constructor <;> intro h <;> scalar_tac

theorem goesBefore_trans {x y z : Place} (h : goesBefore x y = false) (h' : goesBefore z y = true) :
    goesBefore x z = false := by
  cases x <;> cases y <;> cases z <;> simp_all [goesBefore]; omega

theorem goesBefore_irrefl (x : Place) : goesBefore x x = false := by cases x <;> simp [goesBefore]

theorem room_spec (looks : Looks now bucket.val b) (some' : 0 < bucket.val.length) (now' : U64)
    (same : now'.val = now) : room bucket now' ⦃ r => r.val < bucket.val.length ∧ GoesFirst b r.val ⦄ := by
  unfold room room_loop
  apply loop.spec_decr_nat (fun s => bucket.val.length - s.2.val)
    (fun s => s.1.val < bucket.val.length ∧ s.2.val ≤ bucket.val.length ∧ 1 ≤ s.2.val ∧
      ∃ first, b[s.1.val]? = some first ∧
        ∀ (i : Nat) other, i < s.2.val → b[i]? = some other → goesBefore other first = false)
  · rintro ⟨best, at1⟩ ⟨lt, top, pos, first, hfirst, least⟩
    simp only at lt top pos hfirst least
    unfold room_loop.body
    simp only
    by_cases more : at1 < Slice.len bucket
    · have lt' : at1.val < bucket.val.length := by scalar_tac
      simp only [more, ite_true]
      apply spec_bind (Slice.index_usize_spec bucket at1 lt')
      intro e he
      apply spec_bind (Slice.index_usize_spec bucket best lt)
      intro f hf
      obtain ⟨x, hx, holds⟩ := looks.get at1.val lt'
      obtain ⟨y, hy, holds'⟩ := looks.get best.val lt
      obtain rfl := Option.some.inj (hy.symm.trans hfirst)
      apply spec_bind (leaves_before_spec (he ▸ holds) (hf ▸ holds') now' same)
      intro sooner hs
      cases h : sooner with
      | true =>
        simp only [ite_true, bind_ok]
        step as ⟨t, ht⟩
        refine ⟨by omega, by omega, by omega, ⟨x, hx, fun i other hi ho => ?_⟩, by omega⟩
        by_cases last : i = at1.val
        · subst last
          obtain rfl := Option.some.inj (hx.symm.trans ho)
          exact goesBefore_irrefl _
        · exact goesBefore_trans (least i other (by omega) ho) (by rw [← hs, h])
      | false =>
        simp only [Bool.false_eq_true, ite_false, bind_ok]
        step as ⟨t, ht⟩
        refine ⟨by omega, by omega, by omega, ⟨y, hy, fun i other hi ho => ?_⟩, by omega⟩
        by_cases last : i = at1.val
        · subst last
          obtain rfl := Option.some.inj (hx.symm.trans ho)
          rw [← hs, h]
        · exact least i other (by omega) ho
    · have all : at1.val = bucket.val.length := by scalar_tac
      simp only [more, ite_false, spec_ok]
      refine ⟨lt, first, hfirst, fun i other ho => least i other ?_ ho⟩
      have := looks.length_eq ▸ lt_of_get ho
      omega
  · obtain ⟨x, hx, _⟩ := looks.get 0 some'
    refine ⟨by simpa using some', by simp; omega, by simp, x, by simpa using hx, fun i other hi ho => ?_⟩
    have : i = 0 := by simp at hi; omega
    subst this
    obtain rfl := Option.some.inj (hx.symm.trans ho)
    exact goesBefore_irrefl _

theorem put_spec (bucket : Slice Entry) (at1 : Usize) (entry : Entry) :
    put bucket at1 entry ⦃ r => r.val = bucket.val.set at1.val entry ⦄ := by
  unfold put
  simp only
  by_cases lt : at1 < Slice.len bucket
  · simp only [lt, ite_true]
    apply spec_mono (Slice.update_spec bucket at1 entry (by scalar_tac))
    intro r hr
    rw [hr]; simp
  · simp only [lt, ite_false, spec_ok]
    rw [List.set_eq_of_length_le (by scalar_tac)]

theorem Looks.set {l : List Entry} (looks : Looks now l b) {e : Entry} {x : Place} (h : Holds now e x) :
    ∀ i : Nat, Looks now (l.set i e) (b.set i x) := by
  unfold Looks at *
  induction looks with
  | nil => intro i; simp
  | cons h' _ ih =>
    intro i
    cases i with
    | zero => exact .cons h (by assumption)
    | succ i => exact .cons h' (ih i)

theorem holds_new {e : Entry} {p n m : Nat} (bits : e.bits.val = number p ⟨n, now + m⟩)
    (small : p < 2199023255552) (few : n ≤ 4) (short : m ≤ 360) :
    Holds now e (some (p, ⟨n, now + m⟩)) :=
  And.intro bits ⟨small, few, by simp only; omega, by simp only; omega⟩

/-- How the specification names the lookup that has ended. -/
def lookupOf (key : Key) (now : U64) (ended : End) : Lookup :=
  ⟨key.mark.val / 8388608, mayRest key.group, now.val, endOf ended⟩

theorem ended_spec (looks : Looks now bucket.val b) (u : Unique b) (some' : 0 < bucket.val.length)
    (few : ∀ (i p : Nat) f, b[i]? = some (some (p, f)) → f.failures ≤ 4)
    (key : Key) (now' : U64) (same : now'.val = now) (end1 : End) :
    ended bucket key now' end1 ⦃ r => ∃ b', Looks now r.val b' ∧ Step b (lookupOf key now' end1) b' ⦄ := by
  subst same
  have small : key.mark.val / 8388608 < 2199023255552 := by scalar_tac
  unfold ended
  apply spec_bind REST_OF_MARK_spec
  intro i hi
  step as ⟨print, hprint⟩
  rw [hi] at hprint
  apply spec_bind (place_says looks print)
  intro at1 hat
  obtain ⟨k, has⟩ := says_exists b (key.mark.val / 8388608)
  apply spec_bind (known_spec looks u key now' rfl has)
  rintro kn ⟨fails, rests⟩
  have few' : failuresOf k ≤ 4 := by
    match k, has with
    | none, _ => simp [failuresOf]
    | some f, ⟨i, hi⟩ => exact few i _ f hi
  apply spec_bind (change_spec kn end1 _ k fails rests few')
  intro c hc
  rcases hat with ⟨lt, f, hf⟩ | ⟨out, no⟩
  · rw [hprint] at hf
    obtain rfl := Says.same u has (k' := some f) ⟨_, hf⟩
    have step := Step.known (l := lookupOf key now' end1) hf
    match c, hc with
    | .Nothing, hc =>
      have hc : after (lookupOf key now' end1).mayRest (lookupOf key now' end1).minute (some f)
        (lookupOf key now' end1).ended = some f := hc
      rw [hc] at step
      simp only [spec_ok]
      refine ⟨_, ?_, step⟩
      rw [show b.set at1.val (Option.map (fun x => ((lookupOf key now' end1).print, x)) (some f)) = b from ?_]
      · exact looks
      · apply List.ext_getElem? ; intro j
        rw [get_set _ _ _ _ (lt_of_get hf)]
        split
        · subst_vars; rw [hf]; rfl
        · rfl
    | .Forget, hc =>
      have hc : after (lookupOf key now' end1).mayRest (lookupOf key now' end1).minute (some f)
        (lookupOf key now' end1).ended = none := hc
      rw [hc] at step
      apply spec_mono (put_spec bucket at1 Entry.FREE)
      intro r hr
      refine ⟨_, ?_, step⟩
      rw [hr]
      exact looks.set (by simp [Holds, Entry.FREE]) _
    | .Rest m n, ⟨hm, hn, hc⟩ =>
      have hc : after (lookupOf key now' end1).mayRest (lookupOf key now' end1).minute (some f)
        (lookupOf key now' end1).ended = some ⟨n.val, now'.val + m.val⟩ := hc
      rw [hc] at step
      have less : at1 < Slice.len bucket := by scalar_tac
      simp only [less, ite_true, bind_ok]
      apply spec_bind (new_spec print now' m n (by omega) hn hm)
      intro e he
      apply spec_mono (put_spec bucket at1 e)
      intro r hr
      refine ⟨_, ?_, step⟩
      rw [hr]
      exact looks.set (holds_new (by rw [he, hprint]) small hn hm) _
  · rw [hprint] at no
    obtain rfl := Says.same u has no
    have past : bucket.val.length ≤ at1.val := by omega
    match c, hc with
    | .Nothing, hc =>
      simp only [spec_ok]
      exact ⟨b, looks, .unknown no hc⟩
    | .Forget, hc =>
      apply spec_mono (put_spec bucket at1 Entry.FREE)
      intro r hr
      rw [List.set_eq_of_length_le past] at hr
      exact ⟨b, hr ▸ looks, .unknown no hc⟩
    | .Rest m n, ⟨hm, hn, hc⟩ =>
      have more : ¬ at1 < Slice.len bucket := by scalar_tac
      simp only [more, ite_false]
      apply spec_bind (room_spec looks some' now' rfl)
      rintro at2 ⟨lt, first⟩
      apply spec_bind (new_spec print now' m n (by omega) hn hm)
      intro e he
      apply spec_mono (put_spec bucket at2 e)
      intro r hr
      refine ⟨_, ?_, .new no hc first⟩
      rw [hr]
      exact looks.set (holds_new (by rw [he, hprint]) small hn hm) _

end bitmagnet_hash_rest
