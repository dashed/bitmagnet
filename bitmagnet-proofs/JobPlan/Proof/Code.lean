module
public import JobPlan.Proof.Job
/-! The translated code gives the plan of the specification, for every job and every answer. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet

namespace bitmagnet_job_plan

variable {O : Type}

/-! ## What the worker says of a torrent -/

/-- What the answers say of a torrent: the first one about it, and `failed` if there is none. -/
def seenOf (seen : List (RawHash × Seen)) (h : RawHash) : JobPlan.Seen :=
  (((seen.find? fun x => decide (x.1 = h)).map Prod.snd).getD .Failed).means

/-- What nobody mentions has failed. -/
theorem seenOf_absent {seen : List (RawHash × Seen)} {h : RawHash} (absent : ∀ x ∈ seen, x.1 ≠ h) :
    seenOf seen h = .failed := by
  have : seen.find? (fun x => decide (x.1 = h)) = none := by
    rw [List.find?_eq_none]; intro x hx; simpa using absent x hx
  rw [seenOf, this]; rfl

theorem seenOf_first {seen : List (RawHash × Seen)} {h : RawHash} {i : Nat} (hi : i < seen.length)
    (here : seen[i].1 = h) (before : ∀ x ∈ seen.take i, x.1 ≠ h) : seenOf seen h = seen[i].2.means := by
  have : seen.find? (fun x => decide (x.1 = h)) = some seen[i] := by
    rw [List.find?_eq_some_iff_append]
    refine ⟨by simpa using here, seen.take i, seen.drop (i + 1), ?_, ?_⟩
    · rw [← List.drop_eq_getElem_cons hi, List.take_append_drop]
    · intro x hx; simpa using before x hx
  rw [seenOf, this]; rfl

/-- Whether a torrent is refused. -/
def refusedOf (refused : List RawHash) (h : RawHash) : Bool := decide (h ∈ refused)

theorem answer_spec (seen : Slice (RawHash × Seen)) (h : RawHash) :
    answer seen h ⦃ s => s.means = seenOf seen.val h ⦄ := by
  unfold answer answer_loop
  apply loop.spec_decr_nat (fun i => seen.val.length - i.val)
    (fun i => i.val ≤ seen.val.length ∧ ∀ x ∈ seen.val.take i.val, x.1 ≠ h)
  · rintro i ⟨top, before⟩
    unfold answer_loop.body
    simp only
    by_cases more : i < Slice.len seen
    · have hi : i.val < seen.val.length := by scalar_tac
      simp only [more, ite_true]
      apply spec_bind (Slice.index_usize_spec seen i (by scalar_tac))
      rintro ⟨x, s⟩ hx
      have hx : seen.val[i.val] = (x, s) := hx.symm
      apply spec_bind (is_same_spec x h)
      rintro same rfl
      by_cases eq : x = h
      · simp only [eq, decide_true, ite_true]
        apply spec_bind (Slice.index_usize_spec seen i (by scalar_tac))
        rintro ⟨x', s'⟩ hx'
        have hx' : seen.val[i.val] = (x', s') := hx'.symm
        refine (spec_ok _).2 ?_
        rw [seenOf_first hi (by rw [hx, eq]) before, hx']
      · simp only [eq, decide_false, Bool.false_eq_true, ite_false]
        step as ⟨next, hnext⟩
        refine ⟨by scalar_tac, ?_, by scalar_tac⟩
        rw [hnext, take_succ_eq hi]
        intro x' hx'
        rcases List.mem_append.1 hx' with h' | h'
        · exact before x' h'
        · rw [List.mem_singleton.1 h', hx]; exact eq
    · have hi : i.val = seen.val.length := by scalar_tac
      simp only [more, ite_false, spec_ok]
      rw [hi, List.take_length] at before
      rw [seenOf_absent before]; rfl
  · exact ⟨by scalar_tac, by simp⟩

theorem is_refused_spec (refused : Slice RawHash) (h : RawHash) :
    is_refused refused h ⦃ b => b = refusedOf refused.val h ⦄ := by
  unfold is_refused
  apply spec_bind (find_spec refused h)
  intro i hi
  simp only [spec_ok, refusedOf]
  refine decide_eq_decide.2 (Iff.trans ?_ (JobPlan.indexOf_lt (l := refused.val) (x := h)))
  rw [← hi]; constructor <;> intro _ <;> scalar_tac

theorem eq_spec (a b : Seen) :
    Seen.Insts.CoreCmpPartialEqSeen.eq a b ⦃ r => r = decide (a.means = b.means) ⦄ := by
  unfold Seen.Insts.CoreCmpPartialEqSeen.eq
  cases a <;> cases b <;> simp [spec_ok, Seen.read_discriminant, Seen.means]

/-- The fate of a torrent after a write, if the child with those that had changed has this number. -/
def fateAfter (changed : Nat) : JobPlan.Seen → JobPlan.Fate
  | .saved => .saved
  | .deleted => .deleted
  | .gone => .gone
  | .changed => .inChild changed
  | .missing | .failed => .inChild 0

theorem fate_spec (s : Seen) (changed : Usize) :
    fate s changed ⦃ f => f.means = fateAfter changed.val s.means ⦄ := by
  unfold fate
  cases s <;> simp [spec_ok, Fate.means, Seen.means, fateAfter]

/-! ## Picking torrents -/

/-- No more are picked from the first ones than from all. -/
theorem picked_le {α : Type} (p : α → Bool) (l : List α) (i : Nat) :
    ((l.take i).filter p).length ≤ (l.filter p).length :=
  ((List.take_sublist i l).filter p).length_le

theorem pick_spec {j : Job O} {named : List RawHash} (hj : j.Shows named) (seen : Slice (RawHash × Seen)) {what : Seen}
    {w : JobPlan.Seen} (hw : what.means = w) (list : alloc.vec.Vec RawHash)
    (room : list.val.length +
      ((JobPlan.torrents named).filter fun h => seenOf seen.val h = w).length ≤ Usize.max) :
    j.pick seen what list ⦃ r => r.val = list.val ++
      (JobPlan.torrents named).filter fun h => seenOf seen.val h = w ⦄ := by
  unfold Job.pick Job.pick_loop
  have fits : j.torrents.val.length ≤ Usize.max := j.torrents.property
  generalize hp : (fun h => decide (seenOf seen.val h = w)) = p at room ⊢
  generalize ht : JobPlan.torrents named = t at room ⊢
  have hjt : j.torrents.val = t := by rw [hj.torrents, ht]
  apply loop.spec_decr_nat (fun x => t.length - x.2.val)
    (fun x => x.2.val ≤ t.length ∧ x.1.val = list.val ++ (t.take x.2.val).filter p)
  · rintro ⟨some_, i⟩ ⟨top, sofar⟩
    simp only at top sofar ⊢
    unfold Job.pick_loop.body
    simp only
    by_cases more : i < alloc.vec.Vec.len j.torrents
    · have hi : i.val < t.length := by rw [← hjt]; scalar_tac
      have most := picked_le p t (i.val + 1)
      rw [take_succ_eq hi, List.filter_append, List.length_append] at most
      simp only [more, ite_true]
      simp only [alloc.vec.Vec.index_slice_index]
      step as ⟨h, hh⟩
      have hh : h = t[i.val] := by rw [hh]; simp only [hjt]
      apply spec_bind (answer_spec seen h)
      intro s hs
      apply spec_bind (eq_spec s what)
      intro b hb
      have hb : b = p t[i.val] := by
        rw [hb, ← hp, hs, hh, hw]
      cases b
      · simp only [Bool.false_eq_true, ite_false]
        step as ⟨next, hnext⟩
        refine ⟨by omega, ?_, by omega⟩
        rw [hnext, take_succ_eq hi, List.filter_append, sofar, List.filter_singleton, ← hb]; simp
      · simp only [ite_true]
        rw [List.filter_singleton, ← hb] at most
        simp only [Bool.cond_true, List.length_singleton] at most
        step as ⟨x, hx⟩
        have hx : x = t[i.val] := by rw [hx]; simp only [hjt]
        have size := congrArg List.length sofar
        rw [List.length_append] at size
        step as ⟨some', hsome⟩
        step as ⟨next, hnext⟩
        refine ⟨by omega, ?_, by omega⟩
        rw [hsome, hnext, take_succ_eq hi, List.filter_append, sofar, List.filter_singleton, ← hb, hx]; simp
    · have hi : i.val = t.length := by
        have : ¬ i.val < t.length := by rw [← hjt]; scalar_tac
        omega
      simp only [more, ite_false, spec_ok]
      rw [sofar, hi, List.take_length]
  · exact ⟨by simp, by simp⟩

theorem pick_refused_spec {j : Job O} {named : List RawHash} (hj : j.Shows named) (refused : Slice RawHash)
    (what : Bool) :
    j.pick_refused refused what ⦃ r => r.val =
      (JobPlan.torrents named).filter fun h => refusedOf refused.val h == what ⦄ := by
  unfold Job.pick_refused Job.pick_refused_loop
  have fits : j.torrents.val.length ≤ Usize.max := j.torrents.property
  generalize hp : (fun h => refusedOf refused.val h == what) = p
  generalize ht : JobPlan.torrents named = t
  have hjt : j.torrents.val = t := by rw [hj.torrents, ht]
  simp only
  apply loop.spec_decr_nat (fun x => t.length - x.2.val)
    (fun x => x.2.val ≤ t.length ∧ x.1.val = (t.take x.2.val).filter p)
  · rintro ⟨some_, i⟩ ⟨top, sofar⟩
    simp only at top sofar ⊢
    unfold Job.pick_refused_loop.body
    simp only
    by_cases more : i < alloc.vec.Vec.len j.torrents
    · have hi : i.val < t.length := by rw [← hjt]; scalar_tac
      simp only [more, ite_true]
      simp only [alloc.vec.Vec.index_slice_index]
      step as ⟨h, hh⟩
      have hh : h = t[i.val] := by rw [hh]; simp only [hjt]
      apply spec_bind (is_refused_spec refused h)
      intro b hb
      have hb : (b == what) = p t[i.val] := by
        rw [hb, ← hp, hh]
      by_cases same : b = what
      · simp only [same, ite_true]
        rw [beq_iff_eq.2 same] at hb
        step as ⟨x, hx⟩
        have hx : x = t[i.val] := by rw [hx]; simp only [hjt]
        have size := congrArg List.length sofar
        have few := List.length_filter_le p (t.take i.val)
        rw [List.length_take] at few
        step as ⟨some', hsome⟩
        step as ⟨next, hnext⟩
        refine ⟨by omega, ?_, by omega⟩
        rw [hsome, hnext, take_succ_eq hi, List.filter_append, sofar, List.filter_singleton, ← hb, hx]; simp
      · simp only [same, ite_false]
        rw [beq_eq_false_iff_ne.2 same] at hb
        step as ⟨next, hnext⟩
        refine ⟨by omega, ?_, by omega⟩
        rw [hnext, take_succ_eq hi, List.filter_append, sofar, List.filter_singleton, ← hb]; simp
    · have hi : i.val = t.length := by
        have : ¬ i.val < t.length := by rw [← hjt]; scalar_tac
        omega
      simp only [more, ite_false, spec_ok]
      rw [sofar, hi, List.take_length]
  · exact ⟨by simp, by simp⟩

/-! ## The fates of all names -/

/-- A loop that adds one fate for each name, in their order. -/
theorem fates_spec (names : alloc.vec.Vec Usize) (g : Nat → JobPlan.Fate)
    {body : alloc.vec.Vec Fate × Usize → Result (ControlFlow (alloc.vec.Vec Fate × Usize) (alloc.vec.Vec Fate))}
    (more : ∀ fates i, ∀ hi : i.val < names.val.length, fates.val.length = i.val →
      body (fates, i) ⦃ r => ∃ next k, r = .cont (next, k) ∧ k.val = i.val + 1 ∧
        next.val.map Fate.means = fates.val.map Fate.means ++ [g (names.val[i.val]).val] ⦄)
    (done : ∀ fates i, ¬ i.val < names.val.length → body (fates, i) = ok (.done fates)) :
    loop body (alloc.vec.Vec.new Fate, 0#usize) ⦃ r =>
      r.val.map Fate.means = names.val.map fun n => g n.val ⦄ := by
  apply loop.spec_decr_nat (fun x => names.val.length - x.2.val)
    (fun x => x.2.val ≤ names.val.length ∧
      x.1.val.map Fate.means = (names.val.take x.2.val).map fun n => g n.val)
  · rintro ⟨fates, i⟩ ⟨top, sofar⟩
    simp only at top sofar ⊢
    by_cases hi : i.val < names.val.length
    · have size := congrArg List.length sofar
      simp only [List.length_map, List.length_take] at size
      apply spec_mono (more fates i hi (by omega))
      rintro _ ⟨next, k, rfl, hk, hn⟩
      refine ⟨⟨by simp only; omega, ?_⟩, by simp only; omega⟩
      simp only
      rw [hn, hk, take_succ_eq hi, List.map_append, sofar]; rfl
    · rw [done fates i hi]
      simp only [spec_ok]
      rw [sofar, List.take_of_length_le (by omega)]
  · exact ⟨by simp, by simp⟩

/-- The names of a job, by what they mean. -/
theorem names_mean {j : Job O} {named : List RawHash} (hj : j.Shows named) (g : Nat → JobPlan.Fate) :
    (j.names.val.map fun n => g n.val) = named.map fun h => g (JobPlan.indexOf (JobPlan.torrents named) h) := by
  have := congrArg (List.map g) hj.names
  simpa only [List.map_map, Function.comp_def] using this

/-- [`fates_spec`] for a fate that depends on the torrent alone. -/
theorem fates_of_torrents {j : Job O} {named : List RawHash} (hj : j.Shows named) (g : RawHash → JobPlan.Fate)
    {body : alloc.vec.Vec Fate × Usize → Result (ControlFlow (alloc.vec.Vec Fate × Usize) (alloc.vec.Vec Fate))}
    (more : ∀ fates i, ∀ hi : i.val < j.names.val.length, fates.val.length = i.val →
      ∀ ht : (j.names.val[i.val]).val < j.torrents.val.length,
      body (fates, i) ⦃ r => ∃ next k, r = .cont (next, k) ∧ k.val = i.val + 1 ∧
        next.val.map Fate.means = fates.val.map Fate.means ++ [g j.torrents.val[(j.names.val[i.val]).val]] ⦄)
    (done : ∀ fates i, ¬ i.val < j.names.val.length → body (fates, i) = ok (.done fates)) :
    loop body (alloc.vec.Vec.new Fate, 0#usize) ⦃ r => r.val.map Fate.means = named.map g ⦄ := by
  have there (h : RawHash) (hh : h ∈ named) :
      JobPlan.indexOf (JobPlan.torrents named) h < (JobPlan.torrents named).length :=
    JobPlan.indexOf_lt.2 (JobPlan.mem_torrents.2 hh)
  let by_place (n : Nat) := (j.torrents.val[n]?).elim .inParent g
  have := fates_spec j.names by_place (body := body) (fun fates i hi size => by
    have ht : (j.names.val[i.val]).val < j.torrents.val.length := by
      have mem : (j.names.val[i.val]).val ∈ j.names.val.map (·.val) := List.mem_map_of_mem (List.getElem_mem hi)
      rw [hj.names] at mem
      obtain ⟨h, hh, eq⟩ := List.mem_map.1 mem
      rw [← eq, hj.torrents]; exact there h hh
    apply spec_mono (more fates i hi size ht)
    rintro r ⟨next, k, hr, hk, hn⟩
    refine ⟨next, k, hr, hk, ?_⟩
    rw [hn]; simp only [by_place, List.getElem?_eq_getElem ht, Option.elim_some]) done
  apply spec_mono this
  intro r hr
  rw [hr, names_mean hj by_place]
  refine List.map_congr_left fun h hh => ?_
  have lt := there h hh
  have at_ : (JobPlan.torrents named)[JobPlan.indexOf (JobPlan.torrents named) h] = h :=
    JobPlan.getElem_indexOf lt
  simp only [by_place, hj.torrents, List.getElem?_eq_getElem lt, at_, Option.elim_some]

/-- What every plan of a job takes over from it. -/
structure Plan.Keeps (p : Plan O) (j : Job O) : Prop where
  options : p.options = j.options
  priority : ∀ children, p.verdict = .Done children → ∀ c ∈ children.val, c.priority = j.priority

theorem whole_spec {j : Job O} {named : List RawHash} (hj : j.Shows named) (v : Verdict) (f : Fate)
    (none_ : ∀ children, v ≠ .Done children) :
    j.whole v f ⦃ p => p.means = JobPlan.whole named v.means f.means ∧ p.Keeps j ⦄ := by
  unfold Job.whole Job.whole_loop
  simp only
  refine spec_bind (fates_spec j.names (fun _ => f.means) ?_ ?_) ?_
  · intro fates i hi size
    have : j.names.val.length ≤ Usize.max := j.names.property
    unfold Job.whole_loop.body
    have more : i < alloc.vec.Vec.len j.names := by scalar_tac
    simp only [more, ite_true]
    step as ⟨next, hn⟩
    step as ⟨k, hk⟩
    exact ⟨next, k, rfl, hk, by rw [hn, List.map_append]; rfl⟩
  · intro fates i hi
    unfold Job.whole_loop.body
    have more : ¬ i < alloc.vec.Vec.len j.names := by scalar_tac
    simp only [more, ite_false]
  · intro fates hf
    simp only [spec_ok]
    refine ⟨?_, rfl, fun children h => absurd h (none_ children)⟩
    unfold Plan.means JobPlan.whole
    rw [hf, names_mean hj fun _ => f.means]

/-! ## The children -/

theorem children_append (a b : JobPlan.Child RawHash) :
    JobPlan.children [a] ++ JobPlan.children [b] = JobPlan.children [a, b] := by
  simp only [JobPlan.children, ← List.filter_append]; rfl

theorem children_length_le (l : List (JobPlan.Child RawHash)) : (JobPlan.children l).length ≤ l.length :=
  List.length_filter_le _ _

theorem max_large : 2 < Usize.max := by scalar_tac

theorem with_spec (j : Job O) (children : alloc.vec.Vec Child) (torrents : alloc.vec.Vec RawHash) (why : Why)
    (room : children.val.length < Usize.max) :
    j.with children torrents why ⦃ r =>
      r.val.map Child.means = children.val.map Child.means ++ JobPlan.children [⟨why.means, torrents.val⟩] ∧
      ((∀ c ∈ children.val, c.priority = j.priority) → ∀ c ∈ r.val, c.priority = j.priority) ⦄ := by
  unfold Job.with
  step as ⟨b, hb⟩
  by_cases none_ : torrents.val = []
  · have : b = true := by rw [hb]; simp [none_]
    simp only [this, ite_true, spec_ok]
    exact ⟨by simp [JobPlan.children, none_], fun h => h⟩
  · have : b = false := by
      rw [← Bool.not_eq_true, hb]; simpa using none_
    simp only [this, Bool.false_eq_true, ite_false]
    step as ⟨r, hr⟩
    refine ⟨?_, ?_⟩
    · rw [hr, List.map_append]
      simp [JobPlan.children, none_, Child.means]
    · intro h c hc
      rw [hr, List.mem_append, List.mem_singleton] at hc
      rcases hc with hc | rfl
      · exact h c hc
      · rfl

theorem are_all_spec {j : Job O} {named : List RawHash} (hj : j.Shows named) (some_ : Slice RawHash) :
    j.are_all some_ ⦃ b => b = decide (some_.val ≠ [] ∧
      some_.val.length = (JobPlan.torrents named).length) ⦄ := by
  unfold Job.are_all
  simp only [core.slice.Slice.is_empty]
  rw [← hj.torrents]
  by_cases none_ : some_.val = []
  · simp [none_, spec_ok]
  · have : ¬ some_.length = 0 := by simpa using none_
    simp only [this, decide_false]
    have : (Slice.len some_ = alloc.vec.Vec.len j.torrents) ↔
        some_.val.length = j.torrents.val.length := by
      constructor <;> intro h <;> scalar_tac
    simp [none_, this]

end bitmagnet_job_plan
