module
public import Unchanged.Proof.Search
/-! The rounds of the code are those of the specification. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet

namespace bitmagnet_unchanged

/-! ## What a state stands for -/

/-- The torrents at these places. -/
def at_ (read : List (RawHash × Version)) (places : List Usize) : List (RawHash × Unchanged.Version (List U8)) :=
  places.filterMap fun p => (meaning read)[p.val]?

def Rounds.means (r : Rounds) : Unchanged.Rounds RawHash (List U8) :=
  ⟨at_ r.read.val r.left.val, r.changed.val, r.gone.val⟩

def Next.means : Next → Unchanged.Next RawHash (List U8)
  | .Keep h => .keep h.unchanged.val h.changed.val h.gone.val
  | .GiveBack r => .giveBack r.means

/-- Every place is one in the list, and there are no more torrents than were read. -/
structure Rounds.Fine (r : Rounds) : Prop where
  places : ∀ p ∈ r.left.val, p.val < r.read.val.length
  few : r.left.val.length + r.changed.val.length + r.gone.val.length ≤ r.read.val.length

theorem at_nil (read : List (RawHash × Version)) : at_ read [] = [] := rfl

theorem at_append (read : List (RawHash × Version)) (one other : List Usize) :
    at_ read (one ++ other) = at_ read one ++ at_ read other := List.filterMap_append

theorem at_single {read : List (RawHash × Version)} {p : Usize} (hp : p.val < read.length) :
    at_ read [p] = [(read[p.val].1, read[p.val].2.means)] := by
  simp [at_, meaning, List.getElem?_eq_getElem hp]

theorem length_at {read : List (RawHash × Version)} {places : List Usize} (h : ∀ p ∈ places, p.val < read.length) :
    (at_ read places).length = places.length := by
  induction places with
  | nil => rfl
  | cons p places ih =>
    have := at_append read [p] places
    rw [List.singleton_append] at this
    rw [this, List.length_append, at_single (h p (by simp)), ih fun q hq => h q (by simp [hq])]
    simp; omega

/-! ## Naming torrents -/

theorem named_spec (read : Slice (RawHash × Version)) (places : Slice Usize) (list : alloc.vec.Vec RawHash)
    (there : ∀ p ∈ places.val, p.val < read.val.length)
    (room : list.val.length + places.val.length ≤ Usize.max) :
    named read places list ⦃ r => r.val = list.val ++ (at_ read.val places.val).map Prod.fst ⦄ := by
  unfold named named_loop
  apply loop.spec_decr_nat (fun x => places.val.length - x.2.val)
    (fun x => x.2.val ≤ places.val.length ∧
      x.1.val = list.val ++ (at_ read.val (places.val.take x.2.val)).map Prod.fst)
  · rintro ⟨some_, i⟩ ⟨top, sofar⟩
    simp only at top sofar ⊢
    unfold named_loop.body
    simp only
    by_cases more : i < Slice.len places
    · have hi : i.val < places.val.length := by scalar_tac
      have size := congrArg List.length sofar
      rw [List.length_append, List.length_map,
        length_at fun p hp => there p (List.mem_of_mem_take hp), List.length_take] at size
      simp only [more, ite_true]
      apply spec_bind (Slice.index_usize_spec places i (by scalar_tac))
      intro p hp
      have here := there p (by rw [hp]; exact List.getElem_mem hi)
      apply spec_bind (Slice.index_usize_spec read p (by scalar_tac))
      rintro ⟨h, v⟩ hx
      have hx : read.val[p.val] = (h, v) := hx.symm
      apply spec_bind (alloc.vec.Vec.push_spec some_ h (by omega))
      intro some' hsome
      step as ⟨next, hnext⟩
      refine ⟨by omega, ?_, by omega⟩
      rw [hsome, hnext, take_succ_eq hi, at_append, List.map_append, sofar, List.append_assoc, ← hp,
        at_single here, hx]
      rfl
    · have hi : i.val = places.val.length := by scalar_tac
      simp only [more, ite_false, spec_ok]
      rw [sofar, hi, List.take_length]
  · exact ⟨by simp, by simp [at_nil]⟩

theorem asks_spec {r : Rounds} (fine : r.Fine) :
    r.asks ⦃ l => l.val = r.means.left.map Prod.fst ⦄ := by
  have fits := r.read.property
  have few := fine.few
  unfold Rounds.asks
  simp only
  apply spec_mono (named_spec r.read.deref r.left.deref (alloc.vec.Vec.new _)
    (by simpa [alloc.vec.Vec.deref] using fine.places) (by simp [alloc.vec.Vec.deref]))
  intro l h
  simpa [Rounds.means, alloc.vec.Vec.deref] using h

/-! ## One round -/

/-- What the specification says of a torrent in this round. -/
def answer (r : Rounds) (locked current : Slice (RawHash × Version)) (x : RawHash × Unchanged.Version (List U8)) :
    Unchanged.Found :=
  Unchanged.verdict r.hold.means x.2 (Unchanged.version (meaning locked.val) x.1)
    (Unchanged.version (meaning current.val) x.1)

theorem push_if {α : Type} (p : Prop) [Decidable p] (list : alloc.vec.Vec α) (x : α)
    (room : p → list.val.length < Usize.max) :
    (if p then alloc.vec.Vec.push list x else ok list) ⦃ r => r.val = list.val ++ if p then [x] else [] ⦄ := by
  by_cases h : p
  · simp only [h, ite_true]
    exact alloc.vec.Vec.push_spec list x (room h)
  · simp only [h, ite_false, spec_ok, List.append_nil]

/-- The places of the torrents of which this is true, as the code finds them. -/
theorem places_spec {r : Rounds} (fine : r.Fine) (what : Found) (locked current : Slice (RawHash × Version)) :
    r.places what locked current ⦃ l => l.val.Sublist r.left.val ∧
      at_ r.read.val l.val = r.means.left.filter fun x => answer r locked current x = what.means ⦄ := by
  have fits := r.left.property
  unfold Rounds.places Rounds.places_loop
  apply loop.spec_decr_nat (fun x => r.left.val.length - x.2.val)
    (fun x => x.2.val ≤ r.left.val.length ∧ x.1.val.Sublist (r.left.val.take x.2.val) ∧
      at_ r.read.val x.1.val =
        (at_ r.read.val (r.left.val.take x.2.val)).filter fun x => answer r locked current x = what.means)
  · rintro ⟨places, i⟩ ⟨top, some_, sofar⟩
    simp only at top some_ sofar ⊢
    unfold Rounds.places_loop.body
    simp only
    by_cases more : i < alloc.vec.Vec.len r.left
    · have hi : i.val < r.left.val.length := by scalar_tac
      have size := some_.length_le
      rw [List.length_take] at size
      simp only [more, ite_true, alloc.vec.Vec.index_slice_index]
      step as ⟨p, hp⟩
      have here : p.val < r.read.val.length := fine.places p (by rw [hp]; exact List.getElem_mem hi)
      step as ⟨x, hx⟩
      apply spec_bind (found_spec x r.hold locked current)
      intro f hf
      apply spec_bind (same_found_spec f what)
      intro b hb
      apply spec_bind (push_if (b = true) places p fun _ => by omega)
      intro places' hplaces
      step as ⟨next, hnext⟩
      have one : at_ r.read.val [p] = [(x.1, x.2.means)] := by rw [at_single here, ← hx]
      refine ⟨by omega, ?_, ?_, by omega⟩
      · rw [hplaces, hnext, take_succ_eq hi, ← hp]
        cases b
        · simpa using some_.trans (List.sublist_append_left _ _)
        · simpa using some_.append (List.Sublist.refl [p])
      · rw [hplaces, hnext, take_succ_eq hi, ← hp, at_append, at_append, List.filter_append, sofar, one,
          List.filter_singleton]
        congr 1
        rw [hb, hf]
        by_cases yes : answer r locked current (x.1, x.2.means) = what.means
        · have yes' := yes
          simp only [answer] at yes'
          simp [yes, yes', one]
        · have yes' := yes
          simp only [answer] at yes'
          simp [yes, yes', at_nil]
    · have hi : i.val = r.left.val.length := by scalar_tac
      simp only [more, ite_false, spec_ok]
      rw [hi, List.take_length] at some_ sofar
      exact ⟨some_, sofar⟩
  · exact ⟨by simp, by simp, by simp [at_nil]⟩

theorem length_of_part {r : Rounds} (fine : r.Fine) {l : List Usize} (some_ : l.Sublist r.left.val)
    {part : List (RawHash × Unchanged.Version (List U8))} (h : at_ r.read.val l = part) :
    l.length = part.length := by
  rw [← h, length_at fun p hp => fine.places p (some_.subset hp)]

/-- The torrents of which the specification says this in this round. -/
def those (r : Rounds) (locked current : Slice (RawHash × Version)) (what : Unchanged.Found) :
    List (RawHash × Unchanged.Version (List U8)) :=
  r.means.left.filter fun x => answer r locked current x = what

theorem after_eq (r : Rounds) (locked current : Slice (RawHash × Version)) :
    Unchanged.after r.hold.means r.means (meaning locked.val) (meaning current.val) =
      if those r locked current .changed = [] then
        .keep ((those r locked current .unchanged).map Prod.fst) r.changed.val
          (r.gone.val ++ (those r locked current .gone).map Prod.fst)
      else .giveBack ⟨those r locked current .unchanged,
        r.changed.val ++ (those r locked current .changed).map Prod.fst,
        r.gone.val ++ (those r locked current .gone).map Prod.fst⟩ := rfl

/-- **After each round, the code does with its locks what the specification says,** and goes on with a state that is
fine again. -/
theorem after_spec {r : Rounds} (fine : r.Fine) (locked current : Slice (RawHash × Version)) :
    r.after locked current ⦃ n =>
      n.means = Unchanged.after r.hold.means r.means (meaning locked.val) (meaning current.val) ∧
        ∀ next, n = .GiveBack next → next.Fine ∧ next.hold = r.hold ∧ next.read = r.read ⦄ := by
  have fits := r.read.property
  have few := fine.few
  unfold Rounds.after
  simp only
  apply spec_bind (places_spec fine .Unchanged locked current)
  rintro unchanged ⟨su, hu⟩
  replace hu : at_ r.read.val unchanged.val = those r locked current .unchanged := hu
  apply spec_bind (places_spec fine .Changed locked current)
  rintro changed ⟨sc, hc⟩
  replace hc : at_ r.read.val changed.val = those r locked current .changed := hc
  apply spec_bind (places_spec fine .Gone locked current)
  rintro gone ⟨sg, hg⟩
  replace hg : at_ r.read.val gone.val = those r locked current .gone := hg
  have lu := length_of_part fine su hu
  have lc := length_of_part fine sc hc
  have lg := length_of_part fine sg hg
  have parts : (those r locked current .unchanged ++ those r locked current .changed ++
      those r locked current .gone).length = r.means.left.length :=
    (Unchanged.three_parts (answer r locked current) r.means.left).length_eq
  have all : r.means.left.length = r.left.val.length := length_at fine.places
  simp only [List.length_append] at parts
  apply spec_bind (named_spec r.read.deref gone.deref r.gone
    (by simpa [alloc.vec.Vec.deref] using fun p hp => fine.places p (sg.subset hp))
    (by simp [alloc.vec.Vec.deref]; omega))
  intro gone' hgone
  have hgone : gone'.val = r.gone.val ++ (at_ r.read.val gone.val).map Prod.fst := by
    simpa [alloc.vec.Vec.deref] using hgone
  have empty : alloc.vec.Vec.is_empty changed ⦃ b => b = decide (changed.val = []) ⦄ := by
    simp [alloc.vec.Vec.is_empty, spec_ok]
  apply spec_bind empty
  rintro _ rfl
  by_cases none : changed.val = []
  · simp only [none, decide_true, ite_true]
    apply spec_bind (named_spec r.read.deref unchanged.deref (alloc.vec.Vec.new _)
      (by simpa [alloc.vec.Vec.deref] using fun p hp => fine.places p (su.subset hp))
      (by simp [alloc.vec.Vec.deref]))
    intro held hheld
    have hheld : held.val = (at_ r.read.val unchanged.val).map Prod.fst := by
      simpa [alloc.vec.Vec.deref] using hheld
    refine (spec_ok _).2 ⟨?_, by rintro next ⟨⟩⟩
    rw [none, at_nil] at hc
    rw [after_eq, ← hu, ← hc, ← hg]
    simp only [Next.means, ite_true, hheld, hgone]
  · simp only [none, decide_false, Bool.false_eq_true, ite_false]
    apply spec_bind (named_spec r.read.deref changed.deref r.changed
      (by simpa [alloc.vec.Vec.deref] using fun p hp => fine.places p (sc.subset hp))
      (by simp [alloc.vec.Vec.deref]; omega))
    intro changed' hchanged
    have hchanged : changed'.val = r.changed.val ++ (at_ r.read.val changed.val).map Prod.fst := by
      simpa [alloc.vec.Vec.deref] using hchanged
    have some_changed : at_ r.read.val changed.val ≠ [] := by
      intro h
      have := length_at fun p hp => fine.places p (sc.subset hp)
      rw [h] at this
      exact none (List.length_eq_zero_iff.1 this.symm)
    refine (spec_ok _).2 ⟨?_, ?_⟩
    · rw [after_eq, ← hu, ← hc, ← hg]
      simp only [Next.means, some_changed, ite_false, hchanged, hgone, Rounds.means]
    · rintro next ⟨⟩
      refine ⟨⟨fun p hp => fine.places p (su.subset hp), ?_⟩, rfl, rfl⟩
      simp only [hchanged, hgone, List.length_append, List.length_map,
        length_at fun p hp => fine.places p (sc.subset hp), length_at fun p hp => fine.places p (sg.subset hp)]
      omega

end bitmagnet_unchanged
