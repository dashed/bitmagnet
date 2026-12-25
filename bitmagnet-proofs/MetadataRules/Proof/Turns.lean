module
public import MetadataRules.Spec
/-!
# The turns of the peers

The specification lists all turns at once. The code finds the next one from three numbers and a list of places. Here is
what the two have in common: the first turns are those of the peers, and the others are those of `busyPlaces`.
-/

@[expose] public section

namespace MetadataRules

/-- The places of the peers that are busy in their first turn. -/
def busyPlaces (peers : List Peer) : List Nat :=
  (peers.zipIdx.filter fun (peer, _) => peer.first.isBusy).map Prod.snd

theorem isBusy_iff (g : Gift) : g.isBusy = true ↔ g = .busy := by
  cases g <;> simp [Gift.isBusy]

theorem turns_length (peers : List Peer) : (turns peers).length = peers.length + (busyPlaces peers).length := by
  simp [turns, busyPlaces]

theorem busyPlaces_length_le (peers : List Peer) : (busyPlaces peers).length ≤ peers.length := by
  simpa [busyPlaces] using List.length_filter_le (fun x : Peer × Nat => x.1.first.isBusy) peers.zipIdx

/-- One peer more. -/
theorem busyPlaces_take_succ {peers : List Peer} {k : Nat} {peer : Peer} (at_ : peers[k]? = some peer) :
    busyPlaces (peers.take (k + 1)) =
      busyPlaces (peers.take k) ++ if peer.first.isBusy then [k] else [] := by
  obtain ⟨lt, rfl⟩ := List.getElem?_eq_some_iff.1 at_
  rw [List.take_add_one, at_]
  simp only [busyPlaces, Option.toList_some, List.zipIdx_append, List.filter_append, List.map_append,
    List.length_take, Nat.min_eq_left (Nat.le_of_lt lt), Nat.zero_add, List.zipIdx_singleton]
  congr 1
  cases h : (peers[k]).first.isBusy <;> simp [h]

/-- A turn of the first round. -/
theorem turns_first {peers : List Peer} {k : Nat} {peer : Peer} (at_ : peers[k]? = some peer) :
    (turns peers)[k]? = some ⟨k, peer.first, false⟩ := by
  obtain ⟨lt, rfl⟩ := List.getElem?_eq_some_iff.1 at_
  rw [turns, List.getElem?_append_left (by simpa using lt)]
  simp [lt]

/-- A turn of the second round is that of the next busy peer. -/
theorem turns_second {peers : List Peer} {j place : Nat} (at_ : (busyPlaces peers)[j]? = some place) :
    ∃ peer, peers[place]? = some peer ∧ peer.first = .busy ∧
      (turns peers)[peers.length + j]? = some ⟨place, peer.second, true⟩ := by
  simp only [busyPlaces, List.getElem?_map, Option.map_eq_some_iff] at at_
  obtain ⟨⟨peer, i⟩, e, rfl⟩ := at_
  have m := List.mem_filter.1 (List.mem_of_getElem? e)
  refine ⟨peer, ?_, (isBusy_iff _).1 m.2, ?_⟩
  · simpa using List.mem_zipIdx_iff_getElem?.1 m.1
  · rw [turns, List.getElem?_append_right (by simp)]
    simp [e]

/-- Whose turn it is in the second round had one in the first, and was busy. -/
theorem mem_busyPlaces {peers : List Peer} {place : Nat} :
    place ∈ busyPlaces peers ↔ ∃ peer, peers[place]? = some peer ∧ peer.first = .busy := by
  simp only [busyPlaces, List.mem_map, List.mem_filter, Prod.exists, isBusy_iff]
  constructor
  · rintro ⟨peer, i, ⟨m, b⟩, rfl⟩
    exact ⟨peer, by simpa using List.mem_zipIdx_iff_getElem?.1 m, b⟩
  · rintro ⟨peer, e, b⟩
    exact ⟨peer, place, ⟨List.mem_zipIdx_iff_getElem?.2 (by simpa using e), b⟩, rfl⟩

theorem busyPlaces_nodup (peers : List Peer) : (busyPlaces peers).Nodup := by
  have all : (peers.zipIdx.map Prod.snd).Nodup := by
    rw [List.zipIdx_map_snd]; exact List.nodup_range'
  exact all.sublist (List.filter_sublist.map _)

/-- The places in the order of their turns. -/
theorem turns_places (peers : List Peer) :
    (turns peers).map Turn.place = List.range peers.length ++ busyPlaces peers := by
  simp only [turns, busyPlaces, List.map_append, List.map_map]
  congr 1
  rw [show (Turn.place ∘ fun x : Peer × Nat => ⟨x.2, x.1.first, false⟩) = Prod.snd from rfl, List.zipIdx_map_snd,
    List.range_eq_range']

/-- **Nobody is really asked twice**, if all turns are taken. -/
theorem asked_nodup (peers : List Peer) : (asked (turns peers)).Nodup := by
  have first : ((peers.zipIdx.map fun x => (⟨x.2, x.1.first, false⟩ : Turn)).filter
      fun t => !t.gift.isBusy).map Turn.place = (peers.zipIdx.filter fun x => !x.1.first.isBusy).map Prod.snd := by
    rw [List.filter_map, List.map_map]; rfl
  have second : List.Sublist ((((peers.zipIdx.filter fun x => x.1.first.isBusy).map
      fun x => (⟨x.2, x.1.second, true⟩ : Turn)).filter fun t => !t.gift.isBusy).map Turn.place)
      (busyPlaces peers) := by
    have := (List.filter_sublist (p := fun t : Turn => !t.gift.isBusy) (l := (peers.zipIdx.filter
      fun x => x.1.first.isBusy).map fun x => (⟨x.2, x.1.second, true⟩ : Turn))).map Turn.place
    simpa [busyPlaces, List.map_map, Function.comp_def] using this
  rw [asked, turns, List.filter_append, List.map_append, first, List.nodup_append]
  refine ⟨?_, (busyPlaces_nodup peers).sublist second, ?_⟩
  · have all : (peers.zipIdx.map Prod.snd).Nodup := by
      rw [List.zipIdx_map_snd]; exact List.nodup_range'
    exact all.sublist (List.filter_sublist.map _)
  · rintro a ha b hb rfl
    obtain ⟨⟨peer, i⟩, m, rfl⟩ := List.mem_map.1 ha
    obtain ⟨m, free⟩ := List.mem_filter.1 m
    obtain ⟨peer', e, busy⟩ := mem_busyPlaces.1 (second.subset hb)
    have : peers[i]? = some peer := by simpa using List.mem_zipIdx_iff_getElem?.1 m
    obtain rfl : peer = peer' := Option.some.inj (this.symm.trans e)
    simp [busy, Gift.isBusy] at free

end MetadataRules
