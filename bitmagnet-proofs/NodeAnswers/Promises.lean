module
public import NodeAnswers.Spec
public import NodeAnswers.Translated
/-!
# After a question to a node, nothing is lost, mixed up or done twice

`bitmagnet_node_answers` is the Rust crate, translated by Aeneas. A stage calls `learns` for the routing table and then
`after_get_peers` or `after_scrape` for the hash. The first two theorems say that both together are the list of the
specification, for every question and everything that can become of it. `= ok …` also says that nothing panics. The
others are about any list that the code gives, and follow from those two.

That a stage does what the answers of the crate say is not proven here, nor that it calls the crate for each question.
-/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open NodeAnswers (Action Why)

namespace bitmagnet_node_answers

variable {H I A N T K W : Type}

/-! ## How the types of the code are read -/

def Question.means (question : Question H A) : NodeAnswers.Question H A :=
  ⟨question.hash, question.node⟩

def Asked.means (reads : T → K) : Asked (bitmagnet_node_answers.Answer I N T) → NodeAnswers.Asked I N K
  | .Answer answer => .answer answer.id answer.nodes.val (reads answer.knows)
  | .NoAnswer => .noAnswer
  | .NotSent => .notSent
  | .Stopped => .stopped

def Learns.actions : Learns I A → List (Action H I A N K)
  | .Answers id node => [.answers id node]
  | .IsSilent node => [.isSilent node]
  | .Nothing => []

def NoPeer.means : NoPeer → Why
  | .NoAnswer => .noAnswer
  | .NotSent => .notSent
  | .NoPeers => .noPeers

def NoCounts.means : NoCounts → Why
  | .NoAnswer => .noAnswer
  | .NotSent => .notSent

def Becomes.action (reads : T → K) (why : W → Why) : Becomes H A T W → Action H I A N K
  | .GoesOn found => .goesOn found.hash found.node (reads found.knows)
  | .Leaves reason => .leaves (why reason)
  | .IsGivenUp => .isGivenUp

def Ends.actions (reads : T → K) (why : W → Why) (ends : Ends H A N T W) : List (Action H I A N K) :=
  ends.nodes.val.map .sendBack ++ [ends.becomes.action reads why]

/-- All that is done after the question who has a torrent. -/
def allAfterGetPeers (copyName : core.marker.Copy I) (copyAddress : core.marker.Copy A) (question : Question H A)
    (asked : Asked (Answer I N (alloc.vec.Vec A))) : Result (List (Action H I A N (List A))) := do
  let table ← learns copyName copyAddress question.node asked
  let ends ← after_get_peers question asked
  ok (table.actions ++ ends.actions (·.val) NoPeer.means)

/-- All that is done after the question how many have a torrent. -/
def allAfterScrape (copyName : core.marker.Copy I) (copyAddress : core.marker.Copy A) (question : Question H A)
    (asked : Asked (Answer I N T)) : Result (List (Action H I A N T)) := do
  let table ← learns copyName copyAddress question.node asked
  let ends ← after_scrape question asked
  ok (table.actions ++ ends.actions id NoCounts.means)

/-! ## The code does what the specification says -/

private theorem bind_ok {α β : Type} (a : α) (next : α → Result β) : (do let x ← ok a; next x) = next a := by simp

section Lists

variable (asks : NodeAnswers.Question H A) (follows : K → Action H I A N K)

private theorem about (right : ∀ knows, (follows knows).IsAbout asks) (asked : NodeAnswers.Asked I N K) :
    ∀ one ∈ NodeAnswers.actions asks follows asked, one.IsAbout asks := by
  cases asked <;> simp_all [NodeAnswers.actions, Action.IsAbout]
  rintro _ (⟨_, _, rfl⟩ | rfl)
  · trivial
  · exact right _

private theorem one_end (right : ∀ knows, (follows knows).isAnEnd = true) (asked : NodeAnswers.Asked I N K) :
    ∃ before last, NodeAnswers.actions asks follows asked = before ++ [last] ∧ last.isAnEnd = true ∧
      ∀ one ∈ before, one.isAnEnd = false := by
  cases asked with
  | answer id nodes knows =>
    exact ⟨.answers id asks.node :: nodes.map .sendBack, follows knows, rfl, right knows, by simp [Action.isAnEnd]⟩
  | noAnswer => exact ⟨[.isSilent asks.node], .leaves .noAnswer, rfl, rfl, by simp [Action.isAnEnd]⟩
  | notSent => exact ⟨[], .leaves .notSent, rfl, rfl, by simp⟩
  | stopped => exact ⟨[], .isGivenUp, rfl, rfl, by simp⟩

private theorem back (right : ∀ knows, (follows knows).sentBack = none) (asked : NodeAnswers.Asked I N K) :
    (NodeAnswers.actions asks follows asked).filterMap Action.sentBack = asked.nodes := by
  cases asked with
  | answer id nodes knows =>
    have first : (Action.answers id asks.node : Action H I A N K).sentBack = none := rfl
    have named : nodes.filterMap (fun node => (Action.sendBack node : Action H I A N K).sentBack) = nodes :=
      List.filterMap_some
    simp [NodeAnswers.actions, first, named, right, NodeAnswers.Asked.nodes]
  | _ => rfl

private theorem whoHasIt_is_about (peers : List A) :
    (NodeAnswers.whoHasIt (Name := I) (Node := N) asks peers).IsAbout asks := by
  cases peers <;> simp [NodeAnswers.whoHasIt, Action.IsAbout]

private theorem howMany_is_about (counts : K) :
    (NodeAnswers.howManyHaveIt (Name := I) (Node := N) asks counts).IsAbout asks :=
  ⟨rfl, rfl⟩

private theorem whoHasIt_ends (peers : List A) :
    (NodeAnswers.whoHasIt (Name := I) (Node := N) asks peers).isAnEnd = true := by
  cases peers <;> rfl

private theorem whoHasIt_sends_none_back (peers : List A) :
    (NodeAnswers.whoHasIt (Name := I) (Node := N) asks peers).sentBack = none := by
  cases peers <;> rfl

end Lists

/-- **Who has it.** What is done is what the specification says, whatever became of the question. -/
theorem get_peers_does_exactly_this (copyName : core.marker.Copy I) (copyAddress : core.marker.Copy A) (question : Question H A)
    (asked : Asked (Answer I N (alloc.vec.Vec A))) :
    allAfterGetPeers copyName copyAddress question asked =
      ok (NodeAnswers.actions question.means (NodeAnswers.whoHasIt question.means) (asked.means (·.val))) := by
  cases asked with
  | Answer answer =>
    have empty : alloc.vec.Vec.len answer.knows = 0#usize ↔ answer.knows.val = [] := by
      rw [← List.length_eq_zero_iff]
      constructor <;> intro is_zero <;> scalar_tac
    simp only [allAfterGetPeers, learns, after_get_peers, found, bind_ok, empty, Asked.means, NodeAnswers.actions]
    rcases peers : answer.knows.val with _ | ⟨first, others⟩ <;>
      simp [Learns.actions, Ends.actions, Becomes.action, NoPeer.means, Question.means, NodeAnswers.whoHasIt, peers]
  | _ => simp [allAfterGetPeers, learns, after_get_peers, without_nodes, Learns.actions, Ends.actions, Becomes.action,
      NoPeer.means, Question.means, Asked.means, NodeAnswers.actions]

/-- **How many have it.** The same for the other question. -/
theorem scrape_does_exactly_this (copyName : core.marker.Copy I) (copyAddress : core.marker.Copy A)
    (question : Question H A) (asked : Asked (Answer I N T)) :
    allAfterScrape copyName copyAddress question asked =
      ok (NodeAnswers.actions question.means (NodeAnswers.howManyHaveIt question.means) (asked.means id)) := by
  cases asked <;>
    simp [allAfterScrape, learns, after_scrape, found, without_nodes, Learns.actions, Ends.actions, Becomes.action,
      NoCounts.means, Question.means, Asked.means, NodeAnswers.actions, NodeAnswers.howManyHaveIt]

/-! ## What that means

Each of these is about both questions. -/

section Meaning

variable (copyName : core.marker.Copy I) (copyAddress : core.marker.Copy A) (question : Question H A)
  (whoHasIt : Asked (Answer I N (alloc.vec.Vec A))) (howMany : Asked (Answer I N T))

/-- **The right hash and the right node.** Nothing that is done names another hash or address than the question did. -/
theorem it_is_about_what_was_asked :
    allAfterGetPeers copyName copyAddress question whoHasIt ⦃ all => ∀ one ∈ all, one.IsAbout question.means ⦄ ∧
      allAfterScrape copyName copyAddress question howMany ⦃ all => ∀ one ∈ all, one.IsAbout question.means ⦄ := by
  rw [get_peers_does_exactly_this, scrape_does_exactly_this]
  simp only [spec_ok]
  exact ⟨about _ _ (whoHasIt_is_about _) _, about _ _ (howMany_is_about _) _⟩

/-- **One end.** Each hash is done with exactly once, and that is the last thing. -/
theorem a_hash_ends_once_and_last :
    allAfterGetPeers copyName copyAddress question whoHasIt ⦃ all => ∃ before last,
        all = before ++ [last] ∧ last.isAnEnd = true ∧ ∀ one ∈ before, one.isAnEnd = false ⦄ ∧
      allAfterScrape copyName copyAddress question howMany ⦃ all => ∃ before last,
        all = before ++ [last] ∧ last.isAnEnd = true ∧ ∀ one ∈ before, one.isAnEnd = false ⦄ := by
  rw [get_peers_does_exactly_this, scrape_does_exactly_this]
  simp only [spec_ok]
  exact ⟨one_end _ _ (whoHasIt_ends _) _, one_end _ _ (fun _ => rfl) _⟩

/-- **Every node that is named.** Exactly those that the answer names go back, each as often as it is there and in their
order. Without an answer there are none. -/
theorem each_named_node_goes_back :
    allAfterGetPeers copyName copyAddress question whoHasIt
        ⦃ all => all.filterMap Action.sentBack = (whoHasIt.means (·.val)).nodes ⦄ ∧
      allAfterScrape copyName copyAddress question howMany
        ⦃ all => all.filterMap Action.sentBack = (howMany.means id).nodes ⦄ := by
  rw [get_peers_does_exactly_this, scrape_does_exactly_this]
  simp only [spec_ok]
  exact ⟨back _ _ (whoHasIt_sends_none_back _) _, back _ _ (fun _ => rfl) _⟩

/-- **Only an answer goes on.** If something goes on, the node has answered, and that is what it said. -/
theorem only_an_answer_goes_on :
    allAfterGetPeers copyName copyAddress question whoHasIt ⦃ all => ∀ hash node peers, .goesOn hash node peers ∈ all →
        ∃ answer, whoHasIt = .Answer answer ∧ peers = answer.knows.val ∧ peers ≠ [] ⦄ ∧
      allAfterScrape copyName copyAddress question howMany ⦃ all => ∀ hash node counts, .goesOn hash node counts ∈ all →
        ∃ answer, howMany = .Answer answer ∧ counts = answer.knows ⦄ := by
  rw [get_peers_does_exactly_this, scrape_does_exactly_this]
  simp only [spec_ok]
  constructor
  · intro hash node peers goes_on
    cases whoHasIt with
    | Answer answer =>
      rcases said : answer.knows.val with _ | ⟨first, others⟩ <;>
        simp_all [Asked.means, NodeAnswers.actions, NodeAnswers.whoHasIt]
    | _ => simp [Asked.means, NodeAnswers.actions] at goes_on
  · intro hash node counts goes_on
    cases howMany <;> simp_all [Asked.means, NodeAnswers.actions, NodeAnswers.howManyHaveIt]

/-- **Only a silent node is reported as silent.** Not one that was not asked, and none because of a stop. -/
theorem only_silence_is_held_against_a_node :
    allAfterGetPeers copyName copyAddress question whoHasIt ⦃ all => ∀ node, .isSilent node ∈ all ↔
        whoHasIt = .NoAnswer ∧ node = question.node ⦄ ∧
      allAfterScrape copyName copyAddress question howMany ⦃ all => ∀ node, .isSilent node ∈ all ↔
        howMany = .NoAnswer ∧ node = question.node ⦄ := by
  rw [get_peers_does_exactly_this, scrape_does_exactly_this]
  simp only [spec_ok]
  constructor
  · intro node
    cases whoHasIt with
    | Answer answer =>
      rcases said : answer.knows.val with _ | ⟨first, others⟩ <;>
        simp_all [Asked.means, NodeAnswers.actions, NodeAnswers.whoHasIt]
    | _ => simp [Asked.means, NodeAnswers.actions, Question.means]
  · intro node
    cases howMany <;> simp [Asked.means, NodeAnswers.actions, NodeAnswers.howManyHaveIt, Question.means]

end Meaning

end bitmagnet_node_answers
