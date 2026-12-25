use super::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Hash;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Name;

const fn question() -> Question<Hash, &'static str> {
    Question {
        hash: Hash,
        node: "asked",
    }
}

fn answer<T>(knows: T) -> Asked<Answer<Name, &'static str, T>> {
    Asked::Answer(Answer {
        id: Name,
        nodes: vec!["one", "two", "one"],
        knows,
    })
}

const fn goes_on<T, W>(knows: T) -> Becomes<Hash, &'static str, T, W> {
    Becomes::GoesOn(Found {
        hash: Hash,
        node: "asked",
        knows,
    })
}

#[test]
fn the_table_forgets_a_node_only_if_it_was_silent() {
    let learns = |asked| learns("asked", &asked);
    let node = "asked";
    assert_eq!(learns(answer(())), Learns::Answers { id: Name, node });
    assert_eq!(learns(Asked::NoAnswer), Learns::IsSilent { node });
    assert_eq!(learns(Asked::NotSent), Learns::Nothing);
    assert_eq!(learns(Asked::Stopped), Learns::Nothing);
}

#[test]
fn who_has_a_torrent() {
    let after = |asked| {
        let Ends { nodes, becomes } = after_get_peers(question(), asked);
        (nodes, becomes)
    };
    let named = vec!["one", "two", "one"];
    let peers = vec!["b", "a", "b"];
    assert_eq!(
        after(answer(peers.clone())),
        (named.clone(), goes_on(peers))
    );
    assert_eq!(
        after(answer(vec![])),
        (named, Becomes::Leaves(NoPeer::NoPeers))
    );
    assert_eq!(
        after(Asked::NoAnswer),
        (vec![], Becomes::Leaves(NoPeer::NoAnswer))
    );
    assert_eq!(
        after(Asked::NotSent),
        (vec![], Becomes::Leaves(NoPeer::NotSent))
    );
    assert_eq!(after(Asked::Stopped), (vec![], Becomes::IsGivenUp));
}

#[test]
fn how_many_have_a_torrent() {
    let after = |asked| {
        let Ends { nodes, becomes } = after_scrape(question(), asked);
        (nodes, becomes)
    };
    let named = vec!["one", "two", "one"];
    assert_eq!(after(answer(0)), (named, goes_on(0)));
    assert_eq!(
        after(Asked::NoAnswer),
        (vec![], Becomes::Leaves(NoCounts::NoAnswer))
    );
    assert_eq!(
        after(Asked::NotSent),
        (vec![], Becomes::Leaves(NoCounts::NotSent))
    );
    assert_eq!(after(Asked::Stopped), (vec![], Becomes::IsGivenUp));
}
