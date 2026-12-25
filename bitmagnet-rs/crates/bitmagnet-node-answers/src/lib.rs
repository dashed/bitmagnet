//! What the crawler does after it has asked a node about a hash.
//!
//! These are all decisions of the two stages that ask nodes, and nothing else is here: no queue, no routing
//! table, no clock. `node_query.rs` in `bitmagnet-dht-crawler` asks, and does what this says. The crate has no
//! dependency and is written plainly, so that it can be translated for a proof.
//!
//! [`learns`] is about each question by itself. [`after_get_peers`] and [`after_scrape`] say how the hash ends.
//!
//! Hashes, names of nodes, addresses, nodes and counts are any types here. So nothing can be decided by looking
//! into them, and a name that stands where a hash belongs does not compile, although both are 20 bytes.
//!
//! In the types, `H` is the hash of a torrent, `I` the name of a node, `A` an address, `N` a node that an answer
//! names, `T` what an answer says about the hash, and `W` a reason.

#![cfg_attr(not(test), no_std)]
#![forbid(unsafe_code)]

extern crate alloc;

#[cfg(test)]
mod tests;

use alloc::vec::Vec;

/// Which node was asked about which hash.
#[derive(Clone, Copy)]
pub struct Question<H, A> {
    pub hash: H,
    pub node: A,
}

/// What became of a question.
pub enum Asked<T> {
    Answer(T),
    /// The node didn't answer, or nobody can be at its address.
    NoAnswer,
    /// It was not this question's turn soon enough. That says nothing about the node.
    NotSent,
    /// The crawler stops, and the question was not asked or not heard out. That says nothing about the node.
    Stopped,
}

/// What a node has answered.
pub struct Answer<I, N, T> {
    /// How the node calls itself.
    pub id: I,
    /// Other nodes that it names.
    pub nodes: Vec<N>,
    /// What it knows about the hash.
    pub knows: T,
}

/// How the work on a hash ends, in the order in which that is done.
#[must_use]
pub struct Ends<H, A, N, T, W> {
    /// They go back to the crawler's maintenance, which finds more hashes there.
    pub nodes: Vec<N>,
    pub becomes: Becomes<H, A, T, W>,
}

/// What the routing table learns about the node that was asked.
#[cfg_attr(test, derive(Debug, PartialEq, Eq))]
pub enum Learns<I, A> {
    /// A node of this name answers at this address.
    Answers {
        id: I,
        node: A,
    },
    /// Nobody answers at this address.
    IsSilent {
        node: A,
    },
    Nothing,
}

/// What becomes of the hash.
#[cfg_attr(test, derive(Debug, PartialEq, Eq))]
pub enum Becomes<H, A, T, W> {
    /// The next stage gets this.
    GoesOn(Found<H, A, T>),
    /// It leaves the crawler for this reason.
    Leaves(W),
    /// The stop has ended the work on it.
    IsGivenUp,
}

/// What a node knew about the hash that it was asked for.
#[cfg_attr(test, derive(Debug, PartialEq, Eq))]
pub struct Found<H, A, T> {
    pub hash: H,
    /// The node that was asked.
    pub node: A,
    pub knows: T,
}

/// Why a hash leaves without a peer.
#[cfg_attr(test, derive(Debug, PartialEq, Eq))]
pub enum NoPeer {
    NoAnswer,
    NotSent,
    /// The node has answered, and knows nobody who has the torrent.
    NoPeers,
}

/// Why a hash leaves without its counts.
#[cfg_attr(test, derive(Debug, PartialEq, Eq))]
pub enum NoCounts {
    NoAnswer,
    NotSent,
}

/// What the routing table learns from what became of a question to this node.
pub const fn learns<I: Copy, A: Copy, N, T>(
    node: A,
    asked: &Asked<Answer<I, N, T>>,
) -> Learns<I, A> {
    match asked {
        Asked::Answer(answer) => Learns::Answers {
            id: answer.id,
            node,
        },
        Asked::NoAnswer => Learns::IsSilent { node },
        Asked::NotSent | Asked::Stopped => Learns::Nothing,
    }
}

/// After the question who has a torrent. If somebody has it, the peers go on.
pub fn after_get_peers<H, I, A, N>(
    question: Question<H, A>,
    asked: Asked<Answer<I, N, Vec<A>>>,
) -> Ends<H, A, N, Vec<A>, NoPeer> {
    match asked {
        Asked::Answer(answer) => {
            let becomes = if answer.knows.len() == 0 {
                Becomes::Leaves(NoPeer::NoPeers)
            } else {
                Becomes::GoesOn(found(question, answer.knows))
            };
            Ends {
                nodes: answer.nodes,
                becomes,
            }
        }
        Asked::NoAnswer => without_nodes(Becomes::Leaves(NoPeer::NoAnswer)),
        Asked::NotSent => without_nodes(Becomes::Leaves(NoPeer::NotSent)),
        Asked::Stopped => without_nodes(Becomes::IsGivenUp),
    }
}

/// After the question how many have a torrent. The answer can name peers as well. They are not used, so they
/// don't get here.
pub fn after_scrape<H, I, A, N, T>(
    question: Question<H, A>,
    asked: Asked<Answer<I, N, T>>,
) -> Ends<H, A, N, T, NoCounts> {
    match asked {
        Asked::Answer(answer) => Ends {
            nodes: answer.nodes,
            becomes: Becomes::GoesOn(found(question, answer.knows)),
        },
        Asked::NoAnswer => without_nodes(Becomes::Leaves(NoCounts::NoAnswer)),
        Asked::NotSent => without_nodes(Becomes::Leaves(NoCounts::NotSent)),
        Asked::Stopped => without_nodes(Becomes::IsGivenUp),
    }
}

fn found<H, A, T>(question: Question<H, A>, knows: T) -> Found<H, A, T> {
    Found {
        hash: question.hash,
        node: question.node,
        knows,
    }
}

const fn without_nodes<H, A, N, T, W>(becomes: Becomes<H, A, T, W>) -> Ends<H, A, N, T, W> {
    Ends {
        nodes: Vec::new(),
        becomes,
    }
}
