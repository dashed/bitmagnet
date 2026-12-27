//! Whom to ask for the metadata of a hash, and when to stop asking.
//!
//! The peers of a hash are asked one after another, in the order in which they are given, and none of them twice. That
//! ends with the first one that settles what becomes of the hash, or when nobody is left, or when the time is up.
//!
//! A peer whose address is busy has not been asked. It gets one more turn, after all others.
//!
//! ```
//! use bitmagnet_metadata_rules::{begin, Next, Reason};
//!
//! let Next::Ask(first) = begin(2) else { panic!("there are two") };
//! assert_eq!(first.peer(), 0);
//! let Next::Ask(second) = first.failed(Reason::Busy) else { panic!("there is another one") };
//! assert_eq!(second.peer(), 1);
//! let Next::Ask(first) = second.failed(Reason::Peer) else { panic!("the first one was busy") };
//! assert_eq!(first.peer(), 0);
//! assert_eq!(first.failed(Reason::Peer), Next::Over(Reason::Peer));
//! ```

use alloc::vec::Vec;

use crate::{then, Reason, Then};

/// What comes next.
#[derive(Debug, PartialEq, Eq)]
pub enum Next {
    Ask(Asked),
    /// It is over, and nothing is saved. The hash may be looked for again some day.
    ///
    /// Without any metadata the reason is [`Reason::NoRoom`] if that was in the way at least once, or else
    /// [`Reason::Busy`] if a peer was busy in both of its turns, or else [`Reason::Peer`].
    Over(Reason),
    /// It is over, nothing is saved, and the hash is blocked.
    Block(Reason),
}

/// The peer whose turn it is. It gives one answer: whoever says that it failed, or that it is too late, gives this away.
#[derive(Debug, PartialEq, Eq)]
pub struct Asked {
    peer: usize,
    turns: Turns,
}

/// The turns that there have been, and what is left of them.
#[derive(Debug, PartialEq, Eq)]
struct Turns {
    peers: usize,
    /// So many of the peers have had their first turn.
    first: usize,
    /// Those that were busy then, in their order.
    busy: Vec<usize>,
    /// So many of the busy ones have had their second turn.
    second: usize,
    lacked_room: bool,
    /// One was busy in its second turn too.
    stayed_busy: bool,
}

/// Starts to ask this many peers.
#[must_use]
pub fn begin(peers: usize) -> Next {
    next(Turns {
        peers,
        first: 0,
        busy: Vec::new(),
        second: 0,
        lacked_room: false,
        stayed_busy: false,
    })
}

fn next(turns: Turns) -> Next {
    if turns.first < turns.peers {
        let peer = turns.first;
        Next::Ask(Asked { peer, turns })
    } else if turns.second < turns.busy.len() {
        let peer = turns.busy[turns.second];
        Next::Ask(Asked { peer, turns })
    } else {
        Next::Over(without_metadata(&turns))
    }
}

const fn without_metadata(turns: &Turns) -> Reason {
    if turns.lacked_room {
        Reason::NoRoom
    } else if turns.stayed_busy {
        Reason::Busy
    } else {
        Reason::Peer
    }
}

/// The turns after one that gave no metadata.
fn after(mut turns: Turns, reason: Reason) -> Turns {
    if matches!(reason, Reason::NoRoom) {
        turns.lacked_room = true;
    }
    let is_busy = matches!(reason, Reason::Busy);
    if turns.first < turns.peers {
        if is_busy {
            turns.busy.push(turns.first);
        }
        turns.first += 1;
    } else {
        if is_busy {
            turns.stayed_busy = true;
        }
        turns.second += 1;
    }
    turns
}

impl Asked {
    /// Its place among the peers, from 0 on.
    #[must_use]
    pub const fn peer(&self) -> usize {
        self.peer
    }

    /// It was busy before, and doesn't get another turn.
    #[must_use]
    pub const fn is_second_turn(&self) -> bool {
        self.turns.first == self.turns.peers
    }

    /// There is nothing to save from this peer.
    #[must_use]
    pub fn failed(self, reason: Reason) -> Next {
        match then(reason) {
            Then::AskAnother => next(after(self.turns, reason)),
            Then::Rest => Next::Over(reason),
            Then::Block => Next::Block(reason),
        }
    }

    /// The time for this hash is up, and nobody else is asked. It is over, for the same reason as if there were no
    /// other peer. A peer that was busy once and misses its second turn by that doesn't make it [`Reason::Busy`].
    #[must_use]
    pub fn too_late(self) -> Reason {
        without_metadata(&self.turns)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Odd, Unreadable, Unwanted};

    const ODD: Reason = Reason::Odd(Odd {
        hash: true,
        size: false,
        files: false,
    });
    const UNREADABLE: Reason = Reason::Unreadable(Unreadable::Bencode);
    const UNWANTED: Reason = Reason::Unwanted(Unwanted {
        name: true,
        small: false,
        text: false,
    });

    /// Whose turns there are if the peers answer like this, and how it ends.
    fn asks(answers: &[Reason]) -> (Vec<usize>, Next) {
        asks_until(usize::MAX, answers)
    }

    /// The same if there is only time for this many turns.
    fn asks_until(in_time: usize, answers: &[Reason]) -> (Vec<usize>, Next) {
        takes_turns(in_time, answers, answers)
    }

    /// The same with other answers in the second turns.
    fn takes_turns(in_time: usize, first: &[Reason], second: &[Reason]) -> (Vec<usize>, Next) {
        let mut had = Vec::new();
        let mut next = begin(first.len());
        while let Next::Ask(asked) = next {
            if had.len() == in_time {
                return (had, Next::Over(asked.too_late()));
            }
            assert!(had.len() < 2 * first.len(), "{had:?} and still not over");
            let peer = asked.peer();
            assert_eq!(asked.is_second_turn(), had.contains(&peer), "{had:?}");
            had.push(peer);
            let answers = if asked.is_second_turn() {
                second
            } else {
                first
            };
            next = asked.failed(answers[peer]);
        }
        (had, next)
    }

    #[test]
    fn without_peers_it_is_over_at_once() {
        assert_eq!(begin(0), Next::Over(Reason::Peer));
    }

    #[test]
    fn each_peer_is_asked_once_and_in_order() {
        let (asked, end) = asks(&[Reason::Peer; 3]);
        assert_eq!(asked, [0, 1, 2]);
        assert_eq!(end, Next::Over(Reason::Peer));
    }

    #[test]
    fn it_says_if_there_was_no_room_for_any_of_them() {
        for answers in [
            [Reason::NoRoom, Reason::Peer],
            [Reason::Peer, Reason::NoRoom],
            [Reason::NoRoom, Reason::NoRoom],
        ] {
            let (asked, end) = asks(&answers);
            assert_eq!(asked, [0, 1]);
            assert_eq!(end, Next::Over(Reason::NoRoom));
        }
    }

    #[test]
    fn nobody_is_asked_after_the_metadata_has_come() {
        for (answer, end) in [
            (ODD, Next::Over(ODD)),
            (UNREADABLE, Next::Over(UNREADABLE)),
            (UNWANTED, Next::Block(UNWANTED)),
        ] {
            let answers = [Reason::NoRoom, answer, Reason::Peer];
            assert_eq!(asks(&answers), (vec![0, 1], end));
        }
    }

    #[test]
    fn nobody_is_asked_once_it_is_too_late() {
        for (answers, asked, end) in [
            ([Reason::Peer; 3], vec![0], Reason::Peer),
            ([Reason::NoRoom; 3], vec![0, 1], Reason::NoRoom),
            // What the others would have sent makes no difference.
            ([Reason::Peer, Reason::NoRoom, ODD], vec![0], Reason::Peer),
            ([Reason::NoRoom; 3], vec![], Reason::Peer),
        ] {
            let end = Next::Over(end);
            assert_eq!(asks_until(asked.len(), &answers), (asked, end));
        }
    }

    #[test]
    fn a_busy_peer_gets_one_more_turn_after_the_others() {
        let first = [Reason::Busy, Reason::Peer, Reason::Busy, Reason::Peer];
        assert_eq!(
            takes_turns(usize::MAX, &first, &[Reason::Peer; 4]),
            (vec![0, 1, 2, 3, 0, 2], Next::Over(Reason::Peer))
        );
        // It may have the metadata then, and nobody is asked after that.
        let second = [UNWANTED; 4];
        assert_eq!(
            takes_turns(usize::MAX, &first, &second),
            (vec![0, 1, 2, 3, 0], Next::Block(UNWANTED))
        );
    }

    #[test]
    fn a_peer_that_stays_busy_gets_no_third_turn() {
        let (had, end) = asks(&[Reason::Busy, Reason::Peer]);
        assert_eq!(had, [0, 1, 0]);
        assert_eq!(end, Next::Over(Reason::Busy));
        // Room is said before that, whichever of the two comes first.
        for answers in [
            [Reason::Busy, Reason::NoRoom],
            [Reason::NoRoom, Reason::Busy],
        ] {
            assert_eq!(asks(&answers).1, Next::Over(Reason::NoRoom));
        }
    }

    #[test]
    fn a_busy_peer_gets_no_second_turn_once_it_is_too_late() {
        let first = [Reason::Busy, Reason::Busy];
        for (in_time, had, end) in [
            // Nobody has been busy twice.
            (2, vec![0, 1], Reason::Peer),
            (3, vec![0, 1, 0], Reason::Busy),
        ] {
            assert_eq!(asks_until(in_time, &first), (had, Next::Over(end)));
        }
    }

    #[test]
    fn the_last_of_as_many_peers_as_there_can_be_has_no_next() {
        let last = Asked {
            peer: usize::MAX - 1,
            turns: Turns {
                peers: usize::MAX,
                first: usize::MAX - 1,
                busy: Vec::new(),
                second: 0,
                lacked_room: false,
                stayed_busy: false,
            },
        };
        assert_eq!(last.failed(Reason::Peer), Next::Over(Reason::Peer));
    }
}
