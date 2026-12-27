//! Generated histories beside a list of all queries that ever got an ID, as in
//! `bitmagnet-proofs/QueryIds/Spec.lean`. The proof is about every history. This finds
//! the wrong answer of a planted bug, since a proof would also stop at right code that
//! is written in another way.

use bitmagnet_query_ids::{Answer, QueryIds, Ticket};

struct Query {
    id: u16,
    node: u8,
    /// Its number, which is also the way to whoever waits.
    way: usize,
    is_answered: bool,
    /// The time until which its ID rests.
    ended: Option<Option<u64>>,
}

impl Query {
    fn is_open(&self) -> bool {
        self.ended.is_none()
    }

    fn keeps_id(&self, now: u64) -> bool {
        match self.ended {
            None => true,
            Some(rest) => rest.is_some_and(|until| now < until),
        }
    }
}

/// Xorshift: small, and the same everywhere.
struct Numbers(u64);

impl Numbers {
    fn below(&mut self, end: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) % end
    }
}

struct Both {
    last: u16,
    now: u64,
    ids: QueryIds<u8, usize>,
    /// The last one first.
    queries: Vec<Query>,
    tickets: Vec<(usize, Ticket)>,
    refused: usize,
    /// How many answers were the first one, the second one, late, from another node, and for no query.
    answers: [usize; 5],
}

impl Both {
    fn new(last: u16) -> Self {
        Self {
            last,
            now: 0,
            ids: QueryIds::new(last),
            queries: Vec::new(),
            tickets: Vec::new(),
            refused: 0,
            answers: [0; 5],
        }
    }

    fn latest(&self, id: u16) -> Option<&Query> {
        self.queries.iter().find(|query| query.id == id)
    }

    fn is_taken(&self, id: u16) -> bool {
        self.latest(id)
            .is_some_and(|query| query.keeps_id(self.now))
    }

    fn open(&mut self, node: u8, first: u16) {
        let way = self.queries.len();
        let Some(ticket) = self.ids.open(self.now, node, way, first) else {
            let all = (0..=self.last).all(|id| self.is_taken(id));
            assert!(all, "refused although an ID is free");
            self.refused += 1;
            return;
        };
        let id = ticket.id();
        assert!(id <= self.last, "no such ID");
        assert!(!self.is_taken(id), "this ID is taken");
        if first <= self.last && !self.is_taken(first) {
            assert_eq!(id, first, "the ID that it would like to have");
        }
        let (is_answered, ended) = (false, None);
        self.queries.insert(
            0,
            Query {
                id,
                node,
                way,
                is_answered,
                ended,
            },
        );
        self.tickets.push((way, ticket));
    }

    fn answer(&mut self, id: u16, node: u8) {
        let now = self.now;
        let answer = self.ids.answer(now, id, node);
        let query = self.queries.iter_mut().find(|query| query.id == id);
        let kind = match query {
            Some(query) if query.is_open() && query.node != node => {
                let asked = query.node;
                assert!(
                    matches!(answer, Answer::Mismatch { asked: a } if a == asked),
                    "{answer:?}, not a mismatch"
                );
                3
            }
            Some(query) if query.is_open() && query.is_answered => {
                assert!(
                    matches!(answer, Answer::Second),
                    "{answer:?}, not the second"
                );
                1
            }
            Some(query) if query.is_open() => {
                query.is_answered = true;
                let way = query.way;
                assert!(
                    matches!(answer, Answer::First(w) if w == way),
                    "{answer:?}, not the first"
                );
                0
            }
            Some(query) if query.keeps_id(now) && query.node == node => {
                assert!(matches!(answer, Answer::Late), "{answer:?}, not late");
                2
            }
            _ => {
                assert!(matches!(answer, Answer::Unknown), "{answer:?}, not unknown");
                4
            }
        };
        self.answers[kind] += 1;
    }

    fn end(&mut self, place: usize, rest: Option<u64>) {
        let (way, ticket) = self.tickets.swap_remove(place);
        self.ids.end(ticket, rest);
        let query = self.queries.iter_mut().find(|query| query.way == way);
        query.expect("it was opened").ended = Some(rest);
    }

    fn compare(&self) {
        for id in 0..=self.last + 1 {
            let is_open = self.latest(id).is_some_and(Query::is_open);
            assert_eq!(self.ids.is_open(id), is_open, "is {id} open");
            let is_taken = self.is_taken(id);
            assert_eq!(self.ids.is_taken(self.now, id), is_taken, "is {id} taken");
        }
        let open = self.queries.iter().filter(|query| query.is_open()).count();
        assert_eq!(self.ids.count_open(), open, "how many are open");
    }
}

#[test]
fn each_answer_is_that_of_the_specification() {
    let mut numbers = Numbers(0x9e37_79b9_7f4a_7c15);
    let (mut refused, mut answers) = (0, [0; 5]);
    for history in 0..400 {
        let last = history % 5;
        let mut both = Both::new(last);
        let ids = u64::from(last) + 2; // One more than there are.
        for _ in 0..120 {
            both.now += numbers.below(3);
            let id = numbers.below(ids) as u16;
            let node = numbers.below(2) as u8;
            match numbers.below(6) {
                0 | 1 => both.open(node, id),
                2 | 3 => both.answer(id, node),
                _ if both.tickets.is_empty() => {}
                _ => {
                    let place = numbers.below(both.tickets.len() as u64) as usize;
                    let rest = match numbers.below(3) {
                        0 => None,
                        _ => Some(both.now + numbers.below(12)),
                    };
                    both.end(place, rest);
                }
            }
            both.compare();
        }
        refused += both.refused;
        for (all, one) in answers.iter_mut().zip(both.answers) {
            *all += one;
        }
    }
    assert!(refused > 100, "refused {refused}");
    assert!(answers.iter().all(|&times| times > 100), "{answers:?}");
}
