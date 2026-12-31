//! The same batch operations with one independent cell per key.
//! Three arbitrary keys. Then a four-request example and either
//! an empty answer or three reply entries. Separately, up to three rows.
//! Four representative identities. Hashing is outside this proof.

use std::net::{Ipv4Addr, SocketAddrV4};

use super::{group_in, Directory, InfoHash, Place, Request, Row};
use crate::info_hash_triage::FilesStatus;

#[derive(Default)]
struct Cells([Option<Place>; 4]);

impl Directory for Cells {
    fn slot(&mut self, key: InfoHash) -> &mut Option<Place> {
        &mut self.0[usize::from(key.as_bytes()[19])]
    }

    fn find(&mut self, key: &InfoHash) -> Option<&mut Place> {
        self.slot(*key).as_mut()
    }
}

fn key(n: u8) -> InfoHash {
    let mut bytes = [0; 20];
    bytes[19] = n;
    InfoHash::from(bytes)
}

fn any_key() -> u8 {
    kani::any_where(|&n| n < 4)
}

fn request(n: u8, port: u16) -> Request {
    Request {
        info_hash: key(n),
        source_node_addr: SocketAddrV4::new(Ipv4Addr::LOCALHOST, port).into(),
    }
}

#[kani::proof]
#[kani::unwind(5)]
fn each_question_keeps_its_first_occurrence() {
    let ids = [any_key(), any_key(), any_key()];
    let input = [request(ids[0], 1), request(ids[1], 2), request(ids[2], 3)];

    let (keys, mut offered) = group_in(&input, Cells::default());
    let mut different = 0;
    for (i, &id) in ids.iter().enumerate() {
        if !ids[..i].contains(&id) {
            assert!(
                keys[different].as_bytes()[19] == id,
                "ask in first appearance order"
            );
            let place = offered.places.find(&key(id)).unwrap();
            assert!(place.first == i, "keep the first source for each identity");
            assert!(
                place.selected.is_none(),
                "nothing admitted before the filter"
            );
            different += 1;
        }
    }
    assert!(
        keys.len() == different,
        "one question for each input identity"
    );
    kani::cover!(different == 1);
    kani::cover!(different == 3);
    kani::cover!(different == 2 && ids[0] == ids[2]);
}

#[kani::proof]
#[kani::unwind(5)]
fn the_first_request_survives_the_filter() {
    let input = [request(0, 1), request(1, 2), request(0, 3), request(2, 4)];
    let (_, unanswered) = group_in(&input, Cells::default());
    let blocked = unanswered.allow(&[]).unwrap();
    assert!(blocked.is_empty(), "ask only for a nonempty answer");
    kani::cover!(blocked.question().is_empty());
    let (_, offered) = group_in(&input, Cells::default());
    let b = [any_key(), any_key(), any_key()];
    let reply = &b[..];
    let foreign = reply.iter().filter(|&&id| id == 3).count();
    let question = &[key(b[0]), key(b[1]), key(b[2])];
    let allowed = match offered.allow(question) {
        Err(count) => {
            assert!(count.get() == foreign, "count every foreign occurrence");
            kani::cover!(foreign == 2);
            return;
        }
        Ok(allowed) => allowed,
    };
    assert!(
        foreign == 0,
        "a foreign occurrence rejects the whole answer"
    );
    assert!(
        allowed.question().len() == reply.len(),
        "lookup keeps all occurrences"
    );
    for (i, &id) in reply.iter().enumerate() {
        assert!(
            allowed.question()[i].as_bytes()[19] == id,
            "lookup keeps reply order"
        );
    }
    assert!(
        allowed.is_empty() == reply.is_empty(),
        "ask only for a nonempty answer"
    );
    let blocked = (0..3).filter(|id| !reply.contains(id)).count();
    assert!(
        3 == blocked + allowed.len(),
        "one decision per distinct input"
    );
    kani::cover!(blocked == 0);
    kani::cover!(allowed.len() == 2 && blocked == 1);
    kani::cover!(allowed.len() == 1);
    let chosen = allowed.ordered;
    let mut next = 0;
    for (i, &id) in reply.iter().enumerate() {
        if !reply[..i].contains(&id) {
            let first = [0, 1, 3][usize::from(id)];
            let selected = chosen[next].request;
            assert!(
                selected.info_hash.as_bytes()[19] == id,
                "hand on in distinct reply order"
            );
            assert!(
                std::ptr::eq(selected, &input[first]),
                "hand on the first source"
            );
            next += 1;
        }
    }
    assert!(chosen.len() == next, "no extra handoff");
    kani::cover!(next == 2 && b[0] != 0 && b[1] == 0);
}

#[kani::proof]
#[kani::unwind(5)]
fn each_key_gets_its_last_row_or_another_question() {
    let input = [request(0, 1), request(1, 2), request(2, 3)];
    let (_, offered) = group_in(&input, Cells::default());
    let reply = [key(1), key(0), key(1)];
    let allowed = offered.allow(&reply).unwrap();
    let ids = [any_key(), any_key(), any_key()];
    let n: usize = kani::any_where(|&n| n <= 3);
    let row = |id, rank| Row {
        info_hash: key(id),
        files_status: FilesStatus::Single,
        files_count: None,
        dht_seeders: None,
        dht_leechers: None,
        dht_updated_at_unix_micros: Some(rank),
    };
    let rows = [row(ids[0], 0), row(ids[1], 1), row(ids[2], 2)];
    let (chosen, missing) = allowed.match_rows(&rows[..n]);
    assert!(chosen.len() == 2, "one answer per permitted identity");
    let mut absent = 0;
    for (i, id) in [1, 0].iter().copied().enumerate() {
        let last = ids[..n].iter().rposition(|&k| k == id);
        let row = chosen[i].row;
        assert!(
            row.is_some() == last.is_some(),
            "only a matching row counts"
        );
        if let Some(r) = row {
            assert!(
                r.info_hash.as_bytes()[19] == id,
                "attach to its own request"
            );
            assert!(
                std::ptr::eq(r, &rows[last.unwrap()]),
                "the last matching row wins"
            );
        } else {
            assert!(
                missing[absent].as_bytes()[19] == id,
                "ask missing keys in reply order"
            );
            absent += 1;
        }
    }
    assert!(missing.len() == absent, "no extra alternate question");
    kani::cover!(absent == 0 && n == 3 && ids[0] == ids[2]);
    kani::cover!(absent == 1 && n == 3 && ids.contains(&2) && ids.contains(&3));
    kani::cover!(absent == 2);
}
