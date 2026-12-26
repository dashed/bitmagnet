//! Who is there, and what they do.

use std::collections::HashMap;
use std::net::{Ipv4Addr, SocketAddrV4};
use std::time::Duration;

use crate::{Content, Hash, Info, Version};

/// One of the hashes of a torrent. Only a hybrid has a second one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct HashOf {
    pub torrent: usize,
    pub is_second: bool,
}

impl HashOf {
    #[must_use]
    pub const fn first(torrent: usize) -> Self {
        Self {
            torrent,
            is_second: false,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Speaks {
    InTime,
    /// After the crawler has given up.
    Late,
    Never,
    /// It says that something went wrong.
    Fails,
    /// What it sends is no message.
    Garbles,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Node {
    pub id: Hash,
    pub speaks: Speaks,
    /// It is gone after this time.
    pub leaves_at: Option<Duration>,
    /// It names a hash, but no peer for it.
    pub is_forgetful: bool,
    /// It knows nothing of the counts of a torrent (BEP 33).
    pub is_plain: bool,
    /// It asks the crawler as well, once the crawler has asked it.
    pub asks_too: bool,
    /// The hashes that it names, and whose peers it knows.
    pub names: Vec<HashOf>,
}

impl Node {
    /// One that always answers.
    #[must_use]
    pub const fn good(id: Hash, names: Vec<HashOf>) -> Self {
        Self {
            id,
            speaks: Speaks::InTime,
            leaves_at: None,
            is_forgetful: false,
            is_plain: false,
            asks_too: false,
            names,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PeerDoes {
    Gives,
    /// Nobody is there: not even a refusal comes back.
    Nothing,
    /// The machine is there, but nobody listens any more.
    Refuses,
    /// It ends the connection at once.
    Closes,
    /// It takes the connection, and says nothing.
    Silent,
    /// It ends the connection after the first bytes of the metadata.
    Breaks,
    /// It sends other bytes than the ones that have the hash.
    Lies,
    /// It says that it has another torrent.
    HasAnother,
    /// It says that it doesn't give any metadata.
    Rejects,
    /// It says that the metadata is larger than a crawler takes.
    Exaggerates,
}

/// What the database of the crawler has of a torrent at the start.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum At {
    /// The crawler has never heard of it.
    New,
    Known,
    /// Its counts are from long ago.
    Old,
    Blocked,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Torrent {
    pub info: Info,
    pub at: At,
    /// Nobody knows it before.
    pub appears_at: Duration,
    pub peers: Vec<PeerDoes>,
    pub seeders: u8,
    pub leechers: u8,
}

/// Whether a crawler gets the metadata of a torrent, if it asks everybody and in time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fate {
    /// Whichever node it hears of the torrent from.
    Found,
    Lost,
    /// That depends on which node it asks first, because it asks for a hash only once.
    Either,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct World {
    /// The first one is the one that a crawler is told about.
    pub nodes: Vec<Node>,
    pub torrents: Vec<Torrent>,
    /// How long each node wants to be left alone after it has named its hashes, in whole seconds.
    pub interval: Duration,
}

impl Default for World {
    /// Nobody is there.
    fn default() -> Self {
        Self {
            nodes: Vec::new(),
            torrents: Vec::new(),
            interval: Duration::from_secs(10),
        }
    }
}

impl World {
    /// Tells each hash to this many nodes, the closest ones to it.
    pub fn spread(&mut self, copies: usize) {
        for node in &mut self.nodes {
            node.names.clear();
        }
        let directory = Directory::of(self);
        for (torrent, is) in self.torrents.iter().enumerate() {
            for (hash, is_second) in is.info.hashes().iter().zip([false, true]) {
                for node in directory.closest(hash, copies) {
                    self.nodes[node].names.push(HashOf { torrent, is_second });
                }
            }
        }
    }

    /// Whether the crawler gets the metadata, if the database doesn't keep it from asking. What it
    /// does with the metadata is its own matter.
    #[must_use]
    pub fn fate_of(&self, torrent: usize) -> Fate {
        let has_a_giver = self.torrents[torrent].peers.contains(&PeerDoes::Gives);
        self.fate(torrent, |node| has_a_giver && !node.is_forgetful)
    }

    /// Whether the crawler learns how many have the torrent. It asks the node that has named it.
    #[must_use]
    pub fn fate_of_counts(&self, torrent: usize) -> Fate {
        self.fate(torrent, |node| !node.is_plain)
    }

    /// If it takes a node that does this.
    fn fate(&self, torrent: usize, is_enough: impl Fn(&Node) -> bool) -> Fate {
        let mut fate = None;
        for node in &self.nodes {
            let names_it = node.names.iter().any(|hash| hash.torrent == torrent);
            // The crawler never hears what the others would name.
            if !names_it || node.speaks != Speaks::InTime {
                continue;
            }
            let this = match (is_enough(node), node.leaves_at) {
                (false, _) => Fate::Lost,
                (true, None) => Fate::Found,
                (true, Some(_)) => Fate::Either,
            };
            if *fate.get_or_insert(this) != this {
                return Fate::Either;
            }
        }
        fate.unwrap_or(Fate::Lost)
    }
}

/// Addresses in a row, one for each number, all with the same port.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Range {
    pub first: Ipv4Addr,
    pub port: u16,
}

impl Range {
    /// # Panics
    ///
    /// If the range has no such address.
    #[must_use]
    pub fn address(&self, number: usize) -> SocketAddrV4 {
        let number = u32::try_from(number).expect("a number that fits");
        let ip = self.first.to_bits().checked_add(number);
        SocketAddrV4::new(Ipv4Addr::from_bits(ip.expect("an address")), self.port)
    }

    /// The other way round: whose address it would be. How many there are, the range doesn't know.
    #[must_use]
    pub fn number(&self, address: SocketAddrV4) -> Option<usize> {
        let number = address.ip().to_bits().checked_sub(self.first.to_bits())?;
        (address.port() == self.port).then_some(number as usize)
    }
}

/// What a world has, found by its hash.
pub struct Directory {
    hashes: HashMap<Hash, HashOf>,
    names: HashMap<HashOf, Hash>,
    /// The numbers of the nodes, by their IDs.
    nodes: Vec<(Hash, usize)>,
    /// For each torrent, the number of its first peer among all peers.
    first_peers: Vec<usize>,
}

impl Directory {
    #[must_use]
    pub fn of(world: &World) -> Self {
        let mut directory = Self {
            hashes: HashMap::new(),
            names: HashMap::new(),
            nodes: (world.nodes.iter().enumerate())
                .map(|(number, node)| (node.id, number))
                .collect(),
            first_peers: Vec::with_capacity(world.torrents.len()),
        };
        directory.nodes.sort_unstable();
        let mut peers = 0;
        for (torrent, is) in world.torrents.iter().enumerate() {
            directory.first_peers.push(peers);
            peers += is.peers.len();
            for (hash, is_second) in is.info.hashes().into_iter().zip([false, true]) {
                let name = HashOf { torrent, is_second };
                directory.hashes.insert(hash, name);
                directory.names.insert(name, hash);
            }
        }
        directory
    }

    #[must_use]
    pub fn find(&self, hash: &Hash) -> Option<HashOf> {
        self.hashes.get(hash).copied()
    }

    /// # Panics
    ///
    /// If the torrent has no such hash.
    #[must_use]
    pub fn hash(&self, name: HashOf) -> Hash {
        self.names[&name]
    }

    /// All peers of all torrents have numbers, one after the other.
    #[must_use]
    pub fn peer(&self, torrent: usize, peer: usize) -> usize {
        self.first_peers[torrent] + peer
    }

    /// The other way round: the torrent and the peer with this number. After the last one, it goes on
    /// with peers that the last torrent doesn't have.
    ///
    /// # Panics
    ///
    /// If the world has no torrents.
    #[must_use]
    pub fn whose(&self, number: usize) -> (usize, usize) {
        let torrents = self.first_peers.partition_point(|first| *first <= number);
        (torrents - 1, number - self.first_peers[torrents - 1])
    }

    /// The nodes that are closest to an ID, or nearly so: of a few around it in the order of the IDs.
    #[must_use]
    pub fn closest(&self, id: &Hash, count: usize) -> Vec<usize> {
        let at = self.nodes.partition_point(|(node, _)| node < id);
        let around = at.saturating_sub(2 * count)..self.nodes.len().min(at + 2 * count);
        let mut around: Vec<_> = self.nodes[around].to_vec();
        around.sort_by_key(|(node, _)| {
            let mut distance = *node;
            for (byte, other) in distance.iter_mut().zip(id) {
                *byte ^= other;
            }
            distance
        });
        around.truncate(count);
        around.into_iter().map(|(_, number)| number).collect()
    }
}

/// Of a thousand.
pub type Share = u32;

/// What to draw a world from. Each node, torrent and peer draws from the seed and its own number. So
/// a smaller shape has the same ones, only fewer of them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Shape {
    pub seed: u64,
    pub nodes: usize,
    pub torrents: usize,
    /// How many nodes know a hash. They are the closest ones to it.
    pub copies: usize,
    pub silent_nodes: Share,
    pub late_nodes: Share,
    pub leaving_nodes: Share,
    pub forgetful_nodes: Share,
    pub plain_nodes: Share,
    pub asking_nodes: Share,
    /// Peers of each torrent.
    pub peers: usize,
    pub dead_peers: Share,
    pub closing_peers: Share,
    pub silent_peers: Share,
    pub lying_peers: Share,
    pub hybrids: Share,
    pub known_torrents: Share,
    pub old_torrents: Share,
    pub blocked_torrents: Share,
    /// Their name is too short for the rules of the crawler.
    pub banned_torrents: Share,
    /// They appear one after the other in this time, and nodes leave in it.
    pub appear_within: Duration,
    /// See [`World::interval`].
    pub interval: Duration,
}

impl Default for Shape {
    /// Everybody answers, and all is there from the start.
    fn default() -> Self {
        Self {
            seed: 0,
            nodes: 20,
            torrents: 8,
            copies: 3,
            silent_nodes: 0,
            late_nodes: 0,
            leaving_nodes: 0,
            forgetful_nodes: 0,
            plain_nodes: 0,
            asking_nodes: 0,
            peers: 3,
            dead_peers: 0,
            closing_peers: 0,
            silent_peers: 0,
            lying_peers: 0,
            hybrids: 0,
            known_torrents: 0,
            old_torrents: 0,
            blocked_torrents: 0,
            banned_torrents: 0,
            appear_within: Duration::ZERO,
            interval: World::default().interval,
        }
    }
}

/// The kinds of things that draw. Each has its own numbers.
#[derive(Clone, Copy)]
pub enum Draws {
    Node = 1,
    Torrent,
    Peer,
    /// These are for whoever plays the world.
    Answer,
    Connection,
    Database,
    Crawler,
}

/// What chance has for this one. It depends on nothing else, and so not on who draws first.
#[must_use]
pub fn draw(seed: u64, who: Draws, number: usize) -> fastrand::Rng {
    let mut mixed = seed ^ (who as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    for part in [number as u64, 0x1b87_3593] {
        mixed = (mixed ^ part).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed ^= mixed >> 29;
    }
    fastrand::Rng::with_seed(mixed)
}

/// One of these, each as often as its share says, or else the last one.
fn one_of<T: Copy>(random: &mut fastrand::Rng, shares: &[(Share, T)], otherwise: T) -> T {
    let mut dice = random.u32(0..1000);
    for (share, this) in shares {
        if dice < *share {
            return *this;
        }
        dice -= share;
    }
    otherwise
}

/// Whether it is one of those that have this share.
pub fn is_one_of(random: &mut fastrand::Rng, share: Share) -> bool {
    one_of(random, &[(share, true)], false)
}

impl Shape {
    #[must_use]
    pub fn world(&self) -> World {
        let mut world = World {
            nodes: (0..self.nodes).map(|number| self.node(number)).collect(),
            torrents: (0..self.torrents).map(|n| self.torrent(n)).collect(),
            interval: self.interval,
        };
        world.spread(self.copies);
        world
    }

    fn node(&self, number: usize) -> Node {
        let mut random = draw(self.seed, Draws::Node, number);
        let mut id = [0; 20];
        random.fill(&mut id);
        let shares = [
            (self.silent_nodes, Speaks::Never),
            (self.late_nodes, Speaks::Late),
        ];
        let speaks = one_of(&mut random, &shares, Speaks::InTime);
        let leaves = is_one_of(&mut random, self.leaving_nodes);
        let leaves_at = self.appear_within.mul_f64(random.f64());
        // Somebody has to be there at the start, and to stay.
        let is_first = number == 0;
        Node {
            id,
            speaks: if is_first { Speaks::InTime } else { speaks },
            leaves_at: (leaves && !is_first).then_some(leaves_at),
            is_forgetful: is_one_of(&mut random, self.forgetful_nodes),
            is_plain: is_one_of(&mut random, self.plain_nodes),
            asks_too: is_one_of(&mut random, self.asking_nodes),
            names: Vec::new(),
        }
    }

    fn torrent(&self, number: usize) -> Torrent {
        let mut random = draw(self.seed, Draws::Torrent, number);
        let is_hybrid = is_one_of(&mut random, self.hybrids);
        let is_banned = is_one_of(&mut random, self.banned_torrents);
        let name = format!("{}{number}", if is_banned { "" } else { "torrent-number-" });
        let version = if is_hybrid {
            Version::Hybrid
        } else {
            Version::One
        };
        let mut info = Info::new(&name, version, Content::Single(random.u64(2_000..16_000)));
        random.fill(&mut info.root);
        let shares = [
            (self.known_torrents, At::Known),
            (self.old_torrents, At::Old),
            (self.blocked_torrents, At::Blocked),
        ];
        Torrent {
            info,
            at: one_of(&mut random, &shares, At::New),
            appears_at: self.appear_within.mul_f64(random.f64()),
            peers: (0..self.peers)
                .map(|peer| self.peer(number * self.peers + peer))
                .collect(),
            seeders: random.u8(0..50),
            leechers: random.u8(0..50),
        }
    }

    fn peer(&self, number: usize) -> PeerDoes {
        let shares = [
            (self.dead_peers, PeerDoes::Nothing),
            (self.closing_peers, PeerDoes::Closes),
            (self.silent_peers, PeerDoes::Silent),
            (self.lying_peers, PeerDoes::Lies),
        ];
        let mut random = draw(self.seed, Draws::Peer, number);
        one_of(&mut random, &shares, PeerDoes::Gives)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn torrent(peers: &[PeerDoes]) -> Torrent {
        Torrent {
            info: Info::new("name", Version::One, Content::Single(1)),
            at: At::New,
            appears_at: Duration::ZERO,
            peers: peers.to_vec(),
            seeders: 0,
            leechers: 0,
        }
    }

    #[test]
    fn a_fate_depends_on_who_names_the_torrent() {
        let good = || Node::good([0; 20], vec![HashOf::first(0)]);
        let with = |change: fn(&mut Node)| {
            let mut node = good();
            change(&mut node);
            node
        };
        let fate = |nodes: &[Node], peers: &[PeerDoes]| {
            let world = World {
                nodes: nodes.to_vec(),
                torrents: vec![torrent(peers)],
                ..World::default()
            };
            world.fate_of(0)
        };
        let gives = [PeerDoes::Lies, PeerDoes::Gives];
        let forgetful = with(|node| node.is_forgetful = true);
        let silent = with(|node| node.speaks = Speaks::Never);
        let leaves = with(|node| node.leaves_at = Some(Duration::ZERO));

        assert_eq!(fate(&[good()], &gives), Fate::Found);
        assert_eq!(fate(&[good(), good(), silent.clone()], &gives), Fate::Found);
        assert_eq!(fate(&[good()], &[PeerDoes::Lies]), Fate::Lost);
        assert_eq!(fate(&[silent], &gives), Fate::Lost);
        assert_eq!(fate(&[], &gives), Fate::Lost);
        assert_eq!(fate(&[good(), forgetful.clone()], &gives), Fate::Either);
        assert_eq!(fate(&[forgetful], &gives), Fate::Lost);
        assert_eq!(fate(&[leaves], &gives), Fate::Either);
    }

    #[test]
    fn a_plain_node_has_the_peers_and_not_the_counts() {
        let mut node = Node::good([0; 20], vec![HashOf::first(0)]);
        node.is_plain = true;
        let mut world = World {
            nodes: vec![node.clone()],
            torrents: vec![torrent(&[PeerDoes::Gives])],
            ..World::default()
        };
        assert_eq!(world.fate_of(0), Fate::Found);
        assert_eq!(world.fate_of_counts(0), Fate::Lost);
        node.is_plain = false;
        world.nodes.push(node);
        assert_eq!(world.fate_of_counts(0), Fate::Either);
    }

    fn shape() -> Shape {
        Shape {
            seed: 7,
            nodes: 60,
            torrents: 300,
            silent_nodes: 300,
            leaving_nodes: 200,
            dead_peers: 300,
            lying_peers: 200,
            hybrids: 200,
            known_torrents: 200,
            blocked_torrents: 100,
            banned_torrents: 100,
            appear_within: Duration::from_secs(60),
            ..Shape::default()
        }
    }

    #[test]
    fn a_shape_has_one_world() {
        assert_eq!(shape().world(), shape().world());
        let other = Shape { seed: 8, ..shape() };
        assert_ne!(shape().world(), other.world());
    }

    #[test]
    fn a_smaller_shape_has_the_same_ones_and_fewer() {
        let small = Shape {
            nodes: 30,
            torrents: 100,
            ..shape()
        };
        let (large, small) = (shape().world(), small.world());
        assert_eq!(small.torrents, large.torrents[..100]);
        for (small, large) in small.nodes.iter().zip(&large.nodes) {
            // Who knows a hash depends on who else is there.
            let mut large = large.clone();
            large.names.clone_from(&small.names);
            assert_eq!(*small, large);
        }
    }

    #[test]
    fn a_shape_has_some_of_each_kind() {
        let world = shape().world();
        assert_eq!(world.nodes[0].speaks, Speaks::InTime);
        assert_eq!(world.nodes[0].leaves_at, None);
        let count = |is_so: &dyn Fn(&Torrent) -> bool| {
            world
                .torrents
                .iter()
                .filter(|torrent| is_so(torrent))
                .count()
        };
        for (what, share) in [
            (count(&|torrent| torrent.at == At::Known), 200),
            (count(&|torrent| torrent.at == At::Blocked), 100),
            (
                count(&|torrent| torrent.info.version == Version::Hybrid),
                200,
            ),
            (count(&|torrent| torrent.info.name.len() < 8), 100),
        ] {
            // Of 300, with room for chance.
            let wanted = 300 * share / 1000;
            assert!(
                (wanted / 2..=wanted * 2).contains(&what),
                "{what} of {wanted}"
            );
        }
        let names: usize = world.nodes.iter().map(|node| node.names.len()).sum();
        let hashes: usize = (world.torrents.iter())
            .map(|torrent| torrent.info.hashes().len())
            .sum();
        assert_eq!(names, 3 * hashes);
    }

    #[test]
    fn a_directory_finds_what_there_is() {
        let world = shape().world();
        let directory = Directory::of(&world);
        for (number, torrent) in world.torrents.iter().enumerate() {
            for (hash, is_second) in torrent.info.hashes().iter().zip([false, true]) {
                let name = HashOf {
                    torrent: number,
                    is_second,
                };
                assert_eq!(directory.find(hash), Some(name));
                assert_eq!(directory.hash(name), *hash);
            }
        }
        assert_eq!(directory.find(&[0; 20]), None);
        assert_eq!(directory.peer(2, 1), 7);
        for (torrent, is) in world.torrents.iter().enumerate() {
            for peer in 0..is.peers.len() {
                assert_eq!(
                    directory.whose(directory.peer(torrent, peer)),
                    (torrent, peer)
                );
            }
        }
        for (number, node) in world.nodes.iter().enumerate() {
            assert_eq!(directory.closest(&node.id, 1), [number]);
        }
        assert_eq!(directory.closest(&[0; 20], 100).len(), 60);
    }

    #[test]
    fn a_range_goes_on_after_the_last_byte() {
        let range = Range {
            first: Ipv4Addr::new(45, 1, 0, 250),
            port: 6881,
        };
        assert_eq!(range.address(0), "45.1.0.250:6881".parse().unwrap());
        assert_eq!(range.address(300), "45.1.2.38:6881".parse().unwrap());
        for number in [0, 300] {
            assert_eq!(range.number(range.address(number)), Some(number));
        }
        for other in ["45.1.0.249:6881", "45.1.0.250:6882"] {
            assert_eq!(range.number(other.parse().unwrap()), None);
        }
    }
}
