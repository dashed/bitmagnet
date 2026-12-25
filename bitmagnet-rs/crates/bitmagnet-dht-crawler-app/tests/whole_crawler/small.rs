//! A small world, written by hand: one torrent of each sort.

use std::collections::BTreeSet;
use std::time::Duration;

use bitmagnet_crawler_network::{At, Content, Info, PeerDoes, Shape, Torrent, Version, World};

/// One that everybody gives.
pub(crate) fn torrent(info: Info) -> Torrent {
    Torrent {
        info,
        at: At::New,
        appears_at: Duration::ZERO,
        peers: vec![PeerDoes::Gives],
        seeders: 3,
        leechers: 1,
    }
}

/// The world, and which of its torrents a crawler must save. It must not save the others.
pub(crate) fn world() -> (World, BTreeSet<usize>) {
    let single = |name: &str, version| Info::new(name, version, Content::Single(700_000_000));
    let files = |files: &[(&str, u64)]| {
        let path = |path: &str| {
            path.split('/')
                .map(|name| name.as_bytes().to_vec())
                .collect()
        };
        Content::Files(
            files
                .iter()
                .map(|(name, size)| (path(name), *size))
                .collect(),
        )
    };
    let season = || {
        files(&[
            ("Episode 1.mkv", 900_000_000),
            ("Episode 2.mkv", 800_000_000),
            ("Subtitles/Episode 1.srt", 40_000),
            ("Subtitles/Empty.txt", 0),
        ])
    };
    let mut welcome = vec![
        single("A.Synthetic.Film.2021.1080p.mkv", Version::One),
        single("Another.Synthetic.Film.2022.mkv", Version::Two),
        single("A.Third.Synthetic.Film.2023.mkv", Version::Hybrid),
        Info::new("A Synthetic Series S01", Version::One, season()),
        Info::new("A Synthetic Series S02", Version::Two, season()),
        Info::new("A Synthetic Series S03", Version::Hybrid, season()),
        // More files than are saved.
        Info::new(
            "A Synthetic Archive",
            Version::One,
            Content::Files(
                (0..120)
                    .map(|n| (vec![format!("part {n:03}.rar").into_bytes()], 1_000_000 + n))
                    .collect(),
            ),
        ),
        single("ünïcode 日本語 🎬.flac", Version::One),
        single("A.Private.Synthetic.Film.mkv", Version::One),
        single("A.Synthetic.Film.With.Many.Pieces.mkv", Version::One),
    ];
    welcome[8].is_private = Some(true);
    welcome[9].pieces = 2_000;
    let count = welcome.len();

    let mut unwelcome = vec![
        single("short", Version::One),
        Info::new(
            "A.Tiny.Synthetic.File.txt",
            Version::One,
            Content::Single(1_000),
        ),
        single("not text", Version::One),
        single("A.Film.That.Nobody.Gives.mkv", Version::One),
    ];
    unwelcome[2].name.extend([0xff, 0xfe]);

    let mut torrents: Vec<_> = welcome.into_iter().chain(unwelcome).map(torrent).collect();
    for (number, torrent) in torrents.iter_mut().enumerate() {
        let few = u8::try_from(number).unwrap();
        (torrent.seeders, torrent.leechers) = (3 * few, 40 - few);
        // The good one is not the first that a crawler hears of.
        torrent.peers = vec![
            [PeerDoes::Refuses, PeerDoes::Closes, PeerDoes::Lies][number % 3],
            PeerDoes::Gives,
        ];
    }
    torrents[count + 3].peers = vec![PeerDoes::Lies, PeerDoes::HasAnother];

    let nodes = Shape {
        nodes: 12,
        torrents: 0,
        ..Shape::default()
    };
    let mut world = World {
        torrents,
        ..nodes.world()
    };
    world.spread(3);
    (world, (0..count).collect())
}
