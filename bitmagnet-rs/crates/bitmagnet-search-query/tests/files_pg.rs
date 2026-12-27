//! How many files a torrent has, with each of the places that can say it empty, 0, right or damaged.
//! Every search reads the same number as [`numbers_of_files`], and nobody unpacks a whole list for it.
//!
//! ```text
//! BITMAGNET_POSTGRES_DSN=postgres://... cargo test -p bitmagnet-search-query --test files_pg -- --ignored
//! ```

use std::collections::HashMap;

use bitmagnet_model::{serialize_files, BlobFile};
use bitmagnet_search_query::{
    number_of_files, numbers_of_files, search, search_candidates, Criteria, HydrateOptions,
    InfoHash, Racer, Reader, SearchBuildConfig, SearchOptions,
};
use sqlx::PgPool;
use tokio::time::{Duration, Instant};

const SAVED: [Option<u32>; 3] = [None, Some(0), Some(7)];
const IN_SUMMARY: [Option<u32>; 3] = [None, Some(0), Some(5)];

#[derive(Debug, Clone, Copy, PartialEq)]
enum List {
    No,
    NoBytes,
    Damaged,
    Of(u32),
}

/// The last one is longer than what is read of it.
const LISTS: [List; 6] = [
    List::No,
    List::NoBytes,
    List::Damaged,
    List::Of(0),
    List::Of(3),
    List::Of(20_000),
];

fn list(length: u32) -> Vec<u8> {
    let file = |index| BlobFile {
        index,
        path: format!(
            "{:016x}.mkv",
            u64::from(index).wrapping_mul(0x9e37_79b9_7f4a_7c15)
        ),
        extension: "mkv".to_owned(),
        size: 1,
    };
    serialize_files(&(0..length).map(file).collect::<Vec<_>>()).expect("a list")
}

fn info_hash(torrent: usize) -> InfoHash {
    let mut bytes = [0xf7; 20];
    bytes[19] = torrent.try_into().expect("a few");
    InfoHash::from_slice(&bytes).expect("20 bytes")
}

async fn remove(pool: &PgPool, info_hashes: &[InfoHash]) {
    let hashes: Vec<&[u8]> = info_hashes.iter().map(InfoHash::as_slice).collect();
    let query = sqlx::query("DELETE FROM torrents WHERE info_hash = ANY($1)").bind(hashes);
    query.execute(pool).await.expect("remove the torrents");
}

async fn insert(
    pool: &PgPool,
    info_hash: InfoHash,
    saved: Option<u32>,
    in_summary: Option<u32>,
    files: List,
) {
    let number = |number: Option<u32>| number.map(|number| i32::try_from(number).expect("small"));
    let list = match files {
        List::No => None,
        List::NoBytes => Some(Vec::new()),
        List::Damaged => Some(b"no list".to_vec()),
        List::Of(length) => Some(list(length)),
    };
    let torrent = sqlx::query(
        "INSERT INTO torrents (info_hash, name, size, private, files_status, files_count, files_data, \
         created_at, updated_at) VALUES ($1, 'files', 1, false, 'multi', $2, $3, now(), now())",
    );
    let torrent = torrent
        .bind(info_hash.as_slice())
        .bind(number(saved))
        .bind(list);
    torrent.execute(pool).await.expect("a torrent");
    let content = sqlx::query(
        "INSERT INTO torrent_contents (info_hash, languages, tsv, published_at, size, created_at, \
         updated_at) VALUES ($1, '[]', '', now(), 1, now(), now())",
    );
    let content = content.bind(info_hash.as_slice()).execute(pool).await;
    content.expect("its content");
    if let Some(in_summary) = number(in_summary) {
        let summary =
            sqlx::query("INSERT INTO torrent_file_summary (info_hash, file_count) VALUES ($1, $2)");
        let summary = summary.bind(info_hash.as_slice()).bind(in_summary);
        summary.execute(pool).await.expect("its summary");
    }
}

#[tokio::test]
#[ignore = "needs BITMAGNET_POSTGRES_DSN"]
async fn all_searches_know_how_many_files_there_are() {
    let url = std::env::var("BITMAGNET_POSTGRES_DSN").expect("BITMAGNET_POSTGRES_DSN");
    let pool = PgPool::connect(&url).await.expect("connect");
    let mut expected = HashMap::new();
    let mut torrents = Vec::new();
    for saved in SAVED {
        for in_summary in IN_SUMMARY {
            for files in LISTS {
                let info_hash = info_hash(torrents.len());
                torrents.push((info_hash, saved, in_summary, files));
                let in_list = match files {
                    List::Of(length) => Some(length),
                    List::No | List::NoBytes | List::Damaged => None,
                };
                if let Some(number) = number_of_files(saved, in_summary, in_list) {
                    expected.insert(info_hash, number);
                }
            }
        }
    }
    let info_hashes: Vec<InfoHash> = torrents.iter().map(|(info_hash, ..)| *info_hash).collect();
    remove(&pool, &info_hashes).await;
    for (info_hash, saved, in_summary, files) in torrents {
        insert(&pool, info_hash, saved, in_summary, files).await;
    }

    let reader = || Reader::until(&pool, Instant::now() + Duration::from_secs(60));
    let snapshot = reader().snapshot().await.expect("snapshot");
    let found = numbers_of_files(snapshot, &info_hashes)
        .await
        .expect("read");
    let ours = Criteria::torrent_content_info_hash_in(info_hashes.iter().copied());
    let options = SearchOptions::new().with_filter(ours).with_limit(None);
    let config = SearchBuildConfig::default();
    let hydrate = HydrateOptions::default();
    let racer = Racer::new(pool.clone(), Duration::ZERO, |_| {});
    let pages = [
        search(&racer, reader(), &options, &config, hydrate)
            .await
            .expect("search")
            .items,
        search_candidates(reader(), &options, &config, hydrate)
            .await
            .expect("search")
            .items,
    ];
    remove(&pool, &info_hashes).await;

    assert_eq!(found, expected, "of the hashes");
    for items in pages {
        assert_eq!(items.len(), info_hashes.len());
        let numbers = items
            .iter()
            .map(|item| (item.info_hash, item.number_of_files));
        let numbers: HashMap<_, _> = numbers
            .filter_map(|(info_hash, number)| Some((info_hash, number?)))
            .collect();
        assert_eq!(numbers, expected, "of a search");
    }
}
