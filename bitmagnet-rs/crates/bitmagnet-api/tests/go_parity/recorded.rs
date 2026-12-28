//! What the web app asks, and what both servers answer to that.
//!
//! The web app can ask either server. Its own tests feed it with these answers, and expect the same
//! from both. `requests.json` is written by the app's client, so it is what a server really gets, and
//! `answers.json` is written here:
//!
//! ```sh
//! BITMAGNET_RECORD=1 ... cargo test -p bitmagnet-api --test go_parity recorded -- --ignored
//! ```
//!
//! Without `BITMAGNET_RECORD` the answers have to be the recorded ones. If they are not, those of today are
//! in `answers-of-today.json` in Cargo's folder for temporary files, which CI keeps for a failed run.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::{anyhow, ensure, Context as _, Result};
use bitmagnet_model::{serialize_files, BlobFile};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::PgPool;

use crate::database::Database;
use crate::indexes::{Contents, Indexed, Indexes};
use crate::servers::Servers;
use crate::Sides;

const RECORD: &str = "BITMAGNET_RECORD";

#[derive(Deserialize)]
pub(crate) struct Request {
    pub(crate) method: String,
    pub(crate) path: String,
    pub(crate) body: Option<Value>,
}

/// One question, as Go is asked and as Rust is.
#[derive(Deserialize)]
struct Asked {
    graphql: Request,
    json: Request,
}

#[derive(Serialize)]
pub(crate) struct Answer {
    pub(crate) status: u16,
    /// A text if it isn't JSON.
    pub(crate) body: Value,
}

/// The answers to one question.
#[derive(Serialize)]
struct Answers {
    graphql: Answer,
    json: Answer,
}

#[derive(Serialize)]
struct Recording {
    answers: BTreeMap<String, Answers>,
    /// What a page hears that is still open after one server has taken the place of the other.
    from_the_other_server: Answers,
}

fn file(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../webui-react/src/test/recorded")
        .join(name)
}

/// The app asks for the jobs and torrents up to now. In its test this is now, and the servers get it as the
/// end, so that they always count the same.
const NOW: &str = "2024-03-03T00:00:00Z";

fn count_until_then(asked: &mut Asked) {
    let json = asked.json.body.as_mut();
    let go = asked.graphql.body.as_mut();
    let json = json.filter(|body| body.get("bucket").is_some());
    let go = go.and_then(|body| body.pointer_mut("/variables/input"));
    if let (Some(json), Some(go)) = (json, go) {
        json["until"] = NOW.into();
        go["endTime"] = NOW.into();
    }
}

fn client_requests() -> Result<BTreeMap<String, Asked>> {
    let requests = file("requests.json");
    let requests = std::fs::read_to_string(&requests)
        .with_context(|| format!("read {}", requests.display()))?;
    let mut requests: BTreeMap<String, Asked> = serde_json::from_str(&requests)?;
    requests.values_mut().for_each(count_until_then);
    Ok(requests)
}

/// Only searches for files and paths go to the servers with the indexes. The others find everything without.
async fn ask(servers: &Servers, with_indexes: &Servers) -> Result<Recording> {
    let requests = client_requests()?;
    let mut answers = BTreeMap::new();
    for (name, asked) in &requests {
        let is_for_an_index = asked.json.path.starts_with("/api/files/");
        let servers = if is_for_an_index {
            with_indexes
        } else {
            servers
        };
        let mut both = Answers {
            graphql: servers.send_to_go(&asked.graphql).await?,
            json: servers.send_to_rust(&asked.json).await?,
        };
        without_check_times(&mut both.graphql.body);
        without_check_times(&mut both.json.body);
        answers.insert(name.clone(), both);
    }
    let version = requests.get("version").context("nobody asks the version")?;
    Ok(Recording {
        answers,
        from_the_other_server: Answers {
            graphql: servers.send_to_rust(&version.graphql).await?,
            json: servers.send_to_go(&version.json).await?,
        },
    })
}

/// No time in it depends on now, and one film has everything that the page of a torrent can show. The jobs
/// are of the two queues that Go counts. One torrent is new for a source, and all others were there before.
const MORE: &str = "
    UPDATE torrents SET created_at = '2024-03-01 00:00:00.123456+00';
    UPDATE torrents_torrent_sources SET created_at = updated_at
        WHERE source = 'b' AND info_hash = decode(repeat('0d', 20), 'hex');
    UPDATE content SET original_title = 'Le film', original_language = 'fr', overview = 'About it.',
        release_date = '1999-03-31', release_year = 1999, vote_average = 7.5, vote_count = 12
        WHERE id = '1';
    INSERT INTO metadata_sources (key, name, created_at, updated_at)
        VALUES ('imdb', 'IMDb', now(), now());
    INSERT INTO content_attributes (content_type, content_source, content_id, source, key, value,
        created_at, updated_at)
        VALUES ('movie', 'tmdb', '1', 'imdb', 'id', 'tt0133093', now(), now()),
            ('movie', 'tmdb', '1', 'tmdb', 'poster_path', '/film.jpg', now(), now());
    DELETE FROM queue_jobs;
    INSERT INTO queue_jobs (id, fingerprint, queue, status, payload, priority, retries, max_retries,
        run_after, ran_at, error, created_at, archival_duration)
        SELECT id, id, queue, status::queue_job_status, '{\"InfoHashes\": []}', priority, retries, 2,
            made_at, ran_at, error, made_at, interval '1 hour'
        FROM (VALUES
            ('a', 'process_torrent', 'pending', 0, 0, NULL, NULL, timestamptz '2024-03-01 00:00:01Z'),
            ('b', 'process_torrent', 'retry', 1, 1, '2024-03-02 00:00:00Z', 'No room.',
                '2024-03-01 00:00:02.5Z'),
            ('c', 'process_torrent', 'failed', 1, 2, '2024-03-02 00:00:01Z', 'No room.',
                '2024-03-01 00:00:03Z'),
            ('d', 'process_torrent', 'failed', 2, 2, '2024-03-02 00:00:02Z', 'No room.',
                '2024-03-01 00:00:04Z'),
            ('e', 'process_torrent_batch', 'processed', 3, 0,
                timestamptz '2024-03-02 00:00:03.123456Z', NULL, '2024-03-01 00:00:05Z')
        ) AS jobs (id, queue, status, priority, retries, ran_at, error, made_at);
";

type FilesOfTorrents = BTreeMap<Vec<u8>, Vec<BlobFile>>;

async fn files_of_torrents(pool: &PgPool) -> Result<FilesOfTorrents> {
    let rows: Vec<(Vec<u8>, i64, String, i64)> = sqlx::query_as(
        "SELECT info_hash, index::bigint, path, size FROM torrent_files ORDER BY info_hash, index",
    )
    .fetch_all(pool)
    .await?;
    let mut lists = FilesOfTorrents::new();
    for (info_hash, index, path, size) in rows {
        lists.entry(info_hash).or_default().push(BlobFile {
            index: index.try_into()?,
            path,
            // The crawler leaves it out.
            extension: String::new(),
            size: size.try_into()?,
        });
    }
    Ok(lists)
}

/// Keeps the files of a torrent as one list too, as the crawler does today: that is where Go looks for them.
/// The rows stay, because Go still reads the kinds of files from them.
async fn store_files_as_lists(pool: &PgPool) -> Result<()> {
    for (info_hash, files) in files_of_torrents(pool).await? {
        sqlx::query("UPDATE torrents SET files_data = $2 WHERE info_hash = $1")
            .bind(info_hash)
            .bind(serialize_files(&files)?)
            .execute(pool)
            .await?;
    }
    Ok(())
}

/// What both indexes know if they have read this database.
async fn contents(pool: &PgPool) -> Result<Contents> {
    let mut files = files_of_torrents(pool).await?;
    let torrents: Vec<(Vec<u8>, String, bool)> = sqlx::query_as(
        "SELECT info_hash, name, files_status = 'single' FROM torrents ORDER BY info_hash",
    )
    .fetch_all(pool)
    .await?;
    let torrents = torrents.into_iter().map(|(info_hash, name, is_file)| {
        let files = files.remove(&info_hash).unwrap_or_default().into_iter();
        Ok(Indexed {
            info_hash: info_hash
                .try_into()
                .map_err(|other| anyhow!("{other:?} is no info hash"))?,
            files: files.map(|file| (file.path, file.size)).collect(),
            name: is_file.then_some(name),
            for_every_text: false,
        })
    });
    let torrents: Vec<Indexed> = torrents.collect::<Result<_>>()?;
    let paths = torrents.iter().flat_map(|torrent| &torrent.files);
    Ok(Contents {
        suggestions: Some(paths.map(|(path, _)| path.clone()).collect()),
        torrents,
    })
}

async fn fill(pool: &PgPool) -> Result<()> {
    Database::fixed().write(pool, "NULL::timestamptz").await?;
    sqlx::raw_sql(MORE).execute(pool).await?;
    store_files_as_lists(pool).await
}

/// The time of a check is another one each day. That it never ran stays as it is.
fn without_check_times(answer: &mut Value) {
    match answer {
        Value::Array(all) => all.iter_mut().for_each(without_check_times),
        Value::Object(fields) => {
            for (name, value) in fields {
                let is_check = matches!(name.as_str(), "checkedAt" | "timestamp");
                match value.as_str() {
                    Some(at) if is_check && !at.starts_with("0001-01-01") => {
                        *value = "2024-03-01T00:00:00Z".into();
                    }
                    _ => without_check_times(value),
                }
            }
        }
        _ => {}
    }
}

/// Asks both servers, and compares the answers with the recorded ones, or records them.
pub(crate) async fn check(sides: &Sides, (with_indexes, indexes): &(Sides, Indexes)) -> Result<()> {
    fill(&sides.pool).await?;
    fill(&with_indexes.pool).await?;
    indexes.contain(contents(&with_indexes.pool).await?);
    let recording = ask(sides.servers(), with_indexes.servers()).await?;
    let now = serde_json::to_string_pretty(&recording)? + "\n";
    let path = file("answers.json");
    if std::env::var_os(RECORD).is_some() {
        std::fs::write(&path, &now)?;
        println!("wrote {}", path.display());
        return Ok(());
    }
    let today = Path::new(env!("CARGO_TARGET_TMPDIR")).join("answers-of-today.json");
    std::fs::write(&today, &now).with_context(|| format!("write {}", today.display()))?;
    let recorded =
        std::fs::read_to_string(&path).with_context(|| format!("read {}", path.display()))?;
    let other = recorded
        .lines()
        .zip(now.lines())
        .zip(1..)
        .find(|((recorded, now), _)| recorded != now);
    if let Some(((recorded, now), line)) = other {
        println!("line {line}\n  recorded: {recorded}\n  now:      {now}");
    }
    ensure!(
        recorded == now,
        "a server answers something else than in {}. If {} is right, put it there",
        path.display(),
        today.display(),
    );
    Ok(())
}

/// The requests come from the client. A failed search must not look like the healthy empty page.
#[test]
#[ignore = "needs BITMAGNET_GO_SERVER and BITMAGNET_SEARCH_TEST_DATABASE_URL"]
fn the_file_search_recovers_after_a_failed_fallback() -> Result<()> {
    use crate::files::{file_alone, start_with_indexes};
    use crate::indexes::Failure::{self, Both, Paths, PathsThenTimeout};
    use serde_json::json;

    let (sides, indexes) = start_with_indexes("file_route")?;
    sides.runtime.block_on(async {
        fill(&sides.pool).await?;
        indexes.contain(contents(&sides.pool).await?);
        let requests = client_requests()?;
        let by_size = &requests["found files: by size"];
        let servers = sides.servers();
        let search = async |asked: &Asked, failure: Option<Failure>, file_calls: u32| {
            assert_eq!(asked.json.path, "/api/files/search");
            indexes.answer_with(failure);
            let answer = servers.send_to_rust(&asked.json).await.expect("an answer");
            assert_eq!(indexes.searches(), (1, file_calls));
            answer
        };
        let files = |items: &Value| {
            items
                .as_array()
                .expect("a page")
                .iter()
                .map(file_alone)
                .collect::<Vec<_>>()
        };
        let healthy = async |asked: &Asked, count: usize| {
            let rust = search(asked, None, 0).await;
            let go = servers
                .send_to_go(&asked.graphql)
                .await
                .expect("Go answers");
            assert_eq!((rust.status, go.status), (200, 200));
            assert!(go.body.get("errors").is_none());
            let found = files(&rust.body["items"]);
            assert_eq!(found.len(), count);
            assert_eq!(
                rust.body["total"],
                json!({ "count": count, "isEstimate": false })
            );
            assert_eq!(
                found,
                files(&go.body["data"]["torrentContent"]["fileSearch"]["items"])
            );
            assert_eq!(rust.body["backend"], "path_index");
            assert!(rust.body.get("fallback").is_none());
            rust.body
        };
        let first = healthy(by_size, 7).await;
        healthy(&requests["found files: nothing"], 0).await;

        // Only the path index knows the single-file torrents. The others have stored rows.
        let stored: Vec<Value> = sqlx::query_scalar(
            "SELECT jsonb_build_array(encode(info_hash, 'hex'), index, path, 'mkv', size) \
             FROM torrent_files WHERE path LIKE '%.mkv' ORDER BY size DESC, info_hash, index",
        )
        .fetch_all(&sides.pool)
        .await?;
        assert_eq!(stored.len(), 3);
        let fallback = search(by_size, Some(Paths), 1).await;
        assert_eq!(fallback.status, 200);
        assert_eq!(fallback.body["backend"], "file_index");
        assert_eq!(fallback.body["fallback"], "index_failed");
        assert_eq!(files(&fallback.body["items"]), stored);
        assert_eq!(
            fallback.body["total"],
            json!({ "count": 3, "isEstimate": false })
        );

        for (failure, status, code, temporary) in [
            (PathsThenTimeout, 504_u16, "timed_out", false),
            (Both, 503_u16, "unavailable", true),
        ] {
            let answer = search(by_size, Some(failure), 1).await;
            assert_eq!(answer.status, status);
            assert_eq!(answer.body["error"]["code"], code);
            assert_eq!(answer.body["error"]["temporary"], temporary);
            assert!(answer.body.get("items").is_none() && answer.body.get("total").is_none());
        }
        let restored = search(by_size, None, 0).await;
        assert_eq!(restored.status, 200);
        assert_eq!(restored.body, first);
        Ok(())
    })
}

/// These are the requests of the search page. A failed index and a healthy empty
/// answer can both be followed by a successful search on the same server.
#[test]
#[ignore = "needs BITMAGNET_GO_SERVER and BITMAGNET_SEARCH_TEST_DATABASE_URL"]
fn the_torrent_search_uses_the_index_again_after_falling_back() -> Result<()> {
    use crate::files::start_with_indexes;
    use crate::indexes::Failure::{HoldPaths, Paths};
    use serde_json::json;
    use std::time::Duration;

    let (sides, indexes) = start_with_indexes("torrent_route")?;
    sides.runtime.block_on(async {
        fill(&sides.pool).await?;
        indexes.contain(contents(&sides.pool).await?);
        let requests = client_requests()?;
        let matrix = &requests["search: by relevance, down"];
        let empty = &requests["search: words with a size that none has"];
        let servers = sides.servers();
        let ask = async |asked: &Asked, failure, paths| {
            assert_eq!(asked.json.path, "/api/torrents/search");
            indexes.answer_with(failure);
            let answer = servers.send_to_rust(&asked.json).await.expect("an answer");
            assert_eq!(indexes.searches(), (paths, 0), "calls to the two indexes");
            assert_eq!(answer.status, 200, "a search may also find nothing");
            assert_eq!(answer.body["incomplete"], json!([]));
            assert_eq!(answer.body["hasNextPage"], false);
            answer.body
        };
        let search = async |asked: &Asked, failure| ask(asked, failure, 1).await;
        let found = |page: &Value| {
            crate::items(page)
                .iter()
                .map(|item| json!([item["infoHash"], item["torrent"]["name"]]))
                .collect::<Vec<_>>()
        };
        let stored: Vec<Value> = sqlx::query_scalar(
            "SELECT jsonb_build_array(encode(info_hash, 'hex'), name) FROM torrents \
             WHERE lower(name) LIKE '%matrix%' ORDER BY info_hash DESC",
        )
        .fetch_all(&sides.pool)
        .await?;
        assert_eq!(stored.len(), 2);

        let first = search(matrix, None).await;
        assert_eq!(first["backend"], "path_index");
        assert!(first.get("fallback").is_none());
        assert_eq!(found(&first), stored);
        assert_eq!(
            first["facets"]["contentType"]
                .as_array()
                .expect("facet values")
                .len(),
            2
        );
        assert_eq!(first["total"], json!({"count": 2, "isEstimate": true}));

        let none = search(empty, None).await;
        assert_eq!(none["backend"], "path_index");
        assert!(none.get("fallback").is_none());
        assert!(found(&none).is_empty());
        assert_eq!(none["total"], json!({"count": 0, "isEstimate": true}));

        let fallback = search(matrix, Some(Paths)).await;
        assert_eq!(
            found(&fallback),
            stored,
            "a failed index is not an empty page"
        );
        assert_eq!(fallback["backend"], "postgresql");
        assert_eq!(
            fallback["fallback"], "index_failed",
            "why PostgreSQL answered"
        );
        assert_eq!(fallback["total"], json!({"count": 2, "isEstimate": false}));
        assert_eq!(first["facets"], fallback["facets"]);
        assert_eq!(search(matrix, None).await, first, "return to the index");

        // Let the real RPC deadline expire. A late empty answer must have nobody to take it.
        let (mut late, reply) = tokio::sync::oneshot::channel();
        let timed = search(matrix, Some(HoldPaths(reply))).await;
        let mut expected = fallback;
        expected["fallback"] = json!("index_timed_out");
        assert_eq!(timed, expected, "PostgreSQL answers after a timeout");
        tokio::time::timeout(Duration::from_secs(3), late.closed())
            .await
            .context("the timed out path request was not cancelled")?;
        assert!(late.send(Default::default()).is_err());
        assert_eq!(
            search(matrix, None).await,
            first,
            "the next search after a timeout"
        );

        // Only the path index can answer this question. Wait for Rust to use the new verdict
        // before asking for torrents, which PostgreSQL can also find.
        let paths = &requests["found paths: nothing"].json;
        assert_eq!(paths.path, "/api/files/paths/search");
        let wait_for = async |behind| {
            let changed = async {
                loop {
                    indexes.report_behind(behind).await;
                    let reply = servers.send_to_rust(paths).await?;
                    match reply.status {
                        200 => assert_eq!(reply.body["items"], json!([])),
                        503 => assert_eq!(reply.body["error"]["code"], "unavailable"),
                        status => anyhow::bail!("unexpected path search status {status}"),
                    }
                    if (reply.status == 503) == behind {
                        return Ok::<_, anyhow::Error>(());
                    }
                }
            };
            tokio::time::timeout(Duration::from_secs(8), changed)
                .await
                .with_context(|| format!("the path index was not seen as behind={behind}"))?
        };
        wait_for(true).await?;
        expected["fallback"] = json!("index_behind");
        assert_eq!(ask(matrix, None, 0).await, expected, "the index is behind");
        wait_for(false).await?;
        assert_eq!(search(matrix, None).await, first, "the index caught up");
        Ok(())
    })
}
