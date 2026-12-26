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

use anyhow::{ensure, Context as _, Result};
use bitmagnet_model::{serialize_files, BlobFile};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::PgPool;

use crate::database::Database;
use crate::servers::Servers;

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

async fn ask(servers: &Servers) -> Result<Recording> {
    let requests = file("requests.json");
    let requests = std::fs::read_to_string(&requests)
        .with_context(|| format!("read {}", requests.display()))?;
    let mut requests: BTreeMap<String, Asked> = serde_json::from_str(&requests)?;
    requests.values_mut().for_each(count_until_then);
    let mut answers = BTreeMap::new();
    for (name, asked) in &requests {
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

/// Keeps the files of a torrent as one list too, as the crawler does today: that is where Go looks for them.
/// The rows stay, because Go still reads the kinds of files from them.
async fn store_files_as_lists(pool: &PgPool) -> Result<()> {
    let rows: Vec<(Vec<u8>, i64, String, i64)> = sqlx::query_as(
        "SELECT info_hash, index::bigint, path, size FROM torrent_files ORDER BY info_hash, index",
    )
    .fetch_all(pool)
    .await?;
    let mut lists: BTreeMap<Vec<u8>, Vec<BlobFile>> = BTreeMap::new();
    for (info_hash, index, path, size) in rows {
        lists.entry(info_hash).or_default().push(BlobFile {
            index: index.try_into()?,
            path,
            // The crawler leaves it out.
            extension: String::new(),
            size: size.try_into()?,
        });
    }
    for (info_hash, files) in lists {
        sqlx::query("UPDATE torrents SET files_data = $2 WHERE info_hash = $1")
            .bind(info_hash)
            .bind(serialize_files(&files)?)
            .execute(pool)
            .await?;
    }
    Ok(())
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
pub(crate) async fn check(servers: &Servers, pool: &PgPool) -> Result<()> {
    Database::fixed().write(pool, "NULL::timestamptz").await?;
    sqlx::raw_sql(MORE).execute(pool).await?;
    store_files_as_lists(pool).await?;
    let now = serde_json::to_string_pretty(&ask(servers).await?)? + "\n";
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
