//! Live-PostgreSQL gate for the Lane P transaction kernel.
//!
//! Set `BITMAGNET_PROCESSOR_TEST_DATABASE_URL` to the exact disposable
//! fully migrated database named `bitmagnet_processor_writer_load_test`. The test
//! truncates processor-owned rows and refuses every other database name.

use std::collections::{BTreeMap, BTreeSet};
use std::str::FromStr;

use bitmagnet_blocking::{blocked, input_versions};
use bitmagnet_db::Reader;
use bitmagnet_model::{Content, ContentAttribute, ContentCollection, ContentType, InfoHash};
use bitmagnet_processor::{
    compare_write_set, load_torrents, load_writer_plan, persist_write_set, read_live_snapshot,
    ContentPersistence, ContentPersistenceKey, ContentWrite, DriftField, LiveTorrentState,
    Materializer, PersistError, TorrentContentPersistence, TorrentContentWrite, WriteSet,
};
use bitmagnet_queue::{ProcessTorrentParams, ProtocolId};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{PgPool, Row};

const HASH_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const HASH_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const HASH_C: &str = "cccccccccccccccccccccccccccccccccccccccc";
const TEST_DATABASE_NAME: &str = "bitmagnet_processor_writer_load_test";

/// Persist `write_set` for the torrents as they are now, so nothing is put back.
async fn persist_unchanged(
    pool: &PgPool,
    write_set: &WriteSet,
    persistence: &BTreeMap<String, TorrentContentPersistence>,
    content_persistence: &BTreeMap<ContentPersistenceKey, ContentPersistence>,
) -> Result<(), PersistError> {
    let rows = write_set.torrent_contents.iter().map(|row| &row.info_hash);
    let info_hashes: BTreeSet<InfoHash> = rows
        .chain(&write_set.delete_info_hashes)
        .chain(write_set.add_tags.keys())
        .map(|info_hash| info_hash.parse().expect("an info hash"))
        .collect();
    let info_hashes: Vec<_> = info_hashes.into_iter().collect();
    let mut connection = pool.acquire().await.expect("a connection");
    let versions = input_versions(&mut connection, &info_hashes)
        .await
        .expect("read the versions")
        .into_iter()
        .map(|(info_hash, version)| (info_hash.to_string(), version))
        .collect();
    drop(connection);
    let changed =
        persist_write_set(pool, write_set, persistence, content_persistence, &versions).await?;
    assert_eq!(changed, BTreeSet::new());
    Ok(())
}

fn torrent_content(info_hash: &str, content_type: &str, languages: &[&str]) -> TorrentContentWrite {
    TorrentContentWrite {
        id: format!("{info_hash}:{content_type}:?:?"),
        info_hash: info_hash.to_owned(),
        content_type: Some(content_type.to_owned()),
        content_source: None,
        content_id: None,
        languages: languages.iter().map(|value| (*value).to_owned()).collect(),
        episodes: "S01E01-02".to_owned(),
        video_resolution: Some("V1080p".to_owned()),
        video_source: Some("BluRay".to_owned()),
        video_codec: Some("x265".to_owned()),
        video_3d: None,
        video_modifier: None,
        release_group: Some("group".to_owned()),
        size: 42,
        files_count: Some(2),
    }
}

fn metadata(rows: &[TorrentContentWrite]) -> BTreeMap<String, TorrentContentPersistence> {
    rows.iter()
        .enumerate()
        .map(|(index, row)| {
            (
                row.id.clone(),
                TorrentContentPersistence {
                    seeders: Some(10 + index as u64),
                    leechers: Some(2 + index as u64),
                    published_at_micros: 1_700_000_000_123_456 + index as i64,
                    tsv: "'fixture':1A".to_owned(),
                },
            )
        })
        .collect()
}

fn attached_content(id: &str, title: &str, created_at: Option<i64>) -> Content {
    Content {
        content_type: ContentType::Movie,
        source: "tmdb".to_owned(),
        id: id.to_owned(),
        title: title.to_owned(),
        release_date: None,
        release_year: Some(2026),
        adult: Some(false),
        original_language: Some("en".to_owned()),
        original_title: None,
        overview: Some("attached persistence fixture".to_owned()),
        runtime: Some(90),
        popularity: Some(1.5),
        vote_average: Some(7.0),
        vote_count: Some(10),
        created_at,
        updated_at: None,
        tsv: Default::default(),
        collections: vec![ContentCollection {
            collection_type: "genre".to_owned(),
            source: "tmdb".to_owned(),
            id: "7".to_owned(),
            name: "Mystery".to_owned(),
        }],
        attributes: vec![ContentAttribute {
            content_type: ContentType::Movie,
            content_source: "tmdb".to_owned(),
            content_id: id.to_owned(),
            source: "imdb".to_owned(),
            key: "id".to_owned(),
            value: format!("tt{id}"),
        }],
    }
}

fn attached_inputs(
    info_hash: &str,
    content: &Content,
) -> (
    WriteSet,
    BTreeMap<String, TorrentContentPersistence>,
    BTreeMap<ContentPersistenceKey, ContentPersistence>,
) {
    let content_type = content.content_type.as_str().to_owned();
    let row = TorrentContentWrite {
        id: format!(
            "{info_hash}:{content_type}:{}:{}",
            content.source, content.id
        ),
        info_hash: info_hash.to_owned(),
        content_type: Some(content_type.clone()),
        content_source: Some(content.source.clone()),
        content_id: Some(content.id.clone()),
        languages: vec!["en".to_owned()],
        episodes: String::new(),
        video_resolution: Some("V1080p".to_owned()),
        video_source: None,
        video_codec: None,
        video_3d: None,
        video_modifier: None,
        release_group: None,
        size: 42,
        files_count: Some(1),
    };
    let content_persistence = ContentPersistence::from_content(content);
    let write_set = WriteSet {
        contents: vec![ContentWrite {
            content_type,
            source: content.source.clone(),
            id: content.id.clone(),
            title: content.title.clone(),
            release_year: content.release_year.and_then(|year| year.try_into().ok()),
            identifiers: BTreeMap::new(),
        }],
        torrent_contents: vec![row.clone()],
        ..WriteSet::default()
    };
    let torrent_persistence = BTreeMap::from([(
        row.id.clone(),
        TorrentContentPersistence {
            seeders: Some(1),
            leechers: Some(0),
            published_at_micros: 1_700_000_000_123_456,
            tsv: format!("{} 'fixture':99A", content_persistence.base_tsv()),
        },
    )]);
    let content_key = content_persistence.key();
    (
        write_set,
        torrent_persistence,
        BTreeMap::from([(content_key, content_persistence)]),
    )
}

async fn seed_torrent(pool: &PgPool, info_hash: &str, name: &str) {
    sqlx::query(
        "INSERT INTO torrents \
         (info_hash, name, size, private, created_at, updated_at) \
         VALUES (decode($1, 'hex'), $2, 42, false, NOW(), NOW())",
    )
    .bind(info_hash)
    .bind(name)
    .execute(pool)
    .await
    .expect("seed torrent");
}

fn assert_insufficient_privilege(error: sqlx::Error) {
    let sqlx::Error::Database(error) = error else {
        panic!("expected a PostgreSQL permission error, got {error}");
    };
    assert_eq!(error.code().as_deref(), Some("42501"));
}

#[tokio::test]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at the exact disposable, fully migrated database"]
async fn transaction_order_upserts_tags_deletes_and_rolls_back() {
    let database_url = std::env::var("BITMAGNET_PROCESSOR_TEST_DATABASE_URL")
        .expect("BITMAGNET_PROCESSOR_TEST_DATABASE_URL");
    let pool = PgPool::connect(&database_url)
        .await
        .expect("connect disposable PostgreSQL");
    let database_name = sqlx::query_scalar::<_, String>("SELECT current_database()")
        .fetch_one(&pool)
        .await
        .expect("read disposable database sentinel");
    assert_eq!(
        database_name, TEST_DATABASE_NAME,
        "ignored persistence gate refuses a database without its exact disposable-name sentinel"
    );

    sqlx::query("TRUNCATE torrent_tags, torrent_contents, torrents CASCADE")
        .execute(&pool)
        .await
        .expect("reset processor tables");
    seed_torrent(&pool, HASH_A, "A").await;
    seed_torrent(&pool, HASH_B, "B").await;
    seed_torrent(&pool, HASH_C, "C").await;

    sqlx::query(
        "INSERT INTO torrent_contents \
         (info_hash, content_type, languages, episodes, created_at, updated_at, tsv, \
          published_at, size) \
         VALUES \
         (decode($1, 'hex'), NULL, '[]'::jsonb, '{}'::jsonb, NOW(), NOW(), \
          ''::tsvector, NOW(), 1), \
         (decode($2, 'hex'), 'music', '[]'::jsonb, '{}'::jsonb, NOW(), NOW(), \
          ''::tsvector, NOW(), 1)",
    )
    .bind(HASH_A)
    .bind(HASH_B)
    .execute(&pool)
    .await
    .expect("seed existing contents");

    let rows = vec![
        torrent_content(HASH_A, "movie", &["en"]),
        torrent_content(HASH_B, "music", &["fr", "en"]),
    ];
    let write_set = WriteSet {
        torrent_contents: rows.clone(),
        delete_ids: vec![format!("{HASH_A}:?:?:?")],
        delete_info_hashes: vec![HASH_C.to_owned()],
        add_tags: BTreeMap::from([(
            HASH_A.to_owned(),
            vec!["trusted".to_owned(), "trusted".to_owned()],
        )]),
        ..WriteSet::default()
    };

    persist_unchanged(&pool, &write_set, &metadata(&rows), &BTreeMap::new())
        .await
        .expect("persist supported write set");

    // Only the torrent that was deleted is blocked.
    let hashes: [InfoHash; 3] =
        [HASH_A, HASH_B, HASH_C].map(|hash| hash.parse().expect("an info hash"));
    let soon = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    let is_blocked = blocked(Reader::until(&pool, soon), &hashes)
        .await
        .expect("ask the filter");
    assert_eq!(is_blocked, BTreeSet::from([hashes[2]]));

    let live = sqlx::query(
        "SELECT id, languages, episodes, seeders, leechers, \
         (EXTRACT(EPOCH FROM published_at) * 1000000)::bigint AS published_at_micros, \
         size, files_count, tsv::text AS tsv \
         FROM torrent_contents ORDER BY id",
    )
    .fetch_all(&pool)
    .await
    .expect("read persisted contents");
    assert_eq!(live.len(), 2);
    assert_eq!(live[0].try_get::<String, _>("id").unwrap(), rows[0].id);
    assert_eq!(
        live[0].try_get::<serde_json::Value, _>("episodes").unwrap(),
        serde_json::json!({"1": {"1": {}, "2": {}}})
    );
    assert_eq!(live[0].try_get::<i32, _>("seeders").unwrap(), 10);
    assert_eq!(
        live[0].try_get::<i64, _>("published_at_micros").unwrap(),
        1_700_000_000_123_456
    );
    assert_eq!(live[0].try_get::<String, _>("tsv").unwrap(), "'fixture':1A");
    assert_eq!(live[1].try_get::<i64, _>("size").unwrap(), 42);
    assert_eq!(live[1].try_get::<i32, _>("files_count").unwrap(), 2);

    let tag_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM torrent_tags WHERE name = 'trusted'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(tag_count, 1);
    let deleted_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM torrents WHERE info_hash = decode($1, 'hex')")
            .bind(HASH_C)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(deleted_count, 0);

    let live_snapshot = read_live_snapshot(
        &pool,
        &[HASH_A.to_owned(), HASH_B.to_owned(), HASH_C.to_owned()],
    )
    .await
    .expect("read non-locking live snapshot");
    let LiveTorrentState::Present(live_a) = &live_snapshot[HASH_A] else {
        panic!("hash A should be present");
    };
    assert_eq!(live_a.torrent_contents, vec![rows[0].clone()]);
    assert_eq!(live_a.tags, vec!["trusted"]);
    assert!(matches!(
        live_snapshot[HASH_C],
        LiveTorrentState::LiveAbsent
    ));

    sqlx::query(
        "CREATE OR REPLACE FUNCTION reject_processor_test_tag() RETURNS trigger \
         LANGUAGE plpgsql AS $$ BEGIN \
         IF NEW.name = 'force-rollback' THEN RAISE EXCEPTION 'forced rollback'; END IF; \
         RETURN NEW; END $$",
    )
    .execute(&pool)
    .await
    .expect("install rollback-test trigger function");
    sqlx::query("DROP TRIGGER IF EXISTS reject_processor_test_tag ON torrent_tags")
        .execute(&pool)
        .await
        .expect("drop prior rollback-test trigger");
    sqlx::query(
        "CREATE TRIGGER reject_processor_test_tag BEFORE INSERT ON torrent_tags \
         FOR EACH ROW EXECUTE FUNCTION reject_processor_test_tag()",
    )
    .execute(&pool)
    .await
    .expect("install rollback-test trigger");

    let rollback_row = torrent_content(HASH_A, "ebook", &[]);
    let rollback = WriteSet {
        torrent_contents: vec![rollback_row.clone()],
        delete_ids: vec![rows[0].id.clone()],
        add_tags: BTreeMap::from([(HASH_A.to_owned(), vec!["force-rollback".to_owned()])]),
        ..WriteSet::default()
    };
    let error = persist_unchanged(
        &pool,
        &rollback,
        &metadata(std::slice::from_ref(&rollback_row)),
        &BTreeMap::new(),
    )
    .await
    .expect_err("invalid tag must roll back the transaction");
    assert!(error.to_string().contains("database"));

    let surviving_ids: Vec<String> =
        sqlx::query_scalar("SELECT id FROM torrent_contents ORDER BY id")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        surviving_ids,
        vec![rows[0].id.clone(), rows[1].id.clone()],
        "the stale delete and preceding upsert must roll back with the tag failure"
    );

    sqlx::query(
        "DO $$ BEGIN \
         IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'bitmagnet_shadow_test') THEN \
           EXECUTE 'DROP OWNED BY bitmagnet_shadow_test'; \
           EXECUTE 'DROP ROLE bitmagnet_shadow_test'; \
         END IF; END $$",
    )
    .execute(&pool)
    .await
    .expect("remove prior shadow test role");
    sqlx::query(
        "CREATE ROLE bitmagnet_shadow_test LOGIN PASSWORD 'shadow-test-password' \
         NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT",
    )
    .execute(&pool)
    .await
    .expect("create shadow test role");
    sqlx::query("GRANT USAGE ON SCHEMA public TO bitmagnet_shadow_test")
        .execute(&pool)
        .await
        .expect("grant schema usage");
    sqlx::query(
        "GRANT SELECT ON content, torrent_contents, torrent_tags, torrents, torrent_hints, \
           torrents_torrent_sources, queue_jobs \
         TO bitmagnet_shadow_test",
    )
    .execute(&pool)
    .await
    .expect("grant bounded shadow reads");
    sqlx::query(
        "GRANT EXECUTE ON FUNCTION \
           public.ingest_shadow_lock_cursor(boolean, timestamptz, text), \
           public.ingest_shadow_advance_cursor(timestamptz, text), \
           public.ingest_shadow_enqueue_job(text, jsonb, bigint, bigint, bigint, integer), \
           public.ingest_shadow_claim_job(), \
           public.ingest_shadow_settle_processed(text, bigint), \
           public.ingest_shadow_settle_retry(text, bigint, text, bigint), \
           public.ingest_shadow_settle_failed(text, bigint, text) \
         TO bitmagnet_shadow_test",
    )
    .execute(&pool)
    .await
    .expect("grant reviewed shadow queue capabilities");

    let shadow_options = PgConnectOptions::from_str(&database_url)
        .expect("parse PostgreSQL URL")
        .username("bitmagnet_shadow_test")
        .password("shadow-test-password");
    let shadow_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect_with(shadow_options)
        .await
        .expect("connect as SELECT-only shadow role");

    let role_snapshot = read_live_snapshot(
        &shadow_pool,
        &[HASH_A.to_owned(), HASH_B.to_owned(), HASH_C.to_owned()],
    )
    .await
    .expect("shadow role can read the stable live image");
    assert_eq!(role_snapshot, live_snapshot);
    let loaded = load_torrents(
        &shadow_pool,
        &ProcessTorrentParams {
            info_hashes: vec![
                ProtocolId::from_hex(HASH_A).unwrap(),
                ProtocolId::from_hex(HASH_B).unwrap(),
                ProtocolId::from_hex(HASH_C).unwrap(),
            ]
            .into(),
            ..ProcessTorrentParams::default()
        },
    )
    .await
    .expect("shadow role can hydrate the classifier image");
    assert_eq!(loaded.len(), 2, "the deleted hash remains a missing input");

    sqlx::query(
        "UPDATE torrents \
         SET name = 'Synthetic Story.m4b', size = 60000000, files_status = 'single' \
         WHERE info_hash = decode($1, 'hex')",
    )
    .bind(HASH_A)
    .execute(&pool)
    .await
    .expect("prepare a classifier-supported live shadow input");
    let params = ProcessTorrentParams {
        classifier_workflow: "default".into(),
        classifier_flags: Some(BTreeMap::from([
            ("local_search_enabled".into(), serde_json::json!(false)),
            ("apis_enabled".into(), serde_json::json!(false)),
            ("tmdb_enabled".into(), serde_json::json!(false)),
        ])),
        info_hashes: ProtocolId::from_hex(HASH_A).unwrap().into(),
        ..ProcessTorrentParams::default()
    };
    let runtime_materializer = Materializer::from_core().expect("compile runtime classifier");
    let runtime_plan = load_writer_plan(&pool, &runtime_materializer, &params)
        .await
        .expect("compose exact runtime writer plan for the PostgreSQL fixture");
    assert_eq!(runtime_plan.persistence().len(), 1);
    let (writer_id, writer_metadata) = runtime_plan
        .persistence()
        .first_key_value()
        .map(|(id, metadata)| (id.clone(), metadata.clone()))
        .expect("one runtime writer row");
    let writer_row_exists: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT FROM torrent_contents WHERE id = $1)")
            .bind(&writer_id)
            .fetch_one(&pool)
            .await
            .expect("check the missing-row insert precondition");
    assert!(
        !writer_row_exists,
        "writer projection starts as a missing row"
    );
    persist_unchanged(
        &pool,
        runtime_plan.write_set(),
        runtime_plan.persistence(),
        runtime_plan.content_persistence(),
    )
    .await
    .expect("seed the exact live writer projection");
    let inserted_published_at_micros: i64 = sqlx::query_scalar(
        "SELECT (EXTRACT(EPOCH FROM published_at) * 1000000)::bigint \
         FROM torrent_contents WHERE id = $1",
    )
    .bind(&writer_id)
    .fetch_one(&pool)
    .await
    .expect("read the missing-row insert projection");
    assert_eq!(
        inserted_published_at_micros, writer_metadata.published_at_micros,
        "a missing row receives the projected published_at"
    );

    let preserved_published_at_micros = writer_metadata.published_at_micros + 31_536_000_000_000;
    sqlx::query(
        "UPDATE torrent_contents \
         SET published_at = $2 * interval '1 microsecond' + timestamptz 'epoch' \
         WHERE id = $1",
    )
    .bind(&writer_id)
    .bind(preserved_published_at_micros)
    .execute(&pool)
    .await
    .expect("seed a pre-existing published_at sentinel");
    persist_unchanged(
        &pool,
        runtime_plan.write_set(),
        runtime_plan.persistence(),
        runtime_plan.content_persistence(),
    )
    .await
    .expect("exercise the conflict-update path over the sentinel");
    let conflicted_published_at_micros: i64 = sqlx::query_scalar(
        "SELECT (EXTRACT(EPOCH FROM published_at) * 1000000)::bigint \
         FROM torrent_contents WHERE id = $1",
    )
    .bind(&writer_id)
    .fetch_one(&pool)
    .await
    .expect("read the conflict-preserved published_at sentinel");
    assert_eq!(
        conflicted_published_at_micros, preserved_published_at_micros,
        "conflicts preserve the existing published_at like Go/GORM UpdateAll"
    );

    // What the offline replay does, through the role it uses: the writer's rows
    // match their own write set, and a row it did not write is reported.
    let compared = [HASH_A.to_owned()];
    let live = read_live_snapshot(&shadow_pool, &compared)
        .await
        .expect("read the rows the writer saved");
    let comparison = compare_write_set(runtime_plan.write_set(), &live)
        .expect("compare the write set with its own rows");
    assert_eq!(comparison.torrents.len(), 1);
    assert!(comparison.is_match(), "{comparison:?}");
    let stale_write_set = WriteSet {
        torrent_contents: vec![rows[0].clone()],
        ..WriteSet::default()
    };
    persist_unchanged(
        &pool,
        &stale_write_set,
        &metadata(&stale_write_set.torrent_contents),
        &BTreeMap::new(),
    )
    .await
    .expect("add a row that the write set does not have");
    let live = read_live_snapshot(&shadow_pool, &compared)
        .await
        .expect("read the rows with the stale one");
    let comparison = compare_write_set(runtime_plan.write_set(), &live)
        .expect("compare the write set with one row too many");
    assert_eq!(comparison.mismatch_count(), 1);
    assert!(comparison.torrents[0]
        .drift_fields
        .contains(&DriftField::TorrentContentRows));

    assert!(writer_metadata.seeders.is_none());
    assert!(writer_metadata.leechers.is_none());
    let exact_writer_row = sqlx::query(
        "SELECT seeders, leechers, \
           (EXTRACT(EPOCH FROM published_at) * 1000000)::bigint \
             AS published_at_micros, \
           tsv::text AS tsv_text, $2::tsvector::text AS expected_tsv_text, \
           tsv = $2::tsvector AS tsv_matches \
         FROM torrent_contents WHERE id = $1",
    )
    .bind(&writer_id)
    .bind(&writer_metadata.tsv)
    .fetch_one(&pool)
    .await
    .expect("read the exact persisted writer row");
    assert!(exact_writer_row
        .try_get::<Option<i32>, _>("seeders")
        .unwrap()
        .is_none());
    assert!(exact_writer_row
        .try_get::<Option<i32>, _>("leechers")
        .unwrap()
        .is_none());
    assert_eq!(
        exact_writer_row
            .try_get::<i64, _>("published_at_micros")
            .unwrap(),
        preserved_published_at_micros
    );
    assert_eq!(
        exact_writer_row.try_get::<String, _>("tsv_text").unwrap(),
        exact_writer_row
            .try_get::<String, _>("expected_tsv_text")
            .unwrap()
    );
    assert!(exact_writer_row.try_get::<bool, _>("tsv_matches").unwrap());

    let live_write_error =
        sqlx::query("UPDATE torrents SET name = name WHERE info_hash = decode($1, 'hex')")
            .bind(HASH_A)
            .execute(&shadow_pool)
            .await
            .expect_err("shadow role must not mutate live torrents");
    assert_insufficient_privilege(live_write_error);

    let attributes_read_error = sqlx::query("SELECT count(*) FROM content_attributes")
        .execute(&shadow_pool)
        .await
        .expect_err("frozen role must not gain undeclared live-table access");
    assert_insufficient_privilege(attributes_read_error);

    shadow_pool.close().await;
    sqlx::query("DROP OWNED BY bitmagnet_shadow_test")
        .execute(&pool)
        .await
        .expect("remove shadow test grants");
    sqlx::query("DROP ROLE bitmagnet_shadow_test")
        .execute(&pool)
        .await
        .expect("drop shadow test role");
}

#[tokio::test]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at the exact disposable, fully migrated database"]
async fn attached_content_upserts_additive_associations_and_rolls_back_atomically() {
    let database_url = std::env::var("BITMAGNET_PROCESSOR_TEST_DATABASE_URL")
        .expect("BITMAGNET_PROCESSOR_TEST_DATABASE_URL");
    let pool = PgPool::connect(&database_url)
        .await
        .expect("connect disposable PostgreSQL");
    let database_name = sqlx::query_scalar::<_, String>("SELECT current_database()")
        .fetch_one(&pool)
        .await
        .expect("read disposable database sentinel");
    assert_eq!(database_name, TEST_DATABASE_NAME);

    sqlx::query("TRUNCATE torrent_tags, torrent_contents, torrents, content CASCADE")
        .execute(&pool)
        .await
        .expect("reset processor and attached content tables");
    seed_torrent(&pool, HASH_A, "attached A").await;

    let first_content = attached_content("42", "Attached Title", None);
    let (write_set, torrent_persistence, content_persistence) =
        attached_inputs(HASH_A, &first_content);
    persist_unchanged(
        &pool,
        &write_set,
        &torrent_persistence,
        &content_persistence,
    )
    .await
    .expect("persist new attached content");

    let root = sqlx::query(
        "SELECT title, created_at::text AS created_at, tsv::text AS tsv \
         FROM content WHERE type = 'movie' AND source = 'tmdb' AND id = '42'",
    )
    .fetch_one(&pool)
    .await
    .expect("read attached content root");
    assert_eq!(
        root.try_get::<String, _>("title").unwrap(),
        "Attached Title"
    );
    let created_at = root.try_get::<String, _>("created_at").unwrap();
    assert!(root
        .try_get::<String, _>("tsv")
        .unwrap()
        .contains("'attached':1A"));
    let attribute_value: String = sqlx::query_scalar(
        "SELECT value FROM content_attributes \
         WHERE content_type = 'movie' AND content_source = 'tmdb' \
           AND content_id = '42' AND source = 'imdb' AND key = 'id'",
    )
    .fetch_one(&pool)
    .await
    .expect("read attached content attribute");
    assert_eq!(attribute_value, "tt42");
    let collection_name: String = sqlx::query_scalar(
        "SELECT name FROM content_collections \
         WHERE type = 'genre' AND source = 'tmdb' AND id = '7'",
    )
    .fetch_one(&pool)
    .await
    .expect("read attached content collection");
    assert_eq!(collection_name, "Mystery");
    let link_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM content_collections_content \
         WHERE content_type = 'movie' AND content_source = 'tmdb' AND content_id = '42'",
    )
    .fetch_one(&pool)
    .await
    .expect("read attached collection link");
    assert_eq!(link_count, 1);
    let torrent_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM torrent_contents \
         WHERE info_hash = decode($1, 'hex') AND content_id = '42'",
    )
    .bind(HASH_A)
    .fetch_one(&pool)
    .await
    .expect("read attached torrent content");
    assert_eq!(torrent_count, 1);

    let mut conflicting = attached_content("42", "Updated Root", None);
    conflicting.attributes[0].value = "must-not-replace".to_owned();
    conflicting.collections[0].name = "Must Not Replace".to_owned();
    let (write_set, torrent_persistence, content_persistence) =
        attached_inputs(HASH_A, &conflicting);
    persist_unchanged(
        &pool,
        &write_set,
        &torrent_persistence,
        &content_persistence,
    )
    .await
    .expect("exercise concurrent root conflict");
    let conflicted = sqlx::query(
        "SELECT title, created_at::text AS created_at FROM content \
         WHERE type = 'movie' AND source = 'tmdb' AND id = '42'",
    )
    .fetch_one(&pool)
    .await
    .expect("read conflicted root");
    assert_eq!(
        conflicted.try_get::<String, _>("title").unwrap(),
        "Updated Root"
    );
    assert_eq!(
        conflicted.try_get::<String, _>("created_at").unwrap(),
        created_at
    );
    let preserved_attribute: String = sqlx::query_scalar(
        "SELECT value FROM content_attributes \
         WHERE content_type = 'movie' AND content_source = 'tmdb' \
           AND content_id = '42' AND source = 'imdb' AND key = 'id'",
    )
    .fetch_one(&pool)
    .await
    .expect("read additive attribute conflict");
    assert_eq!(preserved_attribute, "tt42");
    let preserved_collection: String = sqlx::query_scalar(
        "SELECT name FROM content_collections \
         WHERE type = 'genre' AND source = 'tmdb' AND id = '7'",
    )
    .fetch_one(&pool)
    .await
    .expect("read additive collection conflict");
    assert_eq!(preserved_collection, "Mystery");

    sqlx::query(
        "CREATE OR REPLACE FUNCTION reject_attached_content_99() RETURNS trigger \
         LANGUAGE plpgsql AS $$ BEGIN \
         IF NEW.content_id = '99' THEN RAISE EXCEPTION 'forced attached rollback'; END IF; \
         RETURN NEW; END $$",
    )
    .execute(&pool)
    .await
    .expect("install attached rollback trigger function");
    sqlx::query(
        "CREATE TRIGGER reject_attached_content_99 BEFORE INSERT OR UPDATE ON torrent_contents \
         FOR EACH ROW EXECUTE FUNCTION reject_attached_content_99()",
    )
    .execute(&pool)
    .await
    .expect("install attached rollback trigger");
    let rollback_content = attached_content("99", "Must Roll Back", None);
    let (write_set, torrent_persistence, content_persistence) =
        attached_inputs(HASH_A, &rollback_content);
    persist_unchanged(
        &pool,
        &write_set,
        &torrent_persistence,
        &content_persistence,
    )
    .await
    .expect_err("later torrent-content failure rolls back attached roots");
    let rolled_back_roots: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM content WHERE type = 'movie' AND source = 'tmdb' AND id = '99'",
    )
    .fetch_one(&pool)
    .await
    .expect("read rolled-back root count");
    assert_eq!(rolled_back_roots, 0);

    sqlx::query("DROP TRIGGER reject_attached_content_99 ON torrent_contents")
        .execute(&pool)
        .await
        .expect("drop attached rollback trigger");
    sqlx::query("DROP FUNCTION reject_attached_content_99()")
        .execute(&pool)
        .await
        .expect("drop attached rollback function");
}

/// A job with many films writes them in groups, and what they share only after the last one. So somebody
/// who has a film of a later group can write a collection, and they don't wait for each other.
#[tokio::test]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at the exact disposable, fully migrated database"]
async fn no_film_comes_after_the_first_collection() {
    let database_url = std::env::var("BITMAGNET_PROCESSOR_TEST_DATABASE_URL")
        .expect("BITMAGNET_PROCESSOR_TEST_DATABASE_URL");
    let pool = PgPool::connect(&database_url).await.expect("connect");
    let database_name = sqlx::query_scalar::<_, String>("SELECT current_database()")
        .fetch_one(&pool)
        .await
        .expect("read disposable database sentinel");
    assert_eq!(database_name, TEST_DATABASE_NAME);
    sqlx::query("TRUNCATE torrent_contents, torrents, content, content_collections CASCADE")
        .execute(&pool)
        .await
        .expect("empty the tables");

    // One more than a group has.
    let mut write_set = WriteSet::default();
    let mut persistence = BTreeMap::new();
    let mut content_persistence = BTreeMap::new();
    for number in 0..=100 {
        let info_hash = format!("{number:040x}");
        seed_torrent(&pool, &info_hash, "a film").await;
        let film = attached_content(&format!("{number:03}"), "A film", None);
        let (one, its_persistence, its_content) = attached_inputs(&info_hash, &film);
        write_set.contents.extend(one.contents);
        write_set.torrent_contents.extend(one.torrent_contents);
        persistence.extend(its_persistence);
        content_persistence.extend(its_content);
    }

    let mut other = pool.begin().await.expect("begin");
    sqlx::query(
        "INSERT INTO content (type, source, id, title, created_at, updated_at, tsv) \
         VALUES ('movie', 'tmdb', '100', 'The last one', now(), now(), '')",
    )
    .execute(&mut *other)
    .await
    .expect("write the last film");
    let its_session: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *other)
        .await
        .expect("read its session");
    let writes_the_collection = async {
        // Asked outside of its transaction. In there, PostgreSQL keeps the list of sessions as it was
        // the first time, and the job's can be a new one.
        let is_waited_for = "SELECT EXISTS (SELECT FROM pg_stat_activity \
             WHERE $1 = ANY (pg_blocking_pids(pid)))";
        while !sqlx::query_scalar::<_, bool>(is_waited_for)
            .bind(its_session)
            .fetch_one(&pool)
            .await
            .expect("who waits")
        {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        sqlx::query(
            "INSERT INTO content_collections (type, source, id, name, created_at, updated_at) \
             VALUES ('genre', 'tmdb', '7', 'Mystery', now(), now())",
        )
        .execute(&mut *other)
        .await
        .expect("write the collection of the job's films");
        other.commit().await.expect("commit");
    };
    let job = persist_unchanged(&pool, &write_set, &persistence, &content_persistence);
    // The job has to wait, or this would be about nothing.
    let limit = std::time::Duration::from_secs(60);
    let (job, ()) = tokio::time::timeout(limit, async { tokio::join!(job, writes_the_collection) })
        .await
        .expect("the job waits for the last film");
    job.expect("the job goes on after the other");
    let films: i64 = sqlx::query_scalar("SELECT count(*) FROM content_collections_content")
        .fetch_one(&pool)
        .await
        .expect("count");
    assert_eq!(films, 101);
}
