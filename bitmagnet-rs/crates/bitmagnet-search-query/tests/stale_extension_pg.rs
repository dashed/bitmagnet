//! Live PostgreSQL verification of SQL file-extension filtering (`torrents.extension`
//! generated column for single-file torrents and `torrents.file_extensions @> ...::jsonb`
//! for multi-file torrents) under a recorded PostgreSQL locale (`lc_ctype` / `lc_collate`).
//!
//! ```text
//! BITMAGNET_POSTGRES_DSN=postgres://... \
//!   cargo test -p bitmagnet-search-query --test stale_extension_pg -- --ignored --nocapture
//! ```

use bitmagnet_model::{file_extension_from_path, InfoHash};
use bitmagnet_search_query::{
    search, Criteria, HydrateOptions, Racer, Reader, SearchBuildConfig, SearchOptions,
};
use sqlx::PgPool;
use tokio::time::{Duration, Instant};

const FIXTURES_JSON: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../testdata/file-extension-fixtures.json"
));

fn hash_for(tag: u8, idx: u8) -> InfoHash {
    let mut bytes = [0x79; 20];
    bytes[18] = tag;
    bytes[19] = idx;
    InfoHash::from_slice(&bytes).expect("20 bytes")
}

#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn sql_and_jsonb_extension_filters_agree_under_recorded_locale() {
    let dsn = std::env::var("BITMAGNET_POSTGRES_DSN").expect("BITMAGNET_POSTGRES_DSN");
    let pool = PgPool::connect(&dsn).await.expect("connect to postgres");

    let lc_ctype: String = sqlx::query_scalar("SHOW lc_ctype")
        .fetch_one(&pool)
        .await
        .expect("SHOW lc_ctype");
    let lc_collate: String = sqlx::query_scalar("SHOW lc_collate")
        .fetch_one(&pool)
        .await
        .expect("SHOW lc_collate");
    eprintln!("recorded PostgreSQL locale: lc_ctype={lc_ctype:?} lc_collate={lc_collate:?}");
    let is_c_locale = lc_ctype.eq_ignore_ascii_case("C") || lc_ctype.eq_ignore_ascii_case("POSIX");

    let doc: serde_json::Value = serde_json::from_str(FIXTURES_JSON).expect("parse fixtures");
    let cases = doc["cases"].as_array().expect("cases array");
    let mut inserted = Vec::new();

    for (idx, case) in cases.iter().enumerate() {
        let idx_u8 = u8::try_from(idx).expect("fixture count fits in u8");
        let name = case["name"].as_str().expect("name");
        let path = case["path"].as_str().expect("path");
        let expected = case["expected_extension"]
            .as_str()
            .expect("expected_extension");

        // Skip empty-name insert for single-file generated column check, still verify helper.
        if path.is_empty() {
            assert_eq!(file_extension_from_path(path), None);
            continue;
        }

        let single_hash = hash_for(0x01, idx_u8);
        let multi_hash = hash_for(0x02, idx_u8);
        inserted.push(single_hash);
        inserted.push(multi_hash);

        let exts_json = if expected.is_empty() {
            "[]".to_owned()
        } else {
            serde_json::to_string(&[expected]).expect("json array")
        };

        for (hash, status, fe_json) in [
            (single_hash, "single", "[]"),
            (multi_hash, "multi", exts_json.as_str()),
        ] {
            sqlx::query("DELETE FROM torrents WHERE info_hash = $1")
                .bind(hash.as_slice())
                .execute(&pool)
                .await
                .expect("cleanup prior row");
            sqlx::query(
                "INSERT INTO torrents (info_hash, name, size, private, files_status, file_extensions, created_at, updated_at) \
                 VALUES ($1, $2, 1024, false, $3::\"FilesStatus\", $4::jsonb, now(), now())",
            )
            .bind(hash.as_slice())
            .bind(path)
            .bind(status)
            .bind(fe_json)
            .execute(&pool)
            .await
            .expect("insert torrent");
            sqlx::query(
                "INSERT INTO torrent_contents (info_hash, languages, tsv, published_at, size, created_at, updated_at) \
                 VALUES ($1, '[]', '', now(), 1024, now(), now())",
            )
            .bind(hash.as_slice())
            .execute(&pool)
            .await
            .expect("insert torrent_content");
        }

        // Verify PostgreSQL's generated `torrents.extension` column for the single-file row.
        let pg_generated: Option<String> =
            sqlx::query_scalar("SELECT extension FROM torrents WHERE info_hash = $1")
                .bind(single_hash.as_slice())
                .fetch_one(&pool)
                .await
                .expect("select generated extension");
        let is_non_ascii_casefold = path.contains('\u{212a}') || path.contains('\u{0130}');
        if !(is_c_locale && is_non_ascii_casefold) {
            assert_eq!(
                pg_generated.as_deref().unwrap_or(""),
                expected,
                "case {name:?} (locale {lc_ctype:?}): PG generated torrents.extension disagreed"
            );
        }

        let reader = || Reader::until(&pool, Instant::now() + Duration::from_secs(5));
        let racer = Racer::new(pool.clone(), Duration::ZERO, |_| {});
        let config = SearchBuildConfig {
            file_extensions_jsonb: true,
            ..SearchBuildConfig::default()
        };

        // Inclusion under expected extension (scoped to these two hashes).
        if !expected.is_empty() && !(is_c_locale && is_non_ascii_casefold) {
            let options = SearchOptions::default()
                .with_filter(Criteria::and([
                    Criteria::torrent_content_info_hash_in([single_hash, multi_hash]),
                    Criteria::file_extension_in([expected.to_owned()]),
                ]))
                .with_limit(Some(10));
            let result = search(
                &racer,
                reader(),
                &options,
                &config,
                HydrateOptions::default(),
            )
            .await
            .expect("search expected extension");
            assert_eq!(
                result.items.len(),
                2,
                "case {name:?}: expected both single-file and multi-file JSONB match under {expected:?}"
            );
        }

        // Exclusion under wrong extension.
        let wrong_options = SearchOptions::default()
            .with_filter(Criteria::and([
                Criteria::torrent_content_info_hash_in([single_hash, multi_hash]),
                Criteria::file_extension_in(["zzwrong".to_owned()]),
            ]))
            .with_limit(Some(10));
        let excluded = search(
            &racer,
            reader(),
            &wrong_options,
            &config,
            HydrateOptions::default(),
        )
        .await
        .expect("search wrong extension");
        assert!(
            excluded.items.is_empty(),
            "case {name:?}: zzwrong must match zero rows"
        );
    }

    // Cleanup test rows.
    let raw_hashes: Vec<&[u8]> = inserted.iter().map(InfoHash::as_slice).collect();
    sqlx::query("DELETE FROM torrents WHERE info_hash = ANY($1)")
        .bind(raw_hashes)
        .execute(&pool)
        .await
        .expect("cleanup test rows");
}
