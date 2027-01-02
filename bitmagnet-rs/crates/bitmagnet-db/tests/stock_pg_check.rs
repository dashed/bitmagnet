//! Deterministic unit tests and negative controls for stock PostgreSQL
//! server provenance, `pg_attver` normalization, and `pg_dump --schema-only`
//! validation (#285).

#[path = "support/stock_pg.rs"]
mod stock_pg;

use bitmagnet_db::{connect, DbConfig};
use stock_pg::{
    check_schema_dump, check_server_snapshot, normalize_schema_dump, verify_stock_server,
    ColumnOption, SchemaDumpFinding, ServerSnapshot,
};

#[test]
fn stock_postgres_16_alpine_with_and_without_pg_attver_are_accepted() {
    let pre_16_16 = ServerSnapshot {
        server_version: "16.6".to_owned(),
        version_banner: "PostgreSQL 16.6 on x86_64-pc-linux-musl, compiled by gcc, 64-bit"
            .to_owned(),
        available_extensions: vec!["btree_gin".to_owned(), "pg_trgm".to_owned()],
        column_options: Vec::new(),
    };
    let provenance = check_server_snapshot(&pre_16_16).expect("stock PG 16.6 must pass");
    assert_eq!(provenance.attver_column_count, 0);
    assert_eq!(
        provenance.to_string(),
        "PostgreSQL 16.6 (PostgreSQL 16.6 on x86_64-pc-linux-musl, compiled by gcc, 64-bit)"
    );

    let alpine_16_16 = ServerSnapshot {
        server_version: "16.16".to_owned(),
        version_banner:
            "PostgreSQL 16.16 on x86_64-pc-linux-musl, compiled by gcc (Alpine 15.2.0) 15.2.0, 64-bit"
                .to_owned(),
        available_extensions: vec!["btree_gin".to_owned(), "pg_trgm".to_owned()],
        column_options: vec![
            ColumnOption {
                table: "bloom_filters".to_owned(),
                column: "created_at".to_owned(),
                option: "pg_attver=27089384".to_owned(),
            },
            ColumnOption {
                table: "bloom_filters".to_owned(),
                column: "key".to_owned(),
                option: "pg_attver=27089384".to_owned(),
            },
            ColumnOption {
                table: "bloom_filters".to_owned(),
                column: "oid".to_owned(),
                option: "pg_attver=27624792".to_owned(),
            },
            ColumnOption {
                table: "torrents".to_owned(),
                column: "name".to_owned(),
                option: "n_distinct=-0.5".to_owned(),
            },
        ],
    };
    let provenance_16_16 = check_server_snapshot(&alpine_16_16)
        .expect("CI postgres:16-alpine 16.16 with pg_attver must pass");
    assert_eq!(provenance_16_16.attver_column_count, 3);
    assert!(
        provenance_16_16
            .to_string()
            .ends_with("[pg_attver on 3 columns]"),
        "{provenance_16_16}"
    );
}

#[test]
fn missing_required_extensions_and_unknown_or_malformed_attoptions_are_rejected() {
    let missing_and_bad = ServerSnapshot {
        server_version: "16.16".to_owned(),
        version_banner: "PostgreSQL 16.16 (custom fork)".to_owned(),
        available_extensions: vec!["pg_trgm".to_owned()],
        column_options: vec![
            ColumnOption {
                table: "torrents".to_owned(),
                column: "info_hash".to_owned(),
                option: "pg_attver=304646400".to_owned(),
            },
            ColumnOption {
                table: "torrents".to_owned(),
                column: "name".to_owned(),
                option: "pg_attver=not-a-number".to_owned(),
            },
            ColumnOption {
                table: "torrents".to_owned(),
                column: "size".to_owned(),
                option: "custom_fork_option=1".to_owned(),
            },
        ],
    };

    let err = check_server_snapshot(&missing_and_bad)
        .expect_err("missing btree_gin and unknown/malformed options must be refused");
    assert_eq!(err.provenance.attver_column_count, 1);
    assert_eq!(err.missing_extensions, vec!["btree_gin".to_owned()]);
    assert_eq!(err.non_stock_column_options.len(), 2);
    assert_eq!(
        err.non_stock_column_options[0].option,
        "pg_attver=not-a-number"
    );
    assert_eq!(err.non_stock_column_options[1].key(), "custom_fork_option");
    let message = err.to_string();
    assert!(message.contains("btree_gin"), "{message}");
    assert!(message.contains("custom_fork_option=1"), "{message}");
    assert!(message.contains("postgresql_16"), "{message}");
}

#[test]
fn stock_and_pg1616_schema_dumps_pass_and_unknown_options_fail() {
    let stock_16_16_dump = "\
-- PostgreSQL database dump
-- Comment mentioning ALTER COLUMN x SET (unknown_opt=1);
CREATE TABLE public.torrents (info_hash bytea NOT NULL, name text NOT NULL);
ALTER TABLE ONLY public.torrents ALTER COLUMN info_hash SET (pg_attver=27089384);
ALTER TABLE ONLY public.torrents ALTER COLUMN name SET DEFAULT '';
ALTER TABLE ONLY public.torrents ALTER COLUMN name SET NOT NULL;
ALTER TABLE ONLY public.torrents ALTER COLUMN name SET STORAGE EXTENDED;
ALTER TABLE ONLY public.torrents ALTER COLUMN name SET (n_distinct=-0.5, n_distinct_inherited=100, pg_attver=27089384);
";
    check_schema_dump(stock_16_16_dump)
        .expect("stock PostgreSQL 16.16 pg_dump with pg_attver must pass");

    let bad_dump = "\
-- PostgreSQL database dump
CREATE TABLE public.torrents (info_hash bytea NOT NULL, name text NOT NULL);
ALTER TABLE ONLY public.torrents ALTER COLUMN info_hash SET (pg_attver=304646400);
ALTER TABLE ONLY public.torrents
    ALTER COLUMN \"name\" SET (n_distinct=-0.1, custom_opt=1);
alter table public.queue_jobs alter column payload set (PG_ATTVER=abc, other_opt=2);
";
    let err = check_schema_dump(bad_dump)
        .expect_err("unknown or malformed ALTER COLUMN SET options must be refused");
    assert_eq!(
        err.findings,
        vec![
            SchemaDumpFinding {
                line: 5,
                option: "custom_opt".to_owned(),
                text: "ALTER COLUMN \"name\" SET (n_distinct=-0.1, custom_opt=1);".to_owned(),
            },
            SchemaDumpFinding {
                line: 6,
                option: "pg_attver".to_owned(),
                text: "alter table public.queue_jobs alter column payload set (PG_ATTVER=abc, other_opt=2);".to_owned(),
            },
            SchemaDumpFinding {
                line: 6,
                option: "other_opt".to_owned(),
                text: "alter table public.queue_jobs alter column payload set (PG_ATTVER=abc, other_opt=2);".to_owned(),
            },
        ]
    );
}

#[test]
fn normalize_schema_dump_strips_volatile_pg_attver_across_databases() {
    let pre_16_16 = "\
-- PostgreSQL database dump
CREATE TABLE public.torrents (info_hash bytea NOT NULL, name text NOT NULL);
ALTER TABLE ONLY public.torrents
    ALTER COLUMN \"name\" SET (n_distinct=-0.5);
ALTER TABLE ONLY public.torrents ALTER COLUMN name SET DEFAULT '';";

    let pg1616_db1 = "\
-- PostgreSQL database dump
CREATE TABLE public.torrents (info_hash bytea NOT NULL, name text NOT NULL);
ALTER TABLE ONLY public.torrents ALTER COLUMN info_hash SET (pg_attver=27089384);
ALTER TABLE ONLY public.torrents
    ALTER COLUMN created_at SET (pg_attver=27089384);
ALTER TABLE ONLY public.torrents
    ALTER COLUMN \"name\" SET (n_distinct=-0.5, pg_attver=27089384);
ALTER TABLE ONLY public.torrents ALTER COLUMN name SET DEFAULT '';";

    let pg1616_db2 = "\
-- PostgreSQL database dump
CREATE TABLE public.torrents (info_hash bytea NOT NULL, name text NOT NULL);
ALTER TABLE ONLY public.torrents ALTER COLUMN info_hash SET (pg_attver=38622320);
ALTER TABLE ONLY public.torrents
    ALTER COLUMN created_at SET (pg_attver=38622320);
ALTER TABLE ONLY public.torrents
    ALTER COLUMN \"name\" SET (pg_attver=38622320, n_distinct=-0.5);
ALTER TABLE ONLY public.torrents ALTER COLUMN name SET DEFAULT '';";

    assert_eq!(normalize_schema_dump(pg1616_db1), pre_16_16);
    assert_eq!(normalize_schema_dump(pg1616_db2), pre_16_16);
    assert_eq!(
        normalize_schema_dump(pg1616_db1),
        normalize_schema_dump(pg1616_db2)
    );
}

#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn live_postgres_passes_stock_server_check() {
    let cfg = DbConfig::from_env().expect("config from env");
    let pool = connect(&cfg).await.expect("connect");
    let provenance = verify_stock_server(&pool)
        .await
        .expect("live PostgreSQL server must satisfy stock server check");
    assert!(
        !provenance.server_version.is_empty(),
        "server_version must be non-empty"
    );
    assert!(
        !provenance.version_banner.is_empty(),
        "version_banner must be non-empty"
    );
}
