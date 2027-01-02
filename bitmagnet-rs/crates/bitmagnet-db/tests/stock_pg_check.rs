//! Deterministic unit tests and negative controls for stock PostgreSQL
//! server and `pg_dump --schema-only` checks (#285).

#[path = "support/stock_pg.rs"]
mod stock_pg;

use stock_pg::{
    check_schema_dump, check_server_snapshot, ColumnOption, SchemaDumpFinding, ServerSnapshot,
    NON_STOCK_ATTVER_OPTION,
};

#[test]
fn stock_postgres_16_alpine_and_nix_snapshots_are_accepted() {
    let alpine = ServerSnapshot {
        server_version: "16.6".to_owned(),
        version_banner: "PostgreSQL 16.6 on x86_64-pc-linux-musl, compiled by gcc, 64-bit"
            .to_owned(),
        available_extensions: vec!["btree_gin".to_owned(), "pg_trgm".to_owned()],
        column_options: Vec::new(),
    };
    let provenance = check_server_snapshot(&alpine).expect("CI postgres:16-alpine must pass");
    assert_eq!(
        provenance.to_string(),
        "PostgreSQL 16.6 (PostgreSQL 16.6 on x86_64-pc-linux-musl, compiled by gcc, 64-bit)"
    );

    let nix = ServerSnapshot {
        server_version: "16.4".to_owned(),
        version_banner: "PostgreSQL 16.4 on x86_64-pc-linux-gnu, compiled by gcc, 64-bit"
            .to_owned(),
        available_extensions: vec!["btree_gin".to_owned(), "pg_trgm".to_owned()],
        column_options: vec![
            ColumnOption {
                table: "torrents".to_owned(),
                column: "name".to_owned(),
                option: "n_distinct=-0.5".to_owned(),
            },
            ColumnOption {
                table: "torrent_contents".to_owned(),
                column: "title".to_owned(),
                option: "n_distinct_inherited=100".to_owned(),
            },
        ],
    };
    check_server_snapshot(&nix).expect("stock Nix postgresql_16 with stock attoptions must pass");
}

#[test]
fn embedded_postgres_pg_attver_snapshot_is_rejected() {
    let embedded = ServerSnapshot {
        server_version: "16.16".to_owned(),
        version_banner: "PostgreSQL 16.16 on x86_64-pc-linux-gnu".to_owned(),
        available_extensions: vec!["btree_gin".to_owned(), "pg_trgm".to_owned()],
        column_options: vec![
            ColumnOption {
                table: "torrents".to_owned(),
                column: "name".to_owned(),
                option: "pg_attver=304646400".to_owned(),
            },
            ColumnOption {
                table: "torrents".to_owned(),
                column: "info_hash".to_owned(),
                option: "pg_attver=304646400".to_owned(),
            },
            ColumnOption {
                table: "torrents".to_owned(),
                column: "info_hash".to_owned(),
                option: "pg_attver=304646400".to_owned(),
            },
        ],
    };

    let err = check_server_snapshot(&embedded).expect_err("non-stock pg_attver must be refused");
    assert!(err.missing_extensions.is_empty());
    assert_eq!(err.non_stock_column_options.len(), 2);
    let message = err.to_string();
    assert!(message.contains(NON_STOCK_ATTVER_OPTION), "{message}");
    assert!(
        message.contains("@embedded-postgres/linux-x64"),
        "{message}"
    );
    assert!(message.contains("postgresql_16"), "{message}");
}

#[test]
fn missing_required_extensions_and_unknown_attoptions_are_rejected() {
    let missing_ext = ServerSnapshot {
        server_version: "16.6".to_owned(),
        version_banner: "PostgreSQL 16.6".to_owned(),
        available_extensions: vec!["pg_trgm".to_owned()],
        column_options: vec![ColumnOption {
            table: "torrents".to_owned(),
            column: "size".to_owned(),
            option: "custom_fork_option=1".to_owned(),
        }],
    };

    let err = check_server_snapshot(&missing_ext).expect_err("missing btree_gin must be refused");
    assert_eq!(err.missing_extensions, vec!["btree_gin".to_owned()]);
    assert_eq!(err.non_stock_column_options.len(), 1);
    assert_eq!(err.non_stock_column_options[0].key(), "custom_fork_option");
    assert!(!err.to_string().contains("@embedded-postgres"));
}

#[test]
fn stock_pg_dump_passes_and_embedded_pg_dump_is_rejected() {
    let stock_dump = "\
-- PostgreSQL database dump
-- Comment mentioning ALTER COLUMN x SET (pg_attver=1);
CREATE TABLE public.torrents (info_hash bytea NOT NULL, name text NOT NULL);
ALTER TABLE ONLY public.torrents ALTER COLUMN name SET DEFAULT '';
ALTER TABLE ONLY public.torrents ALTER COLUMN name SET NOT NULL;
ALTER TABLE ONLY public.torrents ALTER COLUMN name SET STORAGE EXTENDED;
ALTER TABLE ONLY public.torrents ALTER COLUMN name SET (n_distinct=-0.5, n_distinct_inherited=100);
";
    check_schema_dump(stock_dump).expect("stock pg_dump --schema-only must pass");

    let embedded_dump = "\
-- PostgreSQL database dump
CREATE TABLE public.torrents (info_hash bytea NOT NULL, name text NOT NULL);
ALTER TABLE ONLY public.torrents ALTER COLUMN info_hash SET (pg_attver=304646400);
ALTER TABLE ONLY public.torrents
    ALTER COLUMN \"name\" SET (n_distinct=-0.1, pg_attver=304646400);
alter table public.queue_jobs alter column payload set (PG_ATTVER=999, custom_opt=1);
";
    let err = check_schema_dump(embedded_dump)
        .expect_err("pg_dump with pg_attver must be deterministically refused");
    assert_eq!(
        err.findings,
        vec![
            SchemaDumpFinding {
                line: 3,
                option: "pg_attver".to_owned(),
                text: "ALTER TABLE ONLY public.torrents ALTER COLUMN info_hash SET (pg_attver=304646400);".to_owned(),
            },
            SchemaDumpFinding {
                line: 5,
                option: "pg_attver".to_owned(),
                text: "ALTER COLUMN \"name\" SET (n_distinct=-0.1, pg_attver=304646400);".to_owned(),
            },
            SchemaDumpFinding {
                line: 6,
                option: "pg_attver".to_owned(),
                text: "alter table public.queue_jobs alter column payload set (PG_ATTVER=999, custom_opt=1);".to_owned(),
            },
            SchemaDumpFinding {
                line: 6,
                option: "custom_opt".to_owned(),
                text: "alter table public.queue_jobs alter column payload set (PG_ATTVER=999, custom_opt=1);".to_owned(),
            },
        ]
    );
    let message = err.to_string();
    assert!(message.contains(NON_STOCK_ATTVER_OPTION), "{message}");
    assert!(
        message.contains("@embedded-postgres/linux-x64"),
        "{message}"
    );
}
