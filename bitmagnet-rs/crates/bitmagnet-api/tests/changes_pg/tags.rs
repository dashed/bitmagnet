//! Which changes from Go have a scoped JSON equivalent, and which inputs the API refuses.

use std::collections::BTreeSet;

use anyhow::Result;
use axum::http::StatusCode;
use serde::Deserialize;
use serde_json::{json, Value};

use super::{requests_of_the_web_app, with_a_copy, with_a_database, World};

const PATH: &str = "/api/torrents/tags";
const CASES: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../testdata/parity/graphql-torrent-tag-mutations/corpus.jsonl"
));

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Case {
    id: String,
    operation: String,
    #[serde(default)]
    info_hashes: Vec<String>,
    #[serde(default)]
    tag_names: Vec<String>,
    error_contains: Option<String>,
    expected: Value,
}

impl Case {
    /// The original filters, changing just the names of the operations.
    fn request(&self) -> Value {
        let change = match self.operation.as_str() {
            "put" => "add",
            "delete" => "remove",
            "set" => "set",
            other => panic!("unknown operation {other}"),
        };
        json!({"infoHashes": self.info_hashes, "change": {(change): self.tag_names}})
    }

    /// The same intent with distinct inputs and an explicit selection. Only a scoped set can
    /// clear all tags. The app cannot delete a tag globally.
    fn scoped(&self) -> Option<(Value, u32)> {
        let (change, count) = match (self.id.as_str(), self.error_contains.is_some()) {
            ("put-deduplicates-hashes-and-tags", false) => ("add", 2),
            (
                "set-replaces-and-deduplicates"
                | "set-empty-tags-clears-selected-hashes"
                | "delete-hash-filter-only",
                false,
            ) => ("set", 1),
            ("delete-intersects-hash-and-tag-filters", false) => ("remove", 1),
            ("put-invalid-kebab-case-rolls-back" | "put-overlength-name-rolls-back", true)
            | (
                "put-empty-hashes-skips-validation"
                | "put-empty-tags-is-noop"
                | "set-empty-hashes-skips-validation"
                | "delete-without-filters-is-noop"
                | "delete-tag-filter-only"
                | "delete-invalid-tag-filter-is-permitted",
                false,
            ) => return None,
            _ => panic!("unreviewed case {}", self.id),
        };
        let hashes: BTreeSet<_> = self
            .info_hashes
            .iter()
            .map(|hash| hash.strip_prefix("0x").unwrap_or(hash))
            .collect();
        let tags: BTreeSet<_> = self.tag_names.iter().collect();
        Some((
            json!({"infoHashes": hashes, "change": {(change): tags}}),
            count,
        ))
    }
}

async fn rows(world: &World) -> Value {
    sqlx::query_scalar(
        "SELECT coalesce(jsonb_agg(jsonb_build_object('infoHash', encode(info_hash, 'hex'), \
         'name', name) ORDER BY info_hash, name), '[]'::jsonb) FROM torrent_tags",
    )
    .fetch_one(&world.admin)
    .await
    .expect("all committed tags")
}

#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_PROCESSOR_TEST_DATABASE_URL)"]
async fn the_scoped_tag_changes_match_go() -> Result<()> {
    let cases: Vec<Case> = CASES
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<_, _>>()?;
    // The no-op in the Go corpus gives the whole initial table.
    let before = &cases
        .iter()
        .find(|case| case.id == "put-empty-tags-is-noop")
        .expect("the initial tags")
        .expected;
    with_a_copy("api_tag_cases", async |role, admin| {
        let world = World::open(role, admin).await?;
        world.sql("TRUNCATE torrents CASCADE").await;
        sqlx::query(
            "INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at) \
             SELECT DISTINCT decode(item->>'infoHash', 'hex'), 'tagged', 1, false, now(), now() \
             FROM jsonb_array_elements($1::jsonb) item",
        )
        .bind(before)
        .execute(&world.admin)
        .await?;
        let mut seen = BTreeSet::new();
        let (mut refused, mut accepted) = (0, 0);
        for case in &cases {
            assert!(seen.insert(&case.id), "repeated case {}", case.id);
            world.sql("TRUNCATE torrent_tags").await;
            sqlx::query(
                "INSERT INTO torrent_tags (info_hash, name, created_at, updated_at) \
                 SELECT decode(item->>'infoHash', 'hex'), item->>'name', now(), now() \
                 FROM jsonb_array_elements($1::jsonb) item",
            )
            .bind(before)
            .execute(&world.admin)
            .await?;
            assert_eq!(rows(&world).await, *before);

            let raw = case.request();
            let scoped = case.scoped();
            if scoped.as_ref().is_none_or(|(request, _)| request != &raw) {
                let (status, reply) = world.ask(PATH, &raw).await;
                assert_eq!(status, StatusCode::BAD_REQUEST, "{}", case.id);
                assert_eq!(reply["error"]["code"], "invalid_request");
                assert_eq!(reply["error"]["temporary"], false);
                assert_eq!(rows(&world).await, *before, "{}", case.id);
                refused += 1;
            }
            if let Some((request, count)) = scoped {
                for changed in [count, 0] {
                    let answer = world.done(PATH, &request).await;
                    assert_eq!(answer, json!({"changed": changed}), "{}", case.id);
                    assert_eq!(rows(&world).await, case.expected, "{}", case.id);
                }
                accepted += 1;
            } else {
                assert_eq!(
                    case.expected != *before,
                    case.id == "delete-tag-filter-only"
                );
            }
        }
        assert_eq!((seen.len(), refused, accepted), (13, 11, 5));
        Ok(())
    })
    .await
}

#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_PROCESSOR_TEST_DATABASE_URL)"]
async fn a_refused_replacement_keeps_the_old_tags() -> Result<()> {
    with_a_database("api_tag_rollback", async |world| {
        let mut requests = requests_of_the_web_app()
            .into_iter()
            .filter(|(_, path, _)| path == PATH)
            .map(|(_, _, body)| body);
        world.done(PATH, &requests.next().expect("add")).await;
        world.done(PATH, &requests.next().expect("remove")).await;
        let set = requests.next().expect("replace");
        assert!(requests.next().is_none());
        let before = world.tags().await;
        assert_eq!(before, ["1 good", "2 good"]);

        world
            .sql(
                "CREATE FUNCTION refuse_tag() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN RAISE EXCEPTION 'tag refused'; END $$; \
             CREATE CONSTRAINT TRIGGER refuse_tag AFTER INSERT ON torrent_tags \
             DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION refuse_tag()",
            )
            .await;
        let (status, reply) = world.ask(PATH, &set).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(reply["error"]["code"], "unavailable");
        assert_eq!(reply["error"]["temporary"], true);
        assert!(reply.get("changed").is_none());
        assert_eq!(world.tags().await, before);

        world.sql("DROP TRIGGER refuse_tag ON torrent_tags").await;
        for changed in [1, 0] {
            assert_eq!(world.done(PATH, &set).await, json!({"changed": changed}));
            assert_eq!(world.tags().await, ["1 good", "2 new"]);
        }
    })
    .await
}
