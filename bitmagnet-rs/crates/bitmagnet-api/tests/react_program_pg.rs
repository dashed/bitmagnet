//! The API binary serves a snapshot of the built React app on its existing listener.

#[path = "../../bitmagnet-program/tests/support/mod.rs"]
mod support;

use std::fs;
use std::path::Path;

use bitmagnet_db::NEWEST_MIGRATION;
use support::{a_free_address, get, Running};

#[test]
#[ignore = "requires a migrated PostgreSQL fixture and pnpm build in webui-react"]
fn serves_the_current_build_only_with_a_directory() {
    const FOUR: &str = "torrent,torrentFiles,jobs,countJobs";
    const TAG: &str = r#"<meta name="bitmagnet-api" content="graphql" />"#;
    let dist = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../webui-react/dist")
        .canonicalize()
        .unwrap();
    let page = fs::read_to_string(dist.join("index.html")).unwrap();
    assert_eq!(page.matches(TAG).count(), 1);
    let mixed = format!("graphql json={FOUR}");
    let assets: Vec<_> = fs::read_dir(dist.join("assets"))
        .unwrap()
        .map(|entry| {
            let file = entry.unwrap();
            assert!(file.file_type().unwrap().is_file());
            file.file_name().into_string().unwrap()
        })
        .collect();
    assert!(assets.iter().any(|name| name.ends_with(".css")));
    assert!(assets.iter().filter(|name| name.ends_with(".js")).count() > 1);

    let database = std::env::var("BITMAGNET_SEARCH_TEST_DATABASE_URL").unwrap();
    let http = a_free_address();
    let start = |dir: Option<&Path>, list: Option<&str>, json: Option<bool>| {
        Running::start(env!("CARGO_BIN_EXE_bitmagnet-api"), |cmd| {
            cmd.env("BITMAGNET_POSTGRES_DSN", &database)
                .env(
                    "BITMAGNET_API_EXPECTED_GOOSE_VERSION",
                    NEWEST_MIGRATION.to_string(),
                )
                .env("LISTEN_ADDR", http.to_string())
                .env("BITMAGNET_VERSION", "react-fixture");
            if let Some(dir) = dir {
                cmd.env("BITMAGNET_API_REACT_DIR", dir);
            }
            if let Some(list) = list {
                cmd.env("WEBUI_JSON_OPERATIONS", list);
            }
            if let Some(json) = json {
                cmd.env("BITMAGNET_API_REACT_JSON", json.to_string());
            }
        })
    };

    let copy = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("react-{}", std::process::id()));
    for (mounted, list, json, choice) in [
        (false, None, None, "graphql"),
        (true, None, None, "graphql"),
        (true, Some(FOUR), None, mixed.as_str()),
        (false, Some(FOUR), None, "graphql"),
        (true, Some("json"), Some(false), "graphql json=json"),
        (true, None, Some(true), "json"),
        (true, Some(""), Some(true), "json"),
        (true, None, Some(false), "graphql"),
    ] {
        let expected = page.replace(TAG, &TAG.replace("graphql", choice));
        let snapshot = mounted && (list == Some(FOUR) || json == Some(true));
        let dir = if snapshot {
            fs::create_dir(&copy).unwrap();
            fs::create_dir(copy.join("assets")).unwrap();
            fs::write(copy.join("index.html"), &page).unwrap();
            for name in &assets {
                let file = Path::new("assets").join(name);
                fs::copy(dist.join(&file), copy.join(&file)).unwrap();
            }
            &copy
        } else {
            &dist
        };
        let mut api = start(mounted.then_some(dir.as_path()), list, json);
        api.runs_until("the API answers", || get(http, "/api/version").is_some());
        if snapshot {
            // Only our disposable copy. The compiled files stay available as the oracle.
            fs::remove_dir_all(&copy).unwrap();
        }
        let (status, version) = get(http, "/api/version").unwrap();
        assert_eq!(status, 200);
        let version: serde_json::Value = serde_json::from_str(&version).unwrap();
        assert_eq!(version["version"], "react-fixture");
        assert_eq!(get(http, "/livez").unwrap().0, 200);
        for path in [
            "/",
            "/webui",
            "/graphql",
            "/app/assets/absent.js",
            "/status",
            "/api/livez",
            "/livez/",
        ] {
            assert_eq!(get(http, path).unwrap().0, 404, "{path}");
        }
        for path in ["/app/", "/app/queue", "/app/livez"] {
            let (status, body) = get(http, path).unwrap();
            assert_eq!(
                status,
                if mounted { 200 } else { 404 },
                "mount={mounted} {path}"
            );
            if mounted {
                assert!(body == expected, "wrong React choice {choice} at {path}");
            }
        }
        for name in &assets {
            let path = format!("assets/{name}");
            let (status, body) = get(http, &format!("/app/{path}")).unwrap();
            assert_eq!(status, if mounted { 200 } else { 404 }, "{path}");
            if mounted {
                assert!(
                    body.as_bytes() == fs::read(dist.join(&path)).unwrap().as_slice(),
                    "{path}"
                );
            }
        }
        // The API owns /import with or without the app. No start here has the import role.
        let (status, reply) = support::ask(http, "POST /import", "{}").expect("an import refusal");
        assert_eq!(status, 403, "POST /import, mount={mounted}");
        let failure: serde_json::Value = serde_json::from_str(&reply).unwrap();
        assert_eq!(
            failure["error"]["code"], "read_only",
            "POST /import, mount={mounted}"
        );
        api.terminate();
        api.ends_with(0);
        assert!(get(http, "/api/version").is_none());
        assert!(get(http, "/livez").is_none());
    }

    for (dir, list, json, reason) in [
        (Some(dist.join("assets")), None, None, "React"),
        (Some(dist.clone()), Some("version,version"), None, "React"),
        (None, None, Some(true), "BITMAGNET_API_REACT_DIR"),
        (Some(dist), Some(FOUR), Some(true), "WEBUI_JSON_OPERATIONS"),
    ] {
        let said = start(dir.as_deref(), list, json).ends_with(1);
        assert!(said.contains(reason), "wrong refusal for {reason}");
        assert!(get(http, "/api/version").is_none());
        assert!(get(http, "/livez").is_none());
    }
}
