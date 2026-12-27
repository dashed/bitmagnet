//! The Torznab feed: Go and Rust answer the same request with the same bytes.
//!
//! Both servers read one database, with torrents that [`store`] makes. Ephyra generates the
//! requests, and each goes to the real Go server and to the Rust router over HTTP. The status, the
//! content type and the body must be the same. [`Answer::allows`] and [`files`] have the exceptions.
//!
//! Needs the Go oracle and a PostgreSQL server, where Go creates the database:
//!
//! ```sh
//! go test -tags integration -c -o /tmp/feedoracle ./internal/torznab
//! BITMAGNET_FEED_ORACLE=/tmp/feedoracle POSTGRES_DSN=postgres://... \
//!   cargo test -p bitmagnet-live-parity --test feed_parity -- --ignored
//! ```

mod files;
mod request;
mod store;

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::io::{Read as _, Write as _};
use std::net::TcpStream;
use std::time::Duration;

use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, run, Refusal, Seen};
use bitmagnet_live_parity::oracle::GoProcess;
use bitmagnet_torznab::{pg_router, Config as FeedConfig, Profile, SearchLimits};
use serde_json::json;
use sqlx::postgres::PgPoolOptions;
use tokio::runtime::Runtime;

use files::{without_differences, FilesOf};
use request::{has_a_broken_path, has_an_id_that_is_no_text, request, target, Request};
use store::ODD_CODEC;

/// What an answer must be equal in.
#[derive(Debug, PartialEq, Eq)]
struct Answer {
    status: String,
    content_type: Option<String>,
    body: Vec<u8>,
}

impl Answer {
    fn page(&self) -> Option<Vec<files::Row<'_>>> {
        if self.status != "200" {
            return None;
        }
        files::page(std::str::from_utf8(&self.body).ok()?)
    }

    fn failed(&self) -> bool {
        self.status == "500" && self.body.starts_with(b"failed to search: ")
    }

    /// Whether this is what Go may answer where Rust answers `rust`.
    fn allows(&self, rust: &Self, target: &str) -> bool {
        if self.failed() && rust.failed() {
            // Each language's driver has its own words for an error of the database.
            return self.content_type == rust.content_type;
        }
        if self.failed()
            && String::from_utf8_lossy(&self.body).contains("is not a valid VideoCodec")
        {
            // Go fails for a codec that it does not know. Rust passes the name on.
            let codec = format!("<torznab:attr name=\"video\" value=\"{ODD_CODEC}\"");
            return rust.status == "200" && String::from_utf8_lossy(&rust.body).contains(&codec);
        }
        if self.status == "400" && has_a_broken_path(target) {
            // Go's HTTP server refuses it before the feed sees it. To Rust it is no profile.
            return rust.status == "404" && rust.body.starts_with(b"profile not found: ");
        }
        if self.failed() && has_an_id_that_is_no_text(target) {
            // Go asks PostgreSQL for the bytes, which refuses them. No torrent has such an id.
            let text = String::from_utf8_lossy(&rust.body);
            return rust.status == "200" && text.contains("<channel>") && !text.contains("<item>");
        }
        self == rust
    }
}

struct Servers {
    /// Serves until it is dropped.
    _runtime: Runtime,
    _go: GoProcess,
    go: String,
    rust: String,
    files_of: FilesOf,
}

fn profiles() -> Vec<Profile> {
    let profile = |id: &str| Profile {
        id: id.to_owned(),
        ..Profile::default()
    };
    vec![
        Profile {
            title: "Small <&\"'>".to_owned(),
            default_limit: 3,
            max_limit: 7,
            ..profile("Small")
        },
        Profile {
            disable_order_by_relevance: true,
            default_limit: 5,
            ..profile("dated")
        },
        Profile {
            tags: vec!["kept".to_owned(), "other".to_owned()],
            ..profile("tagged")
        },
    ]
}

impl Servers {
    fn start() -> Self {
        assert!(
            std::env::var_os("POSTGRES_DSN").is_some(),
            "POSTGRES_DSN must name a PostgreSQL server, or Go skips its test"
        );
        let config = FeedConfig {
            profiles: profiles(),
        };
        let for_go: Vec<_> = (config.profiles.iter())
            .map(|profile| {
                json!({
                    "ID": profile.id,
                    "Title": profile.title,
                    "DisableOrderByRelevance": profile.disable_order_by_relevance,
                    "DefaultLimit": profile.default_limit,
                    "MaxLimit": profile.max_limit,
                    "Tags": profile.tags,
                })
            })
            .collect();
        let mut go = GoProcess::start(
            "BITMAGNET_FEED_ORACLE",
            "-tags integration ./internal/torznab",
            "TestFeedOracle",
            ("BITMAGNET_FEED_ORACLE_PROFILES", &json!(for_go).to_string()),
        )
        .expect("start the Go oracle");
        let started: BTreeMap<String, String> = go.read().expect("a database and an address");
        let runtime = Runtime::new().expect("a runtime");
        let (rust, files_of) = runtime.block_on(async {
            let pool = PgPoolOptions::new()
                .max_connections(4)
                .connect(&started["database"])
                .await
                .expect("connect to the database");
            let files_of = store::seed(&pool).await;
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await;
            let listener = listener.expect("a free port");
            let address = listener.local_addr().expect("an address").to_string();
            let limits = SearchLimits::within(Duration::from_secs(60));
            let router = pg_router(config.merge_defaults(), pool, limits);
            tokio::spawn(async { axum::serve(listener, router).await });
            (address, files_of)
        });
        Self {
            _runtime: runtime,
            _go: go,
            go: started["server"].replace("http://", ""),
            rust,
            files_of,
        }
    }

    fn ask(&self, target: &str) -> (Answer, Answer) {
        let mut go = get(&self.go, target);
        if go.status == "301" {
            // Go sends `/torznab` to `/torznab/`, and Rust answers at once. The client sees the same.
            let there = target.replacen("/torznab", "/torznab/", 1);
            assert!(!target.starts_with("/torznab/"), "{target}: a redirect");
            go = get(&self.go, &there);
        }
        (go, get(&self.rust, target))
    }
}

/// Sends `target` as it is, also if no client library would.
fn get(address: &str, target: &str) -> Answer {
    let mut stream = TcpStream::connect(address).expect("connect to a server");
    write!(
        stream,
        "GET {target} HTTP/1.0\r\nHost: feed\r\nConnection: close\r\n\r\n"
    )
    .expect("send a request");
    let mut reply = Vec::new();
    stream.read_to_end(&mut reply).expect("read an answer");
    let end = reply.windows(4).position(|window| window == b"\r\n\r\n");
    let end = end.unwrap_or_else(|| panic!("{target}: no whole answer"));
    let head = String::from_utf8_lossy(&reply[..end]).into_owned();
    let mut lines = head.lines();
    let status = lines.next().and_then(|line| line.split(' ').nth(1));
    Answer {
        status: status.expect("a status").to_owned(),
        content_type: lines
            .filter_map(|line| line.split_once(": "))
            .find(|(name, _)| name.eq_ignore_ascii_case("content-type"))
            .map(|(_, value)| value.to_owned()),
        body: reply[end + 4..].to_vec(),
    }
}

/// Diagnose changes in membership and order independently of text escaping and file counts.
/// The ordinary byte comparison of these answers still follows.
fn check_pages([page, second, untyped]: &[(Answer, Answer); 3]) {
    let (go, rust) = page;
    let first = go.page().expect("Go's first page");
    let ours = rust.page().expect("Rust's first page");
    assert_eq!(first.len(), 100);
    // The newest date in this fixture is a whole second. Its group fits on one page.
    let date = first[0].date;
    let mut tied: Vec<_> = first.iter().take_while(|row| row.date == date).collect();
    let mut returned: Vec<_> = ours.iter().take_while(|row| row.date == date).collect();
    assert!((2..100).contains(&tied.len()));
    if tied != returned {
        tied.sort_unstable();
        returned.sort_unstable();
        if tied == returned {
            panic!("Rust reordered the same torrents on the newest date");
        }
    }

    let (go, rust) = second;
    let next = go.page().expect("Go's second page");
    assert_eq!(next.len(), 100);
    assert!(first != next);
    if ours == first && rust.page().expect("Rust's second page") == ours {
        panic!("Rust repeated the entire first page for {SECOND}");
    }

    let (go, rust) = untyped;
    let unknown = go.page().expect("Go's Other category");
    assert_eq!(unknown.len(), 5);
    assert!(unknown.iter().all(|row| row.category == "8000"));
    if !ours.is_empty() && rust.page().expect("Rust's Other category").is_empty() {
        panic!("Rust dropped every untyped torrent for {UNTYPED}");
    }
}

/// A generated request can have several cat parameters. Remove just the last one, keeping
/// the profile, function and pagination. The ordered rows must agree again without it.
fn ignored_category(
    servers: &Servers,
    target: &str,
    go: &Answer,
    rust: &Answer,
) -> Option<&'static str> {
    let (earlier, last) = target.rsplit_once("&cat=")?;
    if !earlier.contains("&cat=") {
        return None;
    }
    let rest = last.find('&').map_or("", |start| &last[start..]);
    let (without_go, without_rust) = servers.ask(&format!("{earlier}{rest}"));
    let reduced = without_go.page()?;
    (go.page()? != reduced && rust.page()? == reduced && without_rust.page()? == reduced)
        .then_some("an extra cat parameter changes only the Go page")
}

/// What the answers to `target` are, if they may be these.
fn judge(target: &str, servers: &Servers, go: Answer, rust: Answer) -> Result<Seen, Refusal> {
    let mut seen = describe(&rust);
    let texts = (
        std::str::from_utf8(&go.body),
        std::str::from_utf8(&rust.body),
    );
    let (go, rust) = match texts {
        (Ok(of_go), Ok(of_rust)) if go.status == "200" && rust.status == "200" => {
            let compared = without_differences(of_go, of_rust, &servers.files_of, &mut seen);
            let (of_go, of_rust) = compared.map_err(|refusal| refusal.with(target))?;
            let with = |answer: Answer, body: String| Answer {
                body: body.into_bytes(),
                ..answer
            };
            (with(go, of_go), with(rust, of_rust))
        }
        _ => (go, rust),
    };
    if go.allows(&rust, target) {
        return Ok(seen);
    }
    let reason = if go.status != rust.status {
        format!("Go answers {}, and Rust {}", go.status, rust.status)
    } else if go.content_type != rust.content_type {
        "another content type".to_owned()
    } else if let Some(reason) = ignored_category(servers, target, &go, &rust) {
        reason.to_owned()
    } else {
        let items = |answer: &Answer| {
            String::from_utf8_lossy(&answer.body)
                .matches("<item>")
                .count()
        };
        match items(&rust).cmp(&items(&go)) {
            Ordering::Less => "Rust leaves an item out",
            Ordering::Greater => "Rust has one item more",
            Ordering::Equal => "another text",
        }
        .to_owned()
    };
    Err(Refusal::new(
        reason,
        format!("{target}{}", difference(&go, &rust)),
    ))
}

/// Both answers from where they part.
fn difference(go: &Answer, rust: &Answer) -> String {
    let same = (go.body.iter().zip(&rust.body))
        .take_while(|(go, rust)| go == rust)
        .count();
    let around = |body: &[u8]| {
        let from = same.saturating_sub(60);
        let to = (same + 200).min(body.len());
        String::from_utf8_lossy(&body[from..to]).into_owned()
    };
    let side = |answer: &Answer| {
        format!(
            "{} {:?}, {} bytes: {:?}",
            answer.status,
            answer.content_type,
            answer.body.len(),
            around(&answer.body)
        )
    };
    format!("\n  go:   {}\n  rust: {}", side(go), side(rust))
}

fn describe(rust: &Answer) -> Seen {
    let text = String::from_utf8_lossy(&rust.body);
    let items = text.matches("<item>").count();
    let mut seen = Seen::nothing();
    seen.mark(items > 1, "several torrents");
    seen.mark(items == 1, "one torrent");
    seen.mark(
        rust.status == "200" && text.contains("<channel>") && items == 0,
        "no torrent",
    );
    seen.mark(items > 0 && !text.contains("offset=\"0\""), "a later page");
    seen.mark(text.contains("<error"), "an error of the protocol");
    seen.mark(text.contains("<caps"), "capabilities");
    seen.mark(rust.status == "404", "no such profile");
    seen.mark(rust.failed(), "a failed search");
    seen
}

const REACHED: &[&str] = &[
    "several torrents",
    "one torrent",
    "no torrent",
    "a later page",
    "an error of the protocol",
    "capabilities",
    "no such profile",
    "another number of files than the list has",
];

const FIRST: &str = "/torznab/api?t=search&limit=100";
const SECOND: &str = "/torznab/api?t=search&limit=100&offset=100";
const UNTYPED: &str = "/torznab/api?t=search&cat=8000&limit=5";

/// Fixed requests, including the smallest ones that Go and Rust once answered differently.
const DIFFERED: &[&str] = &[
    // Rust knew the path only with its slash.
    "/torznab?t=caps",
    "/torznab?t=search&limit=5",
    // Go fails, and Rust shows the torrent.
    "/torznab/api?t=search&q=oddcodec",
    "/torznab/%zz/api?t=caps",
    // Rust kept 32 bits of an offset, and an empty feed was the answer to a negative one.
    "/torznab/api?t=search&offset=-1",
    "/torznab/api?t=search&offset=-9223372036854775808",
    "/torznab/api?t=search&offset=4294967297",
    // Rust left the condition out, and answered with every torrent.
    "/torznab/api?t=tvsearch&season=2147483648",
    "/torznab/api?t=tvsearch&season=-2147483649",
    "/torznab/api?t=tvsearch&season=1&ep=2147483648",
    // Go reads no pair with a broken escape or a semicolon.
    "/torznab/api?t=search&q=%zz",
    "/torznab/api?t=search&q=nebula%",
    "/torznab/api?t=search&q=nebula;x",
    // A profile whose name needs escaping was not found. This one is ſmall.
    "/torznab/sm%61ll/api?t=caps",
    "/torznab/%C5%BFmall?t=caps",
    // Rust found nothing for a text without a word. Go leaves it out, and still orders by relevance.
    "/torznab/api?t=search&q=*",
    "/torznab/api?t=search&q=%22%22&limit=3&offset=2",
    "/torznab/dated?t=search&q=!",
];

#[test]
#[ignore = "needs BITMAGNET_FEED_ORACLE and POSTGRES_DSN"]
fn go_and_rust_answer_the_same() {
    let servers = Servers::start();
    // The full pages also have names whose control characters once broke the XML.
    let pages = [FIRST, SECOND, UNTYPED];
    let answers = pages.map(|target| servers.ask(target));
    check_pages(&answers);
    let fixed = DIFFERED.iter().map(|&target| (target, servers.ask(target)));
    for (target, (go, rust)) in fixed.chain(pages.into_iter().zip(answers)) {
        if let Err(refusal) = judge(target, &servers, go, rust) {
            panic!("{refusal}");
        }
    }
    let config = Config::default()
        .name("feed_parity")
        .seed(20_261_224)
        .tests(5_000)
        .no_regressions();
    let report = run(&config, request(), |request: Request| {
        let target = target(&request);
        let (go, rust) = servers.ask(&target);
        judge(&target, &servers, go, rust)
    });
    let one_percent = report.tests.div_ceil(100);
    assert_seen(&report, REACHED.iter().map(|label| (label, one_percent)));
}
