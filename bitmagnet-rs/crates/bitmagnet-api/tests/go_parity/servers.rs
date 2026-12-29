//! The two real servers, on one database.

use std::fs::File;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use anyhow::{bail, ensure, Context as _, Result};
use reqwest::{Client, RequestBuilder, StatusCode};
use serde_json::{json, Value};

use crate::address::a_free_address;

use crate::recorded::{Answer, Request};

const GO: &str = "BITMAGNET_GO_SERVER";

/// What the React app selects.
const QUERY: &str = "query($input: TorrentContentSearchQueryInput!) {
  torrentContent { search(input: $input) {
    totalCount totalCountIsEstimate hasNextPage
    items {
      id infoHash title contentType seeders leechers dhtSeenCount dhtFirstSeenAt dhtLastSeenAt
      publishedAt torrent { createdAt fileExtensions filesCount magnetUri name singleFile size }
    }
    aggregations {
      contentType { value label count isEstimate }
      torrentSource { value label count isEstimate }
      torrentTag { value label count isEstimate }
      torrentFileType { value label count isEstimate }
      language { value label count isEstimate }
      genre { value label count isEstimate }
      videoResolution { value label count isEstimate }
      videoSource { value label count isEstimate }
    }
  } }
}";

pub(crate) struct Servers {
    http: Client,
    go: Server,
    rust: Server,
}

pub(crate) struct Server {
    process: Child,
    address: SocketAddr,
    /// What it writes, for the case that it fails.
    log: PathBuf,
}

impl Server {
    pub(crate) fn start(command: &mut Command, listen: &str) -> Result<Self> {
        let address = a_free_address();
        let log = format!("go_parity_{}.log", address.port());
        let log = Path::new(env!("CARGO_TARGET_TMPDIR")).join(log);
        let output = File::create(&log)?;
        let process = command
            .env(listen, address.to_string())
            .stdin(Stdio::null())
            .stdout(output.try_clone()?)
            .stderr(output)
            .spawn()
            .with_context(|| format!("start {command:?}"))?;
        Ok(Self {
            process,
            address,
            log,
        })
    }

    /// Only Go's server has it.
    fn graphql(&self) -> String {
        format!("http://{}/graphql", self.address)
    }

    pub(crate) const fn address(&self) -> SocketAddr {
        self.address
    }

    /// The most memory that it has had, in bytes.
    pub(crate) fn peak_memory(&self) -> Result<u64> {
        let status = std::fs::read_to_string(format!("/proc/{}/status", self.process.id()))?;
        let peak = status.lines().find_map(|line| line.strip_prefix("VmHWM:"));
        let peak = peak.and_then(|peak| peak.trim().strip_suffix(" kB"));
        let peak: u64 = peak.context("Linux does not say it")?.parse()?;
        Ok(peak * 1024)
    }

    /// The end of what it wrote.
    pub(crate) fn last_words(&self) -> String {
        let log = std::fs::read(&self.log).unwrap_or_default();
        let log = String::from_utf8_lossy(&log);
        let lines: Vec<_> = log.lines().collect();
        lines[lines.len().saturating_sub(20)..].join("\n")
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
        let _ = std::fs::remove_file(&self.log);
    }
}

impl Servers {
    pub(crate) const fn rust_server(&self) -> &Server {
        &self.rust
    }

    pub(crate) fn addresses(&self) -> (SocketAddr, SocketAddr) {
        (self.go.address(), self.rust.address())
    }

    /// Both work on the same database. The address for Rust can name another role.
    pub(crate) async fn start(
        for_go: &str,
        for_rust: &str,
        settings: &[(&str, String)],
        access: super::Access,
    ) -> Result<Self> {
        let go = std::env::var_os(GO)
            .with_context(|| format!("set {GO} to the output of `go build -o PATH .`"))?;
        let mut go = Command::new(go);
        go.args(["worker", "run", "--keys=http_server"])
            .env_remove("HEALTH_PEER_GRAPHQL_URLS")
            // Days begin at the same time in both.
            .env("TZ", "UTC")
            .env("POSTGRES_DSN", for_go)
            .env("TMDB_ENABLED", "false")
            // Its files are the list that is stored with a torrent, as in production.
            .env("SEARCH_FEATURES_FILE_BROWSER_FROM_BLOB", "true")
            // Each test has another database under the same name.
            .env("GORM_CACHE_CACHE_ENABLED", "false")
            .envs(settings.iter().cloned());
        let go = Server::start(&mut go, "HTTP_SERVER_LOCAL_ADDRESS")?;
        let mut rust = Command::new(env!("CARGO_BIN_EXE_bitmagnet-api"));
        rust.env("BITMAGNET_POSTGRES_DSN", for_rust)
            .env_remove("HEALTH_PEER_JSON_URLS")
            // Both statements for a page start at once, and either may answer.
            .env("SEARCH_SECOND_AFTER", "0s")
            .env("HEALTH_PEER_GRAPHQL_URLS", go.graphql())
            .env(
                "BITMAGNET_API_EXPECTED_GOOSE_VERSION",
                bitmagnet_db::NEWEST_MIGRATION.to_string(),
            )
            // Go's is empty, as nobody gives this build a tag.
            .env("BITMAGNET_VERSION", "v0-rust")
            .envs(settings.iter().cloned());
        // Only the upload cases give Rust a writer on this disposable copy.
        let imports = "BITMAGNET_API_IMPORT_POSTGRES_DSN";
        rust.env_remove(imports);
        if matches!(access, super::Access::Import) {
            rust.env(imports, for_go);
        }
        let mut servers = Self {
            http: Client::builder().timeout(Duration::from_secs(30)).build()?,
            go,
            rust: Server::start(&mut rust, "LISTEN_ADDR")?,
        };
        servers.wait().await?;
        Ok(servers)
    }

    async fn wait(&mut self) -> Result<()> {
        for _ in 0..300 {
            for server in [&mut self.go, &mut self.rust] {
                if let Some(status) = server.process.try_wait()? {
                    bail!("a server ended with {status}:\n{}", server.last_words());
                }
            }
            let input = json!({ "limit": 1 });
            if self.go(&input).await.is_ok() && self.rust(&json!({})).await.is_ok() {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let (go, rust) = (self.go.last_words(), self.rust.last_words());
        bail!("a server does not answer. Go:\n{go}\nRust:\n{rust}");
    }

    pub(crate) async fn send_to_go(&self, request: &Request) -> Result<Answer> {
        self.send(&self.go, request).await
    }

    pub(crate) async fn send_to_rust(&self, request: &Request) -> Result<Answer> {
        self.send(&self.rust, request).await
    }

    /// Sends exactly this, and keeps whatever comes back.
    async fn send(&self, server: &Server, request: &Request) -> Result<Answer> {
        let url = format!("http://{}{}", server.address, request.path);
        let mut sending = self.http.request(request.method.parse()?, url);
        if let Some(body) = &request.body {
            sending = sending.json(body);
        }
        let answer = sending.send().await?;
        let status = answer.status().as_u16();
        let text = answer.text().await?;
        let body = serde_json::from_str(&text).unwrap_or(Value::String(text));
        Ok(Answer { status, body })
    }

    /// Go's answer to a search, or its errors.
    pub(crate) async fn go(&self, input: &Value) -> Result<Result<Value, Value>> {
        let answer = self.ask_go(QUERY, json!({ "input": input })).await?;
        Ok(match answer {
            Ok(mut data) => {
                let answer = data["torrentContent"]["search"].take();
                ensure!(answer.is_object(), "no answer to {input}");
                Ok(answer)
            }
            Err(errors) => Err(errors),
        })
    }

    pub(crate) async fn rust(&self, body: &Value) -> Result<(StatusCode, Value)> {
        self.ask_rust("/api/torrents/search", body).await
    }

    /// The data that Go has for a query, or its errors.
    pub(crate) async fn ask_go(
        &self,
        query: &str,
        variables: Value,
    ) -> Result<Result<Value, Value>> {
        let request = json!({ "query": query, "variables": variables });
        let answer = self.http.post(self.go.graphql()).json(&request);
        let answer = answer.send().await?;
        let mut answer: Value = answer.json().await?;
        let errors = answer["errors"].take();
        Ok(if errors.is_null() {
            Ok(answer["data"].take())
        } else {
            Err(errors)
        })
    }

    pub(crate) async fn ask_rust(&self, path: &str, body: &Value) -> Result<(StatusCode, Value)> {
        let url = format!("http://{}{path}", self.rust.address);
        self.answer_to(path, self.http.post(url).json(body)).await
    }

    /// What the JSON API has at `path`.
    pub(crate) async fn get(&self, path: &str) -> Result<Value> {
        let url = format!("http://{}{path}", self.rust.address);
        let (status, answer) = self.answer_to(path, self.http.get(url)).await?;
        ensure!(status.is_success(), "{path}: {status} {answer}");
        Ok(answer)
    }

    async fn answer_to(&self, path: &str, request: RequestBuilder) -> Result<(StatusCode, Value)> {
        let answer = request.send().await?;
        let status = answer.status();
        let answer = answer.json().await?;
        ensure!(
            !status.is_server_error(),
            "{path}: {status} {answer}\n{}",
            self.rust.last_words()
        );
        Ok((status, answer))
    }
}
