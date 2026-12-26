//! An upload has two lifetimes. Dropping the answer ends intake. The server still owns the
//! import until it has accounted for the accepted lines, also while a COMMIT is on its way.

use std::io;
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use anyhow::{ensure, Context as _};
use axum::body::Body;
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse as _, Response};
use bitmagnet_db::{admit_pg, DbConfig, PgPool};
use bitmagnet_importer::{import, Settings, Verdict, LONGEST_LINE, LONGEST_TEXT};
use bitmagnet_program::Start;
use futures::future::{BoxFuture, Shared};
use futures::{stream, FutureExt as _, StreamExt as _};
use serde_json::{json, Value};
use tokio::sync::{mpsc, oneshot};
use tokio::task::{JoinError, JoinSet};

use crate::failure::{Code, Failure};
use crate::measure::Measured;

pub(crate) const PATH: &str = "/import";
const ID: &str = "X-Import-Id";
const FROM: &str = "X-Import-From-Line";

/// There is room for the default number of refusals and the notice that follows them.
/// A separate channel always has room for the final verdict.
const PROGRESS: usize = Settings::NAMES as usize + 1;

pub(crate) fn describe(failure: Value) -> Value {
    json!({
        "post": {
            "summary": "Import torrents, one JSON object per line.",
            "parameters": [
                {"in": "header", "name": ID, "schema": {"type": "string", "maxLength": LONGEST_TEXT}},
                {"in": "header", "name": FROM, "schema": {"type": "integer", "minimum": 1, "maximum": u64::MAX}}
            ],
            "requestBody": {
                "description": "A stream of lines. The last line may end at EOF.",
                "content": {"application/x-ndjson": {"schema": {"type": "string", "x-max-line-bytes": LONGEST_LINE}}}
            },
            "responses": {
                "200": {
                    "description": "Progress followed by the verdict. Only a final import complete means success.",
                    "content": {"text/plain": {"schema": {"type": "string"}}}
                },
                "default": failure
            }
        }
    })
}

/// One value or none. No header value is repeated in an error.
fn header_value<'a>(
    headers: &'a HeaderMap,
    name: &'static str,
) -> Result<Option<&'a str>, Failure> {
    let mut values = headers.get_all(name).iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    if let (Ok(text), None) = (value.to_str(), values.next()) {
        return Ok(Some(text));
    }
    Err(Failure::invalid(
        format!("Expected one text value for `{name}`."),
        Some(name.to_owned()),
    ))
}

fn settings(headers: &HeaderMap) -> Result<Settings, Failure> {
    let id = header_value(headers, ID)?.filter(|id| !id.is_empty());
    if id.is_some_and(|id| id.len() > LONGEST_TEXT) {
        return Err(Failure::invalid(
            format!("`{ID}` may have at most {LONGEST_TEXT} bytes."),
            Some(ID.to_owned()),
        ));
    }
    let from = header_value(headers, FROM)?.unwrap_or("1");
    let from_line = from
        .parse::<u64>()
        .ok()
        .filter(|&line| line > 0 && from.bytes().all(|byte| byte.is_ascii_digit()))
        .ok_or_else(|| {
            Failure::invalid(
                format!("`{FROM}` must be a positive line number."),
                Some(FROM.to_owned()),
            )
        })?;
    Ok(Settings {
        from_line,
        show_database_errors: false,
        ..Settings::with_id(id.map(str::to_owned))
    })
}

type Notice = Shared<BoxFuture<'static, ()>>;

#[derive(Clone)]
pub(crate) struct Imports {
    pool: PgPool,
    names: u64,
    gives_up_after: u64,
    asked: Notice,
    time_is_up: Notice,
    owner: Arc<Mutex<Option<Owner>>>,
}

#[derive(Default)]
struct Owner {
    writers: JoinSet<()>,
    /// A slow reader can retain one bounded answer, even after the writer is done.
    reader: Weak<()>,
}

fn joined(result: Result<(), JoinError>) {
    if let Err(error) = result {
        tracing::error!(%error, "an import ended without its verdict");
    }
}

impl Imports {
    pub(crate) async fn start(
        start: &mut Start,
        dsn: String,
        expected: i64,
        names: u64,
        gives_up_after: u64,
    ) -> anyhow::Result<Self> {
        ensure!(
            !dsn.trim().is_empty(),
            "the import role needs a PostgreSQL address"
        );
        ensure!(
            gives_up_after > 0,
            "an import needs a chance to read its first line"
        );
        let (asked, time_is_up) = start
            .shutdown()
            .context("the import needs the program's clock")?;
        let database = DbConfig {
            dsn,
            max_connections: 1,
            ..DbConfig::default()
        };
        let pool = start.register_acquired(
            "the pool for imports",
            bitmagnet_db::connect(&database)
                .await
                .context("could not connect as the import role"),
            |pool| async move { pool.close().await },
        )?;
        admit_pg(&pool, expected)
            .await
            .context("the database for imports")?;
        let imports = Self {
            pool,
            names,
            gives_up_after,
            asked: asked.boxed().shared(),
            time_is_up: time_is_up.boxed().shared(),
            owner: Arc::new(Mutex::new(Some(Owner::default()))),
        };
        // Closers run in reverse order. Joining a writer must precede closing its pool.
        start.close_at_the_end("the imports", imports.clone().drain());
        Ok(imports)
    }

    async fn drain(self) {
        let owner = self
            .owner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(mut owner) = owner {
            while let Some(ended) = owner.writers.join_next().await {
                joined(ended);
            }
        }
    }

    pub(crate) fn begin(
        &self,
        request: axum::extract::Request,
        wait: Duration,
    ) -> Result<Reply, Failure> {
        let mut settings = settings(request.headers())?;
        (settings.names, settings.gives_up_after) = (self.names, self.gives_up_after);

        let busy = || Failure::from(bitmagnet_service::Error::Busy);
        let mut lock = self.owner.lock().unwrap_or_else(PoisonError::into_inner);
        let owner = lock.as_mut().ok_or_else(busy)?;
        while let Some(ended) = owner.writers.try_join_next() {
            joined(ended);
        }
        if !owner.writers.is_empty()
            || owner.reader.upgrade().is_some()
            || self.asked.clone().now_or_never().is_some()
        {
            return Err(busy());
        }

        let reader = Arc::new(());
        owner.reader = Arc::downgrade(&reader);
        let (progress, lines) = mpsc::channel(PROGRESS);
        let (mut answer, last) = oneshot::channel();
        let (pool, asked, time_is_up) = (
            self.pool.clone(),
            self.asked.clone(),
            self.time_is_up.clone(),
        );
        let upload = request.into_body().into_data_stream();
        owner.writers.spawn(async move {
            let pieces = stream::unfold(upload, |mut upload| async move {
                let piece = match tokio::time::timeout(wait, upload.next()).await {
                    Ok(Some(Ok(bytes))) => Ok(bytes),
                    Ok(Some(Err(_))) => Err(io::Error::other("the upload was cut off")),
                    Ok(None) => return None,
                    Err(_) => Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "no input arrived in time",
                    )),
                };
                Some((piece, upload))
            });
            let (full, too_slow) = oneshot::channel();
            let mut full = Some(full);
            let stop = async {
                tokio::select! {
                    () = asked => {},
                    () = answer.closed() => {},
                    _ = too_slow => {},
                }
            };
            // A stalled response must never hold up a save. Once the buffer fills, stop taking lines.
            let say = |line: String| {
                if progress.try_send(line).is_err() {
                    if let Some(tell) = full.take() {
                        let _ = tell.send(());
                    }
                }
            };
            let verdict = import(pieces, stop, time_is_up, settings, &pool, say).await;
            let _ = answer.send((verdict, full.is_none()));
        });
        Ok(Reply {
            lines,
            last,
            reader,
        })
    }
}

/// Dropping this drops the receiver that the writer watches, even before the first body poll.
pub(crate) struct Reply {
    lines: mpsc::Receiver<String>,
    last: oneshot::Receiver<(Verdict, bool)>,
    reader: Arc<()>,
}

impl Reply {
    pub(crate) fn respond(self, measured: Measured) -> Response {
        let Self {
            mut lines,
            last,
            reader,
        } = self;
        let progress = stream::poll_fn(move |cx| lines.poll_recv(cx))
            .map(|line| Ok::<_, io::Error>(format!("{line}\n")));
        let last = stream::once(async move {
            let (verdict, full) = last
                .await
                .map_err(|_| io::Error::other("the import did not finish"))?;
            let note = if full {
                "the answer could not keep up with the upload\n"
            } else {
                ""
            };
            drop(reader);
            measured.sent(StatusCode::OK);
            Ok(format!("{note}{verdict}\n"))
        });
        let headers = [
            (header::CONTENT_TYPE, "text/plain; charset=utf-8"),
            (header::CACHE_CONTROL, "no-store"),
            (header::CONNECTION, "close"),
        ];
        (headers, Body::from_stream(progress.chain(last))).into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;
    use axum::extract::Request;
    use axum::http::HeaderValue;

    /// No test here offers a record that needs a database.
    fn ready() -> Imports {
        Imports {
            pool: PgPool::connect_lazy("postgres://127.0.0.1:1/nobody").expect("a URL"),
            names: Settings::NAMES,
            gives_up_after: Settings::GIVES_UP_AFTER,
            asked: std::future::pending().boxed().shared(),
            time_is_up: std::future::pending().boxed().shared(),
            owner: Arc::new(Mutex::new(Some(Owner::default()))),
        }
    }

    fn upload(body: Body) -> Request {
        Request::post(PATH).body(body).expect("a request")
    }

    const WAIT: Duration = Duration::from_secs(2);

    async fn read(reply: Reply) -> String {
        let response = reply.respond(Measured::begins("/test/reads-an-import"));
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        String::from_utf8(body.to_vec()).unwrap()
    }

    #[test]
    fn one_bounded_import_id_and_a_positive_starting_line() {
        let text = "a".repeat(LONGEST_TEXT);
        let mut headers = HeaderMap::new();
        headers.insert(ID, HeaderValue::from_str(&text).unwrap());
        headers.insert(FROM, HeaderValue::from(u64::MAX));
        let chosen = settings(&headers).unwrap();
        assert_eq!(chosen.id, text);
        assert_eq!(chosen.from_line, u64::MAX);
        assert!(!chosen.show_database_errors);
        headers.insert(ID, HeaderValue::from_str(&(text + "b")).unwrap());
        assert_eq!(settings(&headers).unwrap_err().field.as_deref(), Some(ID));
        for value in ["", "0", "-1", "+1", "1.5", "1, 2", "18446744073709551616"] {
            let mut headers = HeaderMap::new();
            headers.insert(FROM, HeaderValue::from_str(value).unwrap());
            assert_eq!(settings(&headers).unwrap_err().field.as_deref(), Some(FROM));
        }
        for name in [ID, FROM] {
            let mut headers = HeaderMap::new();
            headers.append(name, HeaderValue::from_static("1"));
            headers.append(name, HeaderValue::from_static("2"));
            assert_eq!(settings(&headers).unwrap_err().field.as_deref(), Some(name));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_idle_or_broken_upload_is_incomplete_and_another_can_start() {
        let imports = ready();
        for _ in 0..2 {
            let idle = Body::from_stream(stream::pending::<io::Result<String>>());
            let reply = imports.begin(upload(idle), WAIT).unwrap();
            let text = read(reply).await;
            assert_eq!(text, "could not read: no input arrived in time\nimport incomplete: 0 saved, 0 refused, 0 unknown; go on from line 1\n");

            let broken = stream::iter([Err::<String, _>(io::Error::other("a transport detail"))]);
            let reply = imports
                .begin(upload(Body::from_stream(broken)), WAIT)
                .unwrap();
            let text = read(reply).await;
            assert_eq!(text, "could not read: the upload was cut off\nimport incomplete: 0 saved, 0 refused, 0 unknown; go on from line 1\n");
        }
        let reply = imports.begin(upload(Body::empty()), WAIT).unwrap();
        assert_eq!(read(reply).await, "import complete\n");
        imports.drain().await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_dropped_body_stops_the_writer_and_shutdown_refuses_another() {
        let imports = ready();
        let idle = Body::from_stream(stream::pending::<io::Result<String>>());
        let reply = imports.begin(upload(idle), WAIT).unwrap();
        let response = reply.respond(Measured::begins("/test/dropped-import"));
        tokio::task::yield_now().await;
        let another = || {
            imports
                .begin(upload(Body::empty()), WAIT)
                .err()
                .expect("busy")
        };
        assert_eq!(another().code, Code::Busy);
        drop(response);
        tokio::time::timeout(WAIT / 2, imports.clone().drain())
            .await
            .expect("no wait for input after a disconnect");
        assert_eq!(another().code, Code::Busy);
        let metrics = bitmagnet_common::metrics::gather_text();
        assert!(metrics
            .contains(r#"_duration_seconds_count{path="/test/dropped-import",status="gone"} 1"#));
        let mut stopping = ready();
        stopping.asked = std::future::ready(()).boxed().shared();
        assert!(matches!(
            stopping.begin(upload(Body::empty()), WAIT),
            Err(Failure {
                code: Code::Busy,
                ..
            })
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn a_completed_but_unread_answer_holds_its_place() {
        let imports = ready();
        let mut reply = imports.begin(upload(Body::empty()), WAIT).unwrap();
        let progress = tokio::time::timeout(WAIT, reply.lines.recv())
            .await
            .expect("the first writer has finished");
        assert!(progress.is_none());
        let another = imports.begin(upload(Body::empty()), WAIT);
        assert!(
            matches!(
                another,
                Err(Failure {
                    code: Code::Busy,
                    ..
                })
            ),
            "a second upload would retain another answer"
        );
        assert_eq!(read(reply).await, "import complete\n");
        let again = imports.begin(upload(Body::empty()), WAIT).unwrap();
        assert_eq!(read(again).await, "import complete\n");
        imports.drain().await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_full_progress_buffer_cuts_intake_and_preserves_the_verdict() {
        let mut imports = ready();
        imports.names = u64::MAX;
        imports.gives_up_after = u64::MAX;
        let more = "{\n".repeat(PROGRESS + 10);
        let reply = imports.begin(upload(Body::from(more)), WAIT).unwrap();
        // Keep the receiver, without ever polling it, until the writer has finished.
        tokio::time::timeout(WAIT, imports.drain())
            .await
            .expect("the writer never waits for the reader");
        let text = read(reply).await;
        assert_eq!(text.matches(" refused: ").count(), PROGRESS);
        assert!(text.ends_with(&format!(
            "the answer could not keep up with the upload\nimport incomplete: 0 saved, {} refused, 0 unknown; go on from line {}\n",
            PROGRESS+1, PROGRESS+2
        )), "the final answer must say where intake stopped");
    }

    #[tokio::test]
    async fn an_upload_is_bounded_by_line() {
        let imports = ready();
        let at_limit = " ".repeat(LONGEST_LINE);
        let mut body = (at_limit.clone() + "\n").repeat(5);
        body += &(at_limit + " \n");
        let reply = imports.begin(upload(Body::from(body)), WAIT).unwrap();
        let text = read(reply).await;
        assert_eq!(text.lines().count(), 2);
        assert!(text.starts_with("line 6 refused: "));
        assert!(text.ends_with("import incomplete: 0 saved, 1 refused, 0 unknown\n"));
        imports.drain().await;
    }
}
