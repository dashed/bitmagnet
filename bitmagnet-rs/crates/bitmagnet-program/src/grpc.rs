//! A program that answers gRPC clients.

use std::convert::Infallible;

use anyhow::Context as _;
use axum::http::Request;
use axum::response::IntoResponse;
use bitmagnet_common::serve::Listen;
use tonic::body::Body;
use tonic::server::NamedService;
use tonic::transport::Server;
use tonic_health::server::{health_reporter, HealthReporter};
use tonic_health::ServingStatus;
use tower_service::Service;

use crate::Work;

impl Work<()> {
    /// For a program that answers gRPC clients through `service`, and says how it is through
    /// `grpc.health.v1`. After a stop it takes no new request, and those that are under way have the
    /// time to finish that other work has.
    ///
    /// Call this at the end of the start. Clients can connect from then on, so whoever only looks for
    /// an open port sees that the program is ready.
    ///
    /// # Errors
    /// Returns an error if the program can't have its address.
    pub async fn grpc<S>(service: S, listen: &Listen) -> anyhow::Result<Self>
    where
        S: Service<Request<Body>, Error = Infallible>
            + NamedService
            + Clone
            + Send
            + Sync
            + 'static,
        S::Response: IntoResponse,
        S::Future: Send + 'static,
    {
        let bound = listen.bind().await;
        let bound = bound.with_context(|| format!("could not listen on {listen:?} for gRPC"))?;
        tracing::info!(?listen, "gRPC");
        let (health, answers_for_health) = health_reporter();
        health.set_serving::<S>().await;
        let router = Server::builder()
            .add_service(answers_for_health)
            .add_service(service);
        Ok(Self::new(
            (),
            |stop| async move {
                let asked = stop.asked();
                let ends = async {
                    asked.await;
                    end_the_watches::<S>(health).await;
                };
                bound.serve(router, ends).await
            },
            |served| match served {
                Some(Ok(())) => Ok(()),
                Some(Err(error)) => anyhow::bail!("the gRPC server failed: {error}"),
                None => anyhow::bail!("a gRPC client did not have its answer in time"),
            },
        ))
    }
}

/// Whoever watches the health never ends that request, and the server would wait for it. So this
/// tells them that the program does not serve any more, and ends it.
async fn end_the_watches<S: NamedService>(mut health: HealthReporter) {
    for service in ["", S::NAME] {
        health
            .set_service_status(service, ServingStatus::NotServing)
            .await;
        health.clear_service_status(service).await;
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::future::{poll_fn, Future};
    use std::net::SocketAddr;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, LazyLock};
    use std::task::{Context, Poll};
    use std::time::Duration;

    use axum::body::Bytes;
    use axum::http::{HeaderMap, HeaderValue, Method, Request, Response, StatusCode};
    use bitmagnet_common::serve::Listen;
    use bitmagnet_common::signals::Signal;
    use hyper::body::{Body as _, Frame};
    use tokio::sync::{mpsc, Notify};
    use tonic::body::Body;
    use tonic::server::NamedService;
    use tonic::transport::Channel;
    use tower::ServiceExt as _;
    use tower_service::Service;

    use crate::address::a_free_address;
    use crate::frame::{self, Ears, Outside, Report};
    use crate::measures::Measures;
    use crate::order::WorkEnd;
    use crate::stop::{Reason, Stop, Times};
    use crate::{ImpatientRuntime, StopLimit, Work};

    /// Much longer than a test may take.
    const LONG_WAIT: Duration = Duration::from_secs(60);

    /// Size of each `DATA` frame chunk yielded by the test gRPC response body.
    const CHUNK_BYTES: usize = 64 * 1024;

    /// Upper bound on what `hyper` (via `tonic`'s HTTP/2 client) and `h2` buffer in memory without
    /// the client reading a single frame of the response body:
    /// - `hyper::proto::h2::client::DEFAULT_CONN_WINDOW` = 5 MiB (per-stream default is 2 MiB;
    ///   using the full connection window bounds any single-stream window up to it)
    /// - `h2::proto::DEFAULT_MAX_SEND_BUFFER_SIZE` = 400 KiB on the server side
    const HTTP2_CLIENT_CONN_WINDOW: usize = 5 * 1024 * 1024;
    const HTTP2_SERVER_SEND_BUFFER: usize = 400 * 1024;

    /// An answer that the gRPC server can't finish sending while the client does not read it.
    ///
    /// To guarantee that bytes are still held on the server after the handler returns, the payload
    /// must exceed every buffer along the path:
    /// 1. The server's kernel TCP send buffer limit (3rd number of `/proc/sys/net/ipv4/tcp_wmem`,
    ///    typically 4 MiB on Linux).
    /// 2. The client's kernel TCP receive buffer limit (3rd number of `/proc/sys/net/ipv4/tcp_rmem`,
    ///    typically 6 MiB, up to 32 MiB).
    /// 3. The HTTP/2 flow-control receive window buffered by `hyper`/`h2`'s client task before the
    ///    caller polls the response body (`HTTP2_CLIENT_CONN_WINDOW`, 5 MiB) and the server's own
    ///    `h2` send buffer (`HTTP2_SERVER_SEND_BUFFER`, 400 KiB).
    /// 4. Plus 1 MiB of margin so the server still has un-sent data even if every buffer above is
    ///    filled at once.
    ///
    /// With a shorter answer, HTTP/2 and the kernel could accept the entire response as soon as the
    /// handler returns, hiding a server that closes connections before clients read them.
    static LONG_PAYLOAD: LazyLock<Vec<u8>> = LazyLock::new(|| {
        let tcp_max = |name: &str| -> usize {
            let limits = std::fs::read_to_string(format!("/proc/sys/net/ipv4/{name}"));
            let limits = limits.expect("the kernel says how much it takes");
            let most = limits
                .split_whitespace()
                .next_back()
                .expect("three numbers");
            most.parse().expect("a number")
        };
        let len = tcp_max("tcp_wmem")
            + tcp_max("tcp_rmem")
            + HTTP2_CLIENT_CONN_WINDOW
            + HTTP2_SERVER_SEND_BUFFER
            + (1 << 20);
        // Non-uniform bytes so truncation, reordering, or corruption at any offset is caught.
        (0..len)
            .map(|i| ((i.wrapping_mul(31)) ^ (i >> 8) ^ (i >> 16)) as u8)
            .collect()
    });

    /// Whether the gRPC response is a single unary message or a server stream of messages.
    #[derive(Clone, Copy, Debug)]
    enum Shape {
        Unary,
        Streaming,
    }

    /// Whether the handler returns its response before the stop signal or only after it.
    #[derive(Clone, Copy, Debug)]
    enum WhenHandlerFinishes {
        BeforeStop,
        DuringStop,
    }

    struct ChannelEars(mpsc::UnboundedReceiver<Signal>);

    impl Ears for ChannelEars {
        async fn next(&mut self) -> Signal {
            match self.0.recv().await {
                Some(signal) => signal,
                None => std::future::pending().await,
            }
        }
    }

    /// Streams a valid gRPC HTTP/2 body (5-byte gRPC message frame header(s) + `LONG_PAYLOAD`
    /// bytes + trailing `grpc-status: 0`) and records whether all frames have been yielded.
    struct LongGrpcBody {
        shape: Shape,
        /// Byte offset into `LONG_PAYLOAD`.
        offset: usize,
        /// Whether the 5-byte header for a single unary message has been emitted.
        unary_header_sent: bool,
        /// Whether the final `grpc-status: 0` trailer frame has been emitted.
        trailers_sent: bool,
        all_sent: Arc<AtomicBool>,
        yielded_bytes: Arc<AtomicUsize>,
    }

    impl LongGrpcBody {
        fn new(shape: Shape, all_sent: Arc<AtomicBool>, yielded_bytes: Arc<AtomicUsize>) -> Self {
            Self {
                shape,
                offset: 0,
                unary_header_sent: false,
                trailers_sent: false,
                all_sent,
                yielded_bytes,
            }
        }

        fn grpc_prefix(len: usize) -> [u8; 5] {
            let len = u32::try_from(len).expect("fits in gRPC frame length");
            let mut prefix = [0_u8; 5];
            prefix[1..5].copy_from_slice(&len.to_be_bytes());
            prefix
        }
    }

    impl hyper::body::Body for LongGrpcBody {
        type Data = Bytes;
        type Error = tonic::Status;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
            let total = LONG_PAYLOAD.len();
            if self.offset < total {
                let end = (self.offset + CHUNK_BYTES).min(total);
                let slice = &LONG_PAYLOAD[self.offset..end];
                let mut chunk = Vec::with_capacity(slice.len() + 5);
                match self.shape {
                    Shape::Unary => {
                        if !self.unary_header_sent {
                            chunk.extend_from_slice(&Self::grpc_prefix(total));
                            self.unary_header_sent = true;
                        }
                    }
                    Shape::Streaming => {
                        chunk.extend_from_slice(&Self::grpc_prefix(slice.len()));
                    }
                }
                chunk.extend_from_slice(slice);
                self.offset = end;
                self.yielded_bytes.fetch_add(slice.len(), Ordering::Release);
                return Poll::Ready(Some(Ok(Frame::data(Bytes::from(chunk)))));
            }
            if !self.trailers_sent {
                self.trailers_sent = true;
                self.all_sent.store(true, Ordering::Release);
                let mut trailers = HeaderMap::new();
                trailers.insert("grpc-status", HeaderValue::from_static("0"));
                return Poll::Ready(Some(Ok(Frame::trailers(trailers))));
            }
            Poll::Ready(None)
        }
    }

    #[derive(Clone)]
    struct SlowGrpcService {
        shape: Shape,
        release_handler: Option<Arc<Notify>>,
        handler_entered: Arc<Notify>,
        all_sent: Arc<AtomicBool>,
        yielded_bytes: Arc<AtomicUsize>,
    }

    impl NamedService for SlowGrpcService {
        const NAME: &'static str = "test.Slow";
    }

    impl Service<Request<Body>> for SlowGrpcService {
        type Response = Response<Body>;
        type Error = Infallible;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _req: Request<Body>) -> Self::Future {
            let shape = self.shape;
            let release = self.release_handler.clone();
            let entered = Arc::clone(&self.handler_entered);
            let all_sent = Arc::clone(&self.all_sent);
            let yielded_bytes = Arc::clone(&self.yielded_bytes);
            Box::pin(async move {
                entered.notify_one();
                if let Some(release) = release {
                    release.notified().await;
                }
                let body = LongGrpcBody::new(shape, all_sent, yielded_bytes);
                let response = Response::builder()
                    .status(StatusCode::OK)
                    .header("content-type", "application/grpc")
                    .body(Body::new(body))
                    .expect("valid gRPC response");
                Ok(response)
            })
        }
    }

    struct RunningGrpcServer {
        address: SocketAddr,
        signals: mpsc::UnboundedSender<Signal>,
        done: std::sync::mpsc::Receiver<Report>,
        thread: std::thread::JoinHandle<()>,
    }

    impl RunningGrpcServer {
        /// Starts a real `Work::grpc` inside `frame::run` on its own `ImpatientRuntime` thread.
        ///
        /// Running on a dedicated `ImpatientRuntime` matches a real program: when `frame::run`
        /// returns, `ImpatientRuntime` drops and closes every open connection immediately.
        fn start(service: SlowGrpcService, stop_limit: StopLimit) -> Self {
            let address = a_free_address();
            let (signals_tx, signals_rx) = mpsc::unbounded_channel();
            let (ready_tx, ready_rx) = std::sync::mpsc::channel::<()>();
            let (done_tx, done_rx) = std::sync::mpsc::channel::<Report>();

            let thread = std::thread::spawn(move || {
                let runtime = ImpatientRuntime::new().expect("tokio runtime");
                let report = runtime.get().block_on(async move {
                    let outside = Outside {
                        name: "grpc-test",
                        signals: ChannelEars(signals_rx),
                        http: None,
                        metrics: None,
                        measures: Measures::default(),
                    };
                    let stop = Stop::new(Times::new(LONG_WAIT, stop_limit));
                    let listen = Listen::Tcp(address);
                    frame::run(stop, outside, async move |_start| {
                        let work = Work::grpc(service, &listen).await?;
                        let _ = ready_tx.send(());
                        Ok(work)
                    })
                    .await
                });
                // Drop `ImpatientRuntime` BEFORE notifying `done_tx`, matching real process exit.
                drop(runtime);
                let _ = done_tx.send(report);
            });

            ready_rx
                .recv_timeout(LONG_WAIT)
                .expect("gRPC server bound and started");

            Self {
                address,
                signals: signals_tx,
                done: done_rx,
                thread,
            }
        }

        fn stop(&self) {
            self.signals
                .send(Signal::Terminate)
                .expect("signal channel open");
        }

        fn finish(self) -> Report {
            let report = self
                .done
                .recv_timeout(LONG_WAIT)
                .expect("gRPC server finished");
            self.thread.join().expect("server thread joined");
            report
        }
    }

    async fn send_grpc_request(address: SocketAddr) -> Response<Body> {
        let uri = format!("http://{address}");
        let channel = Channel::from_shared(uri)
            .expect("valid URI")
            .connect()
            .await
            .expect("connected to gRPC server");
        let request = Request::builder()
            .method(Method::POST)
            .uri("/test.Slow/Answer")
            .header("content-type", "application/grpc")
            .header("te", "trailers")
            .body(Body::new(axum::body::Body::from(Bytes::from_static(&[
                0, 0, 0, 0, 0,
            ]))))
            .expect("valid gRPC request");
        let response = channel
            .oneshot(request)
            .await
            .expect("received gRPC response headers");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get("content-type")
                .and_then(|value| value.to_str().ok()),
            Some("application/grpc")
        );
        response
    }

    /// Reads the whole gRPC body, decoding all 5-byte gRPC message frames and the final
    /// `grpc-status` trailer.
    async fn read_whole_grpc_body(mut body: Body) -> Result<(Vec<u8>, Option<String>), String> {
        let mut wire = Vec::with_capacity(LONG_PAYLOAD.len() + 1024);
        let mut grpc_status = None;
        while let Some(frame) = poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await {
            let frame = frame
                .map_err(|error| format!("stream error after {} bytes: {error}", wire.len()))?;
            match frame.into_data() {
                Ok(data) => wire.extend_from_slice(&data),
                Err(frame) => {
                    if let Ok(trailers) = frame.into_trailers() {
                        grpc_status = trailers
                            .get("grpc-status")
                            .and_then(|value| value.to_str().ok())
                            .map(ToOwned::to_owned);
                    }
                }
            }
        }
        // Decode all 5-byte length-prefixed gRPC messages back into the raw payload.
        let mut payload = Vec::with_capacity(LONG_PAYLOAD.len());
        let mut pos = 0;
        while pos < wire.len() {
            if pos + 5 > wire.len() {
                return Err(format!(
                    "truncated gRPC frame header at offset {pos} of {}",
                    wire.len()
                ));
            }
            assert_eq!(wire[pos], 0, "uncompressed gRPC frame");
            let msg_len = u32::from_be_bytes(wire[pos + 1..pos + 5].try_into().unwrap()) as usize;
            pos += 5;
            if pos + msg_len > wire.len() {
                return Err(format!(
                    "truncated gRPC message: needed {msg_len} bytes, only {} left",
                    wire.len() - pos
                ));
            }
            payload.extend_from_slice(&wire[pos..pos + msg_len]);
            pos += msg_len;
        }
        Ok((payload, grpc_status))
    }

    /// A client has asked, the handler finishes either before or during the stop, and the client
    /// reads only after the stop has begun. The client gets every byte and the program ends well.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_grpc_client_that_reads_after_the_stop_gets_its_whole_answer() {
        for shape in [Shape::Unary, Shape::Streaming] {
            for when in [
                WhenHandlerFinishes::BeforeStop,
                WhenHandlerFinishes::DuringStop,
            ] {
                let release_handler = matches!(when, WhenHandlerFinishes::DuringStop)
                    .then(|| Arc::new(Notify::new()));
                let handler_entered = Arc::new(Notify::new());
                let all_sent = Arc::new(AtomicBool::new(false));
                let yielded_bytes = Arc::new(AtomicUsize::new(0));
                let service = SlowGrpcService {
                    shape,
                    release_handler: release_handler.clone(),
                    handler_entered: Arc::clone(&handler_entered),
                    all_sent: Arc::clone(&all_sent),
                    yielded_bytes: Arc::clone(&yielded_bytes),
                };
                let server = RunningGrpcServer::start(service, StopLimit::Whole(LONG_WAIT));

                let response = match when {
                    WhenHandlerFinishes::BeforeStop => {
                        let response = send_grpc_request(server.address).await;
                        server.stop();
                        response
                    }
                    WhenHandlerFinishes::DuringStop => {
                        let address = server.address;
                        let ask = tokio::spawn(async move { send_grpc_request(address).await });
                        handler_entered.notified().await;
                        server.stop();
                        release_handler.unwrap().notify_one();
                        ask.await.expect("client received headers")
                    }
                };

                // Give a faulty server that closes as soon as the handler is done time to exit and
                // tear down its runtime before the client reads.
                tokio::time::sleep(Duration::from_millis(150)).await;

                let server_exited_before_client_read = server.done.try_recv().ok();
                let sent_before_read = all_sent.load(Ordering::Acquire);
                assert!(
                    !sent_before_read,
                    "{shape:?}/{when:?}: payload ({} bytes) must exceed HTTP/2 + kernel buffers, \
                     yet all bytes were sent before the client read",
                    LONG_PAYLOAD.len()
                );

                // Even if the server already exited early, read what arrived so the failure shows
                // both that the server did not wait and that the client lost the end of its answer.
                let received = read_whole_grpc_body(response.into_body()).await;
                let (payload, status) = received.unwrap_or_else(|error| {
                    panic!(
                        "{shape:?}/{when:?}: client did not get its whole gRPC answer: {error} \
                         (server exited before read: {})",
                        server_exited_before_client_read.is_some()
                    )
                });
                assert_eq!(
                    payload.len(),
                    LONG_PAYLOAD.len(),
                    "{shape:?}/{when:?}: wrong answer length"
                );
                assert!(
                    payload == *LONG_PAYLOAD,
                    "{shape:?}/{when:?}: answer bytes differed"
                );
                assert_eq!(
                    status.as_deref(),
                    Some("0"),
                    "{shape:?}/{when:?}: missing grpc-status: 0 trailer"
                );
                assert!(
                    server_exited_before_client_read.is_none(),
                    "{shape:?}/{when:?}: server ended before the client read its whole answer"
                );

                let report = server.finish();
                assert!(
                    report.is_clean(),
                    "{shape:?}/{when:?}: expected clean stop, got {report:?}"
                );
                assert_eq!(report.reason, Reason::Signal(Signal::Terminate));
                assert!(matches!(report.work, WorkEnd::Ended), "{report:?}");
                assert!(report.judged.is_ok(), "{report:?}");
                assert!(all_sent.load(Ordering::Acquire));
            }
        }
    }

    /// A client that has asked (and whose handler is done) does not read until the stop time is up.
    /// The program ends within its limit, does not report a clean end, and names the lost gRPC
    /// client.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_grpc_client_that_does_not_read_in_time_makes_the_end_unclean() {
        let handler_entered = Arc::new(Notify::new());
        let all_sent = Arc::new(AtomicBool::new(false));
        let yielded_bytes = Arc::new(AtomicUsize::new(0));
        let service = SlowGrpcService {
            shape: Shape::Unary,
            release_handler: None,
            handler_entered,
            all_sent: Arc::clone(&all_sent),
            yielded_bytes,
        };
        let stop_limit = StopLimit::Whole(Duration::from_secs(1));
        let server = RunningGrpcServer::start(service, stop_limit);

        let response = send_grpc_request(server.address).await;
        server.stop();

        // Do not read the body until the server's stop time has run out and the frame has ended.
        let report = tokio::task::spawn_blocking(move || server.finish())
            .await
            .expect("server finished");

        assert!(
            !report.is_clean(),
            "a cut gRPC client must not be reported as clean: {report:?}"
        );
        assert!(matches!(report.work, WorkEnd::Dropped), "{report:?}");
        let error = report
            .judged
            .expect_err("judge must report the cut gRPC client");
        assert!(
            error
                .to_string()
                .contains("a gRPC client did not have its answer in time"),
            "unexpected judge error: {error:#}"
        );
        assert!(
            !all_sent.load(Ordering::Acquire),
            "server should not have finished sending {} bytes without the client reading",
            LONG_PAYLOAD.len()
        );

        // Now that the server has ended and closed its runtime, the client cannot get a complete
        // answer.
        let complete = matches!(
            read_whole_grpc_body(response.into_body()).await,
            Ok((payload, Some(status))) if payload == *LONG_PAYLOAD && status == "0"
        );
        assert!(!complete, "a cut gRPC client must not get the whole answer");
    }
}
