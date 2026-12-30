//! Minimal PostgreSQL wire proxy that drops the connection around `COMMIT`.
//!
//! Used by GraphQL mutation PostgreSQL tests to exercise both durable outcomes
//! (rolled back before commit and committed after commit) when the client never
//! receives PostgreSQL's reply to `COMMIT`.

use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;

use sqlx::postgres::PgConnectOptions;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};

/// PostgreSQL v3 simple-query message sent by `sqlx::raw_sql("COMMIT")`.
const COMMIT_QUERY: &[u8] = b"Q\0\0\0\x0bCOMMIT\0";
/// PostgreSQL v3 `CommandComplete` payload returned when `COMMIT` succeeds.
const COMMIT_COMPLETE: &[u8] = b"COMMIT\0";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum CommitFault {
    Pass = 0,
    /// Close both sockets when `COMMIT` arrives from the client, before PostgreSQL sees it.
    DropBeforeCommit = 1,
    /// Forward `COMMIT` to PostgreSQL, wait until PostgreSQL sends `COMMIT` completion,
    /// then drop the client socket without forwarding the reply.
    DropAfterCommit = 2,
}

pub(crate) struct CommitProxy {
    fault: AtomicU8,
}

impl CommitProxy {
    pub(crate) async fn start(options: PgConnectOptions) -> (Arc<Self>, PgConnectOptions) {
        let server = (options.get_host().to_owned(), options.get_port());
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind commit proxy");
        let port = listener.local_addr().expect("commit proxy addr").port();
        let proxy = Arc::new(Self {
            fault: AtomicU8::new(CommitFault::Pass as u8),
        });
        let accepting = Arc::clone(&proxy);
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let server = TcpStream::connect(server.clone())
                    .await
                    .expect("connect commit proxy to postgres");
                let proxy = Arc::clone(&accepting);
                tokio::spawn(async move {
                    proxy.bridge(client, server).await;
                });
            }
        });
        (proxy, options.host("127.0.0.1").port(port))
    }

    pub(crate) fn set_fault(&self, fault: CommitFault) {
        self.fault.store(fault as u8, Ordering::SeqCst);
    }

    async fn bridge(&self, client: TcpStream, server: TcpStream) {
        let (mut c_read, mut c_write) = client.into_split();
        let (mut s_read, mut s_write) = server.into_split();
        let (drop_reply_tx, mut drop_reply_rx) = tokio::sync::oneshot::channel::<()>();
        let mut drop_reply_tx = Some(drop_reply_tx);

        let c2s = async {
            let mut buf = vec![0u8; 64 * 1024];
            let mut tail = Vec::new();
            while let Ok(n @ 1..) = c_read.read(&mut buf).await {
                let chunk = &buf[..n];
                tail.extend_from_slice(chunk);
                let fault = self.fault.load(Ordering::SeqCst);
                if fault != CommitFault::Pass as u8 && contains(&tail, COMMIT_QUERY) {
                    if fault == CommitFault::DropBeforeCommit as u8 {
                        let _ = s_write.shutdown().await;
                        return;
                    }
                    if let Some(tx) = drop_reply_tx.take() {
                        let _ = tx.send(());
                    }
                    let _ = s_write.write_all(chunk).await;
                    let _ = s_write.flush().await;
                    // Hold client->server open until the server side observes COMMIT completion.
                    std::future::pending::<()>().await;
                }
                if tail.len() > COMMIT_QUERY.len() {
                    let keep = tail.len() - COMMIT_QUERY.len();
                    tail.drain(..keep);
                }
                if s_write.write_all(chunk).await.is_err() {
                    return;
                }
            }
        };

        let s2c = async {
            let mut buf = vec![0u8; 64 * 1024];
            let mut armed = false;
            let mut reply_tail = Vec::new();
            loop {
                tokio::select! {
                    biased;
                    res = &mut drop_reply_rx, if !armed => {
                        if res.is_ok() {
                            armed = true;
                        }
                    }
                    read = s_read.read(&mut buf) => {
                        let Ok(n @ 1..) = read else {
                            return;
                        };
                        let chunk = &buf[..n];
                        if armed {
                            reply_tail.extend_from_slice(chunk);
                            if contains(&reply_tail, COMMIT_COMPLETE) {
                                let _ = c_write.shutdown().await;
                                return;
                            }
                            continue;
                        }
                        if c_write.write_all(chunk).await.is_err() {
                            return;
                        }
                    }
                }
            }
        };

        tokio::select! {
            () = c2s => {}
            () = s2c => {}
        }
    }
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack.windows(needle.len()).any(|w| w == needle)
}
