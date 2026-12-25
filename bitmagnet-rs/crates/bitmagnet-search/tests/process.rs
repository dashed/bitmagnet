//! The start and the end of the two real search services.

#[path = "../../bitmagnet-program/tests/support/silent_database.rs"]
mod silent_database;
#[path = "../../bitmagnet-program/tests/support/mod.rs"]
mod support;

use std::net::SocketAddr;
use std::path::Path;
use std::time::{Duration, Instant};

use silent_database::a_signal_ends_the_wait_for_a_database;
use support::{a_free_address, Running};
use tonic::transport::Channel;
use tonic_health::pb::health_client::HealthClient;
use tonic_health::pb::HealthCheckRequest;

const SEARCH: &str = env!("CARGO_BIN_EXE_bitmagnet-search");
const PATHSEARCH: &str = env!("CARGO_BIN_EXE_bitmagnet-pathsearch");

fn start(program: &str, index: &Path, grpc: SocketAddr, more: &[(&str, &str)]) -> Running {
    Running::start(program, |command| {
        let index = index.to_str().unwrap();
        let grpc = grpc.to_string();
        command.args(["--index-path", index, "--addr", &grpc]);
        for (name, value) in more {
            command.env(name, value);
        }
    })
}

#[test]
fn a_signal_ends_a_search_service_that_waits_for_its_database() {
    for (program, follow) in [
        (SEARCH, "BITMAGNET_SEARCH_FOLLOW"),
        (PATHSEARCH, "BITMAGNET_PATHSEARCH_FOLLOW"),
    ] {
        let index = tempfile::tempdir().unwrap();
        a_signal_ends_the_wait_for_a_database(|database, grpc, metrics| {
            let more = [
                ("BITMAGNET_METRICS_ADDR", &*metrics.to_string()),
                ("BITMAGNET_POSTGRES_DSN", database),
                (follow, "true"),
            ];
            start(program, index.path(), grpc, &more)
        });
    }
}

/// Whoever watches the health never ends that request.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_client_that_never_goes_does_not_keep_the_search_from_ending() {
    let index = tempfile::tempdir().unwrap();
    let address = a_free_address();
    let mut program = start(SEARCH, index.path(), address, &[]);
    program.runs_until("it listens", || {
        std::net::TcpStream::connect(address).is_ok()
    });
    let channel = Channel::from_shared(format!("http://{address}")).unwrap();
    let mut client = HealthClient::new(channel.connect().await.unwrap());
    let watch = client.watch(HealthCheckRequest::default()).await;
    let mut watch = watch.unwrap().into_inner();
    assert!(watch.message().await.unwrap().is_some(), "it is watched");

    program.terminate();
    let began = Instant::now();
    tokio::task::spawn_blocking(|| program.ends_with(0))
        .await
        .expect("it ends");
    let took = began.elapsed();
    assert!(took < Duration::from_secs(28), "{took:?}");
}
