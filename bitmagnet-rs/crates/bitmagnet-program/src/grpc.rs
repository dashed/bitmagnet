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
