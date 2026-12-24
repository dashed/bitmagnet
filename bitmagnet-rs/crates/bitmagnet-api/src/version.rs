//! Which version of the server answers.

use schemars::JsonSchema;
use serde::Serialize;

use crate::endpoint::Endpoint;
use crate::failure::Failure;
use crate::Server;

/// The version of this server.
#[derive(Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Version {
    version: String,
}

pub(crate) struct GetVersion;

impl Endpoint for GetVersion {
    const PATH: &'static str = "/api/version";
    const SUMMARY: &'static str = "The version of this server.";
    type Request = ();
    type Answer = Version;

    async fn call(server: &Server, (): ()) -> Result<Version, Failure> {
        let version = server.version.clone();
        Ok(Version { version })
    }
}
