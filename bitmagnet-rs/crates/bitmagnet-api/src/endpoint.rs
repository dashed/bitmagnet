//! The one way from a request to its answer.

use std::future::Future;
use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::rejection::BytesRejection;
use axum::extract::{DefaultBodyLimit, FromRequest as _, State};
use axum::http::uri::Authority;
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{MethodFilter, MethodRouter};
use axum::{Extension, Router};
use bitmagnet_program::Start;
use schemars::generate::SchemaSettings;
use schemars::{JsonSchema, SchemaGenerator};
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::{json, Map, Value};

use crate::failure::{Code, ErrorAnswer, Failure};
use crate::import::{self, Imports};
use crate::json::Json;
use crate::measure::Measured;
use crate::Server;

/// Larger than any request that makes sense: three lists of a hundred names each, and a query.
const LARGEST_REQUEST: usize = 256 * 1024;

/// One thing that the web app can ask.
pub(crate) trait Endpoint: 'static {
    /// Where it is, below the root of the server.
    const PATH: &'static str;
    /// One line for the description.
    const SUMMARY: &'static str;
    /// What it is asked.
    type Request: Request;
    /// What it answers.
    type Answer: Serialize + JsonSchema;

    /// What to say if the answer does not come in time.
    fn too_late() -> Failure {
        Failure::timed_out()
    }

    /// Answers one request that makes sense, or says why not.
    fn call(
        server: &Server,
        request: Self::Request,
    ) -> impl Future<Output = Result<Self::Answer, Failure>> + Send;
}

/// What an endpoint can be asked. The type says how a request arrives.
pub(crate) trait Request: Sized + Send + 'static {
    const METHOD: MethodFilter;
    const METHOD_NAME: &'static str;

    fn read(headers: &HeaderMap, body: &[u8]) -> Result<Self, Failure>;

    /// Adds to the description of the endpoint how to ask it.
    fn describe(schemas: &mut SchemaGenerator, operation: &mut Map<String, Value>);
}

/// Nothing is asked, so it is a GET.
impl Request for () {
    const METHOD: MethodFilter = MethodFilter::GET;
    const METHOD_NAME: &'static str = "get";

    fn read(_: &HeaderMap, _: &[u8]) -> Result<Self, Failure> {
        Ok(())
    }

    fn describe(_: &mut SchemaGenerator, _: &mut Map<String, Value>) {}
}

/// JSON in the body of a POST. It needs the content type of JSON, which no form can send.
pub(crate) struct Body<T>(pub(crate) T);

impl<T: DeserializeOwned + JsonSchema + Send + 'static> Request for Body<T> {
    const METHOD: MethodFilter = MethodFilter::POST;
    const METHOD_NAME: &'static str = "post";

    fn read(headers: &HeaderMap, body: &[u8]) -> Result<Self, Failure> {
        let content_type = headers.get(header::CONTENT_TYPE);
        let is_json = content_type
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split(';').next())
            .is_some_and(|value| value.trim().eq_ignore_ascii_case("application/json"));
        if !is_json {
            let message = "The request needs the header `Content-Type: application/json`.";
            return Err(Failure::new(Code::NotJson, message));
        }

        let json: Json = serde_json::from_slice(body)
            .map_err(|error| Failure::invalid(error.to_string(), None))?;
        if let Some(field) = json.repeated() {
            return Err(Failure::invalid(
                format!("`{field}` is there twice"),
                Some(field),
            ));
        }
        let request = serde_path_to_error::deserialize(json).map_err(|error| {
            let field = error.path().to_string();
            let field = (field != ".").then_some(field);
            Failure::invalid(error.into_inner().to_string(), field)
        })?;
        Ok(Self(request))
    }

    fn describe(schemas: &mut SchemaGenerator, operation: &mut Map<String, Value>) {
        let content = json!({ "application/json": { "schema": schemas.subschema_for::<T>() } });
        let body = json!({ "required": true, "content": content });
        operation.insert("requestBody".to_owned(), body);
    }
}

/// The routes and their OpenAPI description.
pub struct Api {
    router: Router<Arc<Server>>,
    description: Value,
}

impl Api {
    /// The OpenAPI description of all endpoints.
    #[must_use]
    pub const fn description(&self) -> &Value {
        &self.description
    }

    /// Enable imports only with a PostgreSQL address of their own.
    ///
    /// # Errors
    /// The program needs its own stop clock and a connection to the expected database schema.
    pub async fn with_imports(
        mut self,
        start: &mut Start,
        dsn: String,
        expected: i64,
        names: u64,
        gives_up_after: u64,
    ) -> anyhow::Result<Self> {
        let imports = Imports::start(start, dsn, expected, names, gives_up_after).await?;
        self.router = self.router.layer(Extension(imports));
        Ok(self)
    }

    /// Answers requests with `server`.
    pub fn serve(self, server: Server) -> Router {
        self.router
            .fallback(|| async { Failure::new(Code::NotFound, "Nothing is here.") })
            .method_not_allowed_fallback(|| async {
                let message = "This path takes another method.";
                Failure::new(Code::MethodNotAllowed, message)
            })
            .layer(DefaultBodyLimit::max(LARGEST_REQUEST))
            .with_state(Arc::new(server))
    }
}

/// Collects endpoints.
pub(crate) struct Builder {
    router: Router<Arc<Server>>,
    paths: Map<String, Value>,
    schemas: SchemaGenerator,
}

impl Builder {
    pub(crate) fn new() -> Self {
        let mut settings = SchemaSettings::draft2020_12();
        settings.definitions_path = "/components/schemas".into();
        settings.meta_schema = None;
        Self {
            router: Router::new(),
            paths: Map::new(),
            schemas: settings.into_generator(),
        }
    }

    pub(crate) fn add<E: Endpoint>(mut self) -> Self {
        let route = MethodRouter::new().on(E::Request::METHOD, answer::<E>);
        self.router = self.router.route(E::PATH, route);

        let mut operation = Map::new();
        operation.insert("summary".to_owned(), E::SUMMARY.into());
        E::Request::describe(&mut self.schemas, &mut operation);
        let answers = json!({
            "200": self.describe_answer::<E::Answer>("The answer."),
            "default": self.describe_answer::<ErrorAnswer>("Why there is none."),
        });
        operation.insert("responses".to_owned(), answers);
        let path = json!({ E::Request::METHOD_NAME: operation });
        self.paths.insert(E::PATH.to_owned(), path);
        self
    }

    /// This POST reads a stream instead of one JSON object. Its preflight errors are the same.
    pub(crate) fn add_import(mut self) -> Self {
        self.router = self.router.route(import::PATH, axum::routing::post(upload));
        let failure = self.describe_answer::<ErrorAnswer>("Why there is none.");
        self.paths
            .insert(import::PATH.to_owned(), import::describe(failure));
        self
    }

    fn describe_answer<T: JsonSchema>(&mut self, description: &str) -> Value {
        let schema = self.schemas.subschema_for::<T>();
        json!({
            "description": description,
            "content": { "application/json": { "schema": schema } },
        })
    }

    pub(crate) fn build(mut self) -> Api {
        let schemas = self.schemas.take_definitions(true);
        Api {
            router: self.router,
            description: json!({
                "openapi": "3.1.0",
                "info": { "title": "bitmagnet", "version": "1" },
                "paths": self.paths,
                "components": { "schemas": schemas },
            }),
        }
    }
}

/// Refuses what a page of another site sends. The browser adds the login to that as well.
///
/// A browser names the page in `Origin` with every POST. A program sends none, and has no login that
/// somebody else could use. The proxy in front of the server has to leave `Host` as it was. The scheme
/// is not compared, as only the proxy knows it.
fn refuse_foreign_page(request: &axum::extract::Request) -> Result<(), Failure> {
    let mut origins = request.headers().get_all(header::ORIGIN).iter();
    let Some(origin) = origins.next() else {
        return Ok(());
    };
    // HTTP/2 has it in the address.
    let host = request.headers().get(header::HOST);
    let host = host
        .and_then(|host| host.to_str().ok())
        .or_else(|| request.uri().authority().map(Authority::as_str));
    let page = origin
        .to_str()
        .ok()
        .and_then(|origin| origin.split_once("://"));
    let is_ours = match (page, host) {
        (Some((_, page)), Some(host)) => !host.is_empty() && page.eq_ignore_ascii_case(host),
        _ => false,
    };
    if is_ours && origins.next().is_none() {
        Ok(())
    } else {
        let message = "A page of another site cannot ask this server.";
        Err(Failure::new(Code::ForeignPage, message))
    }
}

/// Every endpoint checks the origin and starts its measurement before it touches the body.
fn begin(path: &'static str, request: &axum::extract::Request) -> (Measured, Result<(), Failure>) {
    (Measured::begins(path), refuse_foreign_page(request))
}

async fn upload(
    State(server): State<Arc<Server>>,
    imports: Option<Extension<Imports>>,
    request: axum::extract::Request,
) -> Response {
    let (measured, allowed) = begin(import::PATH, &request);
    let answer = allowed.and_then(|()| {
        let Extension(imports) = imports
            .ok_or_else(|| Failure::new(Code::ReadOnly, "This server cannot import torrents."))?;
        imports.begin(request, server.time_limit)
    });
    match answer {
        Ok(reply) => reply.respond(measured),
        Err(failure) => {
            measured.ends_with(([(header::CACHE_CONTROL, "no-store")], failure).into_response())
        }
    }
}

/// Reads a JSON request, calls its endpoint and writes the answer.
///
/// The time limit holds for all of it, as a client can be slow to send its request. Each request is
/// measured here.
async fn answer<E: Endpoint>(
    State(server): State<Arc<Server>>,
    request: axum::extract::Request,
) -> Response {
    let (measured, allowed) = begin(E::PATH, &request);
    let answer = async {
        allowed?;
        let headers = request.headers().clone();
        let body = Bytes::from_request(request, &()).await;
        try_answer::<E>(&server, &headers, body).await
    };
    let answer = tokio::time::timeout(server.time_limit, answer).await;
    measured.ends_with(match answer.unwrap_or_else(|_| Err(E::too_late())) {
        Ok(json) => {
            let headers = [
                (header::CONTENT_TYPE, "application/json"),
                (header::CACHE_CONTROL, "no-store"),
            ];
            (headers, json).into_response()
        }
        Err(failure) => failure.into_response(),
    })
}

async fn try_answer<E: Endpoint>(
    server: &Server,
    headers: &HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Result<Vec<u8>, Failure> {
    let body = body.map_err(|error| {
        if error.status() == StatusCode::PAYLOAD_TOO_LARGE {
            let message = format!("A request has {LARGEST_REQUEST} bytes at most.");
            Failure::new(Code::TooLarge, message)
        } else {
            Failure::invalid("The request was cut off.", None)
        }
    })?;
    let request = E::Request::read(headers, &body)?;
    let answer = E::call(server, request).await?;
    serde_json::to_vec(&answer).map_err(|error| {
        tracing::error!(%error, path = E::PATH, "an answer is not JSON");
        Failure::new(Code::Internal, "The server made a mistake.")
    })
}
