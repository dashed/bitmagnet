//! What the programs that `spock test` talks to have in common: its protocol on
//! stdin and stdout, and a database of their own.

use std::io::{BufRead as _, Write as _};

use anyhow::{bail, Context as _, Result};
use serde_json::{json, Value};
use sqlx::{Connection as _, PgConnection};

pub(crate) mod roles;

use roles::Roles;

/// Real code whose steps spock picks.
pub(crate) trait Drive {
    /// The seed of the run that starts next, for a driver that picks something itself.
    fn seed(&mut self, _: Option<u64>) {}
    /// Starts a new run.
    async fn reset(&mut self) -> Result<()>;
    /// `took`, `refused` or `unsupported`.
    async fn step(&mut self, action: &str, args: &Value) -> Result<&'static str>;
    /// The model's fields, read back from what the code left.
    async fn state(&mut self) -> Result<Value>;
}

/// Takes spock's requests until it says that it is done.
pub(crate) async fn answer(drive: &mut impl Drive) -> Result<()> {
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line?)?;
        let outcome = match request["op"].as_str() {
            Some("quit") => break,
            Some("reset") => {
                drive.seed(request["seed"].as_u64());
                drive.reset().await.map(|()| "took")
            }
            Some("step") => {
                let action = request["action"].as_str().unwrap_or_default();
                let action = action.rsplit("::").next().unwrap_or_default();
                drive.step(action, &request["args"]).await
            }
            _ => bail!("unknown request {request}"),
        };
        let reply = match outcome {
            Ok(outcome) => drive
                .state()
                .await
                .map(|state| json!({ "outcome": outcome, "state": state })),
            Err(error) => Err(error),
        };
        let reply = reply.unwrap_or_else(|error| json!({ "error": format!("{error:#}") }));
        let mut stdout = std::io::stdout().lock();
        writeln!(stdout, "{reply}")?;
        stdout.flush()?;
    }
    Ok(())
}

/// A copy of a migrated database, for this process alone.
pub(crate) struct Database {
    server: String,
    name: String,
    /// As a superuser. The program under test gets one from [`Database::roles`].
    pub(crate) url: String,
    roles: Option<Roles>,
}

impl Database {
    /// Copies the database that `variable` names.
    pub(crate) async fn copy(variable: &str, prefix: &str) -> Result<Self> {
        let template = std::env::var(variable).with_context(|| format!("{variable} not set"))?;
        let mut url = reqwest::Url::parse(&template)?;
        let from = url.path().trim_start_matches('/').to_owned();
        let name = format!("{prefix}_{}", std::process::id());
        url.set_path("/postgres");
        let server = url.to_string();
        url.set_path(&format!("/{name}"));
        let mut admin = PgConnection::connect(&server).await?;
        // One statement each: neither runs in a transaction.
        for statement in [
            format!(r#"DROP DATABASE IF EXISTS "{name}" WITH (FORCE)"#),
            format!(r#"CREATE DATABASE "{name}" TEMPLATE "{from}""#),
        ] {
            sqlx::raw_sql(sqlx::AssertSqlSafe(statement))
                .execute(&mut admin)
                .await
                .with_context(|| format!("copy {from}"))?;
        }
        Ok(Self {
            server,
            name,
            url: url.to_string(),
            roles: None,
        })
    }

    /// Makes the roles of `testdata/roles/FILE`, and returns the URL that the
    /// deployed program connects with.
    ///
    /// A filter of deleted torrents that came with the copy belongs to somebody else,
    /// and the program may not use it. So it goes, and the program makes its own.
    pub(crate) async fn roles(&mut self, file: &str) -> Result<String> {
        let mut admin = PgConnection::connect(&self.url).await?;
        sqlx::raw_sql("TRUNCATE bloom_filters")
            .execute(&mut admin)
            .await?;
        let (roles, url) = Roles::make(&self.url, file).await?;
        self.roles = Some(roles);
        Ok(url)
    }

    pub(crate) async fn drop(self) -> Result<()> {
        let mut admin = PgConnection::connect(&self.server).await?;
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            r#"DROP DATABASE "{}" WITH (FORCE)"#,
            self.name
        )))
        .execute(&mut admin)
        .await?;
        match self.roles {
            Some(roles) => roles.drop(&mut admin).await,
            None => Ok(()),
        }
    }
}
