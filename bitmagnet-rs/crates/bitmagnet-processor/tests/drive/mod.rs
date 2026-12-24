//! What the programs that `spock test` talks to have in common: its protocol on
//! stdin and stdout, and a database of their own.

use std::io::{BufRead as _, Write as _};
use std::path::Path;

use anyhow::{bail, Context as _, Result};
use serde_json::{json, Value};
use sqlx::{Connection as _, PgConnection};

/// Real code whose steps spock picks.
pub(crate) trait Drive {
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
            Some("reset") => drive.reset().await.map(|()| "took"),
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
    /// Roles belong to the whole server, so their names have to differ too.
    roles: Vec<String>,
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
            roles: Vec::new(),
        })
    }

    /// Makes the roles of a deployed program, as `testdata/roles/FILE` says, and
    /// returns the URL that the program connects with.
    ///
    /// A superuser may do everything, so a right that the deployed program lacks
    /// does not show when it runs as one.
    #[allow(dead_code, reason = "not every program has its roles in a file yet")]
    pub(crate) async fn roles(&mut self, file: &str) -> Result<String> {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../../testdata/roles")
            .join(file);
        let mut sql =
            std::fs::read_to_string(&path).with_context(|| format!("read {}", path.display()))?;
        let mut runtime = String::new();
        for role in ["owner", "runtime"] {
            runtime = format!("{}_{role}", self.name);
            let named = sql.replace(&format!("{{{role}}}"), &format!(r#""{runtime}""#));
            if named != sql {
                self.roles.push(runtime.clone());
            }
            sql = named;
        }
        let mut admin = PgConnection::connect(&self.url).await?;
        for role in &self.roles {
            // Left by a run that was killed.
            sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                r#"DROP ROLE IF EXISTS "{role}""#
            )))
            .execute(&mut admin)
            .await?;
        }
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
            .execute(&mut admin)
            .await
            .with_context(|| format!("make the roles of {file}"))?;
        let mut url = reqwest::Url::parse(&self.url)?;
        url.set_username(&runtime)
            .and_then(|()| url.set_password(Some("test")))
            .map_err(|()| anyhow::anyhow!("no user in the database's URL"))?;
        Ok(url.to_string())
    }

    pub(crate) async fn drop(self) -> Result<()> {
        let mut admin = PgConnection::connect(&self.server).await?;
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            r#"DROP DATABASE "{}" WITH (FORCE)"#,
            self.name
        )))
        .execute(&mut admin)
        .await?;
        // What they owned and were granted went with the database.
        for role in self.roles {
            sqlx::raw_sql(sqlx::AssertSqlSafe(format!(r#"DROP ROLE "{role}""#)))
                .execute(&mut admin)
                .await?;
        }
        Ok(())
    }
}
