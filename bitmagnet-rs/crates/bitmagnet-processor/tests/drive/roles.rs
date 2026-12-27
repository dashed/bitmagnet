//! The roles of a deployed program, from a file in `testdata/roles`.
//!
//! A superuser may do everything, so a right that the deployed program lacks
//! does not show when it runs as one.

use anyhow::{bail, Context as _, Result};
use sqlx::{AssertSqlSafe, Connection as _, PgConnection};

/// Roles belong to the whole server, so they are named after the one database
/// that they are for.
pub(crate) struct Roles(Vec<String>);

impl Roles {
    /// Makes the roles of `file` in the database that `url` names, for a
    /// superuser. Also returns the URL that the program connects with.
    pub(crate) async fn make(url: &str, file: &str) -> Result<(Self, String)> {
        let mut sql = match file {
            "api_changes.sql" => {
                include_str!("../../../../../testdata/roles/api_changes.sql")
            }
            "api_import.sql" => concat!(
                "CREATE ROLE {reader} LOGIN PASSWORD 'test' NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT; ",
                include_str!("../../../../../testdata/roles/api_import.sql")
            ),
            "process_torrent.sql" => {
                include_str!("../../../../../testdata/roles/process_torrent.sql")
            }
            "process_torrent_batch.sql" => {
                include_str!("../../../../../testdata/roles/process_torrent_batch.sql")
            }
            _ => bail!("no roles are in {file}"),
        }
        .to_owned();
        let mut url = reqwest::Url::parse(url)?;
        let mut admin = PgConnection::connect(url.as_str()).await?;
        let database = url.path().trim_start_matches('/').to_owned();
        let mut made = Vec::new();
        for role in ["owner", "runtime", "reader"] {
            let name = format!("{database}_{role}");
            let named = sql.replace(&format!("{{{role}}}"), &format!(r#""{name}""#));
            if named != sql {
                made.push(name);
            }
            sql = named;
        }
        // A run that was killed has left them.
        let left: Vec<String> =
            sqlx::query_scalar("SELECT rolname::text FROM pg_roles WHERE rolname = ANY($1)")
                .bind(&made)
                .fetch_all(&mut admin)
                .await?;
        Self(left).drop(&mut admin).await?;
        sqlx::raw_sql(AssertSqlSafe(sql))
            .execute(&mut admin)
            .await
            .with_context(|| format!("make the roles of {file}"))?;
        url.set_username(&format!("{database}_runtime"))
            .and_then(|()| url.set_password(Some("test")))
            .map_err(|()| anyhow::anyhow!("no user in the database's URL"))?;
        Ok((Self(made), url.into()))
    }

    /// For a superuser in their database, who gets what they own. Or in any other
    /// database once theirs is gone.
    pub(crate) async fn drop(self, admin: &mut PgConnection) -> Result<()> {
        for role in self.0 {
            let drop = format!(
                r#"REASSIGN OWNED BY "{role}" TO CURRENT_USER; DROP OWNED BY "{role}"; DROP ROLE "{role}""#
            );
            sqlx::raw_sql(AssertSqlSafe(drop))
                .execute(&mut *admin)
                .await?;
        }
        Ok(())
    }
}
