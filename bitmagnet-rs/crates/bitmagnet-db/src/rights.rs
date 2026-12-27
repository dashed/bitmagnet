//! What a program's role may do in the database, compared with what the program needs.
//!
//! A program that lacks a right can run, look alive and save nothing. So it asks when it starts. What it
//! needs is in a file of `testdata/roles` and nowhere else. The tests run the program with a role that is
//! made from the same file.

use std::fmt;
use std::time::Duration;

use sqlx::postgres::types::Oid;
use sqlx::PgPool;
use tokio::time::Instant;

use crate::place::Filter;
use crate::{BoundedError, Commit, OpenTransaction, Write};

const PATIENCE: Duration = Duration::from_secs(30);

/// It names the filter of blocked torrents, a large object, which has rights of its own.
const FILTERS: &str = "public.bloom_filters";

const LACKS_SQL: &str = "SELECT need.what \
     FROM unnest($1::text[], $2::text[], $3::text[], $4::text[]) \
       WITH ORDINALITY AS need(what, privilege, object, col, place) \
     WHERE NOT CASE \
       WHEN need.privilege = 'USAGE' \
         THEN pg_catalog.has_schema_privilege(need.object, need.privilege) \
       WHEN need.privilege = 'EXECUTE' \
         THEN pg_catalog.has_function_privilege(need.object, need.privilege) \
       WHEN need.col IS NULL \
         THEN pg_catalog.has_table_privilege(need.object, need.privilege) \
       ELSE pg_catalog.has_column_privilege(need.object, need.col, need.privilege) \
     END \
     ORDER BY need.place";
const FILTER_SQL: &str = "SELECT oid FROM public.bloom_filters \
     WHERE key = 'blocked_torrents' AND oid IS NOT NULL";
/// To open an object to write (`INV_WRITE`) takes the rights to read and to write it. This changes
/// nothing, and the object is closed again when the transaction ends.
const OPEN_SQL: &str = "SELECT pg_catalog.lo_open($1::oid, 131072)";
/// `insufficient_privilege`
const NO_RIGHT: &str = "42501";

/// Why a program can't work with its role.
#[derive(Debug, thiserror::Error)]
pub enum RightsError {
    /// Each is written as in the `GRANT` that would give it.
    #[error("the role {role} lacks: {}", missing.join("; "))]
    Missing { role: String, missing: Vec<String> },
    /// PostgreSQL gave no answer, or lacks a table or a column that the role should have rights on.
    #[error("could not read the rights of the role")]
    Unknown(#[from] BoundedError),
}

/// Lets a program start only if its role has all rights that `role_file` grants to `{runtime}`. The
/// program passes the text of its file in `testdata/roles`. The role may have more rights than that.
///
/// If the file names the filter of blocked torrents, the role also needs `SELECT` and `UPDATE` on the
/// large object that it is kept in. That belongs to the role that made it, so a program whose role is
/// new has them only if somebody has granted them. As long as there is no filter, the first program that
/// blocks a torrent makes it. Once there is one, nobody writes `bloom_filters` any more, and a role that
/// can't is no reason to refuse.
///
/// Check the migration first: a table or a column that is not there yet has no rights.
///
/// # Errors
///
/// [`RightsError::Missing`] with all rights that are missing, not only the first.
///
/// # Panics
///
/// If the file grants something that this doesn't understand.
pub async fn check_rights(pool: &PgPool, role_file: &str) -> Result<(), RightsError> {
    let needs = granted(role_file);
    // PostgreSQL refuses lo_open(INV_WRITE) in a read-only transaction, even if nobody writes.
    let checked = Write::begin(pool, Instant::now() + PATIENCE)
        .await?
        .step(Filter, async |transaction, ()| {
            let missing = missing_rights(transaction, &needs).await?;
            if missing.is_empty() {
                return Ok(());
            }
            let role = pool.connect_options().get_username().to_owned();
            Err(RightsError::Missing { role, missing })
        })
        .await?;

    // The check writes nothing. In either failure case the program has to ask again.
    match checked.commit().await {
        Commit::Done(()) => Ok(()),
        Commit::RolledBack(error) | Commit::Unknown(error) => Err(error.into()),
    }
}

async fn missing_rights(
    mut transaction: OpenTransaction<'_>,
    needs: &[Right],
) -> Result<Vec<String>, BoundedError> {
    let column = |of: fn(&Right) -> Option<String>| needs.iter().map(of).collect::<Vec<_>>();
    let mut missing: Vec<String> = sqlx::query_scalar(LACKS_SQL)
        .bind(column(|need| Some(need.to_string())))
        .bind(column(|need| Some(need.privilege.clone())))
        .bind(column(|need| Some(need.object.clone())))
        .bind(column(|need| need.column.clone()))
        .fetch_all(&mut *transaction)
        .await
        .map_err(BoundedError::in_step)?;

    let finds_the_filter = named(needs, Right::finds_the_filter);
    if finds_the_filter.is_empty() || finds_the_filter.iter().any(|what| missing.contains(what)) {
        return Ok(missing);
    }
    let object: Option<Oid> = sqlx::query_scalar(FILTER_SQL)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(BoundedError::in_step)?;
    let Some(object) = object else {
        tracing::info!(
            "there is no filter of blocked torrents yet: it will belong to the role of the \
             program that blocks the first one, and all others need SELECT and UPDATE on it"
        );
        return Ok(missing);
    };

    let not_needed = named(needs, Right::makes_a_filter);
    missing.retain(|what| !not_needed.contains(what));
    let opened = sqlx::query(OPEN_SQL)
        .bind(object)
        .execute(&mut *transaction)
        .await;
    match opened {
        Ok(_) => {}
        Err(error) if is_no_right(&error) => {
            missing.push(format!("SELECT, UPDATE ON LARGE OBJECT {}", object.0));
        }
        Err(error) => return Err(BoundedError::in_step(error)),
    }
    Ok(missing)
}

fn is_no_right(error: &sqlx::Error) -> bool {
    let code = error.as_database_error().and_then(|error| error.code());
    code.as_deref() == Some(NO_RIGHT)
}

/// One right on a table, a column, a schema or a function with its argument types.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Right {
    privilege: String,
    column: Option<String>,
    object: String,
}

impl Right {
    fn finds_the_filter(&self) -> bool {
        self.object == FILTERS && self.privilege == "SELECT"
    }

    fn makes_a_filter(&self) -> bool {
        self.object == FILTERS && self.privilege != "SELECT"
    }
}

fn named(rights: &[Right], wanted: fn(&Right) -> bool) -> Vec<String> {
    let wanted = rights.iter().filter(|right| wanted(right));
    wanted.map(Right::to_string).collect()
}

impl fmt::Display for Right {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let object = &self.object;
        match (self.privilege.as_str(), &self.column) {
            ("USAGE", _) => write!(f, "USAGE ON SCHEMA {object}"),
            ("EXECUTE", _) => write!(f, "EXECUTE ON FUNCTION {object}"),
            (privilege, Some(column)) => write!(f, "{privilege} ({column}) ON {object}"),
            (privilege, None) => write!(f, "{privilege} ON {object}"),
        }
    }
}

/// What the file grants to `{runtime}`, one by one.
fn granted(role_file: &str) -> Vec<Right> {
    let sql: Vec<&str> = (role_file.lines())
        .map(|line| line.split("--").next().unwrap_or_default())
        .collect();
    let mut rights = Vec::new();
    for statement in sql.join(" ").split(';') {
        let statement = statement.split_whitespace().collect::<Vec<_>>().join(" ");
        if statement.is_empty() || statement.starts_with("CREATE ROLE {runtime} ") {
            continue;
        }
        let (privileges, objects) = (statement.strip_prefix("GRANT "))
            .and_then(|grant| grant.strip_suffix(" TO {runtime}"))
            .and_then(|grant| grant.split_once(" ON "))
            .unwrap_or_else(|| panic!("not a GRANT to the program's role: {statement}"));
        if let Some(functions) = objects.strip_prefix("FUNCTION ") {
            assert_eq!(privileges, "EXECUTE", "not known: {statement}");
            rights.extend(function_rights(functions));
            continue;
        }
        let (is_schema, objects) = match objects.strip_prefix("SCHEMA ") {
            Some(schemas) => (true, schemas),
            None => (false, objects),
        };
        for object in objects.split(',').map(str::trim) {
            for (privilege, column) in listed(privileges) {
                let is_known = match privilege {
                    "USAGE" => is_schema,
                    "SELECT" | "INSERT" | "UPDATE" | "DELETE" => !is_schema,
                    _ => false,
                };
                assert!(is_known && !object.contains(' '), "not known: {statement}");
                rights.push(Right {
                    privilege: privilege.to_owned(),
                    column: column.map(str::to_owned),
                    object: object.to_owned(),
                });
            }
        }
    }
    rights
}

/// Only simple signatures as in the role files. A comma between argument types belongs
/// to the signature. PostgreSQL resolves the whole signature, including overloads.
fn function_rights(functions: &str) -> impl Iterator<Item = Right> + '_ {
    functions
        .split_inclusive(')')
        .enumerate()
        .map(|(index, item)| {
            let signature = if index == 0 {
                item
            } else {
                item.strip_prefix(',')
                    .expect("a comma between functions")
                    .trim_start()
            };
            let (name, args) = signature
                .strip_suffix(')')
                .and_then(|call| call.split_once('('))
                .expect("a function with its argument types");
            assert!(
                !name.is_empty() && !name.contains([' ', ',']) && !args.contains('('),
                "not a simple signature: {signature}"
            );
            Right {
                privilege: "EXECUTE".to_owned(),
                column: None,
                object: signature.to_owned(),
            }
        })
}

/// `SELECT (key, oid), INSERT` is three rights.
fn listed(privileges: &str) -> Vec<(&str, Option<&str>)> {
    let mut all = Vec::new();
    // The one whose columns are being listed.
    let mut of_columns = None;
    for item in privileges.split(',').map(str::trim) {
        let column = match item.split_once('(') {
            Some((privilege, column)) => {
                of_columns = Some(privilege.trim());
                column
            }
            None => item,
        };
        let Some(privilege) = of_columns else {
            all.push((item, None));
            continue;
        };
        all.push((privilege, Some(column.trim_end_matches(')').trim())));
        if column.ends_with(')') {
            of_columns = None;
        }
    }
    all
}

#[cfg(test)]
mod tests {
    use super::*;

    fn written(role_file: &str) -> Vec<String> {
        granted(role_file).iter().map(Right::to_string).collect()
    }

    #[test]
    fn each_right_of_a_file_is_one() {
        let file = "-- GRANT DELETE ON public.a TO {runtime};\n\
            CREATE ROLE {runtime} LOGIN PASSWORD 'test';\n\
            GRANT USAGE ON SCHEMA public TO {runtime}; -- everybody has it\n\
            GRANT\n  SELECT (key, oid),\n  INSERT,\n  UPDATE (\n    oid,\n    at\n  )\n\
            ON public.a TO {runtime};\n\
            GRANT SELECT, DELETE ON public.b, public.c TO {runtime};\n";
        assert_eq!(
            written(file),
            [
                "USAGE ON SCHEMA public",
                "SELECT (key) ON public.a",
                "SELECT (oid) ON public.a",
                "INSERT ON public.a",
                "UPDATE (oid) ON public.a",
                "UPDATE (at) ON public.a",
                "SELECT ON public.b",
                "DELETE ON public.b",
                "SELECT ON public.c",
                "DELETE ON public.c",
            ]
        );
    }

    #[test]
    fn each_overload_needs_its_own_grant() {
        let sql = "GRANT EXECUTE ON FUNCTION
            public.f(text, bigint), public.f(uuid), public.g()
            TO {runtime};";
        assert_eq!(
            written(sql),
            [
                "EXECUTE ON FUNCTION public.f(text, bigint)",
                "EXECUTE ON FUNCTION public.f(uuid)",
                "EXECUTE ON FUNCTION public.g()",
            ],
            "a grant must include every signature"
        );
    }

    /// A right that is passed over would be missed only in production.
    #[test]
    fn what_it_does_not_understand_is_no_right() {
        for statement in [
            "GRANT EXECUTE ON PROCEDURE public.f(text, bigint) TO {runtime}",
            "GRANT SELECT ON FUNCTION public.f(text) TO {runtime}",
            "GRANT EXECUTE ON FUNCTION public.f TO {runtime}",
            "GRANT EXECUTE ON FUNCTION public.f(text), public.g TO {runtime}",
            "GRANT EXECUTE ON FUNCTION public.f(text) public.g(uuid) TO {runtime}",
            "GRANT USAGE ON TYPE public.t TO {runtime}",
            "GRANT SELECT ON SCHEMA public TO {runtime}",
            "GRANT ALL ON public.a TO {runtime}",
            "GRANT SELECT ON TABLE public.a TO {runtime}",
            "GRANT SELECT ON public.a TO {owner}",
            "GRANT a_role TO {runtime}",
            "REVOKE SELECT ON public.a FROM {runtime}",
        ] {
            let read = std::panic::catch_unwind(|| granted(statement));
            assert!(read.is_err(), "{statement}: {read:?}");
        }
    }
}
