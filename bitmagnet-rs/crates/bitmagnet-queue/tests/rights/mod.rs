//! Whether roles have the rights in the database that a program needs, and no others.

use std::collections::BTreeSet;

use sqlx::{AssertSqlSafe, PgConnection};

/// Effective grants on tables, columns and functions for `roles`, in the canonical
/// `GRANT`/`REVOKE` form returned by `testdata/roles/rights.sql`.
pub(crate) async fn effective_grants(
    connection: &mut PgConnection,
    roles: &[&str],
) -> Vec<(String, String)> {
    sqlx::query_as(include_str!("../../../../../testdata/roles/rights.sql"))
        .bind(roles)
        .bind(None::<&str>)
        .fetch_all(connection)
        .await
        .unwrap()
}

/// Asserts that `roles` hold the exact effective grants in `expected` (no missing grants
/// and no extra disallowed grants) on the freshly migrated database.
pub(crate) async fn assert_exact_grants(
    connection: &mut PgConnection,
    roles: &[&str],
    expected: &[(&str, &str)],
) {
    let actual: BTreeSet<(String, String)> = effective_grants(connection, roles)
        .await
        .into_iter()
        .collect();
    let expected: BTreeSet<(String, String)> = expected
        .iter()
        .map(|(grant, role)| ((*grant).to_owned(), (*role).to_owned()))
        .collect();
    let missing: Vec<String> = expected
        .difference(&actual)
        .map(|(grant, role)| format!("{grant} TO {role}"))
        .collect();
    let extra: Vec<String> = actual
        .difference(&expected)
        .map(|(grant, role)| format!("{grant} TO {role}"))
        .collect();
    assert!(
        missing.is_empty() && extra.is_empty(),
        "effective grants mismatch for {roles:?}: missing={missing:?}, extra={extra:?}"
    );
}

/// Takes the rights of `roles` on tables, columns and functions away, one at a time, and lets the
/// program do its work without it. Returns how many there are, and those that nobody misses.
///
/// `connection` is a superuser's, in a transaction. `work` leaves no trace, and says what PostgreSQL
/// refused.
pub(crate) async fn needless_rights(
    connection: &mut PgConnection,
    roles: &[&str],
    mut work: impl AsyncFnMut(&mut PgConnection) -> Result<(), sqlx::Error>,
) -> (usize, Vec<String>) {
    let rights = effective_grants(&mut *connection, roles).await;
    let mut needless = Vec::new();
    for (right, role) in &rights {
        let right = format!("{right} FROM {role}");
        let revoke = format!("SAVEPOINT revoked; REVOKE {right}");
        sqlx::raw_sql(AssertSqlSafe(revoke))
            .execute(&mut *connection)
            .await
            .unwrap();
        match work(&mut *connection).await {
            Ok(()) => needless.push(right),
            Err(error) => {
                let code = error.as_database_error().and_then(|error| error.code());
                assert_eq!(code.as_deref(), Some("42501"), "without {right}: {error}");
            }
        }
        sqlx::raw_sql("ROLLBACK TO revoked")
            .execute(&mut *connection)
            .await
            .unwrap();
    }
    (rights.len(), needless)
}

/// What else `roles` have: rights on something that is no table, column or function, what they own
/// but for functions, the roles that they are in, and what a role itself can be allowed.
pub(crate) async fn rights_elsewhere(connection: &mut PgConnection, roles: &[&str]) -> Vec<String> {
    sqlx::query_scalar(
        "WITH these AS (SELECT * FROM pg_roles WHERE rolname = ANY($1)) \
         SELECT r.rolname || CASE d.deptype WHEN 'o' THEN ' owns ' ELSE ' has rights on ' END \
                || pg_describe_object(d.classid, d.objid, 0) \
         FROM these AS r JOIN pg_shdepend AS d \
           ON d.refclassid = 'pg_authid'::regclass AND d.refobjid = r.oid \
         WHERE d.dbid IN (0, (SELECT oid FROM pg_database WHERE datname = current_database())) \
           AND d.classid <> 'pg_proc'::regclass \
           AND (d.deptype = 'o' OR (d.deptype = 'a' AND d.classid <> 'pg_class'::regclass)) \
         UNION \
         SELECT r.rolname || ' is in ' || m.roleid::regrole \
         FROM these AS r JOIN pg_auth_members AS m ON m.member = r.oid \
         UNION \
         SELECT rolname || ' is no ordinary role' FROM these \
         WHERE rolsuper OR rolcreaterole OR rolcreatedb OR rolreplication OR rolbypassrls \
         ORDER BY 1",
    )
    .bind(roles)
    .fetch_all(connection)
    .await
    .unwrap()
}
