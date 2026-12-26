//! Whether roles have the rights in the database that a program needs, and no others.

use sqlx::{AssertSqlSafe, PgConnection};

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
    let rights: Vec<String> = sqlx::query_scalar(
        "SELECT format('%s ON %s FROM %I', acl.privilege_type, c.oid::regclass, r.rolname) \
         FROM pg_class AS c, aclexplode(c.relacl) AS acl, pg_roles AS r \
         WHERE r.oid = acl.grantee AND r.rolname = ANY($1) \
         UNION ALL \
         SELECT format('%s (%I) ON %s FROM %I', \
                       acl.privilege_type, a.attname, a.attrelid::regclass, r.rolname) \
         FROM pg_attribute AS a, aclexplode(a.attacl) AS acl, pg_roles AS r \
         WHERE r.oid = acl.grantee AND r.rolname = ANY($1) \
         UNION ALL \
         SELECT format('EXECUTE ON FUNCTION %s FROM %I', p.oid::regprocedure, r.rolname) \
         FROM pg_proc AS p, aclexplode(p.proacl) AS acl, pg_roles AS r \
         WHERE r.oid = acl.grantee AND r.rolname = ANY($1) AND acl.grantee <> p.proowner",
    )
    .bind(roles)
    .fetch_all(&mut *connection)
    .await
    .unwrap();
    let mut needless = Vec::new();
    for right in &rights {
        let revoke = format!("SAVEPOINT revoked; REVOKE {right}");
        sqlx::raw_sql(AssertSqlSafe(revoke))
            .execute(&mut *connection)
            .await
            .unwrap();
        match work(&mut *connection).await {
            Ok(()) => needless.push(right.clone()),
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
