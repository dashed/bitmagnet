-- Rights granted to the roles in $1, in the form GRANT and REVOKE take. A test can pass a pattern
-- in $2 to leave out its fixture tables. This inventory covers tables, columns and functions.
-- It omits USAGE on schemas and types.
SELECT rights.what, quote_ident(roles.rolname) AS whose
FROM (
  SELECT format('%s ON %s', acl.privilege_type, class.oid::regclass) AS what, acl.grantee
  FROM pg_class AS class, aclexplode(class.relacl) AS acl
  WHERE $2::text IS NULL OR class.relname NOT LIKE $2
  UNION ALL
  SELECT
    format('%s (%I) ON %s', acl.privilege_type, attribute.attname, attribute.attrelid::regclass),
    acl.grantee
  FROM pg_attribute AS attribute, aclexplode(attribute.attacl) AS acl
  UNION ALL
  SELECT format('EXECUTE ON FUNCTION %s', function.oid::regprocedure), acl.grantee
  FROM pg_proc AS function, aclexplode(function.proacl) AS acl
  WHERE acl.grantee <> function.proowner
) AS rights
JOIN pg_roles AS roles ON roles.oid = rights.grantee
WHERE roles.rolname = ANY($1)
ORDER BY rights.what, whose
