-- The rights on tables, columns and functions of the public schema that the roles named like $1 have:
-- what each is, as GRANT and REVOKE write it, and whose. The tables that a test makes for itself, named
-- `test_`, are left out. So is USAGE on the schema and on types: everybody has it, unless a deployment
-- takes it away.
SELECT rights.what, quote_ident(roles.rolname) AS whose
FROM (
  SELECT format('%s ON %s', acl.privilege_type, class.oid::regclass) AS what, acl.grantee
  FROM pg_class AS class, aclexplode(class.relacl) AS acl
  WHERE class.relname NOT LIKE 'test\_%'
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
WHERE roles.rolname LIKE $1
ORDER BY rights.what, whose
