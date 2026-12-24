-- Every right inside one database. Objects are not named: each line stands for
-- "some object of this kind in this schema", so a migration that adds a table
-- changes nothing here, and a single extra grant adds a line.
WITH
objects (kind, schema, name, owner, acl, initial) AS (
  SELECT 'schema', n.nspname, n.nspname, n.nspowner,
      coalesce(n.nspacl, acldefault('n', n.nspowner)),
      (SELECT initprivs FROM pg_init_privs WHERE objoid = n.oid AND classoid = 'pg_namespace'::regclass AND objsubid = 0)
    FROM pg_namespace n WHERE n.nspname !~ '^pg_(toast|temp)'
  UNION ALL
  SELECT CASE c.relkind WHEN 'S' THEN 'sequence' ELSE 'table' END, n.nspname, c.relname, c.relowner,
      coalesce(c.relacl, acldefault((CASE c.relkind WHEN 'S' THEN 's' ELSE 'r' END)::"char", c.relowner)),
      (SELECT initprivs FROM pg_init_privs WHERE objoid = c.oid AND classoid = 'pg_class'::regclass AND objsubid = 0)
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE c.relkind IN ('r', 'v', 'm', 'S', 'f', 'p') AND n.nspname !~ '^pg_(toast|temp)'
  UNION ALL
  SELECT 'column', n.nspname, c.relname || '.' || a.attname, c.relowner, a.attacl,
      (SELECT initprivs FROM pg_init_privs WHERE objoid = c.oid AND classoid = 'pg_class'::regclass AND objsubid = a.attnum)
    FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE a.attacl IS NOT NULL AND n.nspname !~ '^pg_(toast|temp)'
  UNION ALL
  SELECT 'function', n.nspname, p.proname, p.proowner, coalesce(p.proacl, acldefault('f', p.proowner)),
      (SELECT initprivs FROM pg_init_privs WHERE objoid = p.oid AND classoid = 'pg_proc'::regclass AND objsubid = 0)
    FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
),
grants AS (
  SELECT o.*, x.grantee, x.privilege_type, x.is_grantable,
      CASE x.grantee WHEN 0 THEN 'PUBLIC' ELSE pg_get_userbyid(x.grantee) END AS to_role
    FROM objects o, aclexplode(o.acl) x
),
lines (line) AS (
  -- The owner of the database owns what its migrations make; anybody else would
  -- have every right on the object.
  SELECT format('%s in %s is owned by %s', kind, schema, pg_get_userbyid(owner)) FROM objects
    WHERE schema NOT IN ('pg_catalog', 'information_schema') AND NOT (kind = 'schema' AND schema = 'public')
      AND owner <> (SELECT datdba FROM pg_database WHERE datname = current_database())
  UNION
  -- In the schemas of the project: every right of anybody but the owner.
  SELECT format('%s in %s grant %s to %s grantable=%s', kind, schema, privilege_type, to_role, is_grantable) FROM grants
    WHERE schema NOT IN ('pg_catalog', 'information_schema') AND grantee <> owner
  UNION
  -- In the system schemas: what was granted after initdb, and everything the
  -- accounts of the project hold by name.
  SELECT format('system %s %s.%s grant %s to %s', g.kind, g.schema, g.name, g.privilege_type, g.to_role) FROM grants g
    WHERE g.schema IN ('pg_catalog', 'information_schema') AND g.grantee <> g.owner
      AND (g.to_role IN ('control', 'billing', 'lab')
        -- information_schema is made readable for everybody by initdb.
        OR NOT (g.schema = 'information_schema' AND g.to_role = 'PUBLIC' AND g.privilege_type IN ('SELECT', 'USAGE'))
        AND NOT EXISTS (SELECT FROM aclexplode(coalesce(g.initial,
              acldefault((CASE g.kind WHEN 'function' THEN 'f' WHEN 'schema' THEN 'n' ELSE 'r' END)::"char", g.owner))) i
            WHERE i.grantee = g.grantee AND i.privilege_type = g.privilege_type))
  UNION
  -- Revoked by init.sh: large objects would be a way to write without rights.
  SELECT format('PUBLIC may call %s: %s', p.oid::regprocedure,
        EXISTS (SELECT FROM aclexplode(coalesce(p.proacl, acldefault('f', p.proowner))) x WHERE x.grantee = 0))
    FROM pg_proc p WHERE p.proname IN ('lo_creat', 'lo_create', 'lo_from_bytea')
  UNION
  SELECT format('large object grant %s to %s', x.privilege_type, pg_get_userbyid(x.grantee))
    FROM pg_largeobject_metadata l, aclexplode(l.lomacl) x WHERE x.grantee <> l.lomowner
  UNION
  SELECT format('default of %s in %s for %s: %s to %s', pg_get_userbyid(d.defaclrole),
        coalesce((SELECT nspname FROM pg_namespace WHERE oid = d.defaclnamespace), 'every schema'), d.defaclobjtype,
        x.privilege_type, CASE x.grantee WHEN 0 THEN 'PUBLIC' ELSE pg_get_userbyid(x.grantee) END)
    FROM pg_default_acl d, aclexplode(d.defaclacl) x
)
SELECT line FROM lines ORDER BY line COLLATE "C";
