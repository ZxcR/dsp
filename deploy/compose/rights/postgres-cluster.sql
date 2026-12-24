-- Everything that is one for the whole server: roles, memberships, databases,
-- settings of roles. The columns with password hashes are never read.
SELECT line FROM (
  SELECT format('role %s super=%s inherit=%s createrole=%s createdb=%s login=%s replication=%s bypassrls=%s',
      rolname, rolsuper, rolinherit, rolcreaterole, rolcreatedb, rolcanlogin, rolreplication, rolbypassrls) AS line
    FROM pg_roles WHERE rolname !~ '^pg_'
  UNION ALL
  SELECT format('member %s of %s', m.rolname, r.rolname)
    FROM pg_auth_members a JOIN pg_roles m ON m.oid = a.member JOIN pg_roles r ON r.oid = a.roleid
    WHERE m.rolname !~ '^pg_'
  UNION ALL
  SELECT format('database %s owner %s', datname, pg_get_userbyid(datdba)) FROM pg_database
  UNION ALL
  SELECT format('database %s grant %s to %s grantable=%s', datname, x.privilege_type,
      CASE x.grantee WHEN 0 THEN 'PUBLIC' ELSE pg_get_userbyid(x.grantee) END, x.is_grantable)
    FROM pg_database, aclexplode(coalesce(datacl, acldefault('d', datdba))) x WHERE x.grantee <> datdba
  UNION ALL
  SELECT format('tablespace %s grant %s to %s', spcname, x.privilege_type,
      CASE x.grantee WHEN 0 THEN 'PUBLIC' ELSE pg_get_userbyid(x.grantee) END)
    FROM pg_tablespace, aclexplode(spcacl) x WHERE x.grantee <> spcowner
  UNION ALL
  SELECT format('setting of role %s in database %s: %s', coalesce(pg_get_userbyid(nullif(setrole, 0)), 'all'),
      coalesce((SELECT datname FROM pg_database WHERE oid = setdatabase), 'all'), array_to_string(setconfig, ' '))
    FROM pg_db_role_setting
  UNION ALL
  SELECT format('parameter %s grant %s to %s', parname, x.privilege_type,
      CASE x.grantee WHEN 0 THEN 'PUBLIC' ELSE pg_get_userbyid(x.grantee) END)
    FROM pg_parameter_acl, aclexplode(paracl) x
) s ORDER BY line COLLATE "C";
