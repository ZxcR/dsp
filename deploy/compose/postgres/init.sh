#!/bin/sh
# Runs once, when the data volume is empty: accounts and databases (TZ 3.2).
# control and billing each own their database and cannot connect to the other
# one; lab reads both, including the tables of future migrations.
set -eu

psql -v ON_ERROR_STOP=1 --username postgres --dbname postgres <<'SQL'
\getenv control_password CONTROL_PASSWORD
\getenv billing_password BILLING_PASSWORD
\getenv lab_password LAB_PASSWORD
CREATE ROLE control LOGIN PASSWORD :'control_password';
CREATE ROLE billing LOGIN PASSWORD :'billing_password';
CREATE ROLE lab LOGIN PASSWORD :'lab_password';
CREATE DATABASE control OWNER control;
CREATE DATABASE billing OWNER billing;
REVOKE ALL ON DATABASE control, billing, postgres, template1 FROM PUBLIC;
GRANT CONNECT ON DATABASE control, billing TO lab;
SQL

for db in control billing; do
	psql -v ON_ERROR_STOP=1 --username postgres --dbname "$db" -v owner="$db" <<'SQL'
GRANT USAGE ON SCHEMA public TO lab;
ALTER DEFAULT PRIVILEGES FOR ROLE :"owner" IN SCHEMA public GRANT SELECT ON TABLES TO lab;
-- PostgreSQL lets PUBLIC call every new function, and a SECURITY DEFINER one of a
-- future migration would write with the rights of the owner. Without IN SCHEMA:
-- with it the statement cannot take away this default.
ALTER DEFAULT PRIVILEGES FOR ROLE :"owner" REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;
-- Large objects would be a way to write that needs no right on any table.
REVOKE EXECUTE ON FUNCTION lo_creat(integer), lo_create(oid), lo_from_bytea(oid, bytea) FROM PUBLIC;
SQL
done
