#!/bin/sh
# Checks on a running project that each account of a storage can do what TZ 3.2
# gives it and nothing else. The storages must be up and migrated; it can be run
# again. The project is that of dc.sh.
#   check-storage.sh [postgres] [clickhouse] [redis]     default: all three
set -eu
here=$(dirname "$0")
dc() { "$here"/dc.sh "$@"; }
. "$here"/check-lib.sh

check_postgres() {
# --- PostgreSQL: psql over the network, so the password is asked.
pg() { # user database sql
	password=$(echo "$1" | tr '[:lower:]' '[:upper:]')_PASSWORD
	dc exec -T postgres sh -c "PGPASSWORD=\$$password psql -h postgres -U $1 -d $2 -v ON_ERROR_STOP=1 -Atc \"\$0\"" "$3"
}
check "pg: control works in control" '^[0-9]' pg control control "SELECT count(*) FROM advertiser"
check "pg: billing works in billing" '^[0-9]' pg billing billing "SELECT count(*) FROM account"
check "pg: billing cannot enter control" 'permission denied for database "control"' pg billing control "SELECT 1"
check "pg: control cannot enter billing" 'permission denied for database "billing"' pg control billing "SELECT 1"
check "pg: lab reads control" '^[0-9]' pg lab control "SELECT count(*) FROM campaign"
check "pg: lab reads billing" '^[0-9]' pg lab billing "SELECT count(*) FROM ledger_entry"
# This script runs on the working stand too (check-access.sh), so a probe that
# should be refused must change nothing when the rights are broken: no row
# matches, and the transaction is rolled back in any case.
refused() { # database sql: as lab
	pg lab "$1" "BEGIN; $2; ROLLBACK"
}
check "pg: lab cannot insert into control" 'permission denied for table advertiser' refused control "INSERT INTO advertiser (name) SELECT 'x' WHERE false"
check "pg: lab cannot update billing" 'permission denied for table account' refused billing "UPDATE account SET limit_micros = 1 WHERE false"
check "pg: lab cannot delete from billing" 'permission denied for table ledger_entry' refused billing "DELETE FROM ledger_entry WHERE false"
check "pg: lab cannot create a table" 'permission denied for schema public' refused billing "CREATE TABLE x ()"
check "pg: lab cannot create a temporary table" 'permission denied to create temporary tables' refused control "CREATE TEMP TABLE x ()"
check "pg: lab cannot create a large object" 'permission denied for function lo_create' refused control "SELECT lo_create(0)"
# Over the network the password decides: with "trust" every account could enter
# as any other.
check "pg: a wrong password is refused" 'password authentication failed' dc exec -T postgres sh -c \
	'PGPASSWORD=wrong psql -h postgres -U billing -d billing -Atc "SELECT 1"'
# A table of a future migration is readable by lab without a new grant.
pg control control "DROP TABLE IF EXISTS access_check; CREATE TABLE access_check ()" >/dev/null 2>&1 || true
check "pg: lab reads a new table of control" '^0$' pg lab control "SELECT count(*) FROM access_check"
pg control control "DROP TABLE IF EXISTS access_check" >/dev/null 2>&1 || true

# PostgreSQL lets everybody call a new function; a SECURITY DEFINER one would
# let lab change money with the rights of the owner.
for db in control billing; do
	fn="CREATE OR REPLACE FUNCTION access_check_fn() RETURNS integer LANGUAGE sql SECURITY DEFINER AS 'SELECT 1'"
	pg $db $db "$fn" >/dev/null 2>&1 || true
	check "pg: $db calls its own new function" '^1$' pg $db $db "SELECT access_check_fn()"
	check "pg: lab cannot call a new function of $db" 'permission denied for function access_check_fn' pg lab $db "SELECT access_check_fn()"
	pg $db $db "DROP FUNCTION IF EXISTS access_check_fn()" >/dev/null 2>&1 || true
done

# Then every right there is, against the lists in rights/.
catalog() { # database file
	dc exec -T postgres psql -U postgres -d "$1" -v ON_ERROR_STOP=1 -At <"$here/rights/$2"
}
same "pg: roles and databases" "$here/rights/postgres-cluster.txt" catalog postgres postgres-cluster.sql
for db in control billing; do
	same "pg: all rights in $db" "$here/rights/postgres-$db.txt" catalog $db postgres-database.sql
done
for db in postgres template1; do
	same "pg: all rights in $db" "$here/rights/postgres-system.txt" catalog $db postgres-database.sql
done
}

check_clickhouse() {
# --- ClickHouse.
ch() { # user sql
	password=CLICKHOUSE_$(echo "$1" | tr '[:lower:]' '[:upper:]')_PASSWORD
	dc exec -T clickhouse sh -c "CLICKHOUSE_PASSWORD=\$$password clickhouse-client --user $1 -q \"\$0\"" "$2"
}
check "clickhouse: analytics reads analytics" '^[0-9]' ch analytics "SELECT count() FROM analytics.events"
check "clickhouse: lab reads analytics" '^[0-9]' ch lab "SELECT count() FROM analytics.events"
check "clickhouse: lab reads truth" '^[0-9]' ch lab "SELECT count() FROM truth.auctions"
# Inserts no row when the right is there by mistake. TRUNCATE and DROP are not
# tried on a working table: the list of grants below covers them.
check "clickhouse: lab cannot insert into analytics" 'ACCESS_DENIED' ch lab "INSERT INTO analytics.events (event_type) SELECT 'bill' WHERE 0"
check "clickhouse: analytics cannot read truth" 'ACCESS_DENIED' ch analytics "SELECT count() FROM truth.auctions"

# The advice of a stopped migration is to look at system.processes. It shows the
# queries of the other account too, which is accepted (docs/decisions/006).
for u in analytics lab; do
	check "clickhouse: $u sees running queries" "^$u\$" ch $u "SELECT DISTINCT user FROM system.processes"
done
check "clickhouse: analytics sees its refreshable views" '^report_late_mv' ch analytics \
	"SELECT view FROM system.view_refreshes WHERE database = 'analytics' ORDER BY view"
check "clickhouse: a wrong password is refused" 'AUTHENTICATION_FAILED' dc exec -T clickhouse sh -c \
	'CLICKHOUSE_PASSWORD=wrong clickhouse-client --host clickhouse --user lab -q "SELECT 1"'
check "clickhouse: no default user" 'AUTHENTICATION_FAILED' dc exec -T clickhouse clickhouse-client --user default -q "SELECT 1"

# Neither account may list the users: the names come from the merged files of
# the server, which hold the passwords, so users.awk prints names only.
clickhouse_rights() {
	names() { # section file
		dc exec -T clickhouse awk -v "section=$1" "$(cat "$here/rights/users.awk")" "/var/lib/clickhouse/preprocessed_configs/$2" |
			LC_ALL=C sort
	}
	echo "# users of the files"
	names users users.xml
	echo "# places of users"
	names user_directories config.xml
	echo "# made by SQL"
	dc exec -T clickhouse find /var/lib/clickhouse/access -name '*.sql'
	for u in analytics lab; do
		echo "# grants of $u"
		grants=$(ch $u "SHOW GRANTS")
		printf '%s\n' "$grants" | LC_ALL=C sort
	done
}
same "clickhouse: all users and grants" "$here/rights/clickhouse.txt" clickhouse_rights
}

check_redis() {
# --- Redis.
redis() { # user command...
	password=REDIS_$(echo "$1" | tr '[:lower:]' '[:upper:]')_PASSWORD
	user=$1
	shift
	dc exec -T redis sh -c "REDISCLI_AUTH=\$$password redis-cli --no-auth-warning --user $user \"\$@\"" redis "$@"
}
check "redis: budgeter writes" '^OK' redis budgeter set access-check 1
check "redis: lab reads" '^1$' redis lab get access-check
check "redis: lab cannot write" 'NOPERM' redis lab set access-check 2
check "redis: lab cannot delete" 'NOPERM' redis lab del access-check
check "redis: lab cannot run a script" 'NOPERM' redis lab eval "return 1" 0
check "redis: lab cannot pause the server" 'NOPERM' redis lab client pause 1
# A dangerous command that only reads: FLUSHALL, let through by mistake, would
# erase the budgets. That it is forbidden too is in the list of rules below.
check "redis: budgeter cannot run dangerous commands" 'NOPERM' redis budgeter config get maxmemory
check "redis: a wrong password is refused" 'WRONGPASS' dc exec -T redis sh -c \
	'REDISCLI_AUTH=wrong redis-cli --no-auth-warning -h redis --user budgeter ping'
check "redis: no default user" 'NOAUTH\|AUTH' dc exec -T redis redis-cli get access-check
check "redis: the value is intact" '^1$' redis budgeter get access-check
check "redis: budgeter deletes" '^1$' redis budgeter del access-check
redis_info() { redis budgeter info "$1" | tr -d '\r'; }
check "redis: nothing is evicted" '^maxmemory_policy:noeviction$' redis_info memory
check "redis: the data is saved to disk" '^aof_enabled:1$' redis_info persistence

# Neither account may run ACL LIST: the file the server loads is read, and
# nobody may change the users of a running server. Hashes and passwords are
# cut out inside the container.
redis_rights() {
	users=$(dc exec -T redis sed -E 's/(^| )[#><!][^ ]+/\1<secret>/g' /data/users.acl)
	printf '%s\n' "$users" | LC_ALL=C sort
}
same "redis: all users and rules" "$here/rights/redis.txt" redis_rights
}

[ $# -gt 0 ] || set -- postgres clickhouse redis
for store in "$@"; do
	case $store in
	postgres | clickhouse | redis) "check_$store" ;;
	*) echo "unknown storage '$store'" >&2; exit 1 ;;
	esac
done

[ "$failed" = 0 ] && echo "all storage checks passed" || echo "some storage checks failed"
exit $failed
