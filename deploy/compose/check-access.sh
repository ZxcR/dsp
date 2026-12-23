#!/bin/sh
# Checks on the running system that each account and container can do what
# TZ 3.2 and 3.3 give it and nothing else. Run it after "make up" and
# "make migrate"; it can be run again. Every refusal is matched against its
# reason, and stands next to a successful call of the same kind.
set -eu
here=$(dirname "$0")
dc() { "$here"/dc.sh "$@"; }
failed=0

# check <name> <pattern the output must contain> <command...>
check() {
	name=$1
	want=$2
	shift 2
	got=$("$@" 2>&1) || true
	if printf '%s' "$got" | grep -q "$want"; then
		echo "ok   $name"
	else
		echo "FAIL $name: $got"
		failed=1
	fi
}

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
check "pg: lab cannot insert into control" 'permission denied for table advertiser' pg lab control "INSERT INTO advertiser (name) VALUES ('x')"
check "pg: lab cannot update billing" 'permission denied for table account' pg lab billing "UPDATE account SET limit_micros = 1"
check "pg: lab cannot delete from billing" 'permission denied for table ledger_entry' pg lab billing "DELETE FROM ledger_entry"
check "pg: lab cannot create a table" 'permission denied for schema public' pg lab billing "CREATE TABLE x ()"
check "pg: lab cannot create a temporary table" 'permission denied to create temporary tables' pg lab control "CREATE TEMP TABLE x ()"
check "pg: lab cannot create a large object" 'permission denied for function lo_create' pg lab control "SELECT lo_create(0)"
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

# --- ClickHouse.
ch() { # user sql
	password=CLICKHOUSE_$(echo "$1" | tr '[:lower:]' '[:upper:]')_PASSWORD
	dc exec -T clickhouse sh -c "CLICKHOUSE_PASSWORD=\$$password clickhouse-client --user $1 -q \"\$0\"" "$2"
}
check "clickhouse: analytics reads analytics" '^[0-9]' ch analytics "SELECT count() FROM analytics.events"
check "clickhouse: lab reads analytics" '^[0-9]' ch lab "SELECT count() FROM analytics.events"
check "clickhouse: lab reads truth" '^[0-9]' ch lab "SELECT count() FROM truth.auctions"
check "clickhouse: lab cannot insert into analytics" 'ACCESS_DENIED' ch lab "INSERT INTO analytics.events (event_type) VALUES ('bill')"
check "clickhouse: lab cannot truncate analytics" 'ACCESS_DENIED' ch lab "TRUNCATE TABLE analytics.events"
check "clickhouse: lab cannot drop analytics" 'ACCESS_DENIED' ch lab "DROP TABLE analytics.events"
check "clickhouse: analytics cannot read truth" 'ACCESS_DENIED' ch analytics "SELECT count() FROM truth.auctions"

# The advice of a stopped migration is to look at system.processes. It shows the
# queries of the other account too, which is accepted (docs/decisions/006).
for u in analytics lab; do
	check "clickhouse: $u sees running queries" "^$u\$" ch $u "SELECT DISTINCT user FROM system.processes"
done
check "clickhouse: analytics sees its refreshable views" '^report_late_mv' ch analytics \
	"SELECT view FROM system.view_refreshes WHERE database = 'analytics' ORDER BY view"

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
check "redis: budgeter cannot drop the data" 'NOPERM' redis budgeter flushall
check "redis: no default user" 'NOAUTH\|AUTH' dc exec -T redis redis-cli get access-check
check "redis: the value is intact" '^1$' redis budgeter get access-check
check "redis: budgeter deletes" '^1$' redis budgeter del access-check
redis_info() { redis budgeter info "$1" | tr -d '\r'; }
check "redis: nothing is evicted" '^maxmemory_policy:noeviction$' redis_info memory
check "redis: the data is saved to disk" '^aof_enabled:1$' redis_info persistence

# --- Networks: who can reach what.
id_of() { dc ps -q "$1"; }
for pair in \
	"bidder:aerospike app kafka" "tracker:app kafka" "budgeter:app kafka redis" "profiler:aerospike app kafka" \
	"analytics:app clickhouse kafka" "control:app kafka postgres" "billing:app kafka postgres" "trainer:app" \
	"lab:aerospike app clickhouse postgres redis"; do
	service=${pair%%:*}
	got=$(docker inspect -f '{{range $name, $_ := .NetworkSettings.Networks}}{{$name}} {{end}}' "$(id_of "$service")" |
		tr ' ' '\n' | sed -n 's/^dsp-lab_//p' | sort | tr '\n' ' ')
	check "networks: $service" "^${pair#*:} \$" echo "$got"
done
tool=$(dc config --images redis)
reach() { # service host port
	docker run --rm --network "container:$(id_of "$1")" --memory 32m --entrypoint sh "$tool" \
		-c "nc -z -w 3 $2 $3 && echo reached || echo refused"
}
check "network: control reaches postgres" '^reached$' reach control postgres 5432
check "network: tracker does not reach postgres" '^refused$' reach tracker postgres 5432
check "network: budgeter reaches redis" '^reached$' reach budgeter redis 6379
check "network: bidder does not reach redis" '^refused$' reach bidder redis 6379
check "network: analytics reaches clickhouse" '^reached$' reach analytics clickhouse 9000
check "network: control does not reach clickhouse" '^refused$' reach control clickhouse 9000
check "network: profiler reaches aerospike" '^reached$' reach profiler aerospike 3000
check "network: tracker does not reach aerospike" '^refused$' reach tracker aerospike 3000
check "network: trainer does not reach kafka" '^refused$' reach trainer kafka 9092

# --- File folders: the images have no shell, so another container takes the
# mounts and the user of the service.
as() { # service shell-command
	docker run --rm --volumes-from "$(id_of "$1")" --user 65532:65532 --network none --memory 32m \
		--entrypoint sh "$tool" -c "$2"
}
for folder in "snapshots control bidder tracker" "uploads/segments control profiler" \
	"raw/events analytics billing" "training analytics trainer" "models trainer bidder"; do
	# shellcheck disable=SC2086
	set -- $folder
	file=/var/lib/dsp/$1/access-check
	writer=$2
	shift 2
	check "files: $writer writes ${file%/*}" '^written$' as "$writer" "echo written >$file && cat $file"
	for reader in "$@"; do
		check "files: $reader reads it" '^written$' as "$reader" "cat $file"
		check "files: $reader cannot write it" 'Read-only file system' as "$reader" "echo x >>$file"
	done
	as "$writer" "rm $file" || failed=1
done

[ "$failed" = 0 ] && echo "all access checks passed" || echo "some access checks failed"
exit $failed
