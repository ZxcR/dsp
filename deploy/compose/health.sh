#!/bin/sh
# Every container that must run is healthy, every storage answers to the account
# that uses it, and a message goes through Kafka.
#   OBS=0 leaves the observability containers out.
set -eu
here=$(dirname "$0")
dc() { "$here"/dc.sh "$@"; }
obs=""
[ "${OBS:-1}" = 0 ] || obs="--profile obs"
failed=0

# shellcheck disable=SC2086
services=$(dc $obs config --services)
for s in $services; do
	id=$(dc $obs ps -q "$s")
	if [ -z "$id" ]; then
		echo "FAIL $s: no running container"
		failed=1
		continue
	fi
	state=$(docker inspect -f '{{.State.Status}} {{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' "$id")
	if [ "$state" = "running healthy" ]; then
		echo "ok   $s: $state"
	else
		echo "FAIL $s: $state"
		failed=1
	fi
done

# The passwords stay inside the containers that already have them.
probe() {
	name=$1
	service=$2
	want=$3
	got=$(dc exec -T "$service" sh -c "$4" 2>&1) || true
	if printf '%s' "$got" | grep -q "$want"; then
		echo "ok   $name"
	else
		echo "FAIL $name: $got"
		failed=1
	fi
}
for u in control billing; do
	password=$(echo "$u" | tr '[:lower:]' '[:upper:]')_PASSWORD
	probe "postgres, $u in $u" postgres '^1$' "PGPASSWORD=\$$password psql -h postgres -U $u -d $u -Atc 'SELECT 1'"
done
probe "postgres, lab in control" postgres '^1$' 'PGPASSWORD=$LAB_PASSWORD psql -h postgres -U lab -d control -Atc "SELECT 1"'
probe "clickhouse, analytics" clickhouse '^1$' 'CLICKHOUSE_PASSWORD=$CLICKHOUSE_ANALYTICS_PASSWORD clickhouse-client --user analytics -q "SELECT 1"'
probe "clickhouse, lab" clickhouse '^1$' 'CLICKHOUSE_PASSWORD=$CLICKHOUSE_LAB_PASSWORD clickhouse-client --user lab -q "SELECT 1"'
probe "redis, budgeter" redis PONG 'REDISCLI_AUTH=$REDIS_BUDGETER_PASSWORD redis-cli --no-auth-warning --user budgeter ping'
probe "redis, lab" redis PONG 'REDISCLI_AUTH=$REDIS_LAB_PASSWORD redis-cli --no-auth-warning --user lab ping'
probe "aerospike, namespace dsp" aerospike 'dsp' 'asinfo -v namespaces'

if dc --profile tools run --rm -T --no-deps kafkactl health; then
	echo "ok   kafka: a message went through"
else
	echo "FAIL kafka (topics are created by make up and make migrate)"
	failed=1
fi
exit $failed
