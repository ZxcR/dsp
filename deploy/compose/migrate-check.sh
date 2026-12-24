#!/bin/sh
# Runs "make migrate" on a migrated system and fails unless every program with a
# database reports that it changed nothing, and Kafka that no topic was missing.
set -eu
status=0
out=$(make --no-print-directory migrate 2>&1) || status=$?
printf '%s\n' "$out"
if [ "$status" != 0 ]; then
	echo "FAIL make migrate failed" >&2
	exit 1
fi
failed=0
fail() { echo "FAIL the second run of the migrations: $*" >&2; failed=1; }
for service in control billing analytics lab; do
	printf '%s\n' "$out" | grep -F "\"service\":\"$service\"" |
		grep -qF '"msg":"no changes: all migrations of this program are applied"' ||
		fail "$service does not report that it changed nothing"
done
! printf '%s\n' "$out" | grep -qE '"msg":"(applied|migrations finished)"' || fail "a migration was applied"
! printf '%s\n' "$out" | grep -q '^created topic ' || fail "a topic was created"
printf '%s\n' "$out" | grep -qx 'all topics are as expected' || fail "kafkactl does not report the topics as expected"
[ "$failed" = 0 ] && echo "the second run of the migrations changed nothing"
exit $failed
