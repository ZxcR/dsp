#!/bin/sh
# Redis holds money (TZ 6.3): nothing is evicted and every write goes to the
# append-only file, synced once a second. budgeter works with the data, lab only
# reads, and there is no default user. The file keeps hashes, not passwords.
set -eu
: "${REDIS_BUDGETER_PASSWORD:?}" "${REDIS_LAB_PASSWORD:?}" "${REDIS_MAXMEMORY:?}"

hash() { printf '%s' "$1" | sha256sum | cut -d' ' -f1; }

umask 077
cat >/data/users.acl <<ACL
user default off
user budgeter on #$(hash "$REDIS_BUDGETER_PASSWORD") ~* &* +@all -@dangerous +info
user lab on #$(hash "$REDIS_LAB_PASSWORD") %R~* resetchannels -@all +@read +@connection -@dangerous +info
ACL
# The server runs as the user redis.
chown redis /data/users.acl

exec docker-entrypoint.sh redis-server \
	--aclfile /data/users.acl \
	--maxmemory "$REDIS_MAXMEMORY" \
	--maxmemory-policy noeviction \
	--appendonly yes \
	--appendfsync everysec
