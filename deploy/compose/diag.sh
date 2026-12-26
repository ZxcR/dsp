#!/bin/sh
# State of the containers of dsp-lab and tails of their logs, for the journal of
# a failed run. The values of the file of secrets are replaced with [hidden]; the
# environment of the containers is not printed.
set -u
ENV_FILE=${ENV_FILE:-.env}
if [ ! -f "$ENV_FILE" ]; then
	echo "no file of secrets $ENV_FILE: nothing can be hidden, so nothing is printed" >&2
	exit 1
fi

reader=$(dirname "$0")/env-value.sh

# Each value, as it is written and as Compose reads it, and each long part of a
# list such as "1:<key>,2:<key>".
hide() {
	READER=$reader ENV_FILE=$ENV_FILE awk -v file="$ENV_FILE" '
		function add(value,    count, parts, i) {
			if (length(value) >= 8) secrets[value] = 1
			count = split(value, parts, /[:,]/)
			for (i = 1; i <= count; i++) if (length(parts[i]) >= 16) secrets[parts[i]] = 1
		}
		BEGIN {
			clean = "sh \"$READER\" \"$ENV_FILE\""
			while ((clean | getline value) > 0) add(value)
			while ((getline line < file) > 0) {
				if (line ~ /^[[:space:]]*#/ || !(at = index(line, "="))) continue
				value = substr(line, at + 1)
				gsub(/^["\047[:space:]]+|["\047[:space:]]+$/, "", value)
				add(value)
			}
		}
		{
			for (s in secrets)
				while ((at = index($0, s)) > 0)
					$0 = substr($0, 1, at - 1) "[hidden]" substr($0, at + length(s))
			print
		}'
}

{
	echo "== containers"
	docker compose -p dsp-lab ps -a
	ids=$(docker ps -aq --filter label=com.docker.compose.project=dsp-lab)
	# shellcheck disable=SC2086
	[ -z "$ids" ] || docker inspect -f '{{.Name}} {{.State.Status}} exit={{.State.ExitCode}} oom={{.State.OOMKilled}} restarts={{.RestartCount}}' $ids
	echo "== memory and disk"
	free -m
	df -h /
	echo "== logs"
	docker compose -p dsp-lab logs --no-color --tail=100
# DIAG_FILE keeps a copy, for the artifact of CI.
} 2>&1 | hide | tee "${DIAG_FILE:-/dev/null}"
