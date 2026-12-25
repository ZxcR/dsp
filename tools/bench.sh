#!/bin/sh
# "make bench" (TZ 9.3): runs the benchmarks and compares them with
# bench/baseline.txt through benchstat. Fails if a benchmark of the baseline got
# worse in time, bytes or allocations per operation by a significant and large
# enough amount, or is not measured any more. A baseline is good for the machine
# it was made on only.
#   SAVE=1              write the baseline instead of comparing with it
#   BENCH_MAX_SLOWDOWN  percent allowed, 10
#   BENCH, BENCH_PKGS   which benchmarks of which packages, all
#   BENCH_COUNT         runs of each; fewer than 6 give benchstat no interval
#   BENCH_TIME          of one run, 1s
#   BENCH_BASELINE      bench/baseline.txt
#   BENCH_NEW           a file with results to compare instead of running
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"
baseline=${BENCH_BASELINE:-bench/baseline.txt}
limit=${BENCH_MAX_SLOWDOWN:-10}
case $limit in
*[!0-9.]* | .) echo "BENCH_MAX_SLOWDOWN: want a number of percent, got '$limit'" >&2; exit 1 ;;
esac
if [ "${SAVE:-}" != 1 ] && [ ! -f "$baseline" ]; then
	echo "no $baseline: create it on this machine, with nothing else running, by" >&2
	echo "    make bench SAVE=1" >&2
	exit 1
fi

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
new=${BENCH_NEW:-}
if [ -z "$new" ]; then
	new=$tmp/new.txt
	echo "running the benchmarks, several minutes..."
	# One package at a time: benchmarks that run together disturb each other.
	# shellcheck disable=SC2086
	go test -p 1 -run '^$' -bench "${BENCH:-.}" -benchmem -count "${BENCH_COUNT:-6}" \
		-benchtime "${BENCH_TIME:-1s}" ${BENCH_PKGS:-./...} >"$new" || { cat "$new"; exit 1; }
fi
if ! grep -q '^Benchmark' "$new"; then
	echo "no benchmark ran" >&2
	exit 1
fi

if [ "${SAVE:-}" = 1 ]; then
	mkdir -p "$(dirname "$baseline")"
	cp "$new" "$baseline"
	echo "$baseline written"
	exit 0
fi

cp "$baseline" "$tmp/baseline"
cp "$new" "$tmp/now"
benchstat() { go tool -modfile="$root/tools/bench/go.mod" benchstat "$@"; }
benchstat baseline="$tmp/baseline" now="$tmp/now"
# The same as a table that can be read by a program.
benchstat -format csv baseline="$tmp/baseline" now="$tmp/now" >"$tmp/table.csv" 2>/dev/null

# Rows of a table: name, old, CI, new, CI, change, "p=... n=...". The change is
# "~" when it is not significant.
awk -F, -v limit="$limit" '
	/^pkg: / { pkg = substr($0, 6); next }
	$1 == "" && $2 != "" { unit = $2; next }
	$0 == "" { unit = ""; next }
	$1 == "geomean" || (unit != "sec/op" && unit != "B/op" && unit != "allocs/op") { next }
	{
		name = pkg " " $1 " " unit
		if ($4 == "") { print "FAIL not measured now: " name; failed = 1; next }
		if ($2 == "") { print "new, not in the baseline: " name; next }
		compared++
		if ($6 == "~") next
		change = $6
		sub(/%$/, "", change)
		# Without a percent the baseline is zero. A few bytes come and go with
		# the reuse of buffers.
		worse = $4 > $2 && ($2 == 0 || change + 0 > limit)
		if (unit == "B/op" && $4 - $2 < 16) worse = 0
		if (unit == "allocs/op" && $4 - $2 < 1) worse = 0
		if (worse) { printf "FAIL worse: %s: %s -> %s %s\n", name, $2, $4, $6; failed = 1 }
	}
	END {
		if (!compared) { print "FAIL nothing to compare: was the baseline made on another machine?"; failed = 1 }
		if (!failed) print "no benchmark got worse by more than " limit "%"
		exit failed
	}
' "$tmp/table.csv"
