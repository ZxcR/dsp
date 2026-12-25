#!/bin/sh
# "make bench" (TZ 9.3): runs the benchmarks and compares them with
# bench/baseline.txt through benchstat. Fails if a benchmark of the baseline got
# worse in time, bytes or allocations per operation by a significant and large
# enough amount, or is not measured any more. A baseline is good for the machine
# it was made on only.
#   SAVE=1              write the baseline instead of comparing with it
#   BENCH_MAX_SLOWDOWN  percent allowed, 10
#   BENCH, BENCH_PKGS   which benchmarks of which packages, all
#   BENCH_COUNT         passes, each runs every benchmark once; at least 6,
#                       fewer give benchstat no interval and nothing would fail
#   BENCH_TIME          of one run, 1s
#   BENCH_BASELINE      bench/baseline.txt
#   BENCH_NEW           a file with results to compare instead of running
#   BENCH_MAX_LOAD      cores that other programs may keep busy, 1.0; above it
#                       the measurement is invalid: exit code 3, no verdict
#   BENCH_LOAD_WINDOW   seconds watched before and after the passes, 5
#   BENCH_SAMPLE        for tests: a command that prints what sample() does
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

count=${BENCH_COUNT:-6}
max_load=${BENCH_MAX_LOAD:-1.0}
window=${BENCH_LOAD_WINDOW:-5}
case $count in
'' | *[!0-9]*) echo "BENCH_COUNT: want a number of passes, got '$count'" >&2; exit 1 ;;
esac
case $max_load in
*[!0-9.]* | .) echo "BENCH_MAX_LOAD: want a number of cores, got '$max_load'" >&2; exit 1 ;;
esac

# enough <file> <what>: every benchmark of the file has the 6 results that
# benchstat needs; with fewer it calls no change significant.
enough() {
	awk -v what="$2" '
		/^pkg: / { pkg = $2 }
		/^Benchmark/ && $2 ~ /^[0-9]+$/ { n[pkg " " $1]++ }
		END {
			for (b in n) if (n[b] < 6) { few++; name = b; runs = n[b] }
			for (b in n) total++
			if (!total) { print "no benchmark ran"; exit 1 }
			if (few) { printf "%s: %d benchmarks have fewer than 6 results, such as %s with %d\n", what, few, name, runs; exit 1 }
		}
	' "$1" >&2
}

# The seconds since boot, the idle ticks of all cores and their number.
sample() {
	if [ -n "${BENCH_SAMPLE:-}" ]; then
		$BENCH_SAMPLE
		return
	fi
	awk '
		NR == FNR { now = $1; next }
		$1 == "cpu" { idle = $5 + $6 }
		$1 ~ /^cpu[0-9]/ { cores++ }
		END { print now, idle, cores }
	' /proc/uptime /proc/stat
}
# Ticks of processor time of the finished children of this shell.
own() { sed 's/.*) //' "/proc/$$/stat" | awk '{ print $14 + $15 }'; }

# mark remembers this moment; others <when> fails if since then other programs
# kept more than max_load cores busy. A tick is 1/100 of a second.
mark() { at=$(sample); mine=$(own); }
others() {
	now=$(sample)
	printf '%s %s %s %s\n' "$at" "$mine" "$now" "$(own)" | awk -v max="$max_load" -v when="$1" '
		{
			t = $5 - $1
			if (t <= 0) exit 0
			load = $7 - (($6 - $2) + ($8 - $4)) / 100 / t
			printf "other load %s: %.2f cores\n", when, load
			if (load > max) {
				printf "INVALID measurement, no verdict: other programs kept %.2f cores busy %s, more than %s. Free the machine and run again.\n", load, when, max >"/dev/stderr"
				exit 3
			}
		}
	'
}
# The load of the window of BENCH_LOAD_WINDOW seconds.
quiet() {
	mark
	sleep "$window"
	others "$1" || exit 3
}

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
[ "${SAVE:-}" = 1 ] || enough "$baseline" "$baseline"
new=${BENCH_NEW:-}
if [ -z "$new" ]; then
	if [ "$count" -lt 6 ]; then
		echo "BENCH_COUNT: want 6 or more, got $count" >&2
		exit 1
	fi
	new=$tmp/new.txt
	# The tests are built once and then run pass after pass: a burst of other
	# load then does not fall on all the results of one benchmark.
	# shellcheck disable=SC2086
	go list -f '{{if or .TestGoFiles .XTestGoFiles}}{{.ImportPath}} {{.Dir}}{{end}}' ${BENCH_PKGS:-./...} >"$tmp/packages"
	n=0
	while read -r pkg dir; do
		[ -n "$pkg" ] || continue
		n=$((n + 1))
		go test -c -o "$tmp/$n.test" "$pkg"
		# Tests that do not start are an error, not a package without benchmarks.
		(cd "$dir" && exec "$tmp/$n.test" -test.list '^Benchmark') >"$tmp/list" 2>&1 </dev/null ||
			{ echo "FAIL the tests of $pkg do not start:"; cat "$tmp/list"; exit 1; } >&2
		if grep -q '^Benchmark' "$tmp/list"; then
			echo "$n $dir" >>"$tmp/benchmarked"
		fi
	done <"$tmp/packages"
	[ -f "$tmp/benchmarked" ] || { echo "no benchmark ran" >&2; exit 1; }
	quiet "before the benchmarks"
	echo "running the benchmarks in $count passes, several minutes..."
	: >"$new"
	pass=0
	while [ "$pass" -lt "$count" ]; do
		pass=$((pass + 1))
		echo "pass $pass of $count"
		mark
		# One package at a time, in its folder as go test does it.
		while read -r n dir; do
			(cd "$dir" && exec "$tmp/$n.test" -test.run '^$' -test.bench "${BENCH:-.}" -test.benchmem \
				-test.benchtime "${BENCH_TIME:-1s}" -test.timeout 10m) >"$tmp/one" 2>&1 </dev/null ||
				{ cat "$tmp/one"; exit 1; }
			cat "$tmp/one" >>"$new"
		done <"$tmp/benchmarked"
		others "during pass $pass" || exit 3
	done
	quiet "after the benchmarks"
fi
enough "$new" "the new results"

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
# Before the rows stand the names of the columns and their units. A table of a
# package that only one side has holds that side alone.
awk -F, -v limit="$limit" '
	# A name with a comma is quoted: its commas are not those of the table.
	/^"/ {
		match($0, /^"([^"]|"")*"/)
		quoted = substr($0, 2, RLENGTH - 2)
		rest = substr($0, RLENGTH + 1)
		gsub(/""/, "\"", quoted)
		gsub(/,/, "\001", quoted)
		$0 = quoted rest
	}
	/^pkg: / { pkg = substr($0, 6); next }
	$1 == "" && ($2 == "baseline" || $2 == "now") {
		only = ""
		if (!index($0 ",", ",now,")) only = "baseline"
		if (!index($0 ",", ",baseline,")) only = "now"
		next
	}
	$1 == "" && $2 != "" { unit = $2; next }
	$0 == "" { unit = ""; only = ""; next }
	$1 == "geomean" || (unit != "sec/op" && unit != "B/op" && unit != "allocs/op") { next }
	{
		bench = $1
		gsub("\001", ",", bench)
		name = pkg " " bench " " unit
		if (only == "baseline") { print "FAIL not measured now: " name; failed = 1; next }
		if (only == "now") { print "new, not in the baseline: " name; next }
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
