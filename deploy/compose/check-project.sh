# To be sourced by the checks that need containers of their own, with here set
# to this folder. It gives them the project dsp-lab-check with temporary secrets
# and removes the project with its volumes when the script ends, also after an
# error, Ctrl+C or SIGTERM. The working project dsp-lab is never touched.
#
# Set test_container to the name of a container started outside the project.

# One run at a time: they share the project.
if command -v flock >/dev/null; then
	exec 9>>/tmp/dsp-lab-check.lock
	flock -n 9 || { echo "waiting for another check of dsp-lab-check"; flock 9; }
fi

check_dir=$(mktemp -d)
test_container=""
export DC_PROJECT=dsp-lab-check
export ENV_FILE="$check_dir/secrets"
# A tag of its own: the images of the working project keep theirs.
export IMAGE_VERSION=check
unset DC_FILE

dc() { "$here"/dc.sh "$@"; }

remove_project() {
	dc --profile obs --profile lease --profile tools down -v --remove-orphans -t 5
}

cleanup() {
	code=$?
	trap '' INT TERM
	[ -z "$test_container" ] || docker rm -f "$test_container" >/dev/null 2>&1 || true
	if [ -f "$ENV_FILE" ] && ! out=$(remove_project 2>&1); then
		echo "$out" >&2
		echo "cannot remove the project dsp-lab-check" >&2
		code=1
	fi
	rm -rf "$check_dir"
	exit "$code"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

"$here"/env.sh "$ENV_FILE" >/dev/null

# The sets of cores of compose.yaml are made for 8 logical ones: on a smaller
# machine (CI) Docker refuses to start such a container. CHECK_CPUS overrides
# the count, to try this.
cpus=${CHECK_CPUS:-$(docker info --format '{{.NCPU}}')}
if [ "$cpus" -lt 8 ]; then
	sed '/^[[:space:]]*cpuset:/d' "$here/compose.yaml" >"$check_dir/compose.yaml"
	export DC_FILE="$check_dir/compose.yaml"
fi

# Left by a run that was killed.
remove_project >/dev/null 2>&1
