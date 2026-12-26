#!/bin/sh
# The values Compose takes from the lines of a file of secrets:
#   env-value.sh <file>         every value, one a line
#   env-value.sh <file> <name>  the value of the last line of the name, if any
# As Compose 2.19 reads them: a quoted value ends at its closing quote, the rest
# of the line is ignored; otherwise a space and "#" start a comment.
set -eu
file=${1:?usage: env-value.sh <file> [name]}
[ -r "$file" ] || { echo "cannot read $file" >&2; exit 1; }
awk -v name="${2-}" '
	{
		sub(/\r$/, "")
		sub(/^[[:space:]]*(export[[:space:]]+)?/, "")
		if (!match($0, /^[A-Za-z_][A-Za-z0-9_.-]*/)) next
		key = substr($0, 1, RLENGTH)
		value = substr($0, RLENGTH + 1)
		if (!sub(/^[[:space:]]*[=:][[:space:]]*/, "", value)) next
		quote = substr(value, 1, 1)
		if ((quote == "\"" || quote == "\047") && (end = index(substr(value, 2), quote)))
			value = substr(value, 2, end - 1)
		else {
			if (at = index(value, " #")) value = substr(value, 1, at - 1)
			sub(/[[:space:]]+$/, "", value)
		}
		if (name == "") print value
		else if (key == name) last = value
	}
	END { if (name != "") print last }' "$file"
