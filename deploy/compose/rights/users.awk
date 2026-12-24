# Reads a merged XML file of ClickHouse and prints the names of the children of
# the element "section" and of their children. Never a value: the file holds
# passwords.
BEGIN { RS = "<" }
NR == 1 || /^\?/ { next }
/^!--/ { if ($0 !~ /-->/) comment = 1; next }
comment { if ($0 ~ /-->/) comment = 0; next }
{
	tag = $0
	sub(/>.*/, "", tag)
	closing = sub(/^\//, "", tag)
	empty = sub(/\/$/, "", tag)
	sub(/[ \t\n].*/, "", tag)
	if (closing) {
		if (--depth == 1) inside = 0
		next
	}
	depth++
	if (depth == 2 && tag == section) inside = 1
	else if (inside && depth == 3) { name = tag; print name }
	else if (inside && depth == 4) print name, tag
	if (empty) depth--
}
