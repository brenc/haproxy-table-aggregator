#!/usr/bin/env bash
# Usage: scripts/shadow-slot-check.sh SLOT FILE...
#
# Stick-counter slot check for the htad staging shadow
# (docs/plans/19-staging-shadow.md, runbook step P3). Lists every
# stick-counter slot the HAProxy configuration FILEs use outside
# "# >>> htad-shadow" ... "# <<< htad-shadow" blocks: track-scN rules,
# scN_* fetches, and the generic sc_* fetches and sc-* actions that name a
# slot. Exits 0 when SLOT is used nowhere else and is below
# tune.stick-counters, 1 when it is not, 2 on a usage error. Pass every
# file HAProxy loads (each -f, and every file in a configuration
# directory). Lines it cannot attribute (Lua, SPOE, a slot that is not a
# literal) are printed for manual review and do not change the exit status.
# The default of 3 slots assumes a build without a changed MAX_SESS_STKCTR.
set -euo pipefail

if [ "$#" -lt 2 ] || ! [[ "$1" =~ ^[0-9]+$ ]]; then
	echo "usage: $0 SLOT FILE..." >&2
	exit 2
fi
slot=$1
shift
for f in "$@"; do
	if [ ! -r "$f" ]; then
		echo "$0: cannot read $f" >&2
		exit 2
	fi
done

awk -v want="$slot" '
function use(n, what) {
	if (n !~ /^[0-9]+$/) {
		review[++nr] = where ": slot " n " is not a literal: " what
		return
	}
	n += 0
	used[n] = used[n] where ": " what "\n"
}
# idx_first: the generic forms whose first argument is the gpc/gpt index
# and second the slot.
function args(s, idx_first,    a, n) {
	n = split(s, a, ",")
	gsub(/[ \t]/, "", a[1]); gsub(/[ \t]/, "", a[2])
	return idx_first ? a[2] : a[1]
}
FNR == 1 { inblock = 0 }
/^[ \t]*# >>> htad-shadow/ { inblock = 1; next }
/^[ \t]*# <<< htad-shadow/ { inblock = 0; next }
inblock { next }
{
	line = $0
	sub(/(^|[ \t])#.*$/, "", line)
	if (line ~ /^[ \t]*$/) next
	where = FILENAME ":" FNR
	text = line
	gsub(/^[ \t]+|[ \t]+$/, "", text)
	if (match(line, /(^|[ \t])tune\.stick-counters[ \t]+[0-9]+/)) {
		v = substr(line, RSTART, RLENGTH); sub(/.*[ \t]/, "", v); counters = v + 0; cset = where
	}
	if (line ~ /(^|[ \t])(lua-load|lua-load-per-thread|lua-prepend-path)[ \t]/ || line ~ /filter[ \t]+spoe/) {
		review[++nr] = where ": may track or read counters outside this check: " text
	}
	s = line
	while (match(s, /track-sc[0-9]+/)) {
		use(substr(s, RSTART + 8, RLENGTH - 8), text); s = substr(s, RSTART + RLENGTH)
	}
	s = line
	while (match(s, /(^|[^a-z0-9_])sc[0-9]+_[a-z]/)) {
		m = substr(s, RSTART, RLENGTH); sub(/^[^s]*sc/, "", m); sub(/_.*/, "", m)
		use(m, text); s = substr(s, RSTART + RLENGTH)
	}
	s = line
	while (match(s, /(^|[^a-z0-9_])sc_[a-z0-9_]+\([^)]*\)/)) {
		m = substr(s, RSTART, RLENGTH); s = substr(s, RSTART + RLENGTH)
		sub(/^[^s]*sc_/, "", m); name = m; sub(/\(.*/, "", name); a = m; sub(/^[^(]*\(/, "", a); sub(/\)$/, "", a)
		use(args(a, name ~ /^(get_gpc|get_gpt|gpc_rate|inc_gpc|clr_gpc)$/), text)
	}
	s = line
	while (match(s, /(^|[^a-z0-9_-])sc-[a-z0-9-]+\([^)]*\)/)) {
		m = substr(s, RSTART, RLENGTH); s = substr(s, RSTART + RLENGTH)
		sub(/^[^s]*sc-/, "", m); name = m; sub(/\(.*/, "", name); a = m; sub(/^[^(]*\(/, "", a); sub(/\)$/, "", a)
		use(args(a, name ~ /^(inc-gpc|set-gpt|add-gpc)$/), text)
	}
}
END {
	if (counters == "") { counters = 3; cset = "default" }
	for (n = 0; n < 64; n++) if (n in used) { printf "slot %d used outside the shadow blocks:\n", n; printf "%s", used[n] }
	printf "tune.stick-counters: %d (%s)\n", counters, cset
	for (i = 1; i <= nr; i++) print "review: " review[i]
	bad = 0
	if (want in used) { printf "FAIL: slot %d is already used\n", want; bad = 1 }
	if (want + 0 >= counters) { printf "FAIL: slot %d needs tune.stick-counters %d or more\n", want, want + 1; bad = 1 }
	if (!bad) printf "ok: slot %d is free\n", want
	exit bad
}
' "$@"
