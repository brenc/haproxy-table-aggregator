#!/usr/bin/env bash
# Usage: scripts/shadow-summary.sh [FILE...]
#
# Summarizes htad staging shadow records (docs/plans/19-staging-shadow.md):
# the "htad-shadow v=1 ..." lines the shadow log profile writes, from FILEs
# or standard input, any syslog prefix included. It compares the current
# decision (a response with status CURRENT_DENY_STATUS, default 429, and
# a proxy-side termination code, from the existing local limiter) with
# the proposed ones (the shadow's local rule and the aggregate rule under
# authority) and lists, per key, only the requests whose decision the
# aggregate rule would change: admitted now, denied under the proposal.
# Those keys are the trial's benefit and false-positive candidates; no
# other key is printed. TOP (default 50) bounds the keys listed.
set -euo pipefail

awk -v deny="${CURRENT_DENY_STATUS:-429}" -v top="${TOP:-50}" '
function pct(n, d) { return d ? sprintf("%.1f%%", 100 * n / d) : "-" }
{
	i = index($0, "htad-shadow v=1 ")
	if (!i) next
	split("", f)
	n = split(substr($0, i + 16), kv, " ")
	for (j = 1; j <= n; j++) { e = index(kv[j], "="); if (e) f[substr(kv[j], 1, e - 1)] = substr(kv[j], e + 1) }
	records++
	ts = f["ts"] + 0
	if (ts && (first == "" || ts < first)) first = ts
	if (ts > last) last = ts
	if (f["auth"] == "-" || f["auth"] == "") { unevaluated++; next }
	evaluated++
	if (f["auth"] == "aggregate") authAgg++
	cur = (f["status"] == deny && f["term"] ~ /^P/)
	loc = (f["local"] == "deny")
	agg = (f["agg"] == "deny")
	curDeny += cur; locDeny += loc; aggDeny += agg
	if (loc && !cur) locOnly++
	if (cur && !loc) curOnly++
	if (agg && !cur) {
		changed++
		k = f["key"]
		if (!(k in reqs)) keys++
		reqs[k]++
		if (!((k, f["node"]) in seen)) { seen[k, f["node"]] = 1; nodelist[k] = nodelist[k] (nodelist[k] == "" ? "" : ",") f["node"] }
		if (f["agg_rate"] + 0 > maxAgg[k]) maxAgg[k] = f["agg_rate"] + 0
		if (f["local_rate"] + 0 > maxLoc[k]) maxLoc[k] = f["local_rate"] + 0
	}
}
END {
	printf "records                              %d\n", records
	printf "span (unix seconds)                  %s to %s\n", (first == "" ? "-" : first), (last ? last : "-")
	printf "not evaluated (no shadow fields)     %d\n", unevaluated
	printf "evaluated                            %d\n", evaluated
	printf "  under aggregate authority          %d (%s)\n", authAgg, pct(authAgg, evaluated)
	printf "  local (no published entry or lease) %d (%s)\n", evaluated - authAgg, pct(evaluated - authAgg, evaluated)
	printf "current denials (status %s, proxy)  %d\n", deny, curDeny
	printf "proposed local rule denies           %d\n", locDeny
	printf "  but current admitted               %d\n", locOnly
	printf "  current denied, local rule did not %d\n", curOnly
	printf "aggregate rule denies                %d\n", aggDeny
	printf "  changed decisions (admitted now)   %d (%s of evaluated)\n", changed, pct(changed, evaluated)
	printf "changed-decision keys                %d\n", keys
	shown = 0
	while (shown < top) {
		best = ""
		for (k in reqs) if (!(k in done) && (best == "" || reqs[k] > reqs[best] || reqs[k] == reqs[best] && k < best)) best = k
		if (best == "") break
		done[best] = 1; shown++
		printf "key %s changed=%d nodes=%s max_agg_rate=%d max_local_rate=%d\n", best, reqs[best], nodelist[best], maxAgg[best], maxLoc[best]
	}
}
' "$@"
