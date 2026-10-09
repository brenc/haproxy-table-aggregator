#!/usr/bin/env bash
# Guards the upstream compatibility matrix: refuses any HAProxy binary
# that is not a stock build of a pinned release.
#
# Usage: scripts/verify-haproxy.sh [VERSION...]   (default: every pinned one)
#
# For each version, $HAPROXY_ARTIFACTS/<version> (default
# artifacts/haproxy) must hold the binary and the build-info.txt that
# scripts/build-haproxy.sh wrote next to it, and:
#
#   - the version is pinned in scripts/haproxy-pins.sh;
#   - build-info.txt records the pinned source and AWS-LC digests and
#     "patches: none";
#   - the binary's SHA-256 equals build-info.txt's binary_sha256;
#   - `haproxy -vv` reports exactly the pinned upstream version string
#     (an EXTRAVERSION or a different commit is refused);
#   - with HTA_REFERENCE_BUILD=1 (set by scripts/ci/run.sh, so in CI and
#     in local reproductions of it), the binary's SHA-256 also equals the
#     pinned reference digest. A binary built from patched sources cannot
#     have that digest.
#
# Outside the reference environment the binary digest depends on the host
# toolchain and build path, so only provenance is checked; the guard says
# so in its output, and such results are not reference results.
#
# Prints one line per accepted binary, "<version> <sha256> <kind>", and
# exits 1 on the first refusal.

set -euo pipefail

root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
# shellcheck source=scripts/haproxy-pins.sh
. "$root/scripts/haproxy-pins.sh"
out_root=${HAPROXY_ARTIFACTS:-$root/artifacts/haproxy}

refuse() {
	echo "verify-haproxy: $1: refused: $2" >&2
	exit 1
}

# field FILE NAME: the value of a "name: value" line.
field() {
	sed -n "s/^$2: //p" "$1" | head -n 1
}

verify() {
	local v=$1
	local want_src=${HAPROXY_SHA256[$v]:-}
	[[ -n $want_src ]] || refuse "$v" "not a pinned release (pinned: ${!HAPROXY_SHA256[*]})"
	local dir="$out_root/$v" bin="$out_root/$v/haproxy" info="$out_root/$v/build-info.txt"
	[[ -x $bin ]] || refuse "$v" "no executable $bin (run make haproxy)"
	[[ -f $info ]] || refuse "$v" "no $info: not built by scripts/build-haproxy.sh"
	[[ $(field "$info" version) == "$v" ]] || refuse "$v" "build-info.txt is for $(field "$info" version)"
	[[ $(field "$info" source_sha256) == "$want_src" ]] ||
		refuse "$v" "source digest $(field "$info" source_sha256), pinned $want_src"
	[[ $(field "$info" patches) == none ]] || refuse "$v" "patches: $(field "$info" patches)"
	[[ $(field "$info" awslc_sha256) == "$AWSLC_SHA256" ]] ||
		refuse "$v" "AWS-LC digest $(field "$info" awslc_sha256), pinned $AWSLC_SHA256"
	local got
	got=$(sha256sum "$bin" | cut -d' ' -f1)
	[[ $got == "$(field "$info" binary_sha256)" ]] ||
		refuse "$v" "binary sha256 $got differs from build-info.txt $(field "$info" binary_sha256)"
	local reported
	reported=$("$bin" -vv 2>/dev/null | sed -n 's/^HAProxy version \([^ ]*\) .*/\1/p' | head -n 1)
	[[ $reported == "${HAPROXY_VERSION_STRING[$v]}" ]] ||
		refuse "$v" "reports version '$reported', pinned ${HAPROXY_VERSION_STRING[$v]}"
	local kind="host build (provenance checked; not the reference digest)"
	if [[ ${HTA_REFERENCE_BUILD:-} == 1 ]]; then
		[[ $got == "${HAPROXY_REFERENCE_SHA256[$v]}" ]] ||
			refuse "$v" "binary sha256 $got is not the pinned reference ${HAPROXY_REFERENCE_SHA256[$v]}"
		kind="reference build"
	fi
	echo "$v $got $kind ($dir)"
}

versions=("$@")
if [[ ${#versions[@]} -eq 0 ]]; then
	versions=("${DEFAULT_VERSIONS[@]}")
fi
for v in "${versions[@]}"; do
	verify "$v"
done
