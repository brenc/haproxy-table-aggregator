#!/usr/bin/env bash
# Runs a command in the reference CI environment (scripts/ci/Dockerfile),
# exactly as .github/workflows/ci.yml does, so a CI result can be
# reproduced locally:
#
#   scripts/ci/run.sh make check
#   scripts/ci/run.sh make haproxy haproxy-verify compat
#
# The repository is mounted at /work and the command runs as the calling
# user. Reference HAProxy builds go to artifacts/ci/haproxy (not the host
# builds in artifacts/haproxy), and HTA_REFERENCE_BUILD=1 makes the
# HAProxy guard (scripts/verify-haproxy.sh) require the pinned reference
# binary digests. Go, module, and bun caches live outside the repository,
# in HTA_CI_CACHE (default ~/.cache/hta-ci), mounted at /cache: a module
# cache inside the tree would put third-party .go files where the linters
# look.
# The fixed /work path is what makes reference builds bit-identical
# between CI and a local run.
#
# Requires Docker. The image is built on first use and tagged by the
# Dockerfile's digest. With HTA_CI_IMAGE_DIR set (CI caches it), a missing
# image is loaded from <dir>/<tag>.tar when present and saved there after
# a build, so jobs do not each rebuild it from snapshot.debian.org.

set -euo pipefail

if [[ $# -eq 0 ]]; then
	echo "usage: scripts/ci/run.sh COMMAND [ARG...]" >&2
	exit 2
fi

root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
id=$(sha256sum "$root/scripts/ci/Dockerfile" | cut -c1-16)
tag=hta-ci:$id
cache=${HTA_CI_IMAGE_DIR:+$HTA_CI_IMAGE_DIR/$id.tar}
if ! docker image inspect "$tag" >/dev/null 2>&1; then
	if [[ -n $cache && -f $cache ]]; then
		docker load -i "$cache" >&2
	else
		docker build -t "$tag" "$root/scripts/ci" >&2
		if [[ -n $cache ]]; then
			mkdir -p "$(dirname "$cache")"
			docker save -o "$cache" "$tag"
		fi
	fi
fi
cache_dir=${HTA_CI_CACHE:-${XDG_CACHE_HOME:-$HOME/.cache}/hta-ci}
mkdir -p "$cache_dir/home"

tty=()
[[ -t 0 && -t 1 ]] && tty=(-t)
exec docker run --rm -i "${tty[@]}" --init \
	--user "$(id -u):$(id -g)" \
	-v "$root:/work" -w /work \
	-v "$cache_dir:/cache" \
	-e HOME=/cache/home \
	-e HAPROXY_ARTIFACTS=/work/artifacts/ci/haproxy \
	-e HTA_REFERENCE_BUILD=1 \
	-e CI="${CI:-}" \
	"$tag" "$@"
