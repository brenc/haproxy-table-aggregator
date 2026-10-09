# shellcheck shell=bash
# Pinned compatibility inputs, sourced by scripts/build-haproxy.sh and
# scripts/verify-haproxy.sh and hashed into CI's HAProxy cache key. These
# are the only HAProxy releases the upstream matrix accepts.
#
# HAPROXY_SHA256: the release tarball digests (they match haproxy.org's
# published .sha256 files). HAPROXY_VERSION_STRING: what the stock build
# reports in `haproxy -vv` (release plus upstream commit, no
# EXTRAVERSION). HAPROXY_REFERENCE_SHA256: the binary digests
# scripts/build-haproxy.sh produces in the reference CI environment
# (scripts/ci/Dockerfile, HAPROXY_ARTIFACTS=/work/artifacts/ci/haproxy);
# any other environment produces other digests, which the guard accepts
# only outside that environment and only with matching build provenance.

# shellcheck disable=SC2034 # read by the scripts that source this file
declare -A HAPROXY_SHA256=(
	[3.4.6]=791e1815f8af6e8b850a227a9a0a190f3d3478c9e8d38a0f51c98b7f4bfe368b
	[3.2.25]=d59a68d0daef7b5c596b019b742089788ff1748513ef96e71fe7b3943577866e
)
# shellcheck disable=SC2034
declare -A HAPROXY_VERSION_STRING=(
	[3.4.6]=3.4.6-56332c5
	[3.2.25]=3.2.25-70469d3
)
# shellcheck disable=SC2034
declare -A HAPROXY_REFERENCE_SHA256=(
	[3.4.6]=73ef9f4420d03507d8d7b3329cb4a2e538bfbe1c30bb1f009730a707acd1853b
	[3.2.25]=ced7965de6b656c8ec4a4c8e2149eaa5562e86eb106b5d32440ddfe2c849487d
)
# shellcheck disable=SC2034
DEFAULT_VERSIONS=(3.4.6 3.2.25)
# shellcheck disable=SC2034
AWSLC_VERSION=5.11.0
# shellcheck disable=SC2034
AWSLC_SHA256=8cb24c6e6be1fa7ff05075c4560ca8b537a7ef48f9e6f465af4ea455794d74f4
