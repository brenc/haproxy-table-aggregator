# Reference build and test environment for CI and for reproducing CI
# locally (scripts/ci/run.sh). Every input is pinned: the base image by
# digest, Debian packages by a snapshot.debian.org timestamp (so apt
# resolves the same versions on every build), and bun by release and
# SHA-256. Go is Debian's, used only to fetch the toolchain go.mod pins
# (GOTOOLCHAIN=auto, verified against sum.golang.org); golangci-lint,
# govulncheck, actionlint, and dprint come from the repository's own pins.
#
# Changing anything here changes the reference HAProxy binary digests in
# scripts/haproxy-pins.sh; rebuild with `scripts/ci/run.sh make haproxy`
# and update them in the same change.
FROM debian:trixie-20260918-slim@sha256:a99cfc517144bc59b1978475ec53b46ecabec7e43635402ee5b77cc54cd1b20a

ARG SNAPSHOT=20260918T000000Z
ARG BUN_VERSION=1.4.2
ARG BUN_SHA256=c678040f14fe0440eb839d37cbd0ce4c051a32da72806ac97de6a6aab6bf728f

SHELL ["/bin/bash", "-euo", "pipefail", "-c"]

RUN rm -f /etc/apt/sources.list.d/debian.sources; \
    printf '%s\n' \
      "Types: deb" \
      "URIs: http://snapshot.debian.org/archive/debian/${SNAPSHOT}" \
      "Suites: trixie trixie-updates" \
      "Components: main" \
      "Check-Valid-Until: no" \
      "Signed-By: /usr/share/keyrings/debian-archive-keyring.gpg" \
      "" \
      "Types: deb" \
      "URIs: http://snapshot.debian.org/archive/debian-security/${SNAPSHOT}" \
      "Suites: trixie-security" \
      "Components: main" \
      "Check-Valid-Until: no" \
      "Signed-By: /usr/share/keyrings/debian-archive-keyring.gpg" \
      > /etc/apt/sources.list.d/snapshot.sources; \
    printf 'Acquire::Retries "5";\n' > /etc/apt/apt.conf.d/80-retries; \
    apt-get update; \
    apt-get install -y --no-install-recommends \
      ca-certificates curl git make gcc g++ cmake perl \
      liblua5.4-dev libpcre2-dev libcrypt-dev \
      golang-go unzip shellcheck procps; \
    rm -rf /var/lib/apt/lists/*

RUN curl -fsSL --retry 3 -o /tmp/bun.zip \
      "https://github.com/oven-sh/bun/releases/download/bun-v${BUN_VERSION}/bun-linux-x64-baseline.zip"; \
    echo "${BUN_SHA256}  /tmp/bun.zip" | sha256sum --check --status; \
    unzip -q /tmp/bun.zip -d /tmp/bun; \
    install -m 0755 /tmp/bun/bun-linux-x64-baseline/bun /usr/local/bin/bun; \
    rm -rf /tmp/bun /tmp/bun.zip

# Package versions as resolved, for the provenance record.
RUN dpkg-query -W -f '${Package} ${Version}\n' > /etc/hta-ci-packages.txt

ENV GOTOOLCHAIN=auto
