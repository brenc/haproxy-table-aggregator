# Developer and CI entry points. `make check` is the gate every phase must
# pass. Tools are pinned in tools/*.mod and built by the toolchain that
# go.mod selects, so no global installs are needed. dprint (Markdown) is
# pinned in package.json and installed locally with bun.

GO ?= go
GOLANGCI_LINT = $(GO) tool -modfile=tools/golangci-lint.mod golangci-lint
GOVULNCHECK = $(GO) tool -modfile=tools/govulncheck.mod govulncheck
ACTIONLINT = $(GO) tool -modfile=tools/actionlint.mod actionlint
# dprint's launcher may be a Node script or the native binary, depending
# on how bun installed it; `bun run --bun` runs either without Node, so bun
# stays the one non-Go prerequisite.
DPRINT_BIN = node_modules/.bin/dprint
DPRINT = bun run --bun dprint

# Per-target budget for the bounded fuzz smoke; long fuzzing is manual.
# FUZZMINIMIZETIME caps how long each newly interesting input is minimized,
# so large seeds cannot consume the smoke budget without fuzzing.
FUZZTIME ?= 10s
FUZZMINIMIZETIME ?= 1s

# Local lab (docs/plans/01-local-lab.md). HAPROXY_BIN may be any stock
# haproxy; the default is the pinned build from `make haproxy`.
# HAPROXY_ARTIFACTS is where `make haproxy` builds the pinned releases and
# where the upstream matrix targets take them from; scripts/ci/run.sh
# points it at artifacts/ci/haproxy for the reference builds.
HAPROXY_VERSIONS ?= 3.4.6 3.2.25
HAPROXY_ARTIFACTS ?= $(CURDIR)/artifacts/haproxy
export HAPROXY_ARTIFACTS
HAPROXY_BIN ?= $(HAPROXY_ARTIFACTS)/3.4.6/haproxy
LAB_RECORD_DIR = $(CURDIR)/artifacts/lab-runs

# The upstream matrix (lab-test, compat, qualify-pinned,
# peerwire-captures) runs a version only after scripts/verify-haproxy.sh
# accepts its binary, and pins every lab of that run to the accepted
# digest (HTA_HAPROXY_SHA256), so a patched or swapped binary cannot
# enter it. Shell fragment: sets bin, guard (the verdict line), and sha
# for version $$v; the qualification runner records the verdict.
GUARDED = bin=$(HAPROXY_ARTIFACTS)/$$v/haproxy; \
	guard=$$(scripts/verify-haproxy.sh $$v) || exit 1; \
	echo "guard: $$guard"; sha=$$(echo "$$guard" | cut -d' ' -f2)

.PHONY: check fmt fmt-check lint lint-ci test test-race fuzz-smoke vuln \
	tidy-check tools-update haproxy haproxy-verify lab lab-smoke lab-test \
	peerwire-captures qualify qualify-pinned compat load load-sweep

check: fmt-check tidy-check lint lint-ci test-race vuln

fmt: $(DPRINT_BIN)
	$(GOLANGCI_LINT) fmt
	$(DPRINT) fmt

fmt-check: $(DPRINT_BIN)
	$(GOLANGCI_LINT) fmt --diff
	$(DPRINT) check

$(DPRINT_BIN): package.json bun.lock
	bun install --frozen-lockfile
	@touch $@

lint:
	$(GOLANGCI_LINT) run

# Validates the CI workflows (and, when shellcheck is on PATH, as in the
# CI image, their shell steps). This is configuration validation only; it
# is not evidence that a remote run happened.
lint-ci:
	$(ACTIONLINT) $(wildcard .github/workflows/*.yml .github/workflows/*.yaml)

test:
	$(GO) test ./...

test-race:
	$(GO) test -race ./...

# Runs every Fuzz target once for FUZZTIME. Go only fuzzes one target per
# invocation, hence the loop.
fuzz-smoke:
	@set -e; pkgs=$$($(GO) list ./...); for pkg in $$pkgs; do \
		list=$$($(GO) test -list '^Fuzz' $$pkg) || exit 1; \
		for fn in $$(echo "$$list" | grep '^Fuzz' || true); do \
			echo "fuzz $$pkg $$fn"; \
			$(GO) test -run='^$$' -fuzz="^$$fn$$" -fuzztime=$(FUZZTIME) \
				-fuzzminimizetime=$(FUZZMINIMIZETIME) $$pkg; \
		done; \
	done

vuln:
	$(GOVULNCHECK) ./...

tidy-check:
	$(GO) mod tidy -diff

# Tool modfiles are deliberately not tidied: golangci-lint asks that its
# dependency set stay exactly as `go get -tool` resolved it.

# Bumps pinned tools to their latest releases; review the diff before
# committing.
tools-update:
	cd tools && $(GO) get -tool -modfile=golangci-lint.mod \
		github.com/golangci/golangci-lint/v2/cmd/golangci-lint@latest
	cd tools && $(GO) get -tool -modfile=govulncheck.mod \
		golang.org/x/vuln/cmd/govulncheck@latest
	cd tools && $(GO) get -tool -modfile=actionlint.mod \
		github.com/rhysd/actionlint/cmd/actionlint@latest

# Builds the pinned stock HAProxy releases into $(HAPROXY_ARTIFACTS).
haproxy:
	scripts/build-haproxy.sh $(HAPROXY_VERSIONS)

# Refuses any binary in $(HAPROXY_ARTIFACTS) that is not a stock build of
# a pinned release (scripts/verify-haproxy.sh).
haproxy-verify:
	scripts/verify-haproxy.sh $(HAPROXY_VERSIONS)

# Starts the two-node lab and tears it down on Ctrl-C.
lab:
	$(GO) run ./cmd/htalab -haproxy $(abspath $(HAPROXY_BIN)) \
		-record-dir $(LAB_RECORD_DIR)

# Creates the lab, sends 10 requests to node a and 20 to node b, checks the
# counts, and tears it down.
lab-smoke:
	$(GO) run ./cmd/htalab -haproxy $(abspath $(HAPROXY_BIN)) -smoke \
		-record-dir $(LAB_RECORD_DIR)

# Runs the lab integration tests (race detector on) against each pinned
# build, recording each run's Go/HAProxy identity in artifacts/lab-runs.
# This includes the live peers-protocol captures in internal/peerwire and
# the daemon's live session tests in internal/sources and cmd/htad.
lab-test:
	@set -e; for v in $(HAPROXY_VERSIONS); do \
		echo "lab-test haproxy $$v"; $(GUARDED); \
		HTA_HAPROXY=$$bin HTA_HAPROXY_SHA256=$$sha HTA_HAPROXY_GUARD="$$guard" \
		HTA_HAPROXY_VERSION=$$v HTA_LAB_RECORD_DIR=$(LAB_RECORD_DIR) \
		$(GO) test -race -count=1 -timeout 15m -v ./internal/... ./cmd/...; \
	done

# Failure qualification (docs/plans/16-failure-qualification.md): runs the
# manifest's scenarios (internal/qualify/manifest.json) against one stock
# HAProxy, HTA_HAPROXY (absolute path; required, as for the lab tests), and
# writes report.json and summary.txt to a new directory under
# artifacts/qualify. Exits nonzero on any violation.
qualify:
	HTA_HAPROXY="$(HTA_HAPROXY)" $(GO) run ./cmd/htaqualify -go $(GO) \
		-out $(CURDIR)/artifacts/qualify

# Runs the qualification against each pinned build in turn, and fails if
# any of them fails.
qualify-pinned:
	@rc=0; for v in $(HAPROXY_VERSIONS); do \
		echo "qualify haproxy $$v"; $(GUARDED); \
		HTA_HAPROXY=$$bin HTA_HAPROXY_SHA256=$$sha HTA_HAPROXY_GUARD="$$guard" \
		$(GO) run ./cmd/htaqualify -go $(GO) \
			-out $(CURDIR)/artifacts/qualify || rc=1; \
	done; exit $$rc

# Upstream compatibility suite (docs/plans/17-compatibility-ci.md): for
# each pinned version, the guard, then the required contracts listed in
# internal/qualify/compat.json (plaintext loopback, mutual TLS, the
# multithreaded reload smoke, single-section reload continuity, and the
# known upstream defect U1 reproducing as documented), judged by the
# qualification runner: any failure, skip, or leftover fails. Each
# version gets its own report under artifacts/compat. Exits nonzero if
# any version fails.
compat:
	@rc=0; for v in $(HAPROXY_VERSIONS); do \
		echo "compat haproxy $$v"; $(GUARDED); \
		HTA_HAPROXY=$$bin HTA_HAPROXY_SHA256=$$sha HTA_HAPROXY_GUARD="$$guard" \
		$(GO) run ./cmd/htaqualify -go $(GO) \
			-manifest internal/qualify/compat.json \
			-out $(CURDIR)/artifacts/compat || rc=1; \
	done; exit $$rc

# Load qualification (docs/plans/18-load-qualification.md): the frozen
# baseline recipe in internal/qualify/load.json (four nodes over mutual
# TLS, 100000 keys and 10000 req/s per source, steady, churn, an
# aggregator restart, decay, and expiry), run by the qualification
# runner against each pinned build after the guard. Reports go to
# artifacts/load/<UTC time>-haproxy-<version>/ (report.json, summary.txt,
# records/ with the daemon's CPU profiles). About 20 minutes per build;
# an explicit job, never part of lab-test or check. Exits nonzero if any
# build fails its qualification. `make load HAPROXY_VERSIONS=3.4.6` runs
# one build.
load:
	@rc=0; for v in $(HAPROXY_VERSIONS); do \
		echo "load haproxy $$v"; $(GUARDED); \
		HTA_HAPROXY=$$bin HTA_HAPROXY_SHA256=$$sha HTA_HAPROXY_GUARD="$$guard" \
		$(GO) run ./cmd/htaqualify -go $(GO) -manifest internal/qualify/load.json \
			-out $(CURDIR)/artifacts/load || rc=1; \
	done; exit $$rc

# The labelled rate sweep after the baseline (internal/qualify/
# load-sweep.json): same lab and keys, increasing offered rates, to find
# the measured saturation boundary on this host. Informational; about 10
# minutes per build.
load-sweep:
	@rc=0; for v in $(HAPROXY_VERSIONS); do \
		echo "load-sweep haproxy $$v"; $(GUARDED); \
		HTA_HAPROXY=$$bin HTA_HAPROXY_SHA256=$$sha HTA_HAPROXY_GUARD="$$guard" \
		$(GO) run ./cmd/htaqualify -go $(GO) -manifest internal/qualify/load-sweep.json \
			-out $(CURDIR)/artifacts/load || rc=1; \
	done; exit $$rc

# Regenerates the committed peers-protocol capture fixtures (framing in
# internal/peerwire, table messages in internal/peermsg) from each pinned
# build. Review the diff: it should change only PIDs, ports, timestamps,
# and time-dependent counter fields (ages, remaining lifetimes).
peerwire-captures:
	@set -e; for v in $(HAPROXY_VERSIONS); do \
		echo "peerwire-captures haproxy $$v"; $(GUARDED); \
		HTA_HAPROXY=$$bin HTA_HAPROXY_SHA256=$$sha HTA_HAPROXY_GUARD="$$guard" \
		HTA_HAPROXY_VERSION=$$v HTA_LAB_RECORD_DIR=$(LAB_RECORD_DIR) \
		HTA_PEERWIRE_CAPTURE_DIR=$(CURDIR)/internal/peerwire/testdata/captures \
		HTA_PEERMSG_CAPTURE_DIR=$(CURDIR)/internal/peermsg/testdata/captures \
		$(GO) test -count=1 -run '^TestLive(Table)?Capture$$' -v \
			./internal/peerwire ./internal/peermsg; \
	done
