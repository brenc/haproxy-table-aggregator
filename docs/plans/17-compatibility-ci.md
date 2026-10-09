# 17 — Upstream compatibility and CI

Status: complete

Depends on: [16](16-failure-qualification.md).

## One-turn outcome

A reproducible local/CI matrix qualifies the explicitly supported upstream
versions and makes regression results inspectable by outside contributors.

## Work

- Run the public suite against pinned unmodified HAProxy 3.4.6 and 3.2.25 with
  recorded build options/digests. Cover plaintext loopback and the required mTLS
  path, plus a bounded multithreaded reload smoke.
- Record supported combinations only when all required gates pass. Keep patched
  experiments in a separately labeled optional comparison outside support results.
- Add CI that runs phase 00's `make check` and `make fuzz-smoke` plus the
  practical upstream integration matrix. Heavy load tests may be an explicit
  qualification job rather than every push.
- Pin CI dependencies and artifact provenance using current documentation.
  Keep permissions minimal and avoid secrets for the public local/CI test route.
- Add local commands matching CI and contribution instructions in this phase
  file, with pointers to implementation/test directories once they exist.
- Check original-code/fixture provenance and the MIT license before preparing
  public artifacts. No release publication or remote-repository creation here.

## Acceptance

- [x] Each upstream target has independent results for all required contracts.
- [x] A patched binary cannot accidentally enter the upstream matrix.
- [x] An outside contributor can reproduce the suite from documented prerequisites.
- [x] CI and local commands use the same pinned compatibility inputs.
- [x] Required-test skips, unsupported releases, and known defects are explicit.
- [x] CI configuration is validated locally; remote-run evidence is distinguished
      from configuration validation if no public remote exists yet.
- [x] Reports and short reproductions make failures actionable without private data.

These items cover the matrix and its tooling. They do not make either release
supported: see "What is and is not supported" (U1, phase 12).

## Stop and handoff

A known upstream failure blocks a support claim. Choose another unmodified
release or propose a contract change explicitly; do not silently require custom
patches. Running local checks does not imply that a remote CI run has occurred.

## Compatibility matrix

The upstream matrix is the pinned stock releases in
[`scripts/haproxy-pins.sh`](../../scripts/haproxy-pins.sh), each judged on its
own. One version's result never stands in for another's.

| Input                    | 3.4.6                                   | 3.2.25                                  |
| ------------------------ | --------------------------------------- | --------------------------------------- |
| Source tarball SHA-256   | `791e1815…368b`                         | `d59a68d0…866e`                         |
| Reported version         | `3.4.6-56332c5`                         | `3.2.25-70469d3`                        |
| Reference binary SHA-256 | `73ef9f44…853b`                         | `ced7965d…487d`                         |
| TLS library              | AWS-LC 5.11.0 (static, `8cb24c6e…74f4`) | AWS-LC 5.11.0 (static, `8cb24c6e…74f4`) |
| Patches                  | none                                    | none                                    |

Build options are those of `scripts/build-haproxy.sh` and are recorded per
build in `build-info.txt` and `haproxy-vv.txt` (uploaded by CI as the
`haproxy-provenance` artifact). The reference environment is
`scripts/ci/Dockerfile`: `debian:trixie-20260918-slim` by digest, Debian
packages from snapshot.debian.org at `20260918T000000Z` (gcc 14.2.0-19, cmake
3.31.6-2, Lua 5.4.7, PCRE2 10.46), bun 1.4.2 by SHA-256, and the Go toolchain
`go.mod` pins (fetched by `GOTOOLCHAIN=auto`). Two clean builds there, AWS-LC
included, gave the same binary digests.

Required contracts, each a scenario of
[`internal/qualify/compat.json`](../../internal/qualify/compat.json), run by
`make compat` once per version:

| Contract                                     | Scenarios (tests)                                                                                                                                                                                                               |
| -------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| C1 plaintext loopback (explicit lab option)  | lab smoke and key masking (`internal/lab`), live wire captures (`internal/peerwire`, `internal/peermsg`), sessions, snapshots, totals, rates, output, lease (`internal/sources`), enforcement and local protection (`cmd/htad`) |
| C2 required mutual TLS path                  | `TestLiveTLSSmoke`, `TestLiveTLSRejection`, `TestLiveTLSHAProxyRejects`, `TestLiveTLSReplacement` (`cmd/htad`)                                                                                                                  |
| C3 multithreaded reload smoke and continuity | `TestLiveReloadThreads` (nbthread 4, one-node and simultaneous reloads), `TestLiveReloadContinuity`, `TestLiveReloadSharedClock` (3.4 only; not applicable on 3.2)                                                              |
| C4 known upstream defect U1                  | `TestLiveReloadPeersSections` (`internal/lab`), `TestLiveReloadSidePeers` (`cmd/htad`): pass while U1 reproduces exactly as documented in phase 12                                                                              |
| C5 run integrity                             | runner checks: no failure, skip, timeout, or missing scenario; every lab used the guarded binary; nothing left behind                                                                                                           |

A skip anywhere in a required scenario, a missing measurement, or an
undeclared one is a violation (the phase 16 runner's rules). The full lab
suite (`make lab-test`) and the failure qualification (`make
qualify-pinned`) remain the heavy jobs.

### What is and is not supported

No release is declared supported yet. The README makes reload continuity a
hard compatibility gate, and phase 12 is blocked on upstream defect U1 (a
soft-stopping HAProxy 3.x process hands over only one peers section). A known
upstream failure blocks a support claim, so this phase records results, not
support.

- Passing on both pinned reference builds in the recorded runs (conditional
  results, not a support claim): C1–C5 above, which includes reload
  continuity for a node whose only peers section is the aggregator's,
  single-threaded and with nbthread 4. The nbthread 4 result was
  intermittent before the U4 follow-up (U4 below), which the daemon now
  tolerates.
- Not supported on either release: reload continuity on a node with more
  than one peers section (U1). The aggregator's own section survives a reload
  when its tables are declared before every other peers-attached table, but
  that rule is empirical and awaits the owner decision in phase 12; every
  other section loses its state on each reload.
- Not qualified here: load (phase 18), staging (phase 19), any other HAProxy
  release, OpenSSL or other TLS library builds, other operating systems or
  architectures, and any patched binary.
- Upstream findings U2 and U3 (phase 12) stand as measured, pending owner
  acceptance as documented limitations.
- Tolerated by the daemon on both releases with nbthread > 1 (U4, found
  here; fixed in the daemon by the phase 11 follow-up of 2026-10-09): a
  resync teach can omit an entry another thread updates while the teach
  runs. HAProxy then sends "finished" without it and delivers the entry
  as an ordinary update right after the daemon confirms the reply. The
  daemon now reconciles `snapshot.TeachSettle` (500 ms) after the reply,
  so the pushed entry confirms the teach instead of being reported lost;
  the cost is 500 ms more Syncing per resync. Residual: a push delayed
  beyond the window would still be reported lost (safe, costs authority
  for about two periods), and a key lost at the source and recreated at
  or above its count within the window goes undetected. The C3 smoke
  (`TestLiveReloadThreads`) stays a hard check; see the U4 record below.

When the owner settles U1 (a deployment constraint, a documented unsupported
mode, or a fixed upstream release), a release may be declared supported only
on a passing `make compat` for it in the reference environment plus the
heavy jobs.

### U4: entries omitted from a multithreaded teach

Found when the orchestrator's `make lab-test` on the final tree failed
`TestLiveReloadThreads` once on 3.2.25 (`artifacts/lab-test-17-final.log`,
lab record
`artifacts/lab-runs/20261009T044027.131583607Z-haproxy-3.2.25-70469d3-10s-TestLiveReloadThreads.json`).
At the simultaneous reload, node b's new session answered the daemon's resync
"finished" with 100 of its 101 entries; the daemon released the missing one
(Absent 1, Released 1), went Degraded for 20 s, and then held 101 entries
again with the count equal to HAProxy's and the responder's (172, later 180).
Every fixture kept its count. The omitted key's identity in that run is
inferred, not observed, because the diagnostic did not exist yet. The only key
that could return that way is the traffic key: a fixture is never updated
again, while the traffic key is updated 8 times a second and pushed live
(phase 12 found that entries a new worker learns late are not pushed to remote
peers, which rules out a late fixture). The test now logs, only when an absent
entry is reported, which key the finished reply left out and when it arrived.

Mechanism (source reading of `src/peers.c` and `src/stick_table.c`, same in
both releases; confirmed by the reviewer): a resync request sets
`teaching_origin = last_pushed = update`. Stage 1 then sends the updates after
that point and stage 2 sends those from the first update up to
`teaching_origin`. A request on another thread queues its entry as a pending
update; the pending-updates tasklet (`stktable_add_pend_updates`) later
re-keys it to a new update ID beyond `teaching_origin`, under the update write
lock, between the teacher's read-locked lookups. The entry is lost from the
teach only when that move lands after stage 1 has completed (earlier, stage 1
would send it under its new ID) and before stage 2 reaches its old ID: it is
then in neither stage's window, and "finished" goes out without it. The
ordinary push sends it after the learner confirms the resync, not with
"finished" itself. With one thread the teach of a small table runs in a single
applet call, so no request can interleave.

Reproduction: `TestLiveTeachUnderUpdates` (`internal/peersession`): 100
fixtures and 8 hot keys under continuous requests, with about 50 resync
requests in 10 s, each checked for existing keys missing before "finished".
It saturates the node, so it runs only with `HTA_TEACH_REPRO=1`
(`HTA_TEACH_REPRO=1 HTA_HAPROXY=$PWD/artifacts/haproxy/<v>/haproxy go test
-count=1 -run '^TestLiveTeachUnderUpdates$' -v ./internal/peersession`).
Observed, three runs per build (`artifacts/p17/b2/teach-<version>-{2,3,4}.log`):

| Build  | nbthread 1       | nbthread 4               |
| ------ | ---------------- | ------------------------ |
| 3.2.25 | 0 of 148 teaches | 11 of 147 teaches (7.5%) |
| 3.4.6  | 0 of 149 teaches | 7 of 149 teaches (4.7%)  |

Every omitted key was a hot key, and every one arrived as an ordinary update
within 200 ms of "finished". No fixture was ever omitted.

`TestLiveReloadThreads` at the smoke's own traffic (8 requests a second per
node, one or two reloads per run), host builds
(`artifacts/p17/b2/summary.txt`, logs beside it): 3.2.25 passed 10 of 10
runs in isolation and 4 of 4 under parallel load from `go test -race
./internal/aggregate/ ./internal/sources/` (live); 3.4.6 passed 3 of 3 under
the same load. The one observed failure is the orchestrator's run above.
Counting every run of this test in phase 17 (worker, reviewer, and
orchestrator; compat, lab-test, and isolated runs) gives 1 failure in 21 runs
on 3.2.25 and 0 in 10 on 3.4.6. The smoke stays a hard check in `make
compat`, so its intermittent failure shows in the matrix instead of being
absorbed.

Decision (orchestrator, 2026-10-09): the daemon treats entries the source
pushes within a bounded window after "finished" as part of the teach,
without weakening loss detection. Implemented in the phase 11 follow-up
([11-recovery.md](11-recovery.md), "Follow-up (2026-10-09, U4)"):
`snapshot.Store` defers the release of unconfirmed earlier-session entries
to `snapshot.TeachSettle` (500 ms) after the finished reply is read, judges
it as of that deadline, and keeps the source Syncing (`resync_settling`)
until then. The reproduction now runs every teach through a snapshot store
and fails on any lost history the store reports. Measured on the wire, the
omitted entries arrived within 1.5 ms of the reply; the rerun results are in
the phase 11 follow-up. The omission itself is upstream behavior and still
happens; what remains is the residual stated in the summary above.

### Patched-binary guard

`scripts/verify-haproxy.sh` runs before every matrix target (`lab-test`,
`compat`, `qualify-pinned`, `peerwire-captures`) and refuses a binary unless
its `build-info.txt` records the pinned source and AWS-LC digests and
`patches: none`, the binary's SHA-256 equals the recorded one, and `haproxy
-vv` reports exactly the pinned version string. In the reference environment
(`HTA_REFERENCE_BUILD=1`, set by `scripts/ci/run.sh`, hence in CI) it also
requires the pinned reference binary digest, which no patched source can
produce. The accepted digest is passed to every test as `HTA_HAPROXY_SHA256`;
`labtest` (including the two cleanup tests that start labs directly, through
`labtest.CheckBinary`) and the qualification runner refuse any lab binary with
another digest. Builds outside the reference environment pass on provenance
alone and are labeled `host build`; they are local evidence, not reference
results. The guard's verdict line, with that label, is recorded in each
`make compat`/`make qualify-pinned` report (`identity.haproxy.guard`) and on
the `guard:` line of `summary.txt`; a run started outside the guarded targets
says `guard: none`.
A patched experiment belongs in a separately labeled comparison started with
`HTA_HAPROXY=/path` directly (for example `make qualify`), never in these
targets.

## CI

`.github/workflows/ci.yml` (GitHub Actions; no remote run has happened, see
the execution record):

| Job             | Trigger                    | Command (`scripts/ci/run.sh …`)                          |
| --------------- | -------------------------- | -------------------------------------------------------- |
| `check`         | push to main, pull request | `make check`                                             |
| `fuzz-smoke`    | push to main, pull request | `make fuzz-smoke`                                        |
| `haproxy`       | push to main, pull request | `make haproxy` on cache miss, then `make haproxy-verify` |
| `compat` (×2)   | push to main, pull request | `make compat HAPROXY_VERSIONS=<version>`                 |
| `lab-test` (×2) | manual dispatch, weekly    | `make lab-test HAPROXY_VERSIONS=<version>`               |
| `qualify` (×2)  | manual dispatch, weekly    | `make qualify-pinned HAPROXY_VERSIONS=<version>`         |

- Actions pinned by full commit SHA: `actions/checkout` v7.0.1
  (`3d3c42e5…`), `actions/cache` v6.1.0 (`55cc8345…`),
  `actions/upload-artifact` v7.0.1 (`043fb46d…`). Runner label
  `ubuntu-24.04`; hosted runner images cannot be pinned by digest, so the
  runner supplies only Docker and the kernel and every build and test input
  lives in the digest-pinned image.
- `permissions: contents: read`, `persist-credentials: false`, no secrets.
- Concurrency groups are per event and ref, and only pull requests cancel
  an in-progress run, so a push never cancels a scheduled or dispatched heavy
  run, or the reverse.
- The HAProxy cache key hashes `scripts/build-haproxy.sh`,
  `scripts/haproxy-pins.sh`, `scripts/ci/Dockerfile`, and `go.mod`; a cache
  entry is saved only when the guard passed, and every consumer reruns the
  guard, so a cache cannot introduce another binary.
- Reports (`artifacts/compat`, `artifacts/lab-runs`, `artifacts/qualify`) and
  the build provenance are uploaded as workflow artifacts for 30 days.
- Validation: `make lint-ci` (actionlint v1.7.12, pinned in
  `tools/actionlint.mod`) is part of `make check`; in the reference image it
  also shellchecks the `run:` steps.

## Contributing

Prerequisites for the host route: Linux, any Go 1.21+ with `GOTOOLCHAIN=auto`
(it fetches the pinned toolchain), bun, and for `make haproxy` curl, cmake,
make, gcc/g++, perl, and the Lua 5.4, PCRE2, and libcrypt development packages.
For the reference route: Docker only. Neither needs credentials, this
repository's infrastructure, or private data.

Reproduce CI exactly (same image, same paths, same pinned digests; reference
builds land in `artifacts/ci/haproxy`, Go and bun caches in `~/.cache/hta-ci`
or `$HTA_CI_CACHE`):

```sh
scripts/ci/run.sh make check
scripts/ci/run.sh make fuzz-smoke
scripts/ci/run.sh make haproxy haproxy-verify   # reference builds, ~6 min
scripts/ci/run.sh make compat                   # both versions, ~12 min
scripts/ci/run.sh make lab-test qualify-pinned  # the heavy jobs
```

Or on the host, with host builds (provenance-checked, not reference digests):

```sh
make check fuzz-smoke
make haproxy haproxy-verify
make compat            # or: make compat HAPROXY_VERSIONS=3.4.6
make lab-test
```

Results: `artifacts/compat/<time>-haproxy-<version>/` holds `summary.txt`
(read first: verdict, guard verdict with the build kind, violations,
measurements), `report.json`, per-package
test2json logs under `logs/`, every lab's run record, and copies of every
HAProxy configuration used. A failure names the scenario, test, and
subtest; rerun just that test against the same binary with
`HTA_HAPROXY=$PWD/artifacts/haproxy/<version>/haproxy go test -count=1 -run
'^TestName$' -v ./<package>`. No private data is involved: the lab generates
its traffic, keys, and TLS credentials locally.

Where things live: lab harness `internal/lab` (and `internal/lab/labtest`
for tests), live tests in `cmd/htad`, `internal/sources`, `internal/peerwire`,
`internal/peermsg`; the qualification runner `internal/qualify` and
`cmd/htaqualify`; manifests `internal/qualify/manifest.json` (phase 16) and
`internal/qualify/compat.json` (this phase); build, pins, and guard in
`scripts/`; the CI image and wrapper in `scripts/ci/`.

Changing a pin: edit `scripts/haproxy-pins.sh` (or the Dockerfile), run
`scripts/ci/run.sh make haproxy`, put the new `binary_sha256` values in
`HAPROXY_REFERENCE_SHA256`, and rerun `scripts/ci/run.sh make haproxy-verify
compat`. A new HAProxy release enters the matrix only this way.

## Provenance and license

- `LICENSE` is the MIT license, copyright 2026 Brendon C.; every commit is
  by that author. No tracked file carries another license or copyright
  notice, and no source was copied from HAProxy or the LGPL WoltLab
  project: phases 12 and 13 record reading upstream sources only.
- The module has no third-party Go dependencies (no `require` in `go.mod`).
  Development tools are pinned but not distributed or linked:
  golangci-lint (GPL-3.0), govulncheck (BSD-3-Clause), actionlint (MIT),
  dprint and its Markdown plugin (MIT), bun (MIT).
- Fixtures are original: peers-protocol captures in
  `internal/peerwire/testdata` and `internal/peermsg/testdata` were generated
  by this repository's tests from the pinned stock binaries (each records the
  generating test, configuration, and binary digest); qualification traces in
  `internal/qualify/testdata` are synthetic. No private keys or certificates
  are committed; TLS tests generate disposable credentials at run time
  (`internal/peertls/peertlstest`).
- HAProxy (GPL-2.0/LGPL-2.1) and AWS-LC (Apache-2.0/ISC) are built from
  pinned upstream sources only for testing and are never committed or
  published by this repository.

## Execution record

- Commands and versions (2026-10-09, Debian 13 amd64 host, 8 cores, Docker
  29.8.2): Go `go1.27.2` (repo-pinned); reference image
  `scripts/ci/Dockerfile` (Dockerfile SHA-256 `4943cb97…`); HAProxy built
  there by `scripts/ci/run.sh scripts/build-haproxy.sh`. Baseline `34a5538`;
  every run is on the uncommitted phase 17 tree.
  - Reference builds, twice from clean (AWS-LC included), bit-identical:
    3.4.6 `73ef9f4420d03507d8d7b3329cb4a2e538bfbe1c30bb1f009730a707acd1853b`,
    3.2.25 `ced7965de6b656c8ec4a4c8e2149eaa5562e86eb106b5d32440ddfe2c849487d`
    (`artifacts/p17/ref-build-1.log`, `artifacts/p17/ref-build-2.log`;
    first build's `build-info.txt` kept in `artifacts/p17/ref-build-1/`).
    Same compiler as the host builds (gcc 14.2.0-19), different path, so
    different digests from the host's `81df335a…`/`5f89a725…`.
  - `scripts/ci/run.sh make compat`: both PASSED, exit 0
    (`artifacts/p17/compat-ref-2.log`). Reports
    `artifacts/compat/20261009T024358Z-haproxy-3.4.6-56332c5/` (5m34s, 23 of
    23 scenarios pass) and
    `artifacts/compat/20261009T024932Z-haproxy-3.2.25-70469d3/` (5m31s, 22
    pass, `reload-shared-clock` not applicable). The first run
    (`artifacts/p17/compat-ref-1.log`) failed, correctly: the manifest did
    not declare measurements the reload, lease, and local-protection tests
    record, which the runner treats as violations; every test itself passed.
  - `TestLiveReloadThreads` alone, host builds, race detector: pass on both
    (`artifacts/p17/threads-3.4.6.log`, `artifacts/p17/threads-3.2.25.log`):
    0 hard anomalies, 0 tolerated understatements, authority gap 25–47 ms per
    reload (1.04 s for b on one 3.2.25 simultaneous reload, still settled
    and leased).
  - Guard: refuses an unpinned version, a binary whose digest differs from
    its `build-info.txt` (host, `make compat` exits 2 before any test), a
    host build in reference mode, and a binary with forged consistent
    provenance in reference mode (`artifacts/p17/guard-forged.log`).
  - `make lint-ci` (actionlint 1.7.12): clean on the host (no shellcheck)
    and inside the image (shellcheck 0.10.0 checks the `run:` steps);
    `shellcheck -x` clean on every script in `scripts/`.
  - Final tree (all of the above changes in place):
    - `scripts/ci/run.sh make check` on a clean copy of the tree (no
      `.git`, `node_modules`, or artifacts): pass
      (`artifacts/p17/final2-check-ref-clean.log`); `scripts/ci/run.sh make
      fuzz-smoke` on a clean copy: pass, 7 targets
      (`artifacts/p17/final-fuzz-ref-clean.log`).
    - `make check` on the host: pass (`artifacts/p17/final2-check-host.log`).
    - `make lab-test` (host builds, both versions, race detector): pass,
      every package ok on both; skips are the baseline's
      (`TestCleanupChild`, `TestLiveReloadSharedClock` on 3.2.25, the
      `selftest` package) (`artifacts/p17/final-lab-test-host.log`). Since
      fix batch 2, `make lab-test` shows one more skip on each version,
      `TestLiveTeachUnderUpdates`, which runs only with `HTA_TEACH_REPRO=1`.
    - `scripts/ci/run.sh make compat`: both PASSED
      (`artifacts/p17/final-compat-ref.log`; reports
      `artifacts/compat/20261009T034215Z-haproxy-3.4.6-56332c5/`, 23/23, and
      `artifacts/compat/20261009T034752Z-haproxy-3.2.25-70469d3/`, 22 pass
      and 1 not applicable).
- Acceptance evidence:
  - Independent results: one `make compat` report per version, each with
    its own identity block (binary digest, `-vv`, build info, seed 17,
    manifest digest, test binary digests, configuration copies, lab
    records). The required contracts and their per-version outcomes are the
    tables above.
  - Patched binaries: the guard and `HTA_HAPROXY_SHA256` (above).
  - Reproduction: "Contributing" lists prerequisites and the exact
    commands; the reference route needs Docker only and was exercised on a
    clean copy of the tree (no `node_modules`, no artifacts).
  - Same inputs: CI runs nothing but `scripts/ci/run.sh make <target>`;
    pins live in `scripts/haproxy-pins.sh`, `scripts/ci/Dockerfile`,
    `go.mod`, `tools/*.mod`, and `bun.lock`, read by both.
  - Explicit skips and defects: the runner fails any skip in a required
    scenario; the one not-applicable scenario is version-gated in the
    manifest and reported as such; U1 is a named known-defect contract;
    support is explicitly withheld.
  - CI validation: actionlint and shellcheck locally only. **No remote CI
    run has happened**: nothing was pushed and no workflow has executed on
    GitHub; the first remote run is the evidence still to collect.
  - Actionable reports: `summary.txt` names the scenario, test, subtest,
    measurement and bound of each violation; "Contributing" gives the
    one-test rerun.
- Decisions or deviations:
  - Reference environment in a container run on the hosted runner
    (`docker run` via `scripts/ci/run.sh`) rather than a job `container:`,
    so CI and local runs use the same script, mount path (`/work`), and
    user; the fixed path is what makes the reference digests reproducible.
  - Pinned reference binary digests, enforced only in the reference
    environment; host builds are checked for provenance and labeled.
  - Debian packages from a snapshot.debian.org timestamp instead of
    version-pinned packages from the moving mirror.
  - The compatibility suite reuses the phase 16 runner with a second
    manifest rather than a new tool; its race detector is off as in phase
    16 (`make lab-test` keeps race on and runs every test).
  - `lab.Options.Threads` (nbthread, default 1) and `TestLiveReloadThreads`
    (nbthread 4) added; all other tests keep one thread.
  - actionlint pinned in `tools/actionlint.mod` by the same `go get -tool`
    command `make tools-update` now runs for it; the full `make
    tools-update` was not run, so golangci-lint and govulncheck are
    unchanged.
  - Fixes found on the way: `make fuzz-smoke` passed silently when `go
    list` failed (now fails); `make fmt-check` needed Node for dprint's
    launcher (now `bun run --bun dprint`); the formatter now excludes
    `artifacts/` (AWS-LC sources there are not project code); the
    `internal/peersession` fuzz helper `checkAcks` fed more than the
    decoder's buffered limit at once and failed on a legitimate long ack
    stream found by fuzz-smoke in the reference image (failing input kept
    as `internal/peersession/testdata/fuzz/FuzzRun/4ac03354776a6497`; it
    fails before the fix and passes after).
  - upload-artifact pinned at v7.0.1, not v7.0.2 (released the day before).
- Not run, stated explicitly: `make lab-test` and `make qualify-pinned` were
  not run in the reference environment (only on host builds); remote CI not
  at all. Before review fix batch 1, `make qualify-pinned` (whose recipe
  gained the guard) had not been run on the final tree; see below.
- Review fix batch 1 (ledger `artifacts/orch/17/ledger.md`): F1 concurrency
  group per event; S1 guard verdict in report and summary; S2 cleanup tests
  enforce `HTA_HAPROXY_SHA256` (fail with a wrong digest, no process left:
  `artifacts/p17/fix1-cleanup-tests.log`); S3 Docker noted for
  `scripts/ci/run.sh`; S4 this record; S5 `lint-ci` covers `*.yaml`.
  Results on the fixed tree: `make check` pass on the host
  (`artifacts/p17/fix1-check-host.log`) and in the image
  (`artifacts/p17/fix1-check-ref.log`); `make qualify-pinned` on the host
  builds PASSED for both, guard verdict "host build" in each summary
  (`artifacts/p17/fix1-qualify-pinned.log`; reports
  `artifacts/qualify/20261009T041215Z-haproxy-3.4.6-56332c5/`, 60/60, and
  `artifacts/qualify/20261009T042042Z-haproxy-3.2.25-70469d3/`, 59 pass and
  1 not applicable). `make compat` and `make lab-test` were not rerun after
  this batch: the batch changes the report's guard field, the two cleanup
  tests, and CI/docs, not the scenarios' tests.
- Fix batch 2 (investigation of the orchestrator's one `TestLiveReloadThreads`
  failure on 3.2.25): recorded as U4 above. Changes: a failure-only
  diagnostic in `cmd/htad/live_reload_test.go` (`absentFromLastTeach` names
  the key a finished reply left out and when it arrived; assertions
  unchanged), the reproduction `internal/peersession/live_teach_test.go`
  (gated by `HTA_TEACH_REPRO=1`), and the U4 records here and in phase 12.
  Reruns: `artifacts/p17/b2/summary.txt` (logs `iso-*`, `load-*`,
  `teach-*` beside it).
- Closeout (orchestrator, 2026-10-09): independent review (Fable)
  clean after one fix batch (F1 concurrency group; S1–S5) and a
  verified U4 investigation (mechanism confirmed against both pinned
  sources). Final gates on the reviewed tree: `make check` (host,
  `artifacts/p17/fix1-check-host.log`; reference image,
  `artifacts/p17/fix1-check-ref.log`), `make qualify-pinned` on both
  versions (`artifacts/p17/fix1-qualify-pinned.log`), and full
  `make lab-test` on both versions, exit 0
  (`artifacts/lab-test-17-final2.log`; an earlier run,
  `artifacts/lab-test-17-final.log`, failed once on U4). No release is
  declared supported; no remote CI run has happened.
- Remaining work / next action: a bounded daemon follow-up for U4
  (reconcile a short window after "finished", gated by
  `TestLiveTeachUnderUpdates`) before phase 18; then the first remote
  CI run after the owner pushes. A support declaration waits on the
  phase 12 owner decision on U1.
