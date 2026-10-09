# 16 — Failure qualification

Status: complete

Depends on: [15](15-observability.md).

## One-turn outcome

One command runs the bounded correctness/failure scenarios against real HAProxy
and produces machine-readable results plus a concise human summary.

## Work

- Assemble existing phase tests into a deterministic qualification runner rather
  than rewriting their logic. Include a fixed random seed and exact manifests.
- Exercise both two-node and four-node topology for the relevant scenarios.
  Use a local TCP fault relay for loss of progress, half-open connections,
  fragmentation, and delayed delivery without root privileges.
- Cover counter replay, offset windows, idle decay, entry expiry, aggregator
  kill/pause/restart, source cold restart, graceful reload, interrupted lessons,
  TLS failures, and queue/capacity exhaustion.
- Include failure during failure: HAProxy reload with the aggregator down, and
  resynchronization while a destination is slow. Prioritize authority correctness.
- Measure decisions through HAProxy requests. Define the start/end of each
  detection interval and report measurement resolution and any uncertainty.
- Preserve small synthetic failing traces and phase-appropriate logs. Large
  generated reports go under ignored `artifacts/` with paths recorded below.

## Acceptance

- [x] The runner exits nonzero on a violated invariant, timing bound, or missing
      required scenario; timeouts and skips cannot become passes.
- [x] Publication stop invalidates authority within 2 seconds, including the
      queued/replayed readiness and reload scenarios from phase 06.
- [x] Silent source failure causes fallback within 10 seconds.
- [x] No replay/reload scenario doubles inherited contributions.
- [x] Live-but-backlogged sessions cannot keep stale output authoritative.
- [x] Healthy destinations continue when one destination stalls.
- [x] Runs include exact binary hashes, configuration, seed, and request counts.
- [x] Owned test processes and files are cleaned up on success and failure.

## Stop and handoff

This phase assembles and qualifies existing behavior. If a defect requires a
substantial redesign, record the failing case and a bounded repair handoff here;
do not combine an unbounded redesign and qualification into this turn.

## Runner

- Command: `make qualify HTA_HAPROXY=/abs/path/to/haproxy` (one build) or
  `make qualify-pinned` (each pinned build in turn; fails if any fails).
  Both run `cmd/htaqualify`, a thin CLI over `internal/qualify`. Without
  `HTA_HAPROXY` (or with a relative or non-executable path) it exits 2
  before running anything; it never skips. Exit 1 means violations.
- Manifest: `internal/qualify/manifest.json`, embedded (`-manifest FILE`
  overrides). Strict JSON (unknown fields rejected). It fixes the seed
  (16, passed as `HTA_QUALIFY_SEED`; `labtest.Seed` feeds the fault
  relay's fragmentation generator; every other test input is fixed), the
  race setting (off: `make lab-test` already runs everything with the race
  detector, and timing bounds are judged here), the packages and their
  timeouts, the scenarios (top-level tests, required subtests, HAProxy
  version applicability, required measurements with the bound and its
  source), the coverage tags (one per Work item), and acceptance items
  A1–A8 mapped to scenarios and runner checks.
- Execution: each package is built once (`go test -c`, SHA-256 recorded)
  and run through `go tool test2json` with
  `-test.run=^(…)$ -test.count=1 -test.shuffle=off -test.timeout=<T>`, in
  manifest order, one package at a time, in its own process group, with
  `TMPDIR` set to a short per-run directory and an `HTA_QUALIFY_RUN`
  marker. A watchdog kills the group a minute after the package timeout.
- Verdicts (`internal/qualify/evaluate.go`): a run passes only with no
  violation. Violations are: any test or subtest in a scenario's tree that
  failed, skipped, or never ended (timeout panic, crash, kill); a missing
  test or required subtest; a live scenario with no lab record; a
  required measurement missing, in the wrong unit, or outside its bound;
  a recorded measurement the manifest does not list for the scenario; a
  lab that ran another binary or version; a node configuration not
  recorded; a package result other than pass, a build failure, a timeout
  or watchdog kill; any leftover process or file; a scenario filtered out
  by `-run` (the run is then incomplete); a coverage tag without a passing
  applicable scenario. Scenarios that do not apply to a version (3.4-only
  `shm-stats-file`) are `not_applicable`, not run, and cover nothing.
- Cleanup: after each package the runner looks for processes carrying the
  run's marker or naming its temporary root (3 s grace for parent-death
  signals), kills and reports them, and reports and removes anything left
  in the package's `TMPDIR`. Test-level teardown is unchanged
  (`labtest.Start` cleanup, `Pdeathsig`).
- Records (`internal/lab/labtest/qualify.go`): with `HTA_QUALIFY_DIR`
  set, tests append JSONL records: `lab` at lab start (HAProxy path,
  SHA-256, version, period, each node's configuration SHA-256 with a copy
  under `configs/`), `traffic` at lab close (lab requests by status,
  errors, probes; counted per lab by a listener-address registry in
  package `lab`), `config` (daemon JSON from `writeConfig` and
  `liveOutputConfig`), and `measurement`. Lab run records also go to
  `lab-runs/` as before.
- Report (`report.json`, schema `hta-qualify/1`): `passed`, `complete`,
  times and duration, `identity` (git commit and uncommitted changes, Go
  version, OS/arch, CPUs, kernel, race, seed, manifest name and SHA-256,
  HAProxy path/SHA-256/version/`-vv`/build info, test binary SHA-256s),
  per-package results (log, timeout, leftovers), per-scenario status,
  subtests, lab count, traffic, measurements with their bound and
  verdict, violations and failing output, acceptance and coverage
  verdicts, configurations, totals, and the run's violations.
  `summary.txt` is the short human summary that is also printed.
- Measurement method: decisions are HAProxy's answers to probe requests
  under the frozen phase 06 rule (`liveMarker`/`Aggregate`), sent every
  10 ms (20 ms in the reload monitor). An authority end is measured from a
  start event to the first local decision that no aggregate decision
  follows: an upper bound; `uncertainty_ms` is the gap back to the last
  aggregate decision; `resolution_ms` is the probe spacing. "Last
  publication" is the publisher's last `SetLease` in package `sources`
  tests and, where the daemon is a real process or behind a relay, the
  latest marker deadline HAProxy reported (probe send time plus lease
  left) minus the 1 s lease, which errs early and so only lengthens the
  measured interval. Silent failures are measured from the fault's
  injection. Decisions sent within 50 ms before a fault is lifted are
  excluded (HAProxy may answer them after the released bytes).
- Fault relay (`internal/lab/relay.go`, `lab.Relay`): a userspace loopback
  TCP relay (no privileges). Per direction: `Hold` (stop reading and
  writing, so the sender's buffers fill: loss of progress), `Drop`,
  `Delay` (ordered delayed delivery), `Fragment` (piece sizes from a
  generator seeded per link and direction, optional gap); per link:
  `Abandon(side)` (RST one side, keep the other established and silent:
  half-open), `Reset`, `CutNextAfter(dir, n)` (interrupted transfer at a
  byte count), and `Refuse`. Unit tests `TestRelay*`. `e2eOptions.relays`
  routes every daemon session through one relay per node.

## Scenario coverage

| Work item                              | Scenarios (manifest IDs)                                                                                                          |
| -------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------- |
| Two-node / four-node                   | most live scenarios / `fault-relay` (loss of progress, half-open, stalled destination, fragmented replay), `tls-rejection`        |
| Relay: loss of progress                | `fault-relay/loss_of_progress` (both directions held on a)                                                                        |
| Relay: half-open                       | `fault-relay/half-open,_HAProxy_side_reset`, `…_daemon_side_reset`                                                                |
| Relay: fragmentation, delayed delivery | `fault-relay/fragmented_delayed_replay` (7-byte pieces, 50 ms), `late_lease_markers` (1.5 s), `freshness-delayed` (held 2.8 s)    |
| Counter replay                         | `restart-recovery`, `repeated-reconnects`, `counter-totals`, `process-kill-pause`, `fault-relay`, `freshness-generation`, unit    |
| Offset windows, idle decay             | `live-rates`, `enforcement-decay`, `aggregate-rateoffsetwindows`, `aggregate-ratedecay`                                           |
| Entry expiry                           | `restart-expiry`, `freshness-expired-key`, `counter-totals`, `live-rates`, `snapshot-replaynearexpiry`                            |
| Aggregator kill / pause / restart      | `process-kill-pause` (real process: SIGKILL, SIGSTOP/SIGCONT, restart), `freshness-stop`, `restart-recovery`                      |
| Source cold restart                    | `cold-restart`, `publish-losthistoryrevokes`                                                                                      |
| Graceful reload                        | `reload-*` (continuity, shared clock on 3.4, side peers, old worker, slow handover, outage), `freshness-reload*`                  |
| Interrupted lessons (teaches)          | `fault-relay/interrupted_teach` (cut after 8 KiB, real HAProxy), `reload-slow-handover`, `recovery-manager`, snapshot unit        |
| TLS failures                           | `tls-rejection`, `tls-haproxy-rejects`, `tls-inbound`, `tls-outbound`                                                             |
| Queue / capacity exhaustion            | `slow-destination`, `output-backlog`, `stalled-event-queue` / `capacity-fallback` (live), publish and snapshot unit               |
| Reload with the aggregator down        | `reload-during-outage`, `freshness-reload` (sf and master-worker)                                                                 |
| Resync while a destination is slow     | `fault-relay/stalled_destination_during_a_resync` (four nodes)                                                                    |
| Runner verdicts and cleanup            | `runner-selftest` (real HAProxy), `runner-violations`, `runner-package-violations`, `runner-filtered`, `runner-manifest`, `lab-*` |

New tests: `TestLiveFaultRelay` (seven subtests), `TestLiveProcessKillPause`
(`cmd/htad`, Linux), `TestLiveCapacityFallback`, the relay unit tests,
and the runner's own tests (`internal/qualify`, with deliberately broken
tests in `internal/qualify/selftest` that run only under
`HTA_QUALIFY_SELFTEST=1`). Existing tests gained `labtest.Measure` calls
where they already asserted a bound (`checkAuthorityEnds`, the reload
monitor, the partition, slow-destination, shutdown, and restart-recovery
checks); their logic is unchanged.

## Execution record

- Commands and versions (2026-10-08, Debian 13 amd64, 8 cores): Go
  `go1.27.2` (repo-pinned); stock HAProxy `3.4.6-56332c5` (SHA-256
  `81df335a2e181be99d5841637cdff048648c3d202ec84c1d6f6b6373dc47d1c4`) and
  `3.2.25-70469d3` (`5f89a725d9401d0fc3b13f9e490a3a2501f276fce39ad2038e9b63307b428869`)
  from phase 01's `make haproxy` (not rebuilt). Baseline `ac6bfa8`; the
  runs below are on the uncommitted phase 16 tree (recorded in each
  report's `git_dirty`).
  - `make qualify-pinned` on the final tree: both builds PASSED, exit 0
    (`artifacts/p16/qualify-pinned-3.log`). Reports:
    `artifacts/qualify/20261009T011424Z-haproxy-3.4.6-56332c5/` (8m23s, 60
    scenarios pass, 49 labs, 1585 lab requests, 24742 probes) and
    `artifacts/qualify/20261009T012247Z-haproxy-3.2.25-70469d3/` (8m31s, 59
    pass and `reload-shared-clock` not applicable, 48 labs, 1527 requests,
    24894 probes). Each holds `report.json`, `summary.txt`, `logs/`
    (test2json per package), `records/`, `configs/`, `lab-runs/`. An
    earlier passing pair on the tree before the two test-judgment fixes
    below: `artifacts/p16/qualify-pinned-2.log`.
  - The first full run (`artifacts/qualify/20261009T001437Z-…`, log
    `artifacts/p16/qualify-try1-3.4.6.log`) failed, correctly: with the
    temporary root under `/tmp/htaq-…/<package name>` the lab cleanup
    tests' socket paths exceeded HAProxy's 95-byte limit, and the nested
    self-test could not start its labs. The runner now uses `/tmp/q…/<n>`.
  - `make check`: pass (0 lint issues, race tests ok, no
    vulnerabilities; `artifacts/p16/check-16-final.log`).
  - `make lab-test` (both builds, race detector): pass, exit 0
    (`artifacts/p16/lab-test-16-r3.log`); skips are the baseline's
    (`TestCleanupChild`, `TestLiveReloadSharedClock` on 3.2.25) and the
    `selftest` package's gated tests. Two earlier runs failed once each
    on a test judgment, both fixed (see Decisions):
    `artifacts/p16/lab-test-16.log` (3.2.25, relay resync subtest, one
    probe in flight across the reset counted as a healthy destination's
    fallback) and `artifacts/p16/lab-test-16-r2.log` (3.4.6, phase 11's
    `TestLiveRestartRecovery`: first lease W 335 µs before b's finished
    reply's log stamp under full-suite race load).
  - Review batch 1 (S1 per-link, per-direction fragment generators; S2
    unknown measurements are violations; S5 comment): `make check` pass
    (`artifacts/p16/check-16-s1.log`); `go test -race ./internal/qualify/...
    ./internal/lab/` pass; `TestRunnerSelfTest` on 3.4.6 pass
    (`artifacts/p16/selftest-r1.log`); `make qualify` on 3.4.6 PASSED,
    60/60 (`artifacts/qualify/20261009T014911Z-haproxy-3.4.6-56332c5/`,
    log `artifacts/p16/qualify-s1-3.4.6.log`).
- Acceptance evidence (worst value of each measurement over both builds;
  every value is within its manifest bound in both reports):
  - Nonzero exit on violations; timeouts and skips never pass:
    `runner-selftest` runs the runner on `internal/qualify/selftest`
    against real HAProxy and requires a failed test with a lab, a skipped
    subtest inside a passing test, a test hung past the package timeout
    (with a lab), a bound exceeded, a missing test, a missing measurement,
    an uncovered tag, and a leftover process and file each to be a
    violation and the run to fail; `runner-violations` and
    `runner-package-violations` judge the synthetic traces in
    `internal/qualify/testdata/traces` (pass, skipped subtest, timeout
    panic, stream cut mid-line) and package timeouts, build failures, and
    leftovers; `runner-filtered` (a `-run` subset is incomplete and fails;
    an inapplicable scenario covers nothing). Live: the try1 run above
    exited 1; `make qualify` without `HTA_HAPROXY` exits 2.
  - Publication stop ends authority within 2 s:
    `authority_end_after_last_publication` worst 1008 ms (n = 15 per
    build: killed and paused publisher, held output, reload during an
    outage in both reload styles, reload with backlog, stopped renewal,
    real process SIGKILL and SIGSTOP on both nodes, relay loss of
    progress, half-open, stalled destination, late markers),
    `authority_end_behind_backlog` 800 ms, reload monitor
    `aggregate_decision_after_lease` 981 ms (every aggregate decision
    within 2 s of a certified lease), capacity exhaustion 891 ms.
  - Silent source failure falls back within 10 s:
    `fallback_after_silent_failure` worst 4997 ms (n = 10: the partitioned
    node about 0.9 s by its marker, every other node about 4.9–5.0 s by
    the health-bound revocation; two nodes in `quiet-partition`, four in
    each of the relay loss-of-progress and half-open cases).
  - No double counting: `replay_total_excess` 0 (n = 8: daemon restart and
    full replay, fragmented and delayed replay of four sources, loss of
    progress, both half-open cases, resync during a stall, interrupted
    teach), `replay_rate_excess` 0 within ±1 (real process restart and
    resume), reload monitor `double_count_violations` 0 (n = 6 on 3.4.6,
    5 on 3.2.25), and every scenario under A4 passes its own totals
    checks against the responder and HAProxy's tables.
  - Backlogged sessions: `freshness-delayed`, `freshness-reload-backlog`,
    `slow-destination` (`stalled_destination_fallback` 859 ms),
    relay `stalled_destination_during_a_resync` and `late_lease_markers`
    (b local about 1.0 s after its last certified publication, no
    authoritative decision while markers arrive 1.5 s late),
    `output-backlog`.
  - Healthy destinations continue: `healthy_destination_local_decisions`
    0 (n = 3: node a during b's 3.5 s stall; nodes c and d outside a's
    resynchronization while b was stalled; node a while b's markers were
    late); c and d regained authority 39–59 ms after a's reset while b was
    still stalled, and a's own decisions never showed a gap
    (`authority_regained_after_resync`).
  - Identity: every report records the commit and uncommitted files, Go
    version, seed 16, manifest SHA-256, HAProxy SHA-256/version/`-vv`/
    build info, the SHA-256 of every test binary, every lab's binary
    (checked equal to the one under test), every node configuration's
    SHA-256 and a copy, each daemon configuration, and per-scenario lab
    request and probe counts.
  - Cleanup: no leftover process or file after any package in either run;
    `lab-*` scenarios (lab teardown on success, mid-test failure, and
    harness death) and `runner-selftest` (the runner finds, kills, and
    removes a planted process, a planted file, and the lab directory of a
    test killed by its timeout; HAProxy itself dies by its parent-death
    signal).
- Decisions or deviations:
  - Packages run one at a time (about 8.5 min per build, of which
    `cmd/htad` 265 s and `internal/sources` 210 s); concurrent packages
    would save about 3 min but reintroduce the cross-package load that
    caused the phase 12–14 reload flakes. This reuses the lab suite's
    tests rather than repeating them: each runs once per build.
  - Race detector off for qualification (`"race": false`); `make
    lab-test` keeps running every test, the new ones included, with it.
  - `TestLiveSIGTERM`, `TestLiveFreshnessSkew`, `TestLivePropagation`,
    `TestLiveTLSSmoke`, `TestLiveReloadPeersSections`, and the capture
    tests are not in the manifest: they qualify success paths, clock
    skew, latency (phase 18), or the upstream U1 reproduction, not the
    failure scenarios listed here; `make lab-test` still runs them.
  - Lab cleanup scenarios that call `lab.Start` directly (no `labtest`)
    are marked non-live: they run HAProxy but leave no lab record.
  - Test judgments made explicit after the lab-test failures above:
    the relay resync subtest ignores decisions sent within 50 ms before
    a's reset (`releaseMargin`, as for fault releases), and the first
    lease checks in `TestLiveRestartRecovery` and the interrupted-teach
    subtest allow W up to 1 ms before the finished reply's log stamp
    (`passEdge`, phase 12's pass-timing edge: W is read before the
    roster, so it only shortens authority).
  - New `config.Duration.MarshalJSON` so recorded daemon configurations
    are valid configuration files.
  - `e2e` now has `nodes` (all lab nodes) and `startE2EFull` with
    `e2eOptions` (`relays`, `extra` daemon configuration); `waitLeased`,
    `tableDiff`, and `responderTotal` cover every node (the reload and TLS
    harnesses keep a and b).
- Limitations:
  - The hard 64 MiB output backlog (`ErrBacklog`) is not reached live:
    HAProxy's own peer timeout ends a stalled session first; queue
    exhaustion is qualified by the soft-backlog deferral (live and fake
    peer) and the event-queue bound.
  - Interrupted teaches are cut at one byte offset (8 KiB) with the
    daemon dialing; other offsets and the inbound direction rely on the
    unit and fake-peer tests.
  - Measurements resolve to the probe spacing (10 ms; 20 ms in the
    reload monitor) plus a request round trip; "last publication" from
    marker deadlines errs early by at most the probe latency.
  - Phase 12 remains blocked on upstream U1 (one peers section handed
    over per reload); the reload scenarios here qualify the aggregator's
    section declared first or alone, and the side-table-first case as
    detected lost history, under phase 12's anomaly policy. Nothing here
    changes that gate.
  - Loopback lab, light load, nbthread 1; not a load qualification
    (phase 18).
- Closeout (orchestrator, 2026-10-09): independent review (Fable)
  clean on the first pass; one batch of three taken suggestions
  (unknown measurements are now violations; per-direction relay
  generators; a corrected test comment) confirmed clean. Final gates on
  the reviewed tree: `make check` (`artifacts/p16/check-16-s1.log`),
  full `make lab-test` on both versions, exit 0
  (`artifacts/lab-test-16-final.log`), `make qualify` on 3.4.6 (60/60,
  `artifacts/qualify/20261009T014911Z-haproxy-3.4.6-56332c5/`) and on
  3.2.25 (no violations,
  `artifacts/qualify/20261009T021059Z-haproxy-3.2.25-70469d3/`,
  log `artifacts/p16/qualify-final-3.2.25.log`).
- Remaining work / next action: none; phase 17 is next. Optional
  follow-ups left open from review: records attributed by test name
  only (cross-package collision latent); the 3000 ms
  `authority_regained_after_resync` bound could be tightened to about
  1000 ms; the watchdog's second SIGKILL timer should stop once Wait
  returns.
