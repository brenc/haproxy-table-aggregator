# 18 — Load qualification

Status: complete

Depends on: [17](17-compatibility-ci.md).

## One-turn outcome

Measure whether the one-table design meets its declared latency target at a
fixed four-node workload while retaining correctness and bounded resources.

## Frozen baseline recipe

The values below are a reproducible qualification workload, not a claimed
production capacity. Freeze its manifest before running implementation tests;
record any proposed change here with a reason and keep prior results comparable.

| Parameter             | Baseline                                                         |
| --------------------- | ---------------------------------------------------------------- |
| Sources               | 4 stock HAProxy processes                                        |
| Transport             | Mutual TLS                                                       |
| Initial live keys     | 100,000 per source                                               |
| Overlap               | 50,000 shared by all sources; 50,000 unique per source           |
| Key type              | IPv6, including a deterministic mix of IPv4-mapped keys          |
| Rate period           | 60 seconds                                                       |
| Source expiry         | 10 minutes for this retention/load test                          |
| Source table capacity | 300,000 entries per source                                       |
| Offered traffic       | 10,000 HTTP requests/second/source; report achieved rate         |
| Key selection         | Seeded distribution: 80% to a 10% hot set, 20% to remaining keys |
| Warm-up               | 60 seconds after initial population and synchronization          |
| Steady measurement    | 120 seconds                                                      |
| Churn measurement     | 120 seconds, replacing 1,000 active keys/second/source           |
| Latency objective     | End-to-end p99 at most 250 ms while authoritative                |

During churn, the active set stays at 100,000 keys/source. Retired keys remain
until their normal expiry, so resident state can grow to about 220,000/source
within this short run. Report both counts. Aggregator caps must accommodate the
declared workload, including snapshot replacement overhead; phase 14 separately
tests exhaustion. The ordinary 10/60-second expiry/decay tests remain required
and are not replaced by this longer-retention benchmark.

## Work

- Implement the deterministic workload/report driver using the existing lab.
  Freeze the seed, source-key mapping, request schedule, and manifest before the
  first scored run. Fail on generator shortfall instead of lowering load silently.
- Measure accepted HTTP rate, wire update rate, output rate, CPU, peak/steady
  RSS, queue depth, publication lag, recovery time, and retained entries.
- Measure propagation with isolated sampled keys whose expected output change
  is known, from the triggering request through observation on each HAProxy.
  Record timer resolution; Go processing time alone is not end-to-end latency.
- Include zeros/decay in observations, verify sampled totals with an independent
  oracle, and count timeouts or authority loss rather than dropping slow samples.
- Record hardware, OS, CPU allocation, toolchains, hashes, TLS settings, and
  whether the generator shares CPU with the system being measured.
- After the baseline, perform a short explicitly labeled rate sweep to find the
  measured saturation boundary. Do not generalize results to arbitrary hardware.

## Acceptance

- [x] Both steady and churn runs achieve the frozen offered workload, or report
      qualification failure with generator/system bottlenecks distinguished.
      (Baseline: 3.4.6 achieved both; 3.2.25 churn overran its schedule by
      2.05 s and was reported as a shortfall. After the follow-ups both
      builds achieve both steps in two runs each. HAProxy, host, and
      generator concurrency are not separable on this host, stated below.)
- [x] Correctness samples and resource bounds pass at 100,000 active keys/source.
      (No wrong value, oracle mismatch, or early zero; every decayed key
      reached an authoritative 0 on every node. How late the zeros
      arrived is a latency failure, counted under the next item.)
- [x] Healthy end-to-end p99 is at most 250 ms; authority loss/timeouts are reported
      and cannot be excluded to manufacture a passing percentile.
      (Baseline: FAILED on both builds, reported, not excluded; see
      Results. After the retirement and refresh follow-ups: passed on both
      builds in two runs each, churn p99 188 to 247 ms, zero authority
      loss and timeouts, decay zeros within bound; see the Follow-up
      entries and the closeout caveats.)
- [x] Peak memory includes source copies, output state, queues, and resync overhead.
- [x] An aggregator restart at populated cardinality reports recovery duration
      and obeys fallback/readiness rules without replay inflation.
- [x] The report distinguishes HAProxy input sampling delay, Go work, publication,
      and observation where measurable; uncertainty is stated.
- [x] The supported workload and remaining headroom are evidence, not estimates
      borrowed from unrelated Go or Bun benchmarks.

## Stop and handoff

Do not spend the turn on unbounded performance tuning. If the baseline fails,
capture a profile and identify the dominant limit with a bounded next step.
Changing the workload or latency promise requires an explicit decision, not a
quiet benchmark adjustment. This phase does not justify production enforcement.

## Runner

- Commands: `make load` (frozen baseline, each pinned build after
  `scripts/verify-haproxy.sh`, about 17 minutes per build) and `make
  load-sweep` (labelled sweep, about 7.5 minutes per build); `make load
  HAPROXY_VERSIONS=3.4.6` runs one build. Each runs every build in
  `HAPROXY_VERSIONS` (default both), each from its own guarded path;
  setting `HTA_HAPROXY` does not restrict them to one build. Both are the phase 16 runner
  (`cmd/htaqualify -manifest internal/qualify/load.json` or
  `load-sweep.json`), so they refuse to run without `HTA_HAPROXY` (exit
  2), pin the guarded digest, and write
  `artifacts/load/<UTC time>-haproxy-<version>/` with `report.json`
  (schema `hta-qualify/1`, plus `details`), `summary.txt`, `logs/`,
  `records/` (the tests' records, the daemon's sample traces, and its CPU
  profiles `load-daemon-*-cpu-N.pprof`), `configs/`, and `lab-runs/`.
  Exit 1 on any violation.
- Manifest: the recipe is the manifest's `recipe` object (new, optional
  field of the phase 16 manifest, passed verbatim in
  `HTA_QUALIFY_RECIPE`), so the manifest SHA-256 recorded in every report
  fixes every workload parameter and bound. Frozen before the first scored
  run: `internal/qualify/load.json` SHA-256
  `8fbcdc41401cf54010c9b1db91e00ce77b5d0b0548a672ea4a2e6883521eb937`,
  seed 18; sweep `internal/qualify/load-sweep.json`
  `5c8af50bf669373f7e18649c756ea191d339669a58a6abbb7228548d1a7278c4`.
  Unchanged since; no scored result was re-run or adjusted.
- Tests: `TestLiveLoad` and `TestLiveLoadSweep` (`cmd/htad`, Linux) skip
  without the recipe, so `make lab-test` does not run them (its runtime
  is unchanged). Workload package `internal/load`: recipe validation,
  source-key mapping, seeded schedule, churn order, a minimal keep-alive
  HTTP/1.1 client, the open-loop generator, and `/proc` readings.
- Layout: four stock HAProxy nodes (nbthread 1) on loopback, peers
  sessions over mutual TLS (TLS 1.3 minimum, ECDSA P-256 lab CAs, verify
  both ways, verifyhost on the nodes, per-source identity on the daemon),
  the daemon dialing every node; the lab listener tracks the request and
  answers 200 itself (`lab.Options.DirectReturn`; the responder, which
  remembers every request ID, is not in the measured path). The daemon
  is a real process (this test binary in `HTAD_TEST_LOAD_CHILD` mode,
  running `runWith` as `main` does) so that its CPU and RSS come from
  `/proc/<pid>`, a SIGKILL is real, and SIGUSR1/SIGUSR2 bracket CPU
  profiles. Generator, probes, and monitor run in the test process.
  **No CPU affinity: the generator shares all 8 CPUs with HAProxy and the
  daemon.**
- Workload (recipe `baseline-18`): slots 0-49999 are one key on every
  source, 50000-99999 per source; every 16th slot an IPv4 client
  (IPv4-mapped key), the rest IPv6 /64s; hot set every 10th slot (10%),
  80% of requests to it, picks a SplitMix64 hash of (seed, source, phase,
  request index), so the schedule does not depend on which connection
  sends a request. Open-loop schedule: request i of a phase is due at
  start + i/rate; 16 keep-alive connections per source; it never lowers
  its rate (a slow generator or system shows as lag, overrun, and
  shortfall). Churn renews slot (j × 7919) mod 100000 at 1000/s/source,
  the same slot on every source at the same time (shared keys stay
  shared), each new key's first request being every 10th offered request;
  retired keys stay until expiry (resident 220000/source).
- Measurements: propagation samples are fresh keys (one per 250 ms,
  rotating sources, in a key space disjoint from the load), one request
  each; every node's probe listener is polled every 5 ms until it reads
  the aggregate 1 with authority (5 s timeout). Latency = send to the
  answer of the first positive probe (upper bound; uncertainty = back to
  the previous probe's send, mean 6-10 ms). p99 is over every sample,
  timeouts counted as the slowest; authority loss (any probe without a
  live lease marker during the wait) is counted, not excluded. Oracle:
  the source's own table holds count 1, the next source none, and the
  request's lookup said 1. The daemon traces each sample key: session
  read, store applied, output store holding it (1 ms polling), giving
  the stages. Every 16th steady sample (rotating sources) is followed to
  zero: the source's own `http_req_rate` polled every 100 ms against
  every node reading 0 (a published 0 or no authoritative entry under a
  live lease). Monitor every second: `/proc` CPU and RSS of every
  process, host `/proc/stat`, HAProxy `show info` Idle_pct and `show
  table` occupancy, and the daemon's `/status`.

## Results (2026-10-09)

Host: AMD EPYC 7371 (8 CPUs allowed 0-7), 7.9 GB, Debian 13, kernel
6.12.111+deb13-amd64, go1.27.2, timer: clock step 49 ns, 1 ms sleep
overshoot p50 0.08 ms / max 0.2 ms. Commit d863f50 plus this phase's
uncommitted changes (listed in each report's `git_dirty`).

Scored reports (re-run after review fix F1, frozen manifest and daemon
unchanged; the first pair is superseded, see Execution record):
`artifacts/load/20261009T091026Z-haproxy-3.4.6-56332c5/` and
`artifacts/load/20261009T092712Z-haproxy-3.2.25-70469d3/`.

| Per build (frozen baseline)                                       | 3.4.6-56332c5 (`81df335a...`)                              | 3.2.25-70469d3 (`5f89a725...`)                             |
| ----------------------------------------------------------------- | ---------------------------------------------------------- | ---------------------------------------------------------- |
| Verdict                                                           | FAILED (7 violations)                                      | FAILED (8 violations)                                      |
| Steady: accepted HTTP / offered                                   | 40000/s of 40000 (100%, +0.00 s)                           | 40000/s (100%, +0.00 s)                                    |
| Churn: accepted / offered                                         | 39973/s (100%, +0.08 s)                                    | 39329/s, 100% answered, **+2.05 s overrun: shortfall**     |
| Wire updates accepted (steady/churn)                              | 39987/s / 39582/s                                          | 39984/s / 39293/s                                          |
| Output updates written (steady/churn)                             | 340356/s / 390194/s                                        | 336741/s / 388473/s                                        |
| Propagation p99 steady (n=480)                                    | **1486.3 ms** (p50 15.2)                                   | **1558.1 ms** (p50 17.4)                                   |
| Propagation p99 churn (n=480/488)                                 | **4486.1 ms** (p50 35.7)                                   | **3883.0 ms** (p50 47.2)                                   |
| Timeouts / authority-loss samples (st., ch.)                      | 0, 0 / 54, 157                                             | 0, 0 / 59, 153                                             |
| Wrong values / oracle mismatches                                  | 0                                                          | 0                                                          |
| Decay: node zeros after the source's (116 = 29 samples x 4 nodes) | p50 2.8 ms, max **4804 ms**, 21 over 250 ms, none negative | p50 3.0 ms, max **3807 ms**, 18 over 250 ms, none negative |
| Decay: samples with authority loss while tracked / timeouts       | 29 of 29 / 0                                               | 29 of 29 / 0                                               |
| CPU % of one core (steady): daemon / generator / each HAProxy     | 190 / 152 / 71-72 (idle ≥1%)                               | 188 / 148 / 71-73 (idle ≥1%)                               |
| Host busy (steady/churn)                                          | 6.3 / 6.4 of 8                                             | 6.4 / 6.4 of 8                                             |
| Max output queue / publication lag (churn)                        | 5.86 MB / 3158 ms                                          | 6.08 MB / 3114 ms                                          |
| Daemon RSS: steady mean / peak (VmHWM) / post-decay / post-expiry | 371 / 789 / 549 / 260 MiB                                  | 371 / 796 / 553 / 360 MiB                                  |
| Retained entry counts after stop (daemon = HAProxy, per source)   | 220250, mismatch 0                                         | 220252, mismatch 0                                         |
| Restart: authority end after SIGKILL (see note)                   | 434-926 ms                                                 | 682-690 ms                                                 |
| Restart: recovery to live markers (readyz)                        | 10420 ms (10442 ms)                                        | 11026 ms (11053 ms)                                        |
| Restart: leased while not ready / sentinels                       | 0 of 208 / 16, excess 0                                    | 0 of 212 / 16, excess 0                                    |
| Replay check, 200 load keys after restart                         | max excess 1, beyond tolerance 0                           | max excess 1, beyond tolerance 0                           |
| Post-expiry entries (daemon)                                      | 0                                                          | 0                                                          |

Every recorded violation (from each report's `violations`):

- both builds: `steady_propagation_p99` and `churn_propagation_p99` (over
  the 250 ms contract bound); `steady_propagation_authority_loss` and
  `churn_propagation_authority_loss` (samples during which some node had
  no live lease marker; counted, never excluded); `decay_zero_lag` (the
  latest node read the decayed zero up to 4804 / 3807 ms after the
  source's own zero, bound 350 ms); `decay_timeouts` (29 / 29: this
  measurement counts tracked samples that timed out, 0, **plus** those
  with any probe lacking a live lease marker while tracked, 29; every
  tracked sample spans several 10 s rotation bursts); and the runner's
  `coverage "load-baseline": no passing scenario` (a consequence of the
  others). 3.4.6: 7 violations.
- 3.2.25 also: `churn_schedule_overrun` = 2047 ms (bound 1000 ms; the
  offered rate was not sustained during churn). 8 violations.

Decay: a node's zero is its first authoritative 0 (or absent entry) in
the final run of readings without an authoritative nonzero rate; an
entry under another generation (a rotation re-send in flight reads the
same as a retired key) counts only if it persists 3 s past the source's
zero (`nodeZero`, unit test `TestNodeZero`). Every one of the 232 node
zeros was an authoritative published 0. The late ones fall in the
rotation bursts described below; none preceded the source's zero.

Restart note: the authority end (0.4-0.9 s) is the restarted process's
first teach replacing the killed process's markers with its own revoked
ones; the 2 s lease expiry bound is not exercised here (phase 16 covers
it). Retained entries are compared as per-source counts (daemon `/status`
against HAProxy's `show table` occupancy), not key by key.

Configured caps: max_source_entries 300000 (resident peak 220250),
max_published_keys 600000 (peak about 551000 output entries in HAProxy),
source tables 300000, output tables 600000, output queue 256 KiB soft / 64
MiB hard per session, event queue 1024. Peak daemon RSS 789 MiB is under
the declared 2 GiB bound and includes source copies, output state,
queues, and the restart's full resync of 4 x 220250 entries (the
restarted process's peak was 610-614 MiB). Recovery includes connecting,
the four full resyncs, **the 500 ms settle window after each finished
resync (phase 11 U4)**, and the first full publisher pass; readiness held
(no lease while the roster was not ready) and nothing was inflated.

Stages (steady, 3.4.6 re-run; 3.2.25 alike), p50/p99 from the
request's send: daemon session read 1.6/318 ms (HAProxy's sampling and
push, TLS, read; HAProxy idle near 0% here), applied 1.7/318, in the
output store 8.1/498 (publisher pass), last node observing 15.2/1486
(output queue, write, HAProxy's apply, 5 ms probe spacing; published to
all nodes 7.2/1009).
The read stage includes HAProxy's own delay, which is not separable
from TLS and the socket read without a wire tap (TLS hides the stream);
trace polling adds up to about 1 ms.

Labelled sweep (`make load-sweep`, informational, this host only; 20 s
warm-up, 40 s sampled measurement per rate, per source):

| Offered/source | 3.4.6: accepted, p99, authority loss | 3.2.25: accepted, p99, authority loss |
| -------------- | ------------------------------------ | ------------------------------------- |
| 1000           | 100%, 15.6 ms, 0                     | 100%, 13.2 ms, 0                      |
| 2500           | 100%, 581.6 ms, 4                    | 100%, 657.8 ms, 4                     |
| 5000           | 100%, 613.6 ms, 0                    | 100%, 653.5 ms, 7                     |
| 7500           | 100%, 1567.1 ms, 24                  | 100%, 1099.9 ms, 17                   |
| 10000          | 100%, 1047.7 ms, 19                  | 100%, 1490.1 ms, 24                   |
| 12500          | 100%, 1244.8 ms, 21                  | 100%, 1424.0 ms, 23                   |
| 15000          | shortfall (+3.3 s), 1289.4 ms, 23    | shortfall (+4.0 s), 1491.6 ms, 24     |

Measured boundaries (both builds): throughput sustained up to 12500
requests/s/source (50000/s total) and short of 15000; the 250 ms latency
target held at 1000/s/source and failed from 2500/s/source. The
throughput and latency boundaries are different limits (below).

Bottleneck attribution (how generator and system were told apart: the
generator's own lag behind schedule and CPU, each HAProxy's `Idle_pct`
and CPU, host idle time, and the daemon's CPU and queues, per phase):

- Throughput: at the frozen 10000/s/source every HAProxy process (one
  thread) reports 0-1% `Idle_pct` while using only 72-76% of a core of
  CPU time, the host is 6.4-6.5 of 8 CPUs busy, and the generator (about
  150% CPU on the same CPUs) falls 0.6-3.4 s behind its schedule. A
  sub-core CPU share with no poller idle time means HAProxy was waiting
  for CPU, for the generator, or both; and the generator keeps one
  request in flight on each of its 16 keep-alive connections per source
  (`internal/load/generator.go`), which caps its rate at 16 / mean HTTP
  round trip (it flagged itself behind schedule at every rate from 7500/s
  up; 2.26 of 2.4 million requests late at 15000/s). **HAProxy, the
  shared host, and the generator's connection concurrency are not
  separable with this evidence.** The 3.2.25 churn shortfalls (+3.0 s first run, +2.05 s re-run) and
  both 15000/s shortfalls are this combined limit. Separating them needs
  the generator on another host (or pinned to CPUs HAProxy and the daemon
  do not use) and more generator connections per source, then HAProxy at
  nbthread > 1 to see whether the daemon becomes the limit.
- Latency (the contract failure): not CPU saturation. At 2500/s/source
  HAProxy still idles (36% CPU) and the host is 3.7/8 busy, yet p99 is
  580-660 ms. The slow samples come in bursts exactly every 10 s (steady
  3.4.6: 55 of 480 samples over 250 ms, all in 1-1.5 s windows starting
  at xx:x1.4, with authority loss in 53 of them; between bursts p50 16
  ms; samples from the superseded 3.4.6 run, same pattern in the
  re-runs). The period is `publish.DefaultRetireInterval` (10 s): each
  retirement of decayed keys rotates every session's generation and
  re-sends the whole output (about 250000 keys to each of 4 sessions,
  `peersession.(*Conn).rotate` → `resend` → `output.Store.Since(0)`),
  2.8-5.9 MB per session queued at once. Updates and the lease markers
  behind it wait (publication lag up to 1.1-4.9 s), so lease markers
  expire on the nodes (authority loss) and fresh values arrive late.
  This is the phase 14 carry-in ("a whole output re-send per session
  ... per retirement batch") measured at scale.
- Daemon CPU (profiles in each report's `records/`, 30 s steady and
  churn): about 1.9 cores; publisher passes 32% (evaluations of due and
  dirty keys: decay re-evaluation at the 100 ms cadence keeps output
  writes at about 8.5x the input rate), GC 24%, session I/O 28%,
  `output.Store.Since` 7.5% of which half in rotation re-sends.

## Proposals for the owner (not applied)

1. Bounded next step (code, not a contract change): retire decayed keys
   without rotating the generation and re-sending the whole output, e.g.
   write retired keys once as an explicit non-authoritative value (or a
   short remaining lifetime) under the current generation, so that the
   cost of a retirement is the retired keys, not every published key;
   keep generation rotation for reloads/teaches. Then re-run `make load`
   unchanged. Acceptance for that step: no 10 s-periodic latency burst
   in the sweep at 2500/s/source.
2. Second step if needed: cut decay-driven output churn (output updates
   about 8.5x input) by publishing only changes that cross a threshold or
   at a coarser cadence for decaying keys, within the overstatement
   budget phase 09 allows; and lower GC pressure in the publisher pass.
3. Workload/hardware (owner decision): the frozen 10000/s/source on one
   8-CPU host saturates single-threaded HAProxy and the shared host
   before the daemon; a qualifying run either keeps 10000/s/source with
   the generator on separate hardware (or pinned CPUs) and nbthread > 1,
   or the owner lowers the declared benchmark. Neither the workload nor
   the 250 ms promise was changed here.

## Execution record

- Commands, hardware, seed, and versions: see Runner and Results. Seed 18.
  `make load HAPROXY_VERSIONS=3.4.6` (log `artifacts/p18/load-3.4.6.log`),
  `make load HAPROXY_VERSIONS=3.2.25` (`artifacts/p18/load-3.2.25.log`),
  `make load-sweep` (both builds, `artifacts/p18/load-sweep.log`); guard
  verdict "host build (provenance checked; not the reference digest)" on
  both. Harness debugging used scratch smoke manifests (10 s period,
  10000 keys, 1000/s/source) outside the repository; no scored run was
  repeated.
- Acceptance evidence / report paths:
  - `artifacts/load/20261009T091026Z-haproxy-3.4.6-56332c5/` (baseline,
    log `artifacts/p18/load-3.4.6-r2.log`)
  - `artifacts/load/20261009T092712Z-haproxy-3.2.25-70469d3/` (baseline,
    log `artifacts/p18/load-3.2.25-r2.log`)
  - Superseded: `artifacts/load/20261009T074828Z-haproxy-3.4.6-56332c5/`
    and `artifacts/load/20261009T080558Z-haproxy-3.2.25-70469d3/` (first
    baseline pair). Their decay numbers were wrong: the observation took
    a node's first non-authoritative reading (a retirement rotation's
    re-send window) as its zero and clamped earlier readings to 0 lag
    (review F1). Their other measurements agree with the re-runs within
    run-to-run variation (same daemon, manifest, and seed).
  - `artifacts/load/20261009T082246Z-haproxy-3.4.6-56332c5/` (sweep)
  - `artifacts/load/20261009T083006Z-haproxy-3.2.25-70469d3/` (sweep)
  - `make check`: pass (`artifacts/p18/check-18.log`).
  - `make lab-test` (both builds, race detector): pass, exit 0
    (`artifacts/p18/lab-test-18.log`); the load tests skip there.
- Decisions or deviations:
  - Review batch 1: F1, decay observation rewritten (`nodeZero`, unit
    test `TestNodeZero` with a synthetic rotation gap; polling continues
    until 3 s past the source's zero and every node's zero is decided;
    negative lags kept, none occurred), both baselines re-run with the
    frozen manifest and the unchanged daemon. F2, every recorded violation
    listed with what it counts; `decay_timeouts` keeps its manifest name
    and counts timeouts plus authority losses (stated in its note). F3,
    throughput attribution stated as not separable. S1-S4 taken (unused
    constant removed; probe pools no longer closed under a straggling
    tracker; restart authority end and entry-count wording).
  - Driver is the phase 16 runner with a new manifest, not a new
    command; manifests gained an optional `recipe`, measurement units
    `per_s`, `bytes`, `percent`, and `detail` records (structured data
    plus a summary text in report.json and summary.txt); the record line
    limit rose to 64 MiB. `lab.Options` gained `TableExpire`,
    `OutputTableSize`, `DirectReturn`, `MaxConn`; `lab.Lab.AddTraffic`
    and `lab.ParseTableHeaders`.
  - Recipe values the table does not fix (frozen before scoring): nbthread
    1; output table and `max_published_keys` 600000 (the default 262144
    cannot hold the about 550000-key union of live and decaying keys at
    the end of churn); `max_source_entries` 300000; the restart is a
    SIGKILL 30 s into a 90 s steady-load phase after churn, restarted at
    once (recovery bound 60 s, a regression guard); post-decay read 130 s
    and expiry waited at most 11 minutes after the traffic stops; the
    daemon RSS bound 2 GiB derived from the caps; decay lag bound 250 ms
    plus the 100 ms source poll resolution; the load-key replay tolerance
    1 + ceil(sum x 1 s / period).
  - The restart's authority end is judged per lease generation: the
    killed process's generations are all seen live up to the kill (a
    running daemon also rotates generations on retirement), and recovery
    is every node live under a generation it did not hold. Authority
    ended 0.7 s after the kill because the restarted process's first
    teach replaced the markers (revoked) under its own generation.
  - Not covered: the HAProxy input sampling delay cannot be separated
    from TLS and the read; no wire tap. The output table entries left
    behind under old generations expire in HAProxy on their own (214000
    per node still present 600 s after the stop, decided as absent).
- Closeout (orchestrator, 2026-10-09): independent review (Fable)
  confirmed the record as a blocked-but-honest result after one fix
  batch (F1 high: the decay observation could take a rotation gap as a
  zero; F2/F3 record accuracy). The sweep reports were not re-run after
  the F1 fix because the sweep never tracks decay. Final gates on the
  reviewed tree: `make check` (`artifacts/p18/check-18-b1.log`), full
  `make lab-test` on both versions, exit 0
  (`artifacts/lab-test-18-final.log`; the load tests skip there).
- Remaining work / next action: a bounded follow-up (orchestrator
  decision, owner may veto) stops ordinary retirement from rotating the
  generation and re-sending the whole output, keeps rotation for the
  withdraw path, amends the phase 06 record, and re-runs the frozen
  `make load` unchanged; its result is recorded here as a dated
  follow-up. Proposals (2) and (3) remain owner decisions. The phase
  stays blocked on the 250 ms p99 at the frozen workload until then.
- Follow-up (2026-10-09, retirement): the bounded step of proposal (1),
  as the orchestrator scoped it (phase 06 Amendment (2026-10-09)):
  ordinary retirement of a zero rate no longer rotates generations or
  re-sends the output; withdrawal of a non-zero rate, and a zero a
  session had not read when retired, still rotate. Recipe, manifests,
  and targets unchanged; manifest SHA-256 identical
  (`8fbcdc41401cf54010c9b1db91e00ce77b5d0b0548a672ea4a2e6883521eb937`).
  Tree: HEAD 6066650 plus the follow-up's uncommitted changes. Gates
  first: `make check` pass (`artifacts/orch/ret/check-1.log`), `make
  lab-test` both builds exit 0 (`artifacts/orch/ret/lab-test-1.log`).
  Reports: `artifacts/load/20261009T102618Z-haproxy-3.4.6-56332c5/`
  (log `artifacts/ret/load-3.4.6.log`),
  `artifacts/load/20261009T104302Z-haproxy-3.2.25-70469d3/`
  (`artifacts/ret/load-3.2.25.log`), sweep
  `artifacts/load/20261009T110149Z-haproxy-3.4.6-56332c5/`
  (`artifacts/ret/load-sweep-3.4.6.log`).

  | Frozen `make load` (baseline → follow-up) | 3.4.6                    | 3.2.25                   |
  | ----------------------------------------- | ------------------------ | ------------------------ |
  | Verdict                                   | 7 → 5 violations, FAILED | 8 → 5 violations, FAILED |
  | Propagation p99 steady                    | 1486.3 → **83.5 ms**     | 1558.1 → **118.6 ms**    |
  | Propagation p99 churn                     | 4486.1 → 927.3 ms        | 3883.0 → 959.7 ms        |
  | Authority-loss samples (steady + churn)   | 54 + 157 → **0 + 8**     | 59 + 153 → **0 + 8**     |
  | Decay: max node lag / tracked with loss   | 4804 → 1865 ms / 29 → 15 | 3807 → 1108 ms / 29 → 15 |
  | Restart recovery (readyz)                 | 10.4 → 12.6 s            | 11.0 → 9.4 s             |
  | Daemon peak RSS                           | 789 → 629 MiB            | 796 → 641 MiB            |
  | Churn accepted / schedule overrun         | 100% / 0.15 s            | 100% / 0.00 s (was 2.05) |

  Remaining violations on both builds: `churn_propagation_p99`,
  `churn_propagation_authority_loss`, `decay_zero_lag`,
  `decay_timeouts`, and the coverage consequence. Steady now meets the
  250 ms bound with no authority loss; 3.2.25's churn overrun is gone.
  The decay p50 is 1743 ms on 3.4.6 and 4 ms on 3.2.25 (baseline 4/4).
  This comes from how the measurement lines up with two scheduled
  events, not a 3.4.6 regression (reviewer attribution, review 1 S1).
  All 15 decay samples with authority loss share one synchronized
  "native zero" instant at sessions-connected + 200 s: during the
  refresh burst the source's CLI reply for the key is empty and is read
  as absent. This predates the follow-up and is present in the
  baseline. All 15 lose authority in the refresh window. `nodeZero`
  dates each node's zero at the first live reading after the burst. On
  3.4.6 the burst began about 100 ms before that instant, so all 15
  lag 0.9-1.9 s. On 3.2.25 it began about 100 ms after it for 11 of
  them, which lag 2-4 ms. `decay_timeouts` = 15 counts exactly these
  samples. Known measurement limitation (review 1 S4, not fixed here,
  the driver being frozen): `nativeRate` should retry an empty CLI
  reply before treating the key as absent.
- The 10 s bursts are gone. Steady has no sample over 250 ms on 3.4.6
  and one on 3.2.25 (315 ms, 273 ms of it waiting for a publisher
  pass), and the monitor shows no output-update or queue rise at any
  retirement round. In churn the slow samples are one window per run, 9
  to 11 s after churn starts (3.4.6: 8 samples, 06:29:40.9-42.7, all
  with authority loss; 3.2.25: 8, 06:46:25.2-27.0), plus a few samples
  of 280-400 ms that wait for a publisher pass. That window is the
  periodic whole-output refresh (phase 06 R2-F1, R = a third of the
  10-minute output expire = 200 s), which first fires 200 s after the
  sessions connect, and so lands in churn. In it the output updates
  rise from about 270k/s to 566k and 813k in two seconds (about one
  whole re-send to each of the 4 sessions), the queue peaks at 1.0 MB,
  publication lag at 788 ms, the longest publisher pass at 690 ms, and
  HAProxy idle falls to 1%. The sweep shows the same thing: its only
  queue bursts are at 07:05:11 and 07:08:32, exactly 200 s and 400 s
  after population.

  | Sweep, 3.4.6 (offered/source) | baseline p99, loss  | follow-up: accepted, p99, authority loss |
  | ----------------------------- | ------------------- | ---------------------------------------- |
  | 1000                          | 15.6 ms, 0          | 100%, 14.8 ms, 0                         |
  | 2500                          | 581.6 ms, 4         | 100%, 13.7 ms, 0                         |
  | 5000                          | 613.6 ms, 0         | 100%, 18.6 ms, 0                         |
  | 7500                          | 1567.1 ms, 24       | 100%, 37.3 ms, 0                         |
  | 10000                         | 1047.7 ms, 19       | 100%, 53.0 ms, 0                         |
  | 12500                         | 1244.8 ms, 21       | 100%, 105.3 ms, 0                        |
  | 15000                         | shortfall, 1289.4ms | shortfall (+1.15 s), 1528.2 ms, 9        |

  The 250 ms latency target now holds up to 12500/s/source (it held
  only at 1000 before). At 15000 the measurement window contains the
  400 s refresh as well as the throughput shortfall. The 7500 warm-up
  window held the 200 s refresh, which was not sampled.
- What limits it now: the periodic refresh, a whole-output re-send to
  every session at once (about 250000 keys each), is the one remaining
  burst. Steady CPU (profile `records/load-daemon-*-cpu-1.pprof`, 30 s
  steady, 3.4.6): GC about 30% (span class lookups, span scan), syscalls
  11%, the publisher's due heap 7%, `snapshot.(*Store).KeyViews` 9%,
  `output.(*Store).Set` 6%, `output.(*Store).Changes` 4%. Proposal, for
  the orchestrator and owner (not applied): spread the refresh, sending
  each session's re-send in slices across R rather than all at once and
  keeping the marker after the values each slice certifies, or stagger
  the refresh across sessions. Then re-run `make load` unchanged. The
  phase 18 Status, acceptance boxes, and README box are unchanged here.
- Follow-up (2026-10-09, refresh): the step proposed above, as the
  orchestrator scoped it ([06](06-freshness-gate.md) Amendment
  (2026-10-09, refresh)). The periodic refresh is now sliced. A pass
  starts every R/2 and re-sends the entries the session had already
  sent, walked in change order, in slices of at most 1024 entries
  paced over 3R/8. The lease follows each slice. Every entry is still
  re-sent within R (at most 7R/8 apart without a backlog). Recipe,
  manifests, and targets unchanged; manifest SHA-256 identical
  (`8fbcdc41401cf54010c9b1db91e00ce77b5d0b0548a672ea4a2e6883521eb937`).
  Tree: HEAD 342f23f plus the follow-up's uncommitted changes. Gates
  first: `make check` pass (`artifacts/orch/refresh/check-1.log`),
  `make lab-test` both builds exit 0
  (`artifacts/orch/refresh/lab-test-1.log`). Reports:
  `artifacts/load/20261009T115609Z-haproxy-3.4.6-56332c5/` (log
  `artifacts/refresh/load-3.4.6.log`),
  `artifacts/load/20261009T121253Z-haproxy-3.2.25-70469d3/`
  (`artifacts/refresh/load-3.2.25.log`), sweep
  `artifacts/load/20261009T122937Z-haproxy-3.4.6-56332c5/`
  (`artifacts/refresh/load-sweep-3.4.6.log`).

  | Frozen `make load` (retirement → refresh) | 3.4.6                           | 3.2.25                          |
  | ----------------------------------------- | ------------------------------- | ------------------------------- |
  | Verdict                                   | 5 violations → **PASSED**       | 5 violations → **PASSED**       |
  | Propagation p99 steady                    | 83.5 → 96.7 ms                  | 118.6 → 171.5 ms                |
  | Propagation p99 churn                     | 927.3 → **246.5 ms**            | 959.7 → **238.1 ms**            |
  | Authority-loss samples (steady + churn)   | 0 + 8 → **0 + 0**               | 0 + 8 → **0 + 0**               |
  | Decay: max node lag / decay_timeouts      | 1865 → 235 ms / 15 → 0          | 1108 → 122 ms / 15 → 0          |
  | Restart recovery (readyz)                 | 12.6 → 11.4 s                   | 9.4 → 9.4 s                     |
  | Daemon peak RSS                           | 629 → 629 MiB                   | 641 → 629 MiB                   |
  | Churn max output queue / publication lag  | 1.0 MB → 31.8 kB / 788 → 539 ms | 328 kB → 32.3 kB / 589 → 422 ms |
  | Churn accepted / schedule overrun         | 100% / 0.15 → 0.01 s            | 100% / 0.00 → 0.08 s            |

  Every check in both reports passes, with no violations. The
  +200 s burst is gone. In the monitor series the largest
  output-update rate is now 362k/s (3.4.6) and 355k/s (3.2.25), at
  churn's own load, against 566k-813k/s at +200 s before. The largest
  queue sample is 32 kB in either run, against 1.0 MB and 328 kB, and it is not
  tied to the refresh instant. The decay samples no longer share a
  burst window, so `decay_zero_lag` and `decay_timeouts` are within
  bounds. The measurement limitation recorded above still stands, and
  the driver is unchanged: `nativeRate` reads an empty CLI reply during
  a burst as an absent key. The bursts that exposed it are gone, not
  the limitation.
  Margins are thin in this run. Churn p99 is 246.5 and 238.1 ms against
  250. The 3.2.25 steady p99 rose from 118.6 to 171.5 ms within the
  bound.

  Second run per build (the reviewer's independent repeat on the same
  tree and manifest; log `artifacts/orch/refresh/review/load-repeat-3.4.6.log`):

  | Repeat run                      | 3.4.6                                                   | 3.2.25                                                   |
  | ------------------------------- | ------------------------------------------------------- | -------------------------------------------------------- |
  | Report                          | `artifacts/load/20261009T124351Z-haproxy-3.4.6-56332c5` | `artifacts/load/20261009T130035Z-haproxy-3.2.25-70469d3` |
  | Verdict                         | PASSED, 0 violations                                    | PASSED, 0 violations                                     |
  | Propagation p99 steady          | 92.1 ms                                                 | 77.0 ms                                                  |
  | Propagation p99 churn (max)     | 190.1 ms (239.7)                                        | 187.8 ms (236.5)                                         |
  | Authority loss (steady + churn) | 0 + 0                                                   | 0 + 0                                                    |
  | Decay max node lag              | 123 ms                                                  | 123 ms                                                   |
  | Restart recovery                | 10.7 s                                                  | 10.5 s                                                   |
  | Daemon peak RSS                 | 632 MiB                                                 | 648 MiB                                                  |

  Between the two runs of one tree, churn p99 spreads by about 56 ms
  on 3.4.6 (190.1-246.5) and about 50 ms on 3.2.25 (187.8-238.1). The
  3.2.25 steady p99 moved from 171.5 to 77.0 ms. Two runs per build do
  not establish a distribution; the first run's figures are the higher
  pair. In
  the stage breakdown the churn tail is publication (traced p99
  "published" 219 ms on 3.4.6 and 231 ms on 3.2.25; publisher pass max
  199/166 ms, host 6.4 of 8 CPUs busy, HAProxy idle 2-4%), not delivery
  (published→all nodes p99 76/34 ms).

  | Sweep, 3.4.6 (offered/source) | retirement: p99, loss          | refresh: accepted, p99, authority loss |
  | ----------------------------- | ------------------------------ | -------------------------------------- |
  | 1000                          | 14.8 ms, 0                     | 100%, 20.5 ms, 0                       |
  | 2500                          | 13.7 ms, 0                     | 100%, 21.2 ms, 0                       |
  | 5000                          | 18.6 ms, 0                     | 100%, 78.4 ms, 0                       |
  | 7500                          | 37.3 ms, 0                     | 100%, 29.9 ms, 0                       |
  | 10000                         | 53.0 ms, 0                     | 100%, 77.0 ms, 0                       |
  | 12500                         | 105.3 ms, 0                    | 100%, 96.1 ms, 0                       |
  | 15000                         | shortfall (+1.15 s), 1528.2, 9 | shortfall (+3.56 s), 153.2 ms, 0       |

  The sweep has no refresh burst. Its largest queue sample is 18 kB,
  at 12500/s. At 15000/s/source the propagation p99 is 153 ms with no
  authority loss, but the offered rate is still not sustained: the
  last answer came 3.56 s after the schedule's end. That is the
  throughput boundary on this 8-CPU host, with the generator sharing
  the CPUs, not a refresh effect. The phase 18 Status, acceptance
  boxes, and README box are unchanged here; the orchestrator decides
  from this evidence.
- Closeout (orchestrator, 2026-10-09): after the retirement and refresh
  follow-ups (phase 06 amendments, commits `342f23f` and this one), the
  frozen workload passes on both pinned builds in two runs each with
  every violation class at zero (reports above). The p99 item is ticked
  on that evidence, with its caveats recorded: churn p99 between 188
  and 247 ms against 250 ms across the four runs, two runs per build do
  not establish a distribution, throughput at 15,000 req/s per source
  is limited by the shared 8-CPU host rather than the daemon, and a
  passing local experiment is not production qualification. Final gates
  on the reviewed tree: `make check` (`artifacts/orch/refresh/check-3.log`),
  full `make lab-test` on both versions
  (`artifacts/orch/refresh/lab-test-1.log`, exit 0; later edits were
  comments and documentation only). Owner options left open: more
  repeat runs, proposal (2) on decay-driven output churn, and proposal
  (3) on the declared benchmark host.
