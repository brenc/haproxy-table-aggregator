# 18 — Load qualification

Status: blocked (qualification failure: latency target; owner decision needed)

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
      (3.4.6 achieved both; 3.2.25 churn overran its schedule by 2.05 s and
      is reported as a shortfall; HAProxy, host, and generator concurrency
      are not separable on this host, stated below.)
- [x] Correctness samples and resource bounds pass at 100,000 active keys/source.
      (No wrong value, oracle mismatch, or early zero; every decayed key
      reached an authoritative 0 on every node. How late the zeros
      arrived is a latency failure, counted under the next item.)
- [ ] Healthy end-to-end p99 is at most 250 ms; authority loss/timeouts are reported
      and cannot be excluded to manufacture a passing percentile.
      **FAILED on both builds** (reported, not excluded; see Results),
      including the decay zeros (`decay_zero_lag`, `decay_timeouts`).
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
  HAPROXY_VERSIONS=3.4.6` runs one build. Both are the phase 16 runner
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
