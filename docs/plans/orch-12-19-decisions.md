# Orchestrated run: phases 12–19 (started 2026-10-08)

Owner review document for the autonomous orchestration of phases 12–19.
One worker (Opus) and one reviewer (Fable) per phase, fresh context each.
One conventional commit per completed phase; nothing pushed. Per-phase
run ledgers live under `artifacts/orch/<phase>/` (gitignored).

Read this top to bottom: each phase section lists the outcome, decisions I
made on your behalf, and anything that needs your call. Items marked
**OWNER** need your decision; everything else is informational.

## Summary (read this first)

Run finished 2026-10-09. Twelve commits on `main` after the baseline
`a540f32`, one per phase plus five bounded follow-ups. Nothing pushed.

| Commit    | What                                                      |
| --------- | --------------------------------------------------------- |
| `91fd812` | Phase 12 reload continuity: **blocked** on upstream U1    |
| `712d7bc` | Phase 13 mutual TLS: complete                             |
| `fea6777` | Phase 14 resource bounds: complete                        |
| `8236ddb` | Reload-test anomaly policy (follow-up to 12)              |
| `4c0d83b` | Go toolchain pin 1.27.2 (vulnerability gate)              |
| `ac6bfa8` | Phase 15 observability: complete                          |
| `34a5538` | Phase 16 failure qualification: complete                  |
| `83bca48` | Phase 17 compatibility and CI: complete, no support claim |
| `d863f50` | U4 settle window (follow-up to 17, amends phase 11)       |
| `6066650` | Phase 18 load driver: baseline failed the latency target  |
| `342f23f` | Retirement without rotation (amends phase 06)             |
| `a12251a` | Sliced refresh (amends phase 06); phase 18 complete       |
| `28a7ee1` | Phase 19 staging shadow preparation: complete, no trial   |

Headline results: the daemon meets the 250 ms p99 target at the frozen
four-node, 10,000 req/s-per-source workload on this 8-core host, on
both pinned HAProxy builds, in two runs each (churn p99 188 to 247 ms,
zero authority loss). Three upstream HAProxy behaviours were found and
recorded (U1 reload handover of only one peers section; U2/U3 request
understatements at a handover; U4 entries omitted from a multithreaded
teach), and the daemon was changed so U4 no longer costs authority.

### Decisions that need you (collected from the sections below)

1. **U1 (phase 12):** choose (a) a contract constraint on peers-section
   declaration order or single section, (b) keep as a documented
   limitation (current), or (c) report upstream citing the 3.0
   regression and gate on a fixed release. Phase 12 stays blocked and
   unticked until then.
2. **Reload-test policy (`8236ddb`):** confirm you accept tolerating
   one HAProxy-caused understatement per reload boundary in the two
   observed classes, with the daemon's totals still required to match.
3. **Phase 13 residual:** stock HAProxy checks only the CA on accepted
   peers connections, so a node holding its own key can pose as the
   aggregator to that one node. Recorded as a limitation; revocation
   is out of scope.
4. **Phase 06 amendments (`342f23f`, `a12251a`) and the phase 11
   amendment (`d863f50`):** these change documented design decisions
   (retirement rotation, refresh shape, "finished means complete").
   Each is recorded in its phase file with proofs re-established. Veto
   any you want reverted.
5. **Phase 17:** push the branch to get the first remote CI run and
   record it; no release is declared supported.
6. **Phase 18:** optionally repeat `make load` for a larger sample;
   decide on the two open proposals (decay-driven output churn; the
   declared benchmark host, since single-threaded HAProxy and the
   shared host, not the daemon, cap throughput at 15,000 req/s per
   source).
7. **Phase 19:** run preflight P1 to P3 on the real staging
   configuration before any trial; the trial itself needs your explicit
   request.

This document is left uncommitted for your review.

## Ground rules applied

- Baseline: clean tree at `a540f32` (phase 11 complete).
- A phase that hits a contract gate or a hardware limit is recorded as
  `blocked` with evidence and the run continues to later phases unless the
  dependency is load-bearing.
- Required human-only steps (the first remote CI run, the slot check
  against the private Ansible configuration) are recorded as owner
  steps in the phase files and listed below.
- Phase 13 (mTLS) gets an additional codex cross-model review.

## Phase 12 — Reload continuity gate

Status: blocked (gate), work committed.

Outcome: implementation done, gate **blocked** on an upstream HAProxy
defect; acceptance item 2 left unticked, the other five ticked with
measured evidence. No daemon code changed. Details and logs are in the
phase file.

Upstream defect U1 (both 3.4.6 and 3.2.25, still in upstream master as of
2026-10-08): on a soft stop the old process hands over only one peers
section, because `__process_stopping_peer_sync` in `src/peers.c` keeps one
function-static flag for every section. A proxy with a second peers
section (which the contract expects, for Guard/affinity state) loses its
aggregator section on every reload. The daemon detects the loss and falls
back to local protection, so nothing is unsafe, but every reload of such a
node costs the roster aggregate authority for about two rate periods.

Review correction (reviewer, confirmed by the worker on both builds):
which section survives IS deterministic. The section whose stick table is
declared first in the configuration is the one handed over. The lab lost
the daemon's input section only because its template declared the side
table first. The rule is empirical: neither agent could derive it from
`src/peers.c`. U1 is a 3.0 regression (2.9 had a per-section flag).

Decisions I made:

- U1: kept option (b), the current behaviour. Multi-section reload is a
  detected lost-history event with safe local fallback, documented as a
  continuity limitation. No contract constraint added, no patch, nothing
  reported upstream. The record now also documents the declaration-order
  rule as a configuration mitigation that keeps the aggregator's section
  (every other section still loses its state on each reload).
- U2 (a request whose headers were in flight on the old worker at the
  stop is counted by neither process) and U3 (a handover slower than
  HAProxy's 5 s local resync timeout restarts the new worker's counters):
  accepted as documented limitations. Both are stock HAProxy behaviour
  and bounded (one request per connection per reload; only on abnormal
  handovers).
- The lease-window check tolerates 1 ms at window edges because the
  publisher reads its wall clock before the roster snapshot. It only
  ever shortens authority. Reviewer confirmed it cannot hide a violation.
- Committed the phase's work even though its status is `blocked`, so
  later phases build on a clean baseline. README checklist left unticked.

Review: 1 fix batch (F1 medium, the "uncontrollable" claim above; F2 low,
record misstated where `-x /dev/null` is used). Both confirmed fixed.
Final verdict clean.

**OWNER:** U1 needs your choice between (a) a contract constraint, either
"aggregator tables declared before every other peers-attached table"
(empirical rule, keeps only the aggregator's continuity) or the stricter
"aggregator section is the proxy's only peers section"; (b) leave as a
documented limitation (current state); or (c) report upstream, citing the
3.0 regression, and gate on a fixed release. Until then phase 12 stays
`blocked` and unticked in the README; later phases proceed because they
do not depend on U1's outcome.

Carried-in note from phase 13 (2026-10-08): under parallel package load
on 3.4.6, `TestLiveReloadContinuity` (plaintext) failed once with a
one-request understatement at a 0.2 s-spaced handover boundary (a
request answered but counted by neither worker, a U2-family case on the
new worker's PID). Monitor: 0 violations; daemon = HAProxy = responder.
Not a double count and not a daemon defect. Six reruns passed. Not
changed in phase 13. **OWNER:** decide whether the continuity test
tolerates a one-request regression at a handover boundary (with the
understatement documented) or stays a hard failure that may flake under
load.

## Phase 13 — Mutual TLS and peer authorization

Status: complete, committed as `712d7bc`.

Design the worker chose (I accepted it): each source has one `identity`,
a lowercase DNS name that must be a SAN in its certificate; CN ignored; a
certificate covering two sources is refused for both. Inbound and
outbound both enforce the binding. TLS 1.3 only, no session resumption,
credentials read once at start, restart to rotate the daemon's
certificate. Config must set exactly one of `tls` and
`insecure_plaintext_loopback_lab: true`; there is no default, so
plaintext can never be chosen silently. `examples/two-node` is now mTLS
with file references only.

Decisions I made:

- HAProxy-side identity: stock HAProxy checks only the CA chain on an
  accepted peers connection and cannot tie the certificate name to the
  peer name in the hello. The documented layout is one CA for the
  aggregator plus one CA per source, each node trusting only those two,
  with `verifyhost` on server lines. Accepted as "verification of both
  ends" at CA scope on the HAProxy side and name scope on the daemon
  side. Residual (codex C1): a node must trust its own CA for reload
  handover, so a holder of node A's private key can pose as the
  aggregator to node A only. Blast radius is the node whose key is
  already held. Recorded as a limitation; no redesign.
- Revocation: none (no CRL/OCSP). Removing a CA and restarting is the
  coarse revocation. Out of the phase's stated scope.
- Single shared CA documented as unsupported, not refused (the daemon
  cannot see HAProxy's trust settings).

Review: Fable reviewer clean on first pass (5 optional suggestions).
Codex cross-model pass: C1 above, C2 (session expiry ignored the
daemon's own intermediate chain), C3 (inbound handshake plus hello could
take 2x the timeout). All three sent as fix batch 1.

Batches 2 and 3 (F1, F2, C4–C8) were fixed and confirmed. A fourth,
owner-authorized batch (you said "continue") fixed the last two Low
findings (a mangled PEM block in `ca_file` was silently skipped; one
over-long comment). Final verdict clean; the reviewer judged all seven
acceptance items backed by evidence. Full `make lab-test` passed on both
versions; the last two small fixes were re-verified with unit tests and
the four live TLS tests on both builds.

## Phase 14 — Resource bounds

Status: complete, committed as `fea6777`.

What the worker built (I accepted it): a per-source deadline heap in the
snapshot store (expiry scan 39 ms to under 1 µs at 131072 entries), an
incremental publisher (full pass over 20000 keys 53 s to 60 ms; a pass
after one update about 28 µs), an output change list instead of a full
scan per session wake, a new `max_published_keys` cap (default 262144),
a 64 total / 8 per-IP bound on pending inbound handshakes, and a 2.5 s
bound on lifecycle-event waits with dropped events marked as gaps.
Memory at 131072 keys per source, two sources: 120.8 MiB after
publishing, 188.4 MiB peak, back to baseline after expiry.

Decisions I made:

- Overload: a key that cannot fit the output cap aborts the pass and
  revokes the lease; nothing live is evicted. Authority returns when
  everything fits. This follows the contract's "withhold authority, do
  not evict unexpired contributions".
- Within-session lower count now counts as lost history and degrades
  the source until the replaced entry's last estimate reaches zero. Side
  effect accepted: a 32-bit wrap or an operator reset within a session
  now costs up to two periods of local fallback. Reason: the contract
  prefers fallback over a deceptively complete aggregate, and the wire
  cannot distinguish eviction from reset.
- A zero rate for a key that was never published is no longer
  published. Under the frozen phase 09/10 rule a missing key decides the
  same as zero.
- Per-IP handshake bound: a process on the same IP as a source can still
  delay that source's inbound sessions (not sessions the daemon dials).
  Recorded as a limitation.
- Carried to phase 18: a full publisher pass at the default 262144-key
  cap takes about 1.04 s, longer than the 1 s lease; it only happens
  while authority is already revoked, so the effect is about 0.3 s of
  extra delay before authority returns.

**OWNER:** the phase 12 `TestLiveReloadContinuity` flake under
full-suite load recurred twice in this phase's early full runs on 3.4.6
(both HAProxy-side, both reported by the daemon as lost history, monitor
clean). The final full run passed. See the phase 12 note above; the
decision there covers this.

Review: 1 fix batch (F1 medium: under output-cap overload the pass
aborted on the first refused key so recovery could take hours after a
traffic shift; F2 low; O1 my own promotion of a reviewer suggestion: the
per-IP handshake bound of 8 was below the 2–10 proxy scope, now at least
twice the configured roster). Final verdict clean. Fuzz smoke passed.

## Reload-test flake policy (change against phase 12, separate commit)

Decision I made: the phase 12 reload tests now distinguish anomalies.
A one-request understatement at a reload boundary that HAProxy itself
causes (the recorded U2/U3 classes) is tolerated and reported, provided
the daemon's monitor shows no double count, the daemon's total still
equals HAProxy's own count (or the daemon reports lost history), and
the understatement is bounded per reload. Double counts, unreported
loss, and any daemon-side discrepancy stay hard failures. Reason: the
flake recurred in three of the last five full-suite runs, always on the
HAProxy side with a clean monitor, and phase 17's CI needs a gate that
fails only on what the daemon can actually get wrong.

Review of the policy change found that two of the four tolerated
classes the worker wrote had never actually been observed (the per-PID
maps in the logs show three of four anomalies are one class: the
replaced worker's last request counted after its teach, with the new
worker continuing from the taught count; the fourth is a reset when
the new worker answered before the teach). I narrowed the policy to
those two observed classes only; any new variant fails hard until it
is classified deliberately. Two Medium review findings on the totals
check (daemon total must equal HAProxy's count in every branch;
uncertainty propagated from another source's lost history must not
fail the clean node) were sent back for fixing.

Policy change committed as `8236ddb` after one more review round
(reviewer confirmed the narrowed classes, the totals check, and a
boundary-overlap fix the worker found in its own full run). Across all
full runs since the policy exists, no tolerated read has occurred live;
the tolerance path is covered by unit tests that replay the logged
failures.

## Phase 15 — Operational visibility

Status: complete, committed as `ac6bfa8`.

What the worker built (I accepted it): a standard-library Prometheus
text exposition in a new `internal/diag` package (no new dependency), an
opt-in diagnostics listener that is loopback-only unless explicitly
allowed, four GET-only endpoints (`/livez`, `/readyz`, `/status`,
`/metrics`), a size-capped JSON status document, fixed reason-code sets
for every label, a proven series bound from the configuration, and a
`-log-format text|json` flag. The runbook is in the phase file.

Decisions I made:

- Stdout events now default to lifecycle only; per-update lines (which
  carry client keys and scale with traffic) need `-events all`. This
  changes earlier phases' default output; the acceptance item "volume
  does not scale with key cardinality" requires it.
- Liveness means the maintenance loop ran within 5 s; `/readyz` means
  aggregate authority is granted. A destination is ready only when the
  last lease marker was fully written to its socket and has not
  expired. The worker found that queued-but-unwritten markers made a
  stalled destination look ready; that is fixed in this phase.

Toolchain bump (my decision, committed separately): the vulnerability
database started listing nine Go 1.27.1 standard-library advisories
fixed in 1.27.2, which made `make check` fail on a clean checkout of
the baseline. I moved the `toolchain` pin in `go.mod` to go1.27.2 (the
`go` directive is unchanged). CLAUDE.md forbids changing the pin to
match a local install; this is the opposite case, a deliberate bump to
clear the gate.

Review: 2 fix batches (F1 high: after a lease failed to renew, the
readiness endpoint, metric, and status still reported authority held,
with no revocation logged; F2 low: client keys reachable in internal
error text; F3 low: stale doc arithmetic). Final verdict clean. Full
lab-test passed on both versions.

## Phase 16 — Failure qualification

Status: complete, committed as `34a5538`.

What the worker built (I accepted it): `make qualify` (one pinned build
via `HTA_HAPROXY`) and `make qualify-pinned` (both builds), driven by a
new `cmd/htaqualify` over `internal/qualify`. An embedded strict
manifest with seed 16 names every scenario, required subtest, and
timing bound; the run produces `report.json` and a summary with binary
hashes, configs, seed, and request counts. Any skip, timeout, missing
test, out-of-bound measurement, leftover process or file, or `-run`
filter is a violation; exit 1 on violations, 2 on environment errors. A
userspace TCP fault relay (no root) covers loss of progress, half-open
links, fragmentation, and delay. First full runs: 60/60 on 3.4.6 and
59 + 1 not applicable on 3.2.25, about 8.5 minutes per build.

Worst measured values against the contract's targets: authority gone
1008 ms after publication stops (bound 2000), fallback 4997 ms after
silent failure (bound 10000), zero double counts anywhere.

Decisions I made:

- Qualification runs packages sequentially and without the race
  detector (lab-test keeps the race detector). The sequential run is
  about 3 minutes slower but avoids the cross-package load behind the
  reload flakes.
- Two test-judgment adjustments by the worker are under review: probes
  sent within 50 ms before a deliberate reset are not counted as a
  healthy-destination fallback, and the first lease may stamp up to
  1 ms before the finished reply's log line (phase 12's recorded
  pass-timing edge).
- Known gaps recorded, not hidden: the 64 MiB hard output backlog is
  never reached live because HAProxy's own peer timeout ends the
  session first; the interrupted teach is cut at one byte offset only.

Review: clean on the first pass; I spent one small batch on three
suggestions (unknown measurements now fail the run, per-direction relay
seeding, a wrong comment), confirmed clean. Both judgment adjustments
above were confirmed legitimate by the reviewer. Final qualification
runs on the committed tree: 60/60 on 3.4.6, no violations on 3.2.25.

## Phase 17 — Upstream compatibility and CI

Status: complete, committed as `83bca48`.

What the worker built (I accepted it): a GitHub Actions workflow
(`.github/workflows/ci.yml`) whose every job runs
`scripts/ci/run.sh make <target>` inside a pinned Debian image, so CI
and local runs are the same command. Push and PR jobs: check,
fuzz-smoke, the pinned HAProxy builds with provenance, and a new
`make compat` suite per version. Manual or weekly: lab-test and the
phase 16 qualification per version. Actions pinned by commit SHA, image
by digest, apt by snapshot date, bun by SHA-256, Go from `go.mod`.
actionlint is pinned as a tool module and runs in `make check`. A new
guard (`scripts/verify-haproxy.sh`, `make haproxy-verify`) refuses any
binary that is not a stock pinned build; in the reference image it also
requires the recorded reference digest. A multithreaded reload smoke
(nbthread 4) was added.

Decisions I made:

- The phase completes with no release declared supported. U1 blocks the
  continuity gate, and the contract says a known upstream failure
  blocks a support claim. The record lists conditional passes on both
  reference builds and states multi-section reload continuity as not
  supported.
- No remote CI run has happened and none is claimed. Running it is a
  human step (push the branch). The acceptance item on CI validation
  is ticked on local actionlint plus full runs inside the reference
  image, with the remote evidence explicitly marked absent.
- The worker did not run the full `make tools-update` because it would
  also bump golangci-lint and govulncheck; it pinned actionlint with
  the same command the target uses. Accepted.
- Docker is required only for the reference-image path; `make check`
  still needs only Go and bun.

**OWNER:** push the branch to trigger the first remote CI run and
record its evidence in the phase 17 file. Expect the HAProxy build job
to be slow on first run (snapshot.debian.org is slow; the image and
build caches help afterwards).

Upstream finding U4 (found by this phase's new multithreaded reload
smoke, 3.2.25 and 3.4.6 alike): with more than one HAProxy thread, a
resync "finished" reply can omit an entry that another thread updated
while the teach was in progress; HAProxy pushes that entry right
afterwards as an ordinary update. The daemon reads "finished" as a
complete snapshot, so it reports the entry as lost history and drops
aggregate authority for about two periods. Counts stay exact and
nothing is double counted; the cost is authority. Measured with a
dedicated reproduction: about 5 to 7 percent of teaches under traffic
with nbthread 4, never with nbthread 1, only on keys being updated.
Every real deployment is multithreaded, so this affects every reload
and reconnect under traffic.

Decisions I made:

- Phase 17 records U4 and makes no support claim for multithreaded
  nodes. The smoke stays a hard check in the compatibility suite so the
  matrix shows the real failure rate.
- Before phase 18, a bounded daemon follow-up will make reconciliation
  wait a short window after "finished" and treat entries re-pushed in
  that window as part of the teach, gated by the reproduction test.
  Reason: phase 18 measures recovery time and authority at load, and
  those numbers are meaningless while a 5 percent chance per teach of a
  20 s fallback is in play. This refines the phase 07/11 loss-detection
  semantics (not the README contract); flagged below for your review.

**OWNER:** confirm the follow-up above is acceptable as a refinement of
phase 11's "finished means complete" rule, or direct that U4 stay a
documented limitation. Also note that `make lab-test` and the compat
suite can fail intermittently on this until the follow-up lands.

Review: one fix batch (a concurrency group that let a push cancel a
scheduled heavy run, plus five small items), then the U4 investigation
verified against both pinned sources. Final verdict clean. The full lab
gate failed once on U4 and passed on rerun.

## U4 follow-up (daemon change against phases 07/11, separate commit)

Status: complete, committed as `d863f50`.

What the worker built (I accepted it): a finished resync reply no longer
releases unconfirmed earlier-session entries at once. It opens a 500 ms
settle window (`snapshot.TeachSettle`, a named constant); entries the
session re-pushes inside the window are confirmed, everything else is
released and reported at the deadline exactly as before. The source
stays Syncing (new cause `resync_settling`) until the window passes, so
no aggregate is certified while a release is pending. Loss detection is
unchanged: a genuinely absent entry is still released and reported, a
lower count inside the window is still a decrease, expired entries are
never revived.

Decisions I made:

- Readiness waits for the window rather than becoming Ready at
  "finished" with a deferred release. Cost: every resync (start,
  reconnect, reload) completes about 0.5 s later; in the reload smoke
  the authority gap per node went from under 50 ms to about 0.6 s.
  Benefit: a Ready source still holds only current-session entries.
- 500 ms: the omitted entries arrived 0.25 to 1.44 ms after the reply
  under saturation, because HAProxy pushes from the teach origin in the
  same pass as the learner's confirm. The window is twice the README's
  250 ms propagation target and far below the 2 s authority expiry.
- Residual: a push later than 500 ms is still a false loss (safe
  direction). Measured result: zero false losses on either build while
  6 to 8 percent of teaches omitted a key on the wire.

Review: no code defect; one doc-accuracy fix (per-build figures had
been swapped between logs), a defensive reset, and a test for a guard
that mutation testing showed uncovered. Final verdict clean; full
lab-test green on both builds.

## Phase 18 — Load qualification

Status: complete after two follow-ups. Driver and failing baseline committed as `6066650`; completion recorded in `a12251a`.

What the worker built (I accepted it): `make load` runs the frozen
recipe through the phase 16 runner (manifest frozen and hashed before
the first scored run), with a deterministic generator, sampled-key
propagation measured through HAProxy requests, an independent oracle,
CPU profiles, and `make load-sweep` for the labelled rate sweep.
Reports under `artifacts/load/`.

Result on this 8-core host, both builds: **throughput target met,
latency target failed.** Offered 10,000 req/s per source on four
sources was accepted at 100 percent (3.2.25 fell 3 s behind schedule in
the churn step, reported as a shortfall). Correctness held: zero wrong
values, zero oracle mismatches, daemon and HAProxy entries identical
after the run, no replay inflation after a SIGKILL restart. Memory
peaked under 800 MiB at 220,000 resident entries per source. But p99
propagation in the steady step was about 1.2 to 1.5 s against the
250 ms target, with authority loss counted rather than excluded.

Cause (from the profile and sample timing, not CPU saturation): slow
samples arrive in bursts every 10 s, the retirement interval. Each
retirement rotates every session's generation and re-sends the whole
output table to every proxy (several MB per session), so updates and
lease markers queue behind it until the markers expire on the nodes.
This is the phase 14 carry-in, now measured at scale. In the sweep the
250 ms target holds only up to 1,000 req/s per source.

Phase 18 is therefore `blocked` with an honest failure record. The
worker proposed three things and applied none: (1) retire decayed keys
without rotating the generation and re-sending everything; (2) reduce
decay-driven output churn; (3) a workload or hardware decision, since
single-threaded HAProxy and the shared host saturate before the daemon.

Decision I am making (pending the review's assessment of what a fix
must preserve): proposal (1) is a bounded daemon fix of a measured
defect, like the U4 follow-up, so I will run it as a separate task with
its own review and re-run the frozen `make load` unchanged afterwards.
Proposals (2) and (3) are owner decisions; see below.

**OWNER:** (a) confirm or veto the retirement follow-up; (b) decide on
proposal (2), which trades a little rate overstatement within the phase
09 budget for far less output churn; (c) decide whether the declared
benchmark stays at 10,000 req/s per source on a single 8-core host, or
whether qualification moves to a separate generator and multithreaded
HAProxy. Phase 18 cannot be ticked until the p99 item passes under the
declared benchmark.

Review of phase 18 (first pass): one High finding in the measurement
harness (a decay poll landing in the 1 to 2 s rotation gap after a
retirement was taken as the key's zero, so the "decay lag 3.5 ms" claim
was unsupported), two record-accuracy findings (an unnamed violation;
throughput attribution overstated: HAProxy, host, and the generator's
16 connections per source are not separable on this box). The daemon
was not touched, so the baseline is being re-run only to get real decay
numbers.

Reviewer's assessment of the retirement fix (proposal 1): rotation on
retirement was phase 06's choice to de-certify HAProxy's copy of a
retired key. Ordinary retirement only retires keys already published as
zero, and HAProxy decides a certified zero exactly as an absent key, so
rotation is not required by the freshness proofs for that path. One
caveat: the phase 14 overflow/withdraw path can retire a non-zero
published key and must keep rotating (or write a zero first). Phase 06
tests assert the rotation and its record is a frozen hand-off.

Decision I made: run the retirement fix as a bounded follow-up after
phase 18 is committed as blocked: ordinary retirement stops rotating and
re-sending; withdraw keeps rotation; phase 06's record gets a dated
amendment; the phase 06 freshness tests are adapted to prove the new
rule, not loosened; the frozen `make load` is re-run unchanged and the
result recorded under phase 18. Reason: the product otherwise fails its
primary latency target by a factor of five for a known, bounded cause
in its own code. **OWNER:** this amends a phase 06 design decision; veto
it if you want retirement rotation kept.

Re-run after the measurement fix: decay zeros on the nodes now measured
honestly (p50 about 3 ms, max 3.8 to 4.8 s, all inside the same
rotation bursts). Other headline numbers unchanged within run-to-run
variation. Final review verdict: blocked-but-honest, no open findings.

## Retirement follow-up (daemon change against phase 06, separate commit)

Status: complete, committed as `342f23f`.

What the worker built (I accepted it): ordinary retirement of a
zero-valued key now just removes it from the output store; HAProxy's
retained certified zero decides like an absent key. A retirement still
rotates a session's generation and re-sends everything in exactly two
cases: a withdrawn key whose published rate was not zero, and a zero
that a particular session had not yet read (so HAProxy might still hold
the older non-zero value). Zeros stay published one extra retirement
round (10 to 20 s instead of 0 to 10 s) so sessions have read them.
Phase 06 carries a dated amendment; no freshness assertion was
weakened and a new test proves a stalled session still rotates.

Effect on the frozen load run (same manifest): steady p99 fell from
about 1.5 s to 84 ms (3.4.6) and 119 ms (3.2.25), authority loss in the
steady step went to zero, peak memory dropped about 20 percent, and the
sweep now holds 250 ms up to 12,500 req/s per source (was 1,000). The
churn step still fails (p99 about 0.93 to 0.96 s, 8 authority-loss
samples per build) because of one remaining burst: phase 06's periodic
whole-output refresh, which lands 200 s after sessions connect, inside
the churn step, and re-sends the whole output to all four proxies at
once.

Open question from the worker: on 3.4.6 only, the decay p50 rose to
about 1.7 s (3.2.25 stays at 4 ms). Unexplained so far; the reviewer is
asked to look.

Review: no code defect. The reviewer traced every stale-authority
path (session behind the zero, reconnect and resync, stalled then
caught up, two sessions at different cursors, forced retirement at
capacity, retire then republish) and found each covered. One doc
overclaim fixed. The 3.4.6 decay anomaly is a measurement alignment
artefact of the same refresh burst (the source's empty CLI reply during
the burst reads as "absent"), not a build regression.

Decision I made: one more bounded follow-up, spreading the periodic
whole-output refresh so it no longer re-sends everything to every proxy
at the same instant (slices across the refresh interval, each slice's
marker written after the values it certifies, or staggered per
session). Reason: it is the last measured cause of the churn failure
and the fix preserves the phase 06 refresh guarantee. The frozen
`make load` is re-run unchanged afterwards. **OWNER:** veto if you
would rather keep the refresh as one burst and accept the churn result.

## Refresh follow-up (daemon change against phase 06, separate commit)

Status: complete, committed as `a12251a` (this commit also marks phase 18 complete and ticks its README box).

What the worker built (I accepted it): each session now refreshes its
output in slices of at most 1024 entries, paced over three quarters of
a half-interval, two passes per refresh interval, with the lease marker
rewritten after every slice. Coverage bound: an unchanged entry is
re-sent at most 7R/8 after its previous send (R is the refresh
interval), stretched only by backlog deferral. A teach or rotation
still sends everything at once and restarts the schedule. Staggering
sessions was rejected because each proxy only ever receives its own
session's burst.

Effect on the frozen load run (same manifest, one run per build):
**both builds pass with zero violations.** Churn p99 fell from about
0.95 s to 246 ms (3.4.6) and 238 ms (3.2.25); authority loss went to
zero in both steps; decay max lag fell to 235 and 122 ms; the churn
queue peak fell from 1.0 MB to about 32 kB; the sweep holds 250 ms with
no authority loss through 12,500 req/s per source and reaches 153 ms at
15,000 (where the host's throughput runs out).

Caveats I am carrying forward: the churn margin is thin (246 and 238 ms
against 250); 3.2.25's steady p99 rose from 119 to 172 ms; what
dominates the tail now is the publisher pass itself on a host with 6.4
of 8 CPUs busy. The reviewer is repeating the 3.4.6 run to measure
run-to-run variation before I decide phase 18's status.

Review: clean, no code defect; the reviewer derived the 7R/8 coverage
bound independently and confirmed marker ordering, cursor safety, and
the interaction with the retirement rule. Its independent repeat of the
frozen run passed both builds again with wider margins: churn p99
190 ms (3.4.6) and 188 ms (3.2.25), steady 92 and 77 ms, zero authority
loss, zero violations. Run-to-run spread on churn p99 is about 50 to
56 ms across two runs per build.

Decision I made: phase 18 is marked complete. Both builds pass the
frozen workload in two runs each, with every violation class at zero;
the record states the margin, the spread, that two runs do not
establish a distribution, that the host (not the daemon) limits
throughput at 15,000 req/s per source, and that a passing local
experiment is not production qualification. **OWNER:** if you want a
larger sample before calling the latency target met, re-run `make load`
a few more times (about 33 minutes per run for both builds) and record
them in the phase 18 file.

## Phase 19 — Staging shadow preparation

Status: complete (preparation only, no trial), committed as `28a7ee1`.

What the worker built (I accepted it): `examples/staging-shadow/` with
a synthetic "before" staging config per proxy (existing local limiter,
replicated Guard and affinity tables) and a "shadow" variant that adds
two clearly marked blocks: a `peers htad_shadow` section with the three
shadow tables, and a frontend block that tracks the same key on a spare
sticky-counter slot, evaluates the frozen phase 06/10 decision rule
into variables instead of denies, and logs one `htad-shadow` record per
request to a dedicated logger. A regex allowlist test enforces that the
blocks can contain nothing that denies, and a byte-for-byte test proves
that removing the blocks restores the before file. Two scripts: a slot
availability check to run on the real configs, and a summary that lists
only changed-decision keys. A live test on both builds shows the
aggregate rule reaching "deny" while every request still gets 200, the
existing limiter still denying, and Guard/affinity replication intact.
The runbook (preflight, start, evidence, stop conditions, rollback,
completion, who authorizes) is in the phase file.

Decisions I made:

- Acceptance item 2 ("does not overwrite another slot or change
  existing routing, Guard, affinity, enforcement") is ticked for the
  prepared synthetic integration. The check against your real
  configuration is runbook preflight P3 (`scripts/shadow-slot-check.sh`
  on the real files), an owner step that belongs to the untouched
  "Later live trial record". My earlier ground rule said this check
  stays unticked; this is the precise form of that rule.
- The shadow tables are declared after every existing peers table
  (phase 12's declaration-order rule), so on a reload the existing
  Guard/affinity section keeps its handover and the shadow goes local
  for about two periods. Documented as a cost to measure in the trial.
- The client key is logged only when a proposed rule would deny, to
  keep key-level evidence to what the trial needs.
- Proposed observation: a 1-hour canary on one proxy, then at least 7
  consecutive days including a weekend and the busiest period, with at
  least one reload per proxy; extend to 14 days if coverage or sample
  conditions are not met.

**OWNER:** before any trial, run preflight P1 to P3 on the real staging
configuration (binary check, matching limiter parameters, slot
availability) and record them under the Later live trial record. The
trial itself needs your explicit request and scope; an enforcement
trial needs a separate approval.

Review: two fix batches, both on the strength of the static allowlist
test (it was looser than its claim on three surfaces; now parsed and
mutation-tested against about forty bypass attempts) and one runbook
preflight gap (a port conflict that `haproxy -c` cannot see). Final
verdict clean; full lab-test green on both versions.
