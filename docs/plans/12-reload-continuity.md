# 12 — Reload continuity gate

Status: blocked

Depends on: [11](11-recovery.md).

## One-turn outcome

Establish the actual continuity and freshness guarantees across stock HAProxy
reloads using a bounded, repeatable experiment under traffic.

## Work

- Extend the local harness to perform real master-worker reloads while known
  traffic continues. Keep the logical source name stable across worker PIDs.
- Test one-node reload, repeated reloads, and simultaneous two-node reloads.
  Add a small unrelated peer section to catch cross-section lifecycle effects.
- Keep an old-worker connection open and send requests where the old worker
  still accepts them; account for its draining behavior explicitly.
- Pace a local handover long enough to cross normal peer timer intervals.
  Capture the earliest missing/duplicated request or stalled-control evidence.
- Reload while the aggregator is unavailable and while output is backlogged.
  Reapply the phase-06 tests against genuine worker handover.
- Run pinned unmodified upstream targets separately. A patched local binary
  may help isolate an upstream defect but cannot satisfy this gate.
- Carried in from phase 09 review: in 3.4.6 the rate clock
  `global_now_ms` is read through a pointer that can point into the shared
  stats file (`stats-file.c`), unlike 3.2.25. Check whether that changes
  counter ages or rotation across a reload.

## Acceptance

- [x] Old/new PIDs are never summed as independent source contributions.
- [ ] In successful handovers, non-expired count fixtures and known traffic retain
      continuity without duplicated inherited state.
- [x] Live rate/output behavior follows the defined recovery and freshness rules.
- [x] An outage reload cannot revive a stale lease or stale aggregate authority.
- [x] Slow handover and old-worker traffic have explicit measured outcomes.
- [x] Each upstream target has a separate result and smallest useful reproduction
      for any failure; no silent skips are called support.

The second item passes for the daemon's input on a node whose only peers
section is the aggregator's, and on a node with further peers sections
when the aggregator's tables are declared before every other
peers-attached table (measured, both pinned releases). It fails for the
daemon's input when another section's table is declared first, and it
fails for every other peers section on a multi-section node whatever the
order: a reload hands over only one section (upstream defect U1 below).
It is left unticked because the README expects other replicated state on
the same proxies, which then loses its state on every reload, and
because the ordering rule is empirical; the owner decision under
"Handoff" decides whether a declaration-order constraint closes it for
the aggregator.

## Stop and handoff

Stop on an unresolved continuity defect. This phase is intentionally an
experiment-sized turn: an upstream bug report or a proposed contract/version
change may be the handoff. Do not invent a durable source epoch the protocol
does not carry, require custom patches, or waive the gate without an owner
decision. Local reproduction does not authorize publishing an upstream report.

## Execution record

- Commands and versions (2026-10-08, Debian 13 amd64): Go `go1.27.1`
  (repo-pinned); stock HAProxy `3.4.6-56332c5` (binary SHA-256
  `81df335a…d1c4`) and `3.2.25-70469d3` (`5f89a725…8869`) from phase 01's
  `make haproxy` (not rebuilt). Sources read (nothing copied) from the
  verified tarballs in `artifacts/haproxy/dl/`: `src/peers.c`,
  `src/stick_table.c`, `src/mworker.c`, `src/stats-file.c`, `src/clock.c`,
  `src/freq_ctr.c`, `doc/management.txt` (`-x /dev/null`).
  - `make check`: pass (0 lint issues, race tests ok, no vulnerabilities;
    `artifacts/check-12.log`, rerun after review as
    `artifacts/check-12-b1.log`).
  - `make lab-test` (both versions, race detector): pass, every package
    ok on both, exit 0 (`artifacts/lab-test-12.log`; rerun on the final
    reviewed tree as `artifacts/lab-test-12-final.log`, same result);
    `TestLiveReloadSharedClock` skips on 3.2.25 by design (no
    `shm-stats-file` there), every other reload test runs on both.
  - Reload experiments repeated three times per version after the
    final change, all passing: `artifacts/p12/repeat-<version>-<n>.log`.
  - Per-experiment runs: `artifacts/p12/try1-3.4.6.log`,
    `artifacts/p12/try1-3.2.25.log` (cmd/htad reload tests),
    `artifacts/p12/fresh-3.4.6.log`, `artifacts/p12/fresh-3.2.25.log`
    (phase 06 reload tests in both reload styles).
- Harness (extends `internal/lab`, no new framework):
  - `lab.Options.MasterWorker`: nodes run `haproxy -W -db -S <master
    socket>`; `Node.Reload` sends SIGUSR2 to the master (the stock reload:
    re-exec, new worker, `-sf` to the old one, listeners passed over the
    master's socket pair) and waits for a new worker PID on the stats
    socket. `Node.WorkerPID`, `Node.PastWorkers`, `lab.MasterCommand`
    (master CLI, which answers only after the client half-closes).
    `Options.NoSocketTransfer` adds the documented `-x /dev/null` so a
    stopped old worker cannot hold the reload up (used to pace a
    handover). Fixed with it: a readiness attempt against a stopped
    process's stats socket no longer consumes the whole startup timeout.
  - `Options.SidePeers`: a second, local-only peers section `side` with
    `side_in`, tracked on the lab listener, declared before the other
    tables, or after them with `Options.SideLast` (review F1).
    `Options.ShmStatsFile`: 3.4's `shm-stats-file` (a file in the lab
    directory, despite the
    documentation's "shm_open"). Lab listener responses now carry the
    answering PID (`Response.PID`). `CustomOptions.Reloadable` /
    `MasterWorker` and `CustomParams.Dir` for the minimal reproduction.
  - The daemon is the complete `runWith` path listening on loopback; the
    nodes dial it under their stable logical names `a` and `b`.
- Acceptance evidence (all on both pinned builds, identical outcomes
  unless noted; `cmd/htad/live_reload_test.go`):
  - Never summed: a monitor sampled every 5 ms through every experiment
    (about 1,600–2,000 checks per test) that each source contributes at
    most once per key and that the daemon's total never exceeds the
    requests sent for that key: 0 violations in every test, including the
    failed and slow handovers below. The old worker's session is
    force-closed at its stop (`__process_stopping_peer_sync`) or replaced
    by the new worker's session under the same name; one source, one
    contribution.
  - Successful handovers (`TestLiveReloadContinuity`, one peers section,
    8 req/s on each node throughout): one-node reload, four reloads of a
    in a row (1 s, 1 s, 0.2 s apart), and both nodes at the same moment.
    After each: all 100+100 fixtures with their counts in the new worker
    and the daemon, daemon deadlines moved at most 4 ms (lifetimes
    neither restarted nor extended), store equal to HAProxy, each traffic
    key's daemon total = new worker's count = responder; per-request
    counts (43–44 requests per node, answered by up to 7 worker PIDs)
    with 0 missing or duplicated requests; no loss or release reported;
    0 partial replies (the new worker connects to the daemon after its
    local teach). Authority gap per reload 45–71 ms; settled 140–195 ms
    after a single reload.
  - Freshness rules: in every test, no lease certified data inside any
    window in which a source was unsynchronized (session end/start to the
    next finished reply, from the applied-event log; a pass reads its
    wall time before the roster, so 0–2 leases per run carry a W up to
    62 µs before the finished reply's log stamp although their values
    were evaluated after it, which only shortens authority; the check
    tolerates 1 ms at a window's edge and counts these), and no aggregate
    decision more than 2 s after the last lease; published rates equal
    the node's own `http_req_rate` after each handover (9→10, 33–36). The
    phase 06 reload tests rerun under genuine worker handover
    (`TestLiveFreshnessReload`, `TestLiveFreshnessReloadOverwrite` now
    run as `sf` and `master-worker` subtests; the master-worker subtests
    of `TestLiveFreshnessReload` and `TestLiveFreshnessReloadBacklog` use
    the stock listener transfer, while those of
    `TestLiveFreshnessReloadOverwrite`, which SIGSTOP the old worker, run
    with `-x /dev/null`, review F2): inherited marker keeps its
    remaining lifetime (exp 0.81–0.86 s) and deadline, last aggregate
    decision 0.99 s after the last renewal, all local after 2 s; the old
    worker's overwriting teach never certified by another session's
    marker, authority regained within the 10 s refresh.
  - Outage reload: `TestLiveReloadDuringOutage` stops the daemon (it
    revokes), reloads both nodes, sends traffic: no aggregate decision
    or live marker on either new worker; the relaunched daemon rebuilds
    100+100 fixtures (101 timed records per source, deadlines within 2 ms)
    and the traffic total equals the responder; first lease 3–4 ms after
    the later finished reply. `TestLiveFreshnessReload/master-worker`
    covers the crash-style outage (no revocation). Backlog:
    `TestLiveFreshnessReloadBacklog` holds every output byte, changes the
    value behind the hold, reloads 0.42–0.44 s later: last aggregate
    decision 0.99 s after the hold, all 81 decisions after 2 s local;
    after release, authority returned within 22 ms and only on the new
    session's value.
  - Old-worker traffic (`TestLiveReloadOldWorker`): an idle keep-alive
    connection to the old worker is closed at the stop (next request:
    EOF). A request whose headers were still arriving at the stop is
    completed 0.5 s after the handover: the old worker answers it (count
    7 in its own table, `Connection: close`), then exits 0.63 s after the
    reload. That request is missing from the new worker and the daemon
    (daemon 9 = new worker 9, responder 10): the old worker's peers
    sessions are gone after its teach, so anything it counts later
    reaches no one. This is upstream behavior (U2), an understatement of
    one request per late-completing old-worker request, never a double
    count; the test asserts the accounting identity.
  - Slow handover (`TestLiveReloadSlowHandover`, `NoSocketTransfer`, old
    worker SIGSTOPped before the reload for 7 s, crossing HAProxy's 5 s
    local resync timeout and 3 s heartbeat): the new worker answers the
    daemon's resync requests "partial" 5 times, then at 5.14–5.15 s
    "finished" without the old worker's entries; the daemon reports 20
    absent fixtures and 1 reset key and goes Degraded (no lease; 0
    aggregate decisions in 430 probes; asserted: Degraded at the end of
    the hold and 3 s after it, no lease after the new session came up).
    Earliest missing requests: the
    first request to the new worker, 115 ms after the stop, read count 1
    after 9 (the 9 earlier requests are missing from HAProxy's own
    counter, so local protection forgets them too). When the old worker
    resumes, its late teach adds the 20 fixtures to the new worker but
    does not overwrite the traffic key (56 → 80 continuous); the daemon
    never sees the added fixtures (HAProxy files learned entries under
    the remote update range and does not push them), so store and
    HAProxy diverge until the next resync; they were reported lost and
    their rates are covered by the loss window.
  - Clock check carried in from phase 09 (`TestLiveReloadSharedClock`,
    3.4.6 only, explicit skip on 3.2.25, which has no `shm-stats-file`):
    without the directive the 3.4.6 rate clock is process-local
    (`clock.c`); with it, the new worker adopts the shared clock offset
    (`shm_stats_file_prepare` adjusts `now_ns` too), and peers encode ages
    from `now_ms`. Measured: fixtures intact, rates 9→10, published 10, no
    anomaly; no difference from the plain run.
- Upstream findings (local reproductions only; nothing published):
  - U1 (continuity defect, both 3.4.6 and 3.2.25, upstream master
    unchanged as of 2026-10-08): a soft-stopping process hands over only
    one peers section. `__process_stopping_peer_sync` keeps its
    "stop signal handled" flag in a function-static `dont_stop` shared by
    every section; the first section's sync task to see the signal sets
    it, every other section skips arming its local reconnect, and the
    process exits after the first section's teach. 2.9.0 kept a
    per-section `PEERS_F_DONOTSTOP` flag instead; 3.0.0 introduced the
    static, so U1 is a 3.0 regression (reviewer, from the release
    sources).
    - Which section survives (corrected in review batch 1, F1; the first
      record wrongly called it outside the operator's control): among
      sections that reached a finished resync, the section whose stick
      table is declared first in the configuration. This rule is
      empirical: measured on both builds for local-only sections, an
      HAProxy remote, and the real daemon as remote, on young and aged
      (up to 11.5 s) nodes by the reviewer, and by
      `TestLiveReloadPeersSections`; it is not derived from the source
      (signal-0 handlers are registered in `cfg_peers` order, which
      `peers_init_sync` follows and parsing prepends, and that does not
      predict it). A section that has not finished its own resync refuses
      to teach and releases the flag to the next one, so a young section
      with an unreachable remote always loses (separate effect).
    - Smallest reproduction: `TestLiveReloadPeersSections`
      (`internal/lab/reload_sections_test.go`): one stats socket and 2–3
      local-only sections, one entry each, tables declared in section
      order or reversed, reload in master-worker and `-sf` modes: exactly
      the section whose table is declared first is inherited (p0, or the
      last section when reversed); a single section always is. The test
      requires that, so a fixed release (every section kept) or a changed
      rule fails it. Logs `artifacts/p12/sections-b1-<version>.log`.
    - End to end (`TestLiveReloadSidePeers`, two subtests). Side table
      declared first (the lab's default order: `backend side_in` before
      `lab_in`): the daemon's input section was lost: the new worker
      restarted lab_in from empty, the daemon reported 20 absent and 1
      reset 5.1 s after the reload, stayed Degraded with no lease (loss
      window 15 s more), and did not present the key total as complete:
      safe, but every such reload costs the whole roster its aggregate
      authority for about two periods (2 min at 60 s) and loses the
      node's input history. Aggregator tables declared first
      (`lab.Options.SideLast`): the input section kept full continuity
      (20 of 20 fixtures, deadlines unchanged, store equal to HAProxy,
      totals equal to the responder, no loss, 0 partial replies, 0
      per-request anomalies across both workers, settled about 130–170 ms
      after the reload) and the side section started empty (count 9
      before, 0–1 after). Logs `artifacts/p12/b1-side-<version>.log`.
  - U2 (limitation): after its teach the old worker has no peers session,
    so requests it completes on connections it already held are counted
    only in its own table and vanish with it.
  - U3 (limitation): a handover delayed past the new worker's 5 s local
    resync timeout starts the new worker's counters from zero (and the
    late teach is not pushed to remote peers). The daemon detects it as
    lost history.
  - U4 (found in phase 17, both 3.4.6 and 3.2.25, nbthread > 1 only):
    a teach answering a resync request can leave out an existing entry
    that another thread updates while the teach runs. The pending-updates
    tasklet (`stktable_add_pend_updates`) re-keys the entry beyond the
    teach's origin, under the update write lock, between the teacher's
    read-locked lookups; when that lands after stage 1 has completed and
    before stage 2 reaches the old ID, HAProxy sends "finished" without
    the entry and pushes it as an ordinary update after the learner
    confirms the resync. Before the phase 11 follow-up of 2026-10-09 the
    daemon read "finished" as a complete snapshot, so it reported the
    entry absent (lost history) and kept the source degraded for about
    two periods; counts stayed exact. In the run that found it, the
    omitted key (the traffic key) is inferred, not observed. The daemon
    now tolerates the omission: it reconciles `snapshot.TeachSettle`
    (500 ms) after the finished reply, so the pushed entry confirms the
    teach, and each resync (reload included) keeps the source Syncing
    500 ms longer. Residual: a push later than the window is still
    reported lost (safe, costs authority), and a key lost and recreated
    at or above its count within the window goes undetected. Reproduction
    and gate: `TestLiveTeachUnderUpdates` (`internal/peersession`,
    `HTA_TEACH_REPRO=1`), the U4 record in
    [phase 17](17-compatibility-ci.md#what-is-and-is-not-supported), and
    [phase 11](11-recovery.md)'s follow-up.
- Decisions or deviations:
  - Reloads use the stock master-worker path; `-sf` remains for the
    phase 06 tests, which now run in both styles.
  - Pacing a slow handover needs `-x /dev/null` (documented) so the new
    worker does not fetch listeners from the stopped old one; otherwise
    the reload itself stalls ("Failed to get the sockets from the old
    process!"), which is a different experiment. It is used only where a
    test SIGSTOPs the old worker (`TestLiveReloadSlowHandover`, the
    master-worker subtests of `TestLiveFreshnessReloadOverwrite`); the
    table handover is the same either way, only the listener path
    differs.
  - Limitation (review S1): every end-to-end reload happens 1–2 s after
    the node started, while HAProxy's resync timeout is still armed;
    production reloads hit aged nodes. The reviewer's aged runs (up to
    11.5 s) handed over the first or only section the same way; aged
    nodes are not otherwise covered here.
  - No daemon behavior changed: every failure mode above is already
    detected and kept safe by the phase 06/11 rules. No source epoch, no
    patch.
  - Reload-boundary anomaly policy (orchestrator decisions, 2026-10-08;
    see "Test policy" below): the reload tests tolerate, and log with
    their class, only the two understatement classes observed at reload
    boundaries, both caused by HAProxy's handover. Each is tolerated only
    when the daemon shows no double count and its total equals HAProxy's
    own count, and at most once per reload boundary per node. Everything
    else, including any new variant, is a hard failure.
- Test policy (reload-boundary anomalies, 2026-10-08):
  - Motivation: under full-suite load (phases 13 and 14 running CPU-heavy
    packages in parallel), `TestLiveReloadContinuity` failed three times
    on 3.4.6 and `TestLiveReloadSidePeers` "aggregator tables first"
    once on 3.2.25. Each failure was one per-request count anomaly at a
    reload boundary, and per-PID maps place them in two classes:
    - Taught count (three runs): the replaced worker's last read, then
      the new worker's first read of the same count. Observed as "32
      after 32" (pid 855865, then 855867; `artifacts/p13/lab-b1.log`),
      "41 after 41" (1011984, then 1012022;
      `artifacts/p14/lab-test-14-r1.log`), and "9 after 9" (1072567,
      then 1072578; 3.2.25 part of `artifacts/lab-test-14-b1.log`). The
      replaced worker counted its last request after its teach, and the
      new worker continued from the taught count (U2).
    - Reset (one run): "1 after 34", then 35. The new worker answered
      before the teach reached it, the teach overwrote that count, and
      the daemon reported the reset as lost history (U3 family;
      `artifacts/p14/lab-test-14-r2.log`).
      In every case the daemon monitor had 0 violations and the daemon's
      total equalled HAProxy's own `http_req_cnt`. Two independent
      reviewers traced the anomalies to HAProxy's handover.
  - Implementation: `classify`, `judgeTotals`, `checkTotals` and
    `checkLoss` in `cmd/htad/live_reload_test.go`, with unit tests
    `TestClassifyReloadAnomalies` and `TestJudgeReloadTotals` in
    `cmd/htad/reload_policy_test.go`. Each per-request count is compared
    with the highest read so far. A reload boundary runs from 250 ms
    before a node's reload is requested until 250 ms after it settled.
    Boundaries never overlap: a node's next reload ends the previous
    boundary where its own begins, so a read is judged against the
    latest reload before it.
  - Tolerated, logged with the class, at most one per boundary per node:
    - Taught count: the new worker reads the highest count, right after
      a read by the worker the reload replaced.
    - Reset: the new worker reads a count below the highest.
  - Totals, required alongside any tolerated read:
    - The daemon's total is complete and equals the count of the node's
      current process.
    - The responder exceeds that count by at most the number of
      understatements tolerated so far. The gap is permanent, so the
      bound is cumulative and exact.
    - An uncertain total is accepted only when a contribution is flagged
      `HistoryLost`. `aggregate.Total` marks every key uncertain while
      any Ready source has lost history, whichever source holds the key;
      `TestJudgeReloadTotals` covers the r2 pattern.
    - Within each step, a source's reset entries must coincide with a
      tolerated understatement, of either class, on its own stream at a
      boundary of that step, of either class: the per-request reads and
      the daemon's view of a handover need not show the same shape. Seen
      once on 3.4.6 (`artifacts/lab-test-12b-b1-fail.log`). The reads
      showed the taught-count shape ("33 after 33", pid 1116149, then
      1116152). The daemon's contribution for the key logged one decrease
      across sessions 6 to 7, `LastDecrease` from 33 to 1: the new
      worker's session first delivered a count of 1, a pre-teach count as
      in the reset mechanism. The daemon reported one reset entry and
      kept the roster local for the loss window (about 20 s). How the two
      interleaved is not established.
  - Hard failures:
    - any monitor violation (two contributions of a source, or a total
      above the requests sent);
    - any skip: a count more than one above the highest, beyond the
      failed requests in between (a request counted twice);
    - an understatement outside every reload boundary, or a second one
      within one boundary;
    - an understatement of any other shape. Two such shapes were never
      observed: the same count read twice without a worker change, and
      a read answered by the replaced worker. These fail until they are
      classified on purpose;
    - a daemon total that differs from HAProxy's count;
    - an uncertain total with no `HistoryLost` contribution;
    - reported absent or released entries, or resets with no tolerated
      reset in the same step.
  - Scope: `TestLiveReloadContinuity`, `TestLiveReloadSharedClock`, and
    the "aggregator tables first" subtest of `TestLiveReloadSidePeers`.
    The old-worker, slow-handover, side-table-first, and outage tests
    keep their own assertions. This changes neither the U1 picture nor
    item 2.
  - Runs after review batch 1 of this follow-up (ledger
    `artifacts/orch/12b/ledger.md`): the first full lab-test
    (`artifacts/lab-test-12b-b1-fail.log`) failed on 3.4.6 on that run.
    The reload began 0.4 s after the previous one settled, so the read
    fell into two overlapping boundaries and was judged against the
    earlier one. The reset it caused was also tied to the reset class
    only. Both are fixed as described above. Final tree:
    `artifacts/check-12b-b2.log`,
    `artifacts/p12b/b2-isolated-<version>-<n>.log`,
    `artifacts/lab-test-12b-b2.log`. Earlier runs, with four classes
    tolerated, are `artifacts/p12b/isolated-*` and
    `artifacts/lab-test-12b.log`; all passed with 0 tolerated reads.
- Handoff (owner decision required, per "Stop and handoff"):
  - U1 blocks the continuity gate for HAProxy configurations with more
    than one peers section, which the README's "other replicated state"
    implies. Options: (a) a deployment constraint that the aggregator's
    tables are declared before every other peers-attached table, which
    keeps the aggregator's handover on multi-section nodes without a
    patch (measured), while every other section still loses its state on
    each reload (U1 unchanged for them) and the constraint rests on an
    empirical, undocumented ordering that the reproduction test guards;
    the stricter form, "the aggregator's section is the proxy's only
    one", does not depend on that rule; (b) treat a reload that loses the
    aggregator's section as a detected lost-history event (current
    behavior: safe, roster-wide fallback for about two periods per
    reload) and document it as unsupported for continuity; (c) report U1
    upstream (requires owner authorization; it is a 3.0 regression) and
    gate on a fixed release. U2/U3 need the owner to accept them as
    documented limitations.
- Remaining work / next action: owner decision on U1 (and acceptance of
  U2/U3). Phase 13 does not depend on it.
