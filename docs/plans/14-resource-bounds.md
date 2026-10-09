# 14 — Resource bounds

Status: complete

Depends on: [13](13-peer-security.md).

## One-turn outcome

Demonstrate bounded storage, parsing, and publication under churn and slow
consumers, with explicit degradation instead of silently incomplete results.

## Work

- Validate limits for configured sources/tables, keys per source, total keys,
  active sessions, in-flight snapshots, parser buffers, and destination queues.
  Include temporary memory used while replacing a source snapshot.
- Make expiry incremental and bounded. Avoid whole-table copies or long scans
  on every update. Schedule rate decay without an unbounded timer per refresh.
- Coalesce superseded output by key where safe. Never discard necessary expiry,
  zero-value, or readiness transitions to stay within a queue cap.
- Define overload behavior: reject/invalidate affected state and withhold its
  authority instead of evicting unexpired contributions while claiming completeness.
  Resume only after a valid recovery path, not merely after a timer expires.
- Exercise native source-table LRU eviction and key recreation. The aggregator
  cannot assume it receives a deletion event for each source eviction; document
  how replicated TTL and full snapshots limit stale retained contributions.
- Validate configuration errors before opening listeners. Configuration changes
  requiring a restart are acceptable; hot reconfiguration is outside scope.
- Carried in from phase 07: `snapshot.Store` expiry and `NextDeadline`
  scan every entry (O(n)); `max_source_entries` (default 131072) is unmeasured;
  each "partial" resync reply triggers a full re-teach after 1 s
  (`sources.DefaultResyncRetry`), whose cost at scale is unmeasured.
- Carried in from phase 11: an entry evicted at the source (LRU at a full
  table, or a runtime clear) and recreated by traffic in the same session
  replaces the retained entry; a lower count is only recorded as a
  decrease, its lost history (rate included) is dropped without degrading
  the source, and the aggregate understates until that history decays.
  Across sessions the same case is lost history (source Degraded); within
  a session it is indistinguishable from a reset or 32-bit wrap. Decide
  the within-session policy with the eviction tests. Also: a publisher
  pass is O(keys × entries) (each `KeyView` builds a roster that scans
  every entry for expiry); after a restart with 2000 retained keys the
  first pass outlasted its 1 s lease under the race detector.

## Acceptance

- [x] Repeated key churn stays within declared logical storage and queue caps.
- [x] Partial/aborted snapshots release their temporary state.
- [x] Expiry work and publication do not starve heartbeats or healthy peers.
- [x] Capacity exhaustion causes visible degradation and local fallback, not a
      deceptively complete aggregate or a silent arithmetic change.
- [x] Slow-peer reconnect and malformed-input cycles have bounded retention.
- [x] Source LRU eviction/recreation has a regression and stated limitations.
- [x] Memory measurements report configured caps, peak usage, and post-expiry
      retention; a single small example is not offered as proof of a bound.

## Stop and handoff

Do not optimize for an unmeasured throughput claim. Record limits and resource
ownership here; phase 18 measures performance with the frozen workload. If a
required bound cannot coexist with completeness, keep authority false and record
the unresolved tradeoff rather than deleting the guardrail.

## Execution record

- Commands and versions (2026-10-08, Debian 13 amd64, 8 cores, AMD EPYC
  7371): Go `go1.27.1` (repo-pinned); stock HAProxy `3.4.6-56332c5`
  (SHA-256 `81df335a…d1c4`) and `3.2.25-70469d3` (`5f89a725…8869`) from
  phase 01's `make haproxy` (not rebuilt).
  - `make check`: pass (0 lint issues, `go test -race ./...` ok, no
    vulnerabilities; log `artifacts/check-14.log`).
  - `make lab-test` (both versions, race detector): pass on both, every
    package ok, exit 0 (`artifacts/lab-test-14.log`), on the final tree.
    Two earlier full runs on 3.4.6 (`artifacts/p14/lab-test-14-r1.log`,
    `-r2.log`; the second on the final code) failed only
    `TestLiveReloadContinuity`, "both nodes at once" step, with
    HAProxy-side per-request anomalies on node b (r1: count 41 after 41,
    a request counted by the old worker after its teach, U2; r2: the new
    worker answered count 1 before the old worker's teach reached it,
    then 35, which the daemon correctly reported as lost history), the
    daemon's own monitor finding 0 violations in both. Not reproduced in
    isolation: the test alone 3/3 (`artifacts/p14/reload-rerun-3.4.6.log`),
    the `cmd/htad` package alone (`artifacts/p14/htad-only-3.4.6.log`),
    and twice overlapped with `TestLiveRates` (which it overlapped in both
    failures); the baseline commit's full suite passed once on 3.4.6
    (`artifacts/p14/baseline-712d7bc-lab-test-3.4.6.log`). Treated as a
    load-dependent HAProxy reload race (phase 12's U2/U3 class) that the
    new 18 s live test's shift of the `cmd/htad` timeline exposed; see
    Remaining work.
  - Benchmarks and measurements (non-race, `go test -bench`):
    `artifacts/p14/bench-fullpass-baseline-712d7bc.txt`,
    `artifacts/p14/bench-snapshot-baseline-712d7bc.txt` (baseline commit),
    `artifacts/p14/bench-publish.txt`, `artifacts/p14/bench-snapshot.txt`,
    `artifacts/p14/memory-bounds.txt` (`HTA_SCALE=1 go test -run
    TestMemoryBounds -v ./internal/publish`).
- Declared limits and resource ownership (validated by `config` before any
  listener opens; a change needs a restart):

  | Resource                      | Bound                                                                   | Owner                |
  | ----------------------------- | ----------------------------------------------------------------------- | -------------------- |
  | Sources / input tables        | 64 / 64 (unchanged)                                                     | `config`             |
  | Snapshot entries per source   | `max_source_entries` 131072 (1–4194304)                                 | `snapshot.Store`     |
  | Snapshot entries, all sources | sources × `max_source_entries` ≤ 2^23 (`config.MaxTotalEntries`, new)   | `config`             |
  | Published keys, all outputs   | `max_published_keys` 262144 (1–1048576, new)                            | `output.Store`       |
  | Publisher key states          | ≤ union of snapshot keys + published keys                               | `publish.Publisher`  |
  | Sessions                      | one current per source; 64 in handshake, per IP 2 × sources (≥ 8) (new) | `sources.Manager`    |
  | In-flight snapshots           | one teach per session, applied in place (no staging copy)               | `snapshot.Store`     |
  | Parser buffer per session     | 2 × (16 KiB + header) (`peerwire.DefaultMaxBuffered`, unchanged)        | `peerwire.Decoder`   |
  | Output queue per session      | 256 KiB soft (defer), 64 MiB hard (`ErrLimit`) (unchanged)              | `peersession` writer |
  | Event queue                   | `event_queue` 1024 events; lifecycle wait `sources.LifecycleWait`       | `sources.Manager`    |

  Temporary memory while replacing a source snapshot: none staged. A
  teach replaces entries in place; earlier-session entries stay until the
  finished reply releases them, one entry per key, all within
  `max_source_entries` (a new key at capacity first releases them). A
  teach answered to a source copies the output store once
  (`output.Store.Since(0)`, ≤ `max_published_keys` entries) and queues at
  most `max_published_keys` × 43 bytes (`TestTeachFitsBacklog`: the
  largest update is 43 bytes, `output.MaxUpdateLen` 48; a 1048576-key
  teach is 50.3 MB, below the 64 MiB hard backlog).
- Acceptance evidence:
  - Repeated key churn stays within declared logical storage and queue
    caps: `TestChurnBounded` (`snapshot`: 300 s of churn, 100 new keys
    per source per second, capacity 4096: entries peak about 3000 per
    source, never above capacity, deadline index always equal to the
    entries; everything expires in silence and the index gives its memory
    back); `TestExpiryIndex` (20000 random steps against a brute-force
    model: `NextDeadline`, `Expire` counts, index size);
    `TestMemoryBounds` (below); `TestOutputCapacityWithholdsAuthority`
    (output store never exceeds its cap); phase 10's `TestOutputBacklog`
    (queue stays at the soft backlog under churn of 2000 keys) still
    passes; `TestTeachFitsBacklog`.
  - Partial/aborted snapshots release their temporary state:
    `TestPartialAndAbortedTeachesBounded` (20 partial replies each followed
    by a full re-teach of 300 keys: 300 entries throughout, nothing
    released; a teach cut off half-way adds only its own keys; the next
    finished snapshot releases everything it did not confirm);
    `TestReconnectCyclesBounded` (`sources`, real sessions: 80 cycles of
    malformed input mid-teach, silence to the idle timeout, interrupted
    teaches, and finished teaches: entries never above the 64 keys sent,
    goroutines back to 4, heap 418 KB → 507 KB, bounded by 512 KB).
    Re-teach cost after a "partial" reply (phase 07 carry-in):
    `BenchmarkReteach` 0.8–1.1 µs per entry on the store side, 137 ms for a
    131072-entry teach, so a source answering "partial" (retried every
    `sources.DefaultResyncRetry`, 1 s, while HAProxy's own resync lasts)
    costs at most about 14% of a core per such source at the default cap.
  - Expiry work and publication do not starve heartbeats or healthy peers:
    `TestMaintenanceDoesNotStarveSessions` (`sources`, real sessions:
    source b teaches 20000 keys that all expire 3 s later while the
    publisher runs its full passes and `Expire` runs every 250 ms; source
    a sends an update every 10 ms throughout: ack latency max 6.7 ms
    (19.7 ms under the race detector), longest silence from the daemon
    20 ms with a 50 ms heartbeat, publisher max pass 62 ms (271 ms
    race)). Store operations no longer scale with the entries
    (`BenchmarkStoreOps`, 131072 entries: `NextDeadline`+`Expire` 39 ms →
    0.17 µs, `KeyView` 16 ms → 0.8 µs; baseline numbers from 712d7bc);
    publisher passes (`BenchmarkFullPass`: 2000 keys 200 ms → 5 ms,
    20000 keys 53 s → 60 ms, 131072 keys 0.56 s; `BenchmarkIncrementalPass`
    about 28 µs whatever the key count; `TestIncrementalPassCost`: a pass
    after one update evaluates one key; the phase 11 case, a full pass over
    2000 retained keys, takes 30 ms under the race detector, inside one
    renewal interval).
  - Capacity exhaustion causes visible degradation and local fallback:
    source capacity, `TestSourceCapacityRevokes` (`publish`: the 65th key
    is refused with `ErrCapacity`, nothing held is evicted or changed, the
    source is Degraded "fault: … capacity", the lease is revoked and stays
    revoked as time passes, and returns only after a later session's
    complete resync) and `TestChurnBounded`; output capacity,
    `TestOutputCapacityWithholdsAuthority` (a fourth live key with
    `MaxKeys` 3: lease revoked, `Stats.Capacity` counts the pass, the live
    keys keep their values, the next pass retries only the refused key,
    and authority returns once decayed keys retired and the key fits),
    `TestOutputCapacityTrafficShift` (review F1: 30 hot keys replace 50 old
    ones at `MaxKeys` 50; the over-capacity pass still decides every other
    key, the next pass evaluates exactly the 30 refused keys; once the old
    keys decay, the pass that writes their zeros retires them and
    authority returns within 2 passes while the hot keys are still live;
    `Stats.Published` equals the output store after every pass, review F2),
    `TestOutputCapacityFromNotReady` (the first ready pass after an unready
    roster, 30 live keys at `MaxKeys` 20, evaluates all 30, the next only
    the 10 refused, and authority returns within 2 passes of 20 decaying);
    total-entry and published-key bounds refused before listening
    (`TestInvalid`, `TestBoundsValidatedBeforeListening`). No arithmetic
    changes: no contribution is evicted, wrapped, or summed differently.
  - Slow-peer reconnect and malformed-input cycles have bounded retention:
    `TestReconnectCyclesBounded` (above); `TestStalledQueueFreesSlot` (a
    consumer that stops draining: the failed session's slot is free
    501 ms after it ended, `LifecycleWait` 500 ms in the test
    configuration, where it was held until the consumer drained; the
    dropped lifecycle events are counted and flagged `Gap`, Apply saw the
    session end); `TestPendingPerAddress` (one source configured: 8 idle
    connections from one address are kept, the ninth refused at once, a
    source from another address still connects, the places return when the
    holders close); `TestPendingRosterBehindOneAddress` (ten sources: 20
    held from one address, the 21st refused; all ten sources then connect
    at once from one address and every session comes up);
    `TestPendingPerAddressBound` (bound for 1–64 sources, capped at 64).
  - Source LRU eviction/recreation regression and limitations:
    `TestLiveSourceEviction` (both builds; lab input table of 8 entries):
    after 5 requests for a key, runtime insertions fill the table until
    stock HAProxy evicts it (8–10 insertions); the
    wire says nothing, the daemon still holds count 5 and the source stays
    Ready (an overstatement at most until the entry's deadline, 29.8 s
    left); one request recreates the key at count 1 in the same session:
    the source is Degraded ("history lost"), the lease revoked 1–2 ms
    later and the probe on node b loses its live marker, until the lost
    estimate reaches 0 (17.99 s after its last report; Ready 17.78–17.79 s
    after the recreation, on both builds in every run), then authority
    returns on the same session (3–56 ms later). Unit coverage: `TestLossDetectionLimits` subtests "lower
    within a session without rate history" (idle eviction: Ready, count
    loss only) and "lower within a session drops rate history"
    (Degraded until `rate.Counter.ZeroAt` of the replaced entry, Ready
    1 ms after); the oracle models the policy independently
    (`TestRandomTraces`, now 80 seeds). Removing the policy fails
    `TestLossDetectionLimits`, `TestDecreaseAndBoundary`, and
    `TestRandomTraces`. Limitations are in package `snapshot` ("Source
    eviction").
  - Memory measurements (`artifacts/p14/memory-bounds.txt`; two sources,
    each at `max_source_entries` = n with distinct keys, so 2n keys
    published = `max_published_keys`; one full pass, then silence until
    every entry expires and every key retires):

    | n per source | after fill | after publishing | peak seen | after expiry      | full pass              |
    | ------------ | ---------- | ---------------- | --------- | ----------------- | ---------------------- |
    | 16384        | 8.8 MiB    | 15.3 MiB         | 22.1 MiB  | baseline (−6 KB)  | 79 ms                  |
    | 65536        | 34.6 MiB   | 60.6 MiB         | 90.3 MiB  | baseline (−23 KB) | 593 ms                 |
    | 131072       | 68.9 MiB   | 120.8 MiB        | 188.4 MiB | baseline (−20 KB) | 1.04 s (1 lease error) |

    About 274 bytes of heap per snapshot entry and 482 per published key
    in all (entry, publisher state, output entry); "peak seen" is the
    largest heap sampled before collection (it includes the full pass's
    garbage, about 1.1 KB per key). Per-session queues and parser buffers
    are bounded separately (table above). Before this phase a drained
    store kept its peak map sizes (5.2 MB retained at n = 16384); maps
    and heaps now shrink once under a quarter of their peak.
- Decisions or deviations:
  - Expiry index: per-source deadline heap in `snapshot.Store`
    (`container/heap`, each entry records its position); `Expire`,
    `NextDeadline`, rosters, and key views cost O(expired · log n) and
    nothing per unexpired entry. An update of a stored key costs a heap
    fix (0.9 → 2.0 µs at 131072 entries).
  - Publisher: due keys in a heap, `Stats` counts kept incrementally, keys
    read in batches of 256 under one consistent view
    (`snapshot.Store.KeyViews`, `aggregate.Rates`, new). Full passes still
    evaluate every key; they happen only when authority is already
    revoked (the roster was not ready, or a source's state or session
    changed). At the default caps (262144 published keys) such a pass took
    1.04 s, longer than the 1 s lease: its lease is refused (counted in
    `LeaseErrors`) and the next, incremental, pass grants it, so authority
    returns a little over a second after the roster is ready (phase 18 to
    qualify; `Stats.LastPass`/`MaxPass` added).
  - `output.Store.Since` keeps a change list in sequence order (it scanned
    the whole store on every session wake); `output.Store.Len`/`MaxKeys`.
  - Output overload policy (revised in review batch 1, F1): a key that
    needs publishing beyond `max_published_keys` stays pending and the
    lease is revoked once at the end of the pass; the pass still decides
    every other key (decayed published keys are written as 0), and a pass
    that covered the full set counts as full, so later passes retry only
    the refused keys. Nothing live is evicted; zero-rate keys retire every
    `RetireInterval`, and the lease returns at the first pass that
    publishes every key that needs it, normally the one after the
    retirement that makes room. A zero rate for a key not yet
    published is no longer published (a missing key decides exactly as a
    zero aggregate under the frozen rule), so the cap counts live keys.
  - Within-session eviction policy (phase 11 carry-in): a lower count in
    the same session is lost history, like one in a later session but
    without the unreported-gap window: the source is Degraded until the
    replaced entry's last estimate would reach 0 (or it would expire), and
    counts are uncertain until its deadline. A 32-bit wrap or a runtime
    reset within a session now also degrades the source for up to two
    periods. An evicted entry whose rate had decayed costs nothing.
    `Loss.Recreated` now also counts same-session decreases; the reason
    reads "N absent from a later session and M recreated lower".
  - Pending handshakes (phase 04 carry-in; per-address bound raised in
    review batch 1, O1): 64 in total; per remote IP twice the configured
    sources, at least 8 and at most 64, so a whole roster behind one NAT
    (or on one host) can reconnect at once, as after a daemon restart;
    refusals logged at most once a second with a count. A process sharing
    a source's IP (same host or same NAT) can still fill that address's
    share for the handshake timeout and delay the inbound sessions of
    every source behind it (not those the daemon dials); bounding it
    further needs per-identity information that only exists after TLS.
  - Full event queue (phase 04 carry-in): `SessionUp`/`SessionDown` wait
    at most `sources.LifecycleWait` = max(`event_timeout`,
    `handshake_timeout`/2) (2.5 s by default) instead of until shutdown. A
    session whose `SessionUp` is not queued ends before it runs; a dropped
    `SessionDown` frees the slot; the source's next queued event carries
    `Event.Gap` (htad writes `"gap": true`) and `SourceStatus.Gaps`
    counts drops. `Apply` still receives every `SessionDown` of a session
    whose `SessionUp` it received, so the store never misses a session
    end; a session is reported not up while its `SessionDown` waits.
    Per-source event order is kept; only completeness of the queued
    stream is weakened, visibly.
  - Config: `max_published_keys`, `config.MaxTotalEntries` (2^23, so 64
    sources at the default `max_source_entries` still validate); package
    `config` documents every bound. Lab: `lab.Options.LabTableSize`.
  - Test-only: `TestRetireIdle`/`TestRetireIdleBatch` adapted to zero rates
    not being published; `TestDecreaseAndBoundary` uses idle counters for
    its count-boundary checks; the publish harness's counts only grow;
    `TestTLSExpiryWhileQueueFull` raises its handshake timeout so the
    blocked `SessionUp` still outlasts the certificate; the oracle finds
    the zero age by bisection (the reference reading never rises with
    age), which also made `TestRandomTraces` 4x faster, and its seeds went
    from 40 to 80 to keep complete-rate coverage under the new policy.
- Carried in from phase 04 review:
  - Any local process can hold all 64 pending inbound handshake slots
    (`maxPendingInbound` in `internal/sources`) for the full
    `handshake_timeout`, delaying real HAProxy sessions. Bound this per
    remote address or revisit it once phase 13 adds mutual TLS.
  - When the event queue stays full, a session that failed with
    `ErrQueueFull` keeps its source slot until its `SessionDown` is
    queued, so no new session starts until the consumer drains. Bound
    that wait without breaking per-source lifecycle ordering.
- Review batch 1 (F1 Medium, F2 Low, O1 orchestrator, S2 optional):
  - F1 (fixed): an output-capacity refusal no longer aborts the pass:
    `evaluateAll` keeps the refused key dirty and decides the rest; `Pass`
    marks the full set covered (`wasReady`), retires on schedule, and
    revokes once. Regressions `TestOutputCapacityTrafficShift` and
    `TestOutputCapacityFromNotReady` (both fail on the previous code:
    their retry passes evaluated 1 key, not the refused set).
  - F2 (fixed): in that branch retirement runs before the revocation,
    which publishes the stats, so `Published`/`Uncertain`/`Saturated` match
    the output store after the pass (asserted after every pass in
    `TestOutputCapacityTrafficShift`).
  - O1 (fixed): per-address pending bound = min(64, max(8, 2 × sources)),
    documented in packages `sources` and `config` with the NAT case and
    the residual.
  - S2 (documented): package `snapshot`, "Source eviction": a source table
    smaller than its live key set keeps the source Degraded continuously.
  - `TestLiveReloadContinuity` left unchanged (orchestrator ruling).
  - Checks: `make check` pass (`artifacts/check-14-b1.log`); `make
    lab-test` both builds (`artifacts/lab-test-14-b1.log`): every package ok on
    3.4.6 and on 3.2.25 except one `TestLiveReloadSidePeers`
    ("aggregator tables first", 3.2.25) failure on an HAProxy-side
    per-request anomaly (count 9 after 9: U2, daemon monitor 0
    violations), the same class as the reload flakes above; it passed 3/3
    alone (`artifacts/p14/sidepeers-rerun-3.2.25.log`) and the full 3.2.25
    suite then passed, exit 0
    (`artifacts/lab-test-14-b1-3.2.25-rerun.log`).
- Closeout (orchestrator, 2026-10-08): independent review (Fable)
  clean after one fix batch (F1 overload recovery starvation, F2 stats
  ordering, O1 per-address handshake bound raised to the roster size).
  `make fuzz-smoke` on the reviewed tree: exit 0
  (`artifacts/fuzz-smoke-14.log`). Final gates on this tree: `make check`
  (`artifacts/check-14-b1.log`) and `make lab-test` on both versions
  (`artifacts/lab-test-14-b1.log`; the 3.2.25 run repeated with exit 0 in
  `artifacts/lab-test-14-b1-3.2.25-rerun.log` after one HAProxy-side
  reload anomaly in an unchanged phase 12 test).
- Remaining work / next action: none for this phase. The reload-test
  flake under full-suite load (`TestLiveReloadContinuity`,
  `TestLiveReloadSidePeers`; HAProxy-side U2/U3 anomalies that the daemon
  reports or keeps safe, monitor clean) is handled as a separate
  test-policy change against phase 12, recorded there.
  Carried to phase 18:
  full-pass cost at the default caps (1.04 s here, above the lease); the
  periodic O(keys) work that remains (retirement scan every 10 s, a whole
  output re-send per session every refresh and per retirement batch;
  since 2026-10-09 a retirement batch of sent zeros re-sends nothing,
  and the refresh is sent in slices of at most 1024 entries spread over
  the interval (twice per R) instead of at once, see
  [06](06-freshness-gate.md) Amendments);
  worst-case queue memory is sessions × 64 MiB.
