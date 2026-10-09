# 15 — Operational visibility

Status: complete

Depends on: [14](14-resource-bounds.md).

## One-turn outcome

An operator can distinguish a healthy idle service, recovery, missing sources,
stale publication, and overload without inspecting client-level table contents.

## Work

- Add structured lifecycle/error logs with source, logical table, session, and
  reason codes. Keep request keys and certificate/private-key contents out of
  routine logs. Avoid per-update logging on the hot path.
- Expose bounded metrics for source connectivity/synchronization, snapshot age,
  retained entries, rejected schemas, reconnects, queue depth, publication lag,
  authority state, lease expiry, capacity failures, and process resource use.
- Limit labels to configured source/table/destination identities and finite
  reason enums. Never use IP keys, update IDs, or session generations as labels.
- Distinguish process liveness, global source completeness, and per-destination
  publication readiness. Document how each affects HAProxy authority.
- Bind diagnostics to loopback by default. Add a bounded, useful status surface;
  avoid building a general table-query API or dashboard.
- Add a concise operational runbook in this phase file: startup, graceful stop,
  certificate replacement, interpreting degradation, and collecting a reproducer.

## Acceptance

- [x] Idle healthy sources remain visibly healthy with zero entry updates.
- [x] Restart, partition, bad schema, and slow destination have distinct reasons.
- [x] Metrics/log volume does not scale with unique client-key cardinality.
- [x] Queue and lease measurements explain why a destination lost authority.
- [x] Diagnostic endpoints reveal no credentials or unbounded table contents.
- [x] Tests verify representative status transitions and metric-label bounds.
- [x] An operator can follow the runbook without this conversation or private tools.

## Stop and handoff

No hosted monitoring, alert delivery, UI, or production deployment. Export enough
evidence to support the qualification phases and later monitoring integration.

## Decisions

- **Exposition**: Prometheus text format 0.0.4, hand-written in
  `internal/diag` with the standard library (no new dependency;
  `go.mod` unchanged). Process metrics come from `runtime/metrics`,
  `getrusage`, and `/proc/self` (Linux only; elsewhere only the Go runtime
  series).
- **Diagnostics listener**: opt-in. A `"diagnostics": {"listen": ...}`
  block opens it; the address must be a loopback IP literal unless
  `"allow_non_loopback": true` (which also permits an empty host). It is
  validated with the rest of the configuration and bound before the peers
  listener, so a bad or busy address fails the start. Endpoints (GET,
  and HEAD through the same patterns; at most 4 concurrent requests, 5 s read / 10 s write timeouts, 8
  KiB headers): `/livez`, `/readyz`, `/status`, `/metrics`; everything
  else is 404. No table query, no key lookup, no pprof, no UI.
- **Three states** (package `diag` documentation):
  - Process liveness (`/livez`, `htad_live`): the 250 ms maintenance loop
    ran within 5 s (`diag.LivenessBound`). A dead or wedged process
    renews no lease, so every proxy falls back to its local limit when its
    last marker runs out (at most the lease, 2 s).
  - Global source completeness (`htad_roster_ready`, `htad_source_*`):
    every configured source Ready. While not, the publisher revokes for
    every destination at once (revocation marker); every proxy enforces
    only its local limit.
  - Per-destination publication readiness (`htad_destination_ready` and
    `_reason`): session up, every output table announced by the source,
    global lease held, output queue not past the soft backlog, and the
    last live marker _written to the socket_ not run out. A destination
    that is not ready falls back alone when its own marker runs out; the
    others keep authority. `/readyz` is aggregate authority (roster ready
    and lease held), with the publisher's reason.
- **Reason enums** (finite; the only label values besides configured
  source and table names):
  - Source state (`snapshot.Cause`): `ready`, `schema`, `capacity`,
    `not_input`, `fault`, `no_session`, `unhealthy`, `resync_partial`,
    `resync_pending`, `resync_settling` (added by the phase 11 U4
    follow-up), `tables_missing`, `history_lost`.
  - Session end / failed attempt (`diag.EndReason`): `closed`,
    `peer_error`, `io` (source restart or reload), `idle` (partition or
    silence), `dial`, `tls` (including TLS alerts surfacing in the
    hello), `handshake`, `protocol`, `schema`, `capacity`, `backlog`
    (slow destination past the 64 MiB hard backlog, new
    `peersession.ErrBacklog`), `limit`, `queue_full` (slow event
    consumer), `rejected`, `cancelled`, `other`.
  - Rejected events (`diag.RejectReason`): `schema`, `capacity`,
    `not_input`, `undefined`, `session`, `other`.
  - Destination (`diag.Dest*`): `ready`, `no_session`, `not_taught`,
    `authority_revoked`, `backlog`, `no_marker` (no live marker written in
    the session yet), `lease_expired`.
  - Authority (`publish.Reason`): `starting`, `leased`,
    `sources_not_ready`, `incomplete_view`, `capacity`, `lease_error`,
    `stopped`.
  - Inbound refusals: `pending`, `tls`, `hello`, `timeout`.
- **Cardinality**: `diag.SeriesBound(cfg)` is the exact maximum series
  count; it depends only on the configured sources (S), input tables
  (T), whether TLS is on, and whether an aggregate output exists:
  20 + 74 S + 3 S T, plus 1 with TLS (certificate expiry), plus 17 S + 26
  with an aggregate output (at the 64 × 64 maximum with TLS and outputs,
  18159 series). `TestSeriesBound` asserts every label value and that
  the count reaches the bound exactly with every optional series
  present.
- **Status document** (`/status`, `diag.Status`): JSON, fixed fields per
  configured source and table; free-text details truncated to 256 bytes;
  at most 4 MiB (`diag.MaxStatusBytes`; per-source table details are
  dropped, flagged `tables_omitted`, if long table names would exceed
  it). It carries no file paths, certificates, identities, keys, or
  table contents; the daemon certificate's expiry time is included.
- **Logs**: `-log-format text|json` (default text, logfmt-style).
  Lifecycle and error records carry `source`, `session`, `table` (schema
  faults), and a `reason` code; source state, destination readiness,
  roster readiness, and authority are logged on change only. Per-key
  publisher warnings no longer carry the key and are limited to one a
  second per kind with a suppressed count; inbound refusals (which need no
  credentials) are limited per cause to a burst of 10, then one a second.
- **Stdout events**: `-events lifecycle|all|none`, default `lifecycle`
  (session and table events, no keys). Per-update lines with keys, the
  previous default, now need `-events all` (debugging only). Deviation
  from earlier phases' default; recorded here.
- **Carried-in status fix**: `sources.SourceStatus.Session` is now the
  last session whose `SessionUp` was queued, and `Up` is set only once it
  is queued and cleared before `SessionDown` waits; new
  `FailedAttempts`, `Manager.Refused`, and `Manager.CertificateNotAfter`.
- `peersession.Stats.LeaseUntil` reports the deadline of the last live
  marker entirely written to the connection (a marker queued behind a
  stalled writer does not count), so a slow destination's lease visibly
  runs out.

## Operational runbook

Commands assume the diagnostics listener at `127.0.0.1:9180`, as in
`examples/two-node/htad.json`, and `jq` for reading JSON (optional).

### Startup

1. Validate and start: `htad -config /etc/htad/htad.json` (add
   `-log-format json` for a log collector). Any configuration error,
   unreadable or expired certificate, or busy address exits 1 before any
   peers session starts; the message names the field. (A configuration
   error is caught before anything listens; the diagnostics listener is
   bound before the credentials are read, so it may exist for the moment
   before a credential error.)
2. Confirm the log shows `peers sessions use mutual TLS` with
   `certificate_expires`, `diagnostics listening`, and `listening`.
3. `curl -fsS 127.0.0.1:9180/livez` prints `ok`.
4. `/readyz` answers 503 until every source has connected and finished a
   full resync; with stock HAProxy that is normally a few seconds. Watch
   `curl -s 127.0.0.1:9180/status | jq '.sources[] | {name, reason}'`
   move from `no_session` through `resync_pending` (or `resync_partial`
   while HAProxy itself is still synchronizing), then `resync_settling`
   for 500 ms after the finished reply (phase 11 U4 follow-up,
   [11-recovery.md](11-recovery.md)), to `ready`, then
   `/readyz` returns 200 with `"reason":"leased"`.
5. Healthy idle looks like: every source `reason` `ready`, `healthy`
   true, `last_rx_age_ms` under about 3000 (HAProxy heartbeats every
   3 s), update counters flat; every destination `ready` with
   `lease_remaining_ms` between about 1500 and 2000 and
   `publication_lag_ms` under about 600. Zero entry updates are normal.

### Graceful stop

Send SIGTERM (or SIGINT). htad revokes authority, waits at most 500 ms for
every session to write the revocation, closes the sessions, and exits 0;
every proxy enforces only its local limit from then on. The warning
`revocation not written to every source` means some proxies fall back
when their last marker runs out instead (at most 2 s). A second signal
terminates at once. A restart rebuilds every snapshot from a full resync
and grants authority only once every source is ready again.

### Certificate replacement

- Expiry: `htad_tls_certificate_not_after_seconds` (and
  `certificate_not_after` in `/status`) is this daemon's chain expiry;
  startup also warns within 7 days. Source certificates are checked by
  HAProxy and htad at each connection; an expired one shows as source
  `last_error.reason` `tls` and `htad_inbound_refused_total{reason="tls"}`.
- Daemon certificate, key, or source CA bundle: replace the files at the
  configured paths, then stop and start htad as above. Verify the new
  `certificate_expires` in the log and that `/readyz` returns 200.
  Authority is revoked from the stop until every source has resynced.
- A source's certificate: replace the files that HAProxy references and
  reload (or restart) that HAProxy. Only that source reconnects:
  `htad_source_sessions_total{source="..."}` increments and its reason
  returns to `ready`; while it is away the roster is not ready and every
  proxy falls back to local protection.
- Replace before expiry: an expired certificate is refused at the next
  connection and that source (or every source, for the daemon's) stays
  unavailable until replaced.

### Interpreting degradation

Start from `/readyz` (aggregate authority), then `/status`.

| What you see                                                                                                                                 | Meaning                                                                                                                               | Effect on HAProxy authority                                                | Action                                                                                              |
| -------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------- |
| `/livez` 503, `htad_live` 0                                                                                                                  | Maintenance loop stalled (process wedged or starved)                                                                                  | No renewals: every proxy local within 2 s                                  | Collect a reproducer, restart                                                                       |
| source `no_session`, `last_error.reason` `closed`/`io`/`peer_error`                                                                          | The source restarted, reloaded, or stopped                                                                                            | All proxies local until it resyncs                                         | Check that HAProxy; usually recovers by itself                                                      |
| then `history_lost`                                                                                                                          | The source came back without state it had (cold restart, failed reload handover, eviction)                                            | All local until the lost history can no longer change a rate (≤ 2 periods) | None if transient; if it persists, the input table is too small for the live key set (LRU eviction) |
| source `unhealthy`, later `last_error.reason` `idle`                                                                                         | Session silent: partition, or an overloaded source                                                                                    | All local after the 5 s health bound; that proxy when its marker runs out  | Check the network path; reconnection is automatic                                                   |
| `last_error.reason` `dial`/`handshake`/`tls`; `failed_attempts` rising                                                                       | Cannot (re)connect: down, wrong address or peer name, certificate problem                                                             | All local                                                                  | Check address, peer names, certificates                                                             |
| source `schema`/`not_input`/`tables_missing`; `htad_source_rejected_events_total{reason="schema"}`; `htad_source_table_rejected` names table | HAProxy's table definition differs from htad's configuration                                                                          | All local until a later session matches                                    | Align the stick-table type, period, and expire with `tables`/`outputs`                              |
| source `capacity`                                                                                                                            | `max_source_entries` reached                                                                                                          | All local until the next complete resync                                   | Raise `max_source_entries` (restart) or reduce keys                                                 |
| authority `capacity`, `htad_publish_capacity_failures_total` rising                                                                          | More keys need publishing than `max_published_keys`                                                                                   | All local until they fit                                                   | Raise `max_published_keys` (restart)                                                                |
| authority `lease_error`; `htad_publish_max_pass_seconds` near the lease                                                                      | The lease ran out unrenewed: a pass outlasted it (CPU starvation, very many keys) or passes stopped                                   | All local while it lasts                                                   | Check CPU; reduce keys                                                                              |
| destination `backlog` or `lease_expired` with `output_queued_bytes` > 0; other destinations `ready`                                          | Slow destination: that proxy is not reading                                                                                           | Only that proxy local; at 64 MiB queued its session ends (`backlog`)       | Check that proxy's CPU and network                                                                  |
| destination `not_taught`                                                                                                                     | The source never announced the output tables to this peer                                                                             | That proxy never receives authority                                        | Declare the output tables in HAProxy's peers section for the aggregator                             |
| destination `no_marker` persisting (session up, output tables announced, lease held)                                                         | No live lease marker has ever been written to this session: the session cannot finish a write, or its output never reaches the marker | That proxy never receives authority                                        | Check that proxy's reads and `output_queued_bytes`; if it persists, collect a reproducer            |
| `event_queue.depth` near capacity; `session_ends` `queue_full`; `lifecycle_gaps`                                                             | The event consumer (stdout) is slow                                                                                                   | Sessions end; affected sources local                                       | Do not run `-events all` in production; make sure stdout is drained                                 |
| `htad_inbound_refused_total` `tls`/`hello` rising                                                                                            | Unauthorized or misconfigured peers connecting                                                                                        | None by itself                                                             | Find the connecting host in the (rate-limited) warnings                                             |
| `htad_process_resident_memory_bytes`, `htad_process_open_fds`, `htad_go_goroutines` growing without bound                                    | A leak or overload                                                                                                                    | None until it fails                                                        | Collect a reproducer                                                                                |

### Collecting a reproducer

1. Capture state twice, 10 s apart: `curl -s 127.0.0.1:9180/status`,
   `curl -s 127.0.0.1:9180/metrics`. Neither holds keys, credentials, or
   file paths.
2. Save htad's stderr around the incident (JSON format helps), the
   htad configuration (it holds only file paths, never key material;
   still review before sharing), `htad` build information (`go version
   -m $(command -v htad)`), and `haproxy -vv` plus the peers and
   stick-table sections of each HAProxy configuration.
3. Do not attach HAProxy table dumps or `-events all` output from
   production: both contain client addresses.
4. Reproduce in the public lab without private infrastructure: `make
   haproxy` then `make lab HAPROXY_BIN=/path/to/haproxy`, or the lab
   tests (`make lab-test`); `-events all` and `-log-level debug` are safe
   there.
5. For a wedged process, SIGQUIT prints every goroutine's stack to
   stderr and terminates it (every proxy falls back within 2 s).

## Execution record

- Commands and versions (2026-10-08, Debian 13 amd64, 8 cores): Go
  `go1.27.1` (repo-pinned); stock HAProxy `3.4.6-56332c5` (SHA-256
  `81df335a…d1c4`) and `3.2.25-70469d3` (`5f89a725…8869`) from phase 01's
  `make haproxy` (not rebuilt).
  - `make check`: pass (0 lint issues, `go test -race ./...` ok, no
    vulnerabilities; `artifacts/orch/15/check-3.log`, on the final tree).
  - `make lab-test` (both versions, race detector): pass on both, every
    package ok, exit 0 (`artifacts/orch/15/lab-test-1.log`, same tree).
    Skips are the baseline's (`TestCleanupChild` ×2,
    `TestLiveReloadSharedClock` on one build). Package wall time is
    unchanged within noise (`cmd/htad` 287 s / 282 s against phase 14's
    289 s / 283 s); the partition test waits about 5 s longer for the
    idle-timeout end.
- Acceptance evidence:
  - Idle healthy sources: `TestIdleHealthyStaysReady` (`diag`: a minute,
    twelve health timeouts, of heartbeats only: both sources `ready`,
    healthy, 0 accepted updates, destinations ready, lease held, and the
    same in the metrics); live, `TestLiveQuietAndPartition` now also
    checks the diagnostics every 100 ms through 35 s of silence on both
    builds (every source `ready`/healthy with its accepted count
    unchanged, every destination `ready`, authority `leased`).
  - Distinct reasons: `TestDistinctReasons` (`diag`, real snapshot store
    and publisher): restart = source `no_session` with end `closed`, then
    `history_lost`; partition = `unhealthy`, then end `idle`; bad schema
    = source `schema`, end `schema`, `rejected_events_total{reason=
    "schema"}`, table flagged; slow destination = destination `backlog`
    (then `lease_expired` once drained) while sources, the other
    destination, and authority stay ready; the test fails on any repeated
    code triple. `TestCapacityWithholdsAuthority` (authority `capacity`).
    `TestEndReason` covers every error class. Live on both builds:
    partition (`unhealthy` with b's destination `authority_revoked` and
    authority `sources_not_ready`, then end `idle`), cold restart
    (`history_lost` after a `closed`/`io`/`peer_error` end), slow
    destination (b `lease_expired`, lease left 0 ms, about 3.8 KB queued;
    a `ready`).
  - Volume independent of keys: `TestSeriesBound` (5000 distinct keys and
    5 extra sessions change no series; every label value is a configured
    name or an enum); `TestOutputVolumeIndependentOfKeys` (in-process
    daemon: 2 vs 2000 keys give the same 4 stdout lines and 12 log
    records, no key); `TestSaturationLogsBounded` (32 saturating keys, one
    log line, no key); inbound refusals are token-bucket limited
    (`TestLiveTLSRejection` still sees every refusal class).
  - Queue and lease explain lost authority: destination status/metrics
    carry the reason, `lease_remaining_seconds` (of the last marker
    written to the socket: `TestLeaseUntilWritten`),
    `publication_lag_seconds`, `output_queued_bytes` (and peak),
    deferred backlogs, and authority's reason and remaining lease; live
    slow destination above.
  - No credentials or table contents: `TestStatusSecretsAndBounds` (TLS
    configuration: no file path, identity, PEM, or key in `/status` or
    `/metrics`; the largest configuration, 64 sources × 64 tables with
    14000-byte names, gives a 0.99 MB document with table details
    omitted); `TestHandler` (only the four paths, GET/HEAD only; `/tables`,
    `/status/a`, `/debug/pprof/` are 404); `TestRunDiagnostics` (real
    listener on loopback, probes from missing to ready, JSON logs with
    reason codes and no key, closed on shutdown).
  - Status transitions and label bounds: the tests above, plus
    `TestStalledQueueFreesSlot` (carried-in fix: session 1 not up while
    its `SessionDown` waits; session 2's number never reported while its
    `SessionUp` waits or after it is dropped; it fails on the old code),
    `TestHandshakeRejections`/`TestHandshakeTimeout`/`TestOutboundStatus`
    (refusal and failed-attempt counters), config cases for the
    diagnostics block, and `TestDiagnosticsListenFailure`.
  - Runbook: above, using only `htad`, `curl`, optional `jq`, and the
    public lab targets.
- Decisions or deviations: see Decisions. Deviation: the default stdout
  event stream no longer carries per-update lines (`-events all` does).
- Carried in from phase 04 review: `sources.Manager.Status` can report a
  session number that never produced a `SessionUp` event, and reports a
  session as up while it waits on a full queue to emit `SessionDown`
  after its socket closed. Make status reflect the delivered lifecycle.
  Done (see Decisions; regression in `TestStalledQueueFreesSlot`).
- Limitations: liveness covers the maintenance loop, not every
  goroutine; per-destination lease time is from the socket write, not
  HAProxy's receipt (a marker in kernel buffers or in flight counts); the
  status and metrics are read on request (each read takes the snapshot
  store's lock once, O(sources × tables)); certificate expiry is exported
  for this daemon only (source certificates are checked per connection).
- Review 1 fixes: a lease that lapses because a pass outlasted it is now
  revoked, logged, and counted (`publish.setLease`), and the diagnostics
  report authority only while `LastLease + Lease` is in the future, so
  `/readyz`, `htad_authority_leased`, and `authority.leased` also drop
  when passes stop (`TestLeaseLapse`, `TestStoppedPassesLapse`). Error
  messages of the aggregate, snapshot, output, and encoder paths no
  longer name the key (`TestStatusSecretsAndBounds`). New destination
  reason `no_marker`.
- Closeout (orchestrator, 2026-10-08): independent review (Fable)
  clean after two fix batches (F1 high: readiness still reported
  authority after a lapsed lease; F2 low: client keys in internal error
  text; F3 low: stale cardinality prose). The Go toolchain pin moved to
  go1.27.2 during this phase (`4c0d83b`) so the vulnerability gate is
  green. Final gates on the reviewed code: `make check`
  (`artifacts/orch/15/check-fix1.log`) and full `make lab-test` on both
  versions, exit 0 (`artifacts/lab-test-15-final.log`).
- Remaining work / next action: none; phase 16 is next.
