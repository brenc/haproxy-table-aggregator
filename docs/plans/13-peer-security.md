# 13 — Mutual TLS and peer authorization

Status: complete

Depends on: [12](12-reload-continuity.md).

## One-turn outcome

Authenticated peer sessions with explicit source authorization and generated
test certificates; the first supported path beyond a loopback-only lab.

## Work

- Add Go TLS server/client handling and matching stock HAProxy peer configuration.
  Verify chains and expected identities in both directions.
- Bind each allowed certificate identity to permitted logical peer names.
  Possession of any certificate signed by a trusted CA is not sufficient to
  impersonate another configured source.
- Generate short-lived disposable CAs and certificates in temporary test storage.
  Configuration points to key files; do not embed credentials in examples or logs.
- Reject missing/expired/untrusted certificates, identity mismatches, unexpected
  source names, and attempts to replace another source using the wrong identity.
- Keep the plaintext escape hatch explicit and restricted to isolated lab use.
  Document certificate replacement and restart-based reload for this version.
- Re-run a narrow end-to-end count, heartbeat, and reconnect smoke over mTLS.

## Acceptance

- [x] Authorized mTLS peers exchange input and output on stock HAProxy.
- [x] Both sides reject failed certificate validation without insecure fallback.
      (Scope: htad binds names; stock HAProxy's accepting side is
      CA-scoped. See the residual under Decisions.)
- [x] A trusted certificate for source A cannot claim source B's identity.
- [x] Certificate rejection leaves other sources intact and readiness accurate.
- [x] Reconnection after certificate replacement follows the normal recovery path.
- [x] Tests generate credentials; tracked examples contain only file references.
- [x] Non-loopback plaintext deployment is rejected or explicitly unsupported by
      validated configuration, never silently enabled by default.

## Stop and handoff

No secret-manager integration or automatic certificate authority. Document the
certificate identity policy and exact examples here; private deployment material
belongs outside the public repository.

## Execution record

- Commands and versions (2026-10-08, Debian 13 amd64): Go `go1.27.1`
  (repo-pinned); stock HAProxy `3.4.6-56332c5` (binary SHA-256
  `81df335a…d1c4`) and `3.2.25-70469d3` (`5f89a725…8869`) from phase 01's
  `make haproxy` (not rebuilt), both linked against AWS-LC 5.11.0
  (`haproxy -vv`: TLSv1.0–TLSv1.3). Sources read (nothing copied):
  `doc/configuration.txt` (peers `bind`/`server`, `verify`, `verifyhost`,
  `crt`, `ca-file`, `sni-auto`) and `src/cfgparse.c` (local peer SSL
  consistency) of both releases.
  - `make check`: pass (0 lint issues, race tests ok, no
    vulnerabilities; `artifacts/check-13.log`).
  - `make lab-test` (both versions, race detector): pass, every package ok on both,
    exit 0 (`artifacts/lab-test-13.log`), all four `TestLiveTLS*` tests
    on each build; skips only the pre-existing `TestCleanupChild` (helper)
    and `TestLiveReloadSharedClock` on 3.2.25 (no `shm-stats-file`).
  - New live tests alone, both versions, before the full run:
    `artifacts/p13/try1-3.4.6.log`, `artifacts/p13/try2-3.4.6.log`,
    `artifacts/p13/try2-3.2.25.log`.
- Identity policy (package `internal/peertls`):
  - Each source has exactly one identity, a lowercase DNS name configured
    as `sources[].identity` and carried as a subjectAltName in its
    certificate (the subject common name is never consulted; a wildcard
    in a certificate matches as in HTTPS). Identities are unique.
  - A certificate is accepted for a source only when it chains to a CA in
    `tls.ca_file`, is within its validity, permits its role (extended key
    usage), matches that source's identity, and matches no other
    source's: a certificate naming two sources, directly or through a
    wildcard, is refused for both.
  - Inbound: the TLS handshake already refuses a certificate that
    identifies no single source; the hello must then name the source the
    certificate identifies, else 504, before the connection can claim any
    slot. Outbound: the daemon sends the source's identity as server
    name and accepts only that source's certificate.
  - TLS 1.3 only (Go's fixed suites), session tickets disabled so every
    connection is fully verified. A session ends when the daemon's
    certificate or any certificate in the peer's verified chain expires.
    Credentials are read once at startup; an expired or unusable own
    certificate, a mismatched key, or a CA file holding anything but CA
    certificates fails the start. Errors and logs carry file paths and
    certificate names, never key material.
- HAProxy side (stock, both releases): a peers `bind` checks the chain
  against its `ca-file` but cannot bind a certificate name to the hello's
  peer name, and a node's old worker connects to its new one with its own
  certificate during a reload (the local `server` line's transport
  settings). Policy: one CA issues the aggregator's certificate, each
  source has its own CA, and each node's `ca-file` holds exactly the
  aggregator CA and its own CA; outgoing connections check names with
  `verifyhost`. Exact form (`examples/two-node/haproxy-a.cfg`):

  ```haproxy
  peers agg
      bind 192.0.2.11:10001 ssl crt /etc/haproxy/peers/peer.pem ca-file /etc/haproxy/peers/trust.pem verify required ssl-min-ver TLSv1.3
      default-server ssl crt /etc/haproxy/peers/peer.pem ca-file /etc/haproxy/peers/trust.pem verify required ssl-min-ver TLSv1.3
      server a verifyhost a.peers.example
      server agg 192.0.2.10:10000 verifyhost htad.peers.example
  ```

  and the daemon (`examples/two-node/htad.json`):

  ```json
  "tls": {
    "cert_file": "/etc/htad/tls/htad.crt",
    "key_file": "/etc/htad/tls/htad.key",
    "ca_file": "/etc/htad/tls/sources-ca.pem"
  },
  "sources": [
    {"name": "a", "identity": "a.peers.example", "address": "192.0.2.11:10001"},
    {"name": "b", "identity": "b.peers.example", "address": "192.0.2.12:10002"}
  ]
  ```

  `sources-ca.pem` holds every source CA; each certificate carries both
  the TLS server and client extended key usages (each side both accepts
  and opens sessions).
- Acceptance evidence (live tests in `cmd/htad/live_tls_test.go` run the
  complete daemon, `runWith`, against stock HAProxy with credentials
  generated per test by `internal/peertls/peertlstest`; identical
  outcomes on both builds unless noted):
  - Authorized mTLS peers exchange input and output: `TestLiveTLSSmoke`,
    once with the daemon dialing both nodes and once with both nodes
    dialing it: lease and live markers on both nodes; 7 + 5 requests
    give store = HAProxy tables and total 12 = responder; both nodes read
    aggregate rate 12 under authority; quiet for 12 s (beyond the 10 s
    idle timeout and HAProxy's 5 s window): sessions unchanged, roster
    ready and lease held at 120 checks, heartbeats read on every
    session; after `Disconnect("a")` the session returns in the same
    direction, resynchronizes, totals 13 = responder, authority returns.
  - Both sides reject failed validation without fallback: daemon side,
    `TestTLSInbound`/`TestTLSOutbound` (`internal/sources`, real
    sessions): no certificate, untrusted CA, the aggregator's CA,
    expired, wrong extended key usage, no matching identity, identity in
    the common name only, a wildcard or two names covering both sources,
    TLS 1.2, plaintext, another source's certificate as server; and
    live `TestLiveTLSRejection` (untrusted CA: "certificate signed by
    unknown authority"; expired: "certificate has expired"), in both
    directions. HAProxy side, live `TestLiveTLSHAProxyRejects`: a Go
    client sending an "agg" hello to node a's bind is refused for
    plaintext, no client certificate, b's certificate, a certificate
    from b's CA with the aggregator's name, an untrusted CA, and an
    expired aggregator certificate (AWS-LC alerts "certificate
    required"/"expired certificate"), accepted with a valid aggregator
    certificate; the daemon with a certificate from an untrusted CA gets
    no session in either direction; with an aggregator-CA certificate of
    the wrong name, nodes dialing it refuse it (`verifyhost`). There is
    no plaintext fallback: the daemon never speaks plaintext with `tls`
    configured, HAProxy's TLS bind closes a plaintext hello.
  - Source A's trusted certificate cannot claim B: node b running with
    a's valid certificate (live, both directions): outbound refused
    ("certificate is valid for a.htalab.test, not b.htalab.test"),
    inbound hello refused ("certificate identifies source \"a\", not
    \"b\""); Go clients with b's valid certificate claiming a, and a's
    claiming b, get 504 while a's session (number unchanged) continues;
    `TestTLSInbound` covers the same with fake peers; `TestIdentify`
    (`internal/peertls`) the binding matrix.
  - Rejection leaves other sources intact and readiness accurate: live
    `TestLiveTLSRejection` with four nodes (b with a's certificate, c
    untrusted, d expired): for 6 s (60 checks) a stays Ready in session 1,
    b, c, d never get a session, the roster is not ready, no lease is
    ever set, node a never sees a marker or aggregate authority; a's
    counts equal HAProxy and the responder.
  - Reconnection after replacement follows the normal recovery path:
    `TestLiveTLSRejection` replaces b, c, d's certificates and restarts
    those nodes: they reconnect through the ordinary path, authority on
    every node shortly after the last restart, counts equal, a's session
    untouched, no lost history; `TestLiveTLSReplacement` (master-worker
    nodes dialing the daemon): node a's new certificate picked up by a
    stock reload (`show ssl cert` serial = the new one; the old-to-new
    worker handover over TLS keeps every count, no loss or release),
    then the daemon's new certificate picked up by a restart (the daemon
    serves the new serial; phase 11 recovery; authority back in about
    5 s, bounded by HAProxy's reconnect timer); `TestTLSOutbound`
    (each refused server certificate, then a valid one: the next
    ordinary attempt succeeds); `TestTLSSessionExpiry` (a session ends
    within 1 s of its certificate's expiry, observed about 1 ms, and
    cannot reconnect).
  - Tests generate credentials; tracked examples contain only file
    references: every test certificate and key comes from
    `peertlstest` (ECDSA P-256, valid 2 h, written 0600 into `t.TempDir()`);
    `TestExampleConfigs` fails if any example file holds PEM data and
    checks both example HAProxy files with `haproxy -c` (zero-warning)
    against disposable credentials for the example's names, and that
    `htad.json` is a TLS configuration whose addresses and identities
    are the ones the HAProxy files bind and verify.
  - Non-loopback plaintext is rejected: `config.Validate` requires
    exactly one of `tls` and `insecure_plaintext_loopback_lab` (neither
    or both is invalid), plaintext still requires loopback IP literals
    and refuses identities (`TestInvalid`, `TestTLS`);
    `sources.Start` re-checks with `Config.CheckTransport` (TLS with the
    switch or without identities refused, `TestTLSStartRefusals`;
    plaintext off loopback refused, `TestStartRefusesOffLoopback`).
- Decisions or deviations:
  - Scope of "verification of both ends": name-bound on htad's side
    (the binding above, in both directions); on stock HAProxy's side
    name-bound only for connections HAProxy opens (`verifyhost`) and
    CA-scoped for connections it accepts, because HAProxy cannot bind a
    certificate name to the hello's peer name. Residual
    (self-impersonation, review C1): a node's `ca-file` must trust its
    own CA, so whoever holds that node's private key (or a certificate
    from its CA) can connect to that node's bind, say "agg", and write
    its `req_agg`/`req_meta`, i.e. grant that one node false aggregate
    authority. No other node trusts that CA. The holder already
    controls that node's input. Bounded experiment (one, both builds,
    `artifacts/orch/13/fix1/zz_c1_probe_test.go.txt`, logs
    `artifacts/p13/c1-probe-<version>.log`): with each node's `ca-file`
    holding only the aggregator CA, a master-worker reload's new worker
    starts with an empty input table (1 entry before, 0 after; the daemon
    sees the source resyncing), so the own-CA trust cannot be dropped by
    configuration. A peers section accepts exactly one listener: a
    second `bind` is a configuration error ("One listener per \"peers\"
    section is authorized", `src/cfgparse-peers.c` in 3.4.6,
    `src/cfgparse.c` in 3.2.25), and the local peer's address, which the
    old worker connects to through the local `server` line, is taken
    from that bind. So a separate handover listener or per-listener
    `ca-file` is not available either. A separate key for the handover (the local
    `server` line's own `crt`, from the node's CA) would only move the
    residual to another key on the same host; not pursued. Documented in
    `internal/peertls`, `cmd/htad`, and the example HAProxy files.
  - Per-source CAs are the documented and tested layout because stock
    HAProxy cannot check names on accepted peers connections (measured:
    an aggregator-CA certificate with the wrong name is accepted on a
    node's bind; a certificate from a node's own CA is accepted as "agg"
    by that node only). A single shared CA works with the daemon's
    binding unchanged but lets any source's certificate act as the
    aggregator toward other sources' HAProxy; it is documented as
    unsupported for that reason, not refused (the daemon cannot see
    HAProxy's trust).
  - New API: package `internal/peertls` (and `peertlstest`);
    `config.TLS`, `Config.TLS`, `Source.Identity`, `Config.CheckTransport`,
    `config.CheckIdentity`; `sources.ErrTLS`, `sources.ErrNotConfigured`;
    `peersession.Conn.ReadHello` now takes `func(name string) error`;
    `lab.Aggregator.TLS`, `lab.PeerTLS`, `lab.NodeTLS`,
    `labtest.PeerTLS`.
  - The daemon closes TLS sessions without close_notify (crypto/tls may
    wait 5 s writing it to a stalled peer; the peers protocol is framed).
  - The two-node example is now an mTLS deployment (TEST-NET addresses,
    file references under `/etc/haproxy/peers` and `/etc/htad/tls`).
    Plaintext remains for the lab (`htalab`, plaintext live tests) and is
    documented in `internal/config`.
- Limitations: the HAProxy-side residual above; no revocation checking (CRL/OCSP) in the daemon; a
  compromised source certificate is dropped by replacing its CA in
  `ca_file` and restarting. Certificate files are read only at start
  (restart-based reload, as the phase specifies). Go's x509 errors in
  logs list the peer certificate's names.
- Review batch 1 (Fable: clean; codex C1–C3 kept):
  - C1 (documented, per the orchestrator's ruling): HAProxy-side scope
    and self-impersonation residual, with the bounded experiment, above.
  - C2 (fixed): intermediates in `cert_file` now count; `Load` refuses
    an expired one, and `NotAfter`/`SessionExpiry` use the earliest
    expiry of the daemon's whole chain. Regression `TestOwnChainExpiry`.
  - C3 (fixed): one handshake timeout from acceptance bounds the inbound
    TLS handshake and the hello together. Regression
    `TestTLSHandshakeBound` (dropped at 1.0 s for a 1 s bound; 1.7 s
    with the fix reverted).
  - S2 (taken): a CA certificate outside its validity in `ca_file` fails
    `Load` (`TestOwnChainExpiry`). S4 (taken): the "wrong name, nodes
    dial" case also requires refused inbound handshakes in the daemon
    log. S5 (taken): expiry wording above.
    - Checks: `make check` pass (`artifacts/check-13-b1.log`); affected
      packages live with the race detector on both builds
      (`internal/sources`, `internal/lab`, `internal/peertls`,
      `internal/config`, `cmd/htad`; `artifacts/p13/lab-b1.log`): all ok
      on 3.2.25; on 3.4.6 all ok except one `TestLiveReloadContinuity`
      run (plaintext, unrelated to TLS) with one per-request anomaly on
      node a (two requests on the same worker both read count 32, during
      the "repeated" reloads; the parallel load showed as the test
      taking 21.6 s instead of about 5.7 s, with 123 requests instead of
      43); monitor 0 violations, totals equal. Three
      isolated reruns pass with 0 anomalies
      (`artifacts/p13/reload-rerun-3.4.6-<n>.log`). The daemon never
      writes input tables, so the stall is HAProxy-side, consistent with
      the phase 12 handover findings; not investigated further here.
- Review batch 2 (Fable F1–F2, codex C4–C6):
  - F1 (fixed): the example HAProxy comments rewrapped at 78 columns.
  - F2 (fixed): the reload-anomaly load description and the one-listener
    statement (with its source) corrected above.
  - C4 (fixed): `Load` requires each `cert_file` entry to have issued the
    one before it (`CheckSignatureFrom`, which also requires a CA);
    regression in `TestOwnChainExpiry` (an unrelated valid intermediate
    and a leaf in its place are refused at start).
  - C5 (fixed): the expiry timer is armed before SessionUp is queued and
    also closes the connection, so a session waiting for room in a full
    event queue still ends at expiry. Regression
    `TestTLSExpiryWhileQueueFull` (closed 1 ms after expiry; with the
    old placement still open 1 s after it). Plaintext sessions have no
    expiry and are unaffected.
  - C6 (fixed, test only): the live TLS tests keep the daemon's port
    bound (accepting and closing connections) from before the lab
    allocates its ports until the daemon binds it, and take it back
    after a daemon in a dial-only run stops.
  - Checks: `make check` pass (`artifacts/check-13-b2.log`); the TLS unit
    tests, `TestExampleConfigs`, `TestConfigValidates`, and all four
    `TestLiveTLS*` pass on both builds with the race detector
    (`artifacts/p13/tls-b2-<version>.log`).
- Review batch 3 (codex C7–C8):
  - C7 (fixed): the session's certificate expiry is checked against the
    current time when the hello is authorized (inbound, refused with
    504) and after the source's status (outbound), both before the slot
    is claimed and attributed to `ErrTLS`; the timer still covers expiry
    later. Regression `TestTLSExpiredBeforeHello` (certificate expiring
    between handshake and hello; with the check disabled the inbound
    case gets 200 and the outbound case comes up).
  - C8 (fixed): a CA file's PEM blocks may be separated only by
    whitespace; any other byte before or between blocks fails `Load`
    (pem.Decode would skip it). Regression cases in `TestLoad`.
  - Checks: `make check` pass (`artifacts/check-13-b3.log`); unit tests
    of `internal/peertls`, `internal/sources`, `internal/config` with
    `-race` pass; all four `TestLiveTLS*` pass on both builds
    (`artifacts/p13/tls-b3-<version>.log`).
- Review batch 4 (Fable F3–F4): F3 (fixed) a CA file block that
  `pem.Decode` would skip as mangled (restarting at the next BEGIN line)
  now fails `Load` (regression case in `TestLoad`); F4 (fixed) a package
  comment rewrapped. Checks: `go test -race` of `internal/peertls` and
  `internal/sources` pass; `make check` pass (`artifacts/check-13-b4.log`).
- Closeout (orchestrator, 2026-10-08): independent review (Fable) clean
  after four fix batches; codex cross-model passes on the initial and
  final diffs, findings C1–C8 resolved (C1 documented as a stock-HAProxy
  limitation, the rest fixed). Decisions: CA-scoped verification on
  HAProxy's accepting side plus name-bound verification in htad is
  accepted as "verify identities in both directions" with the residual
  recorded above; certificate revocation stays out of scope. Final gates
  on the reviewed tree: full `make lab-test` at review state R4
  (`artifacts/lab-test-13-final.log`, both versions ok, exit 0); after
  the last two documentation-and-loader fixes, `make check`
  (`artifacts/check-13-b4.log`) and the four `TestLiveTLS*` tests on
  both versions (`artifacts/p13/tls-final-{3.4.6,3.2.25}.log`, ok).
- Remaining work / next action: none; phase 14 is next.
