# 19 — Staging shadow preparation

Status: complete (preparation only; no live trial performed)

Depends on: [18](18-load-qualification.md).

## One-turn outcome

A reviewable staging shadow configuration and observation/rollback procedure,
validated locally. This phase prepares a trial; it does not claim a live trial
or authorize production changes.

## Work

- Prepare a parallel one-category tracking table for staging, with locally owned
  inputs and separate aggregate output/readiness. Keep existing enforcement and
  replicated Guard/affinity state intact. Check tracking-slot availability in the
  actual integration before selecting another `track-sc` slot.
- Produce generic public configuration examples with synthetic hosts and keys.
  Private Ansible integration can be prepared separately when explicitly asked;
  the public project must remain independently reproducible.
- Add observation of current decisions versus proposed aggregate decisions,
  source completeness, publication delay, fallback, CPU/memory, and false-positive
  candidates. Limit key-level evidence to what the trial actually needs.
- Validate configuration and lab behavior with shadow decisions unable to reject
  traffic. Define certificate provisioning by references, never embedded secrets.
- Write preflight, start/stop, evidence collection, rollback, and trial-completion
  steps here. Propose an observation period spanning ordinary traffic and a busy
  period; a long-running observation is not hidden inside this implementation turn.
- Define the next decision: whether observed benefit and operational cost justify
  a separately approved enforcement trial and recalibration of existing thresholds.

## Acceptance

Preparation only. Each item below is proven locally on the public synthetic
example; the "Owner step" notes name what only the real staging integration
can show, which the runbook's preflight covers before any trial.

- [x] The prepared configuration validates against the chosen unmodified version.
      (Both pinned stock builds, 3.4.6 and 3.2.25. Owner step: preflight P1
      and P8 repeat `haproxy -c` with the staging binary and real files.)
- [x] Parallel tracking does not overwrite another sticky counter slot or change
      existing routing, Guard state, session affinity, or enforcement.
      (Proven for the synthetic integration. Owner step: the slot check
      against the actual integration, preflight P3, needs the private
      deployment repository and is not done here.)
- [x] Aggregate decisions can be observed but cannot deny live traffic in shadow mode.
- [x] Required metrics and comparison evidence answer whether aggregation changes
      useful abuse decisions rather than merely producing different numbers.
- [x] Rollback removes the shadow integration without relying on the aggregator.
- [x] The runbook identifies required access, target scope, stop conditions, and
      who authorizes the eventual staging trial.
- [x] Preparation results are clearly separated from unperformed live validation.

## Design

The shadow adds one parallel tracking category to each staging proxy and
records, per request, what the phase 10 enforcement would decide, without
acting on it. Everything it adds sits between `# >>> htad-shadow` and
`# <<< htad-shadow` markers; nothing outside them changes.

- **Example** (`examples/staging-shadow/`, synthetic, TEST-NET addresses,
  file references only): `haproxy-{a,b}.before.cfg` stand in for an existing
  staging configuration (a `peers cluster` section replicating a Guard
  verification table and a `stick on` affinity table between the proxies, and
  a local limiter of 100 requests per 10 s on `track-sc0`; Guard tracks
  `track-sc1`). `haproxy-{a,b}.shadow.cfg` are the same files plus two marked
  blocks. `htad.json` is the daemon's configuration for the shadow tables.
- **Tables** (names are parameters; none may exist already):
  `htad_shadow_in` (input: `http_req_cnt,http_req_rate(<period>)`, tracked
  only by the shadow), `htad_shadow_agg` and `htad_shadow_meta` (output and
  lease marker, `gpt(4)`, written only by htad, never tracked), all attached
  to a new `peers htad_shadow` section shared only with htad over mutual TLS
  (phase 13 layout). The existing tables, peers section, and limiter are
  untouched; the input is never replicated between proxies.
- **Slot** (parameter): `track-sc2`, read back as `sc_http_req_rate(2)`. It
  must be unused by the rest of the configuration and below
  `tune.stick-counters` (default 3). `scripts/shadow-slot-check.sh SLOT
  FILE...` lists every slot in use outside the shadow blocks (`track-scN`,
  `scN_*`, and the generic `sc_*(...)`/`sc-*(...)` forms, with the
  index-first forms read correctly) and fails if SLOT is taken or out of
  range; Lua, SPOE, and non-literal slots are printed for manual review.
- **Parameters that must match the existing limiter** so the comparison
  isolates aggregation: the key expression (`src,ipmask(32,64)` per the
  README scope), the period (example 10 s; the same value in
  `http_req_rate(...)` and `htad.json` `tables[].period`), and the limit
  (example 100, in both shadow ACLs). The insertion point is after the
  existing tracking and before the existing decisions, so the shadow counts
  the same requests the limiter counts, denied ones included.
- **Non-denying by construction**: the frontend block holds only `set-var`,
  one `track-sc2` into the shadow input, `acl` declarations, and one `log`
  line; the section block only the shadow peers section, its three tables,
  and a log profile. No deny, return, redirect, tarpit, routing, header, or
  status action exists in either block, and nothing outside the blocks
  refers to a shadow ACL, variable, or table. The proposed decision is the
  frozen phase 06 authority rule, exactly as `examples/two-node` enforces
  it, with each `deny` replaced by `set-var(...) str(deny)`.
- **Observation surface**: a dedicated `log` line with `profile
  htad_shadow` (HAProxy 3.1+ log profiles) on facility `local6`. The profile
  replaces the request log format only for that logger, so the existing log
  lines are unchanged and each request also yields one record:
  `htad-shadow v=1 node= ts= status= term= auth=aggregate|local local_rate=
  agg_rate= local=deny|- agg=deny|- key=`. The key is recorded only when a
  proposed rule would deny; `-` means not evaluated or no entry.
  `scripts/shadow-summary.sh` turns records into the comparison evidence
  (see "Evidence").
- **Rollback**: delete the marked blocks (or restore the before file) and
  reload. It needs no aggregator: the blocks are self-contained, and the
  existing configuration never reads a shadow table. Order with htad is free.

## Decisions

- Separate peers section, not the existing one: the existing section
  replicates between proxies, which would mix the per-proxy contributions the
  aggregator must keep separate (README "Data flow and ownership").
- Declaration order for U1 ([12](12-reload-continuity.md)): the shadow
  tables are declared after every existing peers-attached table. On a reload
  HAProxy 3.x hands over only the section whose table is declared first
  (empirical rule, guarded by `TestLiveReloadPeersSections`), so the existing
  Guard/affinity state keeps its handover and the shadow input starts empty;
  htad reports lost history and the shadow records `auth=local` for about two
  periods after each reload of any proxy. That cost is part of the evidence,
  not a defect to hide. With a 2-proxy cluster section the remote peer
  can also re-teach the existing tables after HAProxy's resync timeout (not
  measured here); the order rule protects single-proxy and
  simultaneous reloads.
- Log profile instead of `do-log` or changing the existing format: `do-log`
  would emit an extra line on every existing logger, and changing
  `log-format` would change what existing consumers parse. Per-request
  records are needed to compare decisions on the same requests; key exposure
  is limited to proposed denials.
- Same limit, period, and key as the existing limiter: the proposed local
  rule must then agree with the current decisions exactly (the summary's
  disagreement counters are a calibration check), so every changed decision
  is attributable to aggregation.
- Table sizes 100k, below htad's default `max_source_entries` (131072), so a
  full shadow input cannot trip the capacity fallback.
- Slot 2 in the example because the synthetic integration uses 0 and 1; the
  real slot is chosen only after preflight P3. If no slot below
  `tune.stick-counters` is free, raising it is a global change with a
  per-request memory and CPU cost (HAProxy documents 16 bytes per
  connection and per request per slot) and needs its own approval.
- The ordinary phase 10 example stays the enforcement reference; the shadow
  test fails if the shadow's rule drifts from it.

## Runbook (for the later, separately requested staging trial)

Nothing below has been run against staging. Commands assume the example's
names; substitute the parameters chosen in P2.

### Authorization, scope, and access

- **Who authorizes**: the project owner (owner of this repository and the
  staging environment) explicitly requests the staging trial and records
  the target scope in "Later live trial record" before preflight. This
  phase does not authorize it. An enforcement trial or any threshold change
  is a separate, later approval (see "Next decision").
- **Target scope**: staging only; every staging proxy serving the frontend
  under trial is a required source (a partial roster gives no authority,
  only local records); one category (`http_req_rate` per key); one htad
  host. No production proxy, no other frontend, no enforcement.
- **Required access**: the owner's private deployment repository (rendered
  in check/diff mode, then applied); shell with sudo on each staging proxy
  (configuration reload, the HAProxy runtime socket at operator level or
  above for `show`, the local6 log file); the htad host (binary, config,
  systemd unit, loopback diagnostics); the owner's secret manager to issue
  and store the shadow certificates, referenced by path only; a network
  change opening TCP 10200 between each proxy and the htad host in both
  directions; read access to existing HAProxy and host monitoring.

### Preflight (all must pass before applying anything)

- P0 Scope and authorization recorded (proxies, htad host, dates, people).
- P1 `haproxy -vv` on every proxy. The shadow was exercised in the lab on
  stock 3.4.6 and 3.2.25 only (no support claim, see
  [17](17-compatibility-ci.md)); log profiles need 3.1 or later. Any other
  version was not exercised: record it and still require P8.
- P2 From the real configuration, fix the parameters: the existing
  limiter's key expression, period, and threshold (shadow key, period,
  limit, and `htad.json` period); the insertion point (after the existing
  `track-sc` rules, before the first deciding rule); each proxy's
  `localpeer` name (htad source names, and the `node=` value in that
  proxy's `log-profile` format, which is per proxy); table, ACL, and variable names that
  do not exist yet (`grep -nE 'htad_shadow|hs_' <files>` prints nothing).
- P3 Slot check on every file HAProxy loads, for the chosen slot:
  `scripts/shadow-slot-check.sh 2 /etc/haproxy/*.cfg` (list each `-f`
  file and every file in a configuration directory). It must print
  `ok: slot 2 is free`; resolve every `review:` line by reading it (Lua
  `sc_*`/`track` use, SPOE, non-literal slots). If slot 2 is taken, choose
  another free slot below `tune.stick-counters` and change `track-sc2` and
  `sc_http_req_rate(2)` together.
- P4 Declaration order: every existing peers-attached `stick-table` is
  declared before the first `htad_shadow` table in the rendered file.
- P5 Certificates (phase 13 layout, references only): one CA issues htad's
  certificate (`htad.staging.example`-style name); each proxy has its own CA
  and a certificate for its identity with TLS server and client extended
  key usages. Proxy files: `peer.pem` (certificate and key), `trust.pem`
  (htad's CA and the proxy's own CA, nothing else). htad: certificate, key,
  and a bundle of every proxy CA. Install from the secret manager with mode
  0600 owned by the service user; never commit them.
- P6 Network: on each proxy and on the htad host, `ss -ltn '( sport =
  :10200 )'` prints no listener (the port is free for the new peers bind
  and htad); then, once listeners exist, from the htad host `nc -vz <proxy>
  10200` and from each proxy `nc -vz <htad> 10200`.
- P7 Logging: route facility local6 to a dedicated file with rotation and a
  size budget (record volume is one line of about 200 bytes per request);
  confirm rsyslog/journald rate limits will not drop the existing logs.
  Check that the frontend does not suppress logs (`grep -nE
  'dontlog|logasap|log-steps|log-format|set-log-level|no log' <files>`;
  `logasap` or a `log-steps` setting changes when, and how often, a
  record is written); suppressed requests
  have no record either.
- P8 Render in the deployment repository in check/diff mode. The diff must
  consist of the two marked blocks only (compare the rendered file with the
  current one after deleting the blocks; `diff` must be empty). Run
  `haproxy -c -f <rendered files>` with the staging binary and the
  installed certificate files. `-c` does not bind sockets, so it does not
  detect a port conflict; P6's `ss` check covers that.
- P9 Baseline, kept with the evidence: on each proxy `show info` (note
  `Idle_pct`, `CurrConns`), `show table` headers (size and used for every
  existing table), `show peers` (existing section connected), `show pools`
  (memory by pool), process RSS; from existing monitoring the request rate,
  latency percentiles, and 429 rate for the previous comparable week.
- P10 htad: `htad -config /etc/htad/htad.json` exits 1 with the field name
  on any configuration or credential error; run it under the service
  manager with `-log-format json`.

### Start

1. Start htad first. It changes nothing on the proxies; `/status` shows
   every source `no_session` until the proxies have the shadow section.
2. Canary: apply the shadow configuration to one proxy and reload it
   (reload, never restart: a reload whose new process cannot bind is
   refused and the old process keeps serving, while a failed restart
   leaves the proxy down).
   Within a minute check: `show peers` lists `htad_shadow` connected to
   htad and the existing section unchanged; existing table `used` counts
   match the baseline trend (not reset); the local6 file receives one
   record per request with `auth=local` (the roster is incomplete); the
   existing logs and 429 rate are unchanged. Hold the canary at least one
   hour.
3. Apply to each remaining proxy one at a time with the same checks.
4. Once every source is connected, `/readyz` returns 200 and records turn
   `auth=aggregate` for keys with published entries.

### Evidence collection

- Shadow records: the local6 file of each proxy. Daily, and at the end:
  `scripts/shadow-summary.sh <files of every proxy>` (combine all proxies
  so a key's nodes are listed). Set `CURRENT_DENY_STATUS` if the existing
  limiter does not answer 429.
- htad every 60 s (a curl loop on the htad host or the existing scraper):
  `/status` and `/metrics`, for source completeness
  (`htad_roster_ready`, per-source reason), publication lag
  (`publication_lag_ms`, `htad_destination_publication_lag_seconds`),
  authority and lease, queues, and htad CPU and memory (`htad_process_*`).
  Runbook for reading them: [15](15-observability.md).
- HAProxy every 5 minutes on each proxy: `show info` (`Idle_pct`), `show
  table` headers (shadow and existing tables), `show peers`; `show pools`
  daily. Existing monitoring for request latency and status rates.
- An event log of every reload, deploy, restart, and incident with times,
  to explain `auth=local` windows.

What the evidence must answer (the comparison, not raw numbers):

| Question                         | Evidence                                                                                                                                                                                                                         |
| -------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Does aggregation change outcomes | `changed decisions (admitted now)`: requests the aggregate rule would deny that the current limiter admitted, and their keys; keys seen on two or more proxies with every local rate below the limit are the distributed pattern |
| Are the changes useful           | Per changed-decision key, the operator's classification (abusive, legitimate such as monitoring, NAT or corporate egress, partner, crawler); legitimate ones are the false-positive candidates                                   |
| Is the comparison sound          | `proposed local rule denies ... but current admitted` and `current denied, local rule did not` stay 0; otherwise P2's parameters do not match the limiter                                                                        |
| How often is it authoritative    | Share of evaluated records `under aggregate authority`, authority/roster history, and the causes of local windows (reloads under U1, restarts, partitions)                                                                       |
| How timely                       | `publication_lag` distribution against the 250 ms p99 target (measured only on loopback in [18](18-load-qualification.md))                                                                                                       |
| What it costs                    | HAProxy `Idle_pct` and memory against the P9 baseline at comparable traffic; htad CPU and RSS; operator time and incidents                                                                                                       |

Data handling: records carry a client key only for a proposed denial, and
the summary lists only changed-decision keys. Keep raw records and key
lists in the owner's private storage; only counts and classifications go
into this file. Delete raw records at trial completion unless the owner
decides otherwise.

### Stop conditions (stop observing and roll back, then record why)

- Any traffic effect attributable to the shadow: a proxy-side denial
  (record `status=429`, `term=P...`) with `local=-`, a change in existing
  status rates, or latency regression beyond the owner's agreed threshold.
- Existing replicated state disturbed: Guard or affinity `used` counts
  reset after a reload, or the existing peers section not connected.
- HAProxy CPU or memory beyond the agreed budget over baseline (propose: 5
  percentage points of `Idle_pct` at comparable traffic, or shadow tables
  above their size budget).
- Logging pressure: dropped or delayed existing log lines.
- The owner asks, or a staging incident needs the configuration simplified.

htad itself failing is not a traffic risk (every record turns
`auth=local`); stop or restart it as the [15](15-observability.md) runbook
says, and note the window. It invalidates evidence only for that window.

### Rollback (does not need htad)

1. On each proxy, deploy the configuration without the marked blocks (the
   previous rendered file, or the same file with the blocks deleted) and
   reload. This works with htad running, stopped, or unreachable; the order
   relative to stopping htad does not matter.
2. Verify: `show table` lists no `htad_shadow_*` table; `show peers` lists
   only the existing section(s); existing `used` counts continue their
   trend; no new local6 records; existing logs and 429 rate unchanged.
3. Stop htad (SIGTERM; it revokes authority, which nothing enforces in
   shadow mode).
4. Remove the shadow certificates from the proxies and htad host, revoke
   them in the CA, close TCP 10200, and archive or delete the local6 files
   per the data handling above.

### Trial completion

1. At the end of the observation period, collect the final summaries,
   htad and HAProxy snapshots, and the event log.
2. Roll back (above) unless the owner decides to keep observing.
3. Record in "Later live trial record": scope, dates, versions, preflight
   results, the evidence table answers, the false-positive review, and the
   decision below. Tick a trial box only with that evidence.

### Observation period (proposal)

At least seven consecutive days after the canary hour, so that weekday,
night, and weekend traffic are all included, and spanning the busiest
period staging normally sees (a scheduled load test, release, or the
weekly peak in its traffic history). Include at least one ordinary reload
of each proxy, to measure the U1 local window. Extend to fourteen days if no
busy period occurred, if aggregate authority covered less than 95% of
evaluated requests for reasons other than planned reloads, or if fewer than
a handful of changed-decision keys were seen to classify. Staging traffic
may contain little real abuse; a quiet result is evidence about cost, not
proof of no benefit.

## Next decision

After the trial the owner decides, from the evidence table: continue
observing (more time or a busier period), adjust (parameters, slot, period,
limit, or authority coverage issues), or stop. If the changed decisions
are predominantly useful (abusive distributed keys local limits missed)
and the false-positive candidates and operational cost are acceptable, the
next step is a separately approved staging enforcement trial: replace the
shadow's two `str(deny)` records with the phase 10 deny rules, keeping the
local limit, and recalibrate existing thresholds only with that approval.
If changed decisions are rare, mostly false positives, or the cost or the
U1 reload windows are unacceptable, stop and record why. Nothing here is a
release, support claim ([17](17-compatibility-ci.md)), or production
qualification.

## Stop and handoff

Do not deploy, publish a release, or start production enforcement as part of this
phase. A later explicitly requested staging trial can execute this runbook and
record its evidence in this file. Completing preparation does not complete that
trial; keep separate trial checkboxes below and do not use them as a release
claim until measured evidence exists.

## Later live trial record

- [ ] Staging trial explicitly requested and its target scope recorded.
- [ ] Check mode/preflight passed before application in the deployment repository.
- [ ] Shadow observation completed and evidence collected.
- [ ] Decision differences and potential false positives reviewed.
- [ ] Continue/adjust/stop decision and any enforcement authorization recorded.

## Execution record

Preparation (this phase; local only):

- Commands and versions (2026-10-09, Debian 13 amd64, 8 cores): Go
  `go1.27.2` (repo-pinned); stock HAProxy `3.4.6-56332c5` (SHA-256
  `81df335a…`) and `3.2.25-70469d3` (`5f89a725…`) from phase 01's `make
  haproxy` (not rebuilt).
  - `make check`: pass on the final tree (`artifacts/orch/19/check-3.log`).
  - `make lab-test` (both versions, race detector): pass, every package ok,
    exit 0 (`artifacts/orch/19/lab-test-1.log`). Skips are the baseline's
    (helpers, opt-in load and teach reproductions, `TestLiveReloadSharedClock`
    on 3.2.25). The new tests add about 2 s per build.
  - Repeat runs: `TestStagingShadowExample` and `TestLiveStagingShadow`, 8
    runs per build under `-race`, all pass
    (`artifacts/orch/19/shadow-repeat.log`).
- New files: `examples/staging-shadow/` (`haproxy-{a,b}.before.cfg`,
  `haproxy-{a,b}.shadow.cfg`, `htad.json`), `scripts/shadow-slot-check.sh`,
  `scripts/shadow-summary.sh`, `internal/lab/shadow_example_test.go`,
  `cmd/htad/live_shadow_test.go`. No daemon code changed.
- Acceptance evidence (local, synthetic integration):
  - Validates on the chosen unmodified versions: `TestStagingShadowExample`
    runs `haproxy -c -V` with `zero-warning` on all four HAProxy files
    (before and shadow, both proxies) with disposable credentials for the
    example's names, on 3.4.6 and 3.2.25: "Configuration file is valid"
    each time. `htad.json` loads through `config.Load` as a mutual TLS
    configuration with a loopback diagnostics listener.
  - No other slot, routing, Guard, affinity, or enforcement change:
    statically, each shadow file minus its marked blocks equals its before
    file byte for byte; nothing outside the blocks names a shadow table,
    ACL, variable, slot, or the local6 logger;
    `scripts/shadow-slot-check.sh 2` passes on the before and shadow files
    (slots 0 and 1 in use, `tune.stick-counters` 3 by default); every
    existing peers-attached table is declared before the shadow's (U1
    order). Live (`TestLiveStagingShadow`, both proxies with the shadow
    and the real daemon over mutual TLS): the existing limiter still
    denies at its threshold (from the 40th / 45th request of a burst that
    took the key's local rate to 100, 3.4.6 / 3.2.25) with the same statuses; a Guard verification
    made on proxy a admits the client on proxy b (403 challenge before,
    200 from the application after, through `peers cluster`); an affinity
    entry made on a is in b's table before b sees the client, and b routes
    the client to a's server 4 of 4 times; each request produced exactly
    one existing log line, with no shadow field in it.
  - Observable but cannot deny: statically, the frontend block holds only
    `set-var` and `acl` lines whose sample expressions chain only the
    read-only fetches and converters the shadow uses (no `*_inc_*`,
    `*_clr_*`, `set_gpt`, or `lua.*`), one `track-sc2` into
    `htad_shadow_in`, and one `log` line on `local6`
    (`TestShadowAllowlistRejects` holds the refused forms), exactly one of
    each of those two; the log profile's format may read only shadow
    variables besides the `%Ts`, `%ST`, and `%tsc` tags (a `%[...]`
    expression in a log format runs per request); the shadow peers
    section holds exactly this proxy and htad, and the section block only the shadow peers section, its three
    tables, and the log profile (an injected `http-request deny` in the
    block fails the test); the recorded rules equal the frozen phase 06
    rule of `examples/two-node` with each deny replaced by a recorded
    `str(deny)`. Live: requests from one client alternated between both
    proxies until both read an aggregate of at least 100 while each local
    rate stayed at most 60, then 5 more on each: every distributed request
    was answered 200, and in one `make lab-test` run 9–10 / 5 per proxy
    (3.4.6 / 3.2.25, `artifacts/orch/19/lab-test-1.log`; the reviewer's
    runs: 9–10 / 7) were recorded `agg=deny` under
    `auth=aggregate` (aggregate 113–119 / 102 at the last one, local rate
    60 / 55), including all of the last 5 on each proxy. With htad stopped, records
    turn `auth=local agg=-` and requests are still answered 200.
  - Evidence answers the question: records carry the authority, the
    published and local rates, and each proposed rule's decision beside
    the current status; `scripts/shadow-summary.sh` on the live run's logs
    (one `make lab-test` run, 3.4.6 / 3.2.25: 182 / 177 records; other
    runs 182–192, with the same zero disagreements and one key) reported 6 / 6
    current denials, 6 / 6 proposed local denials with 0 disagreements in
    either direction, 64 / 60 aggregate denials of which 58 / 54 changed
    decisions (admitted now), and exactly one changed-decision key, the
    distributed client, seen on nodes a and b (max aggregate 156 / 149,
    max local 99). A key appears in
    records only for a proposed denial (checked on every record). The
    runbook's evidence table maps each question to these counts and to
    htad and HAProxy metrics.
  - Rollback without the aggregator: the before files are the complete
    rollback (byte-for-byte check above) and pass `haproxy -c` on both
    builds; nothing outside the blocks reads a shadow table, so the
    remaining configuration does not depend on htad; the live test shows
    the shadow itself is inert with htad stopped. Not exercised: a live
    reload from the shadow to the before configuration (the U1 handover
    on that reload keeps the existing section by the declaration order;
    covered by phase 12's `TestLiveReloadPeersSections` rule, not by a new
    test).
  - Runbook: "Authorization, scope, and access", "Stop conditions", and
    the rest of the runbook above.
  - Separation: the runbook is marked as not run; the "Later live trial
    record" boxes are unticked; this record covers local preparation only.
- Limitations: a synthetic integration stands in for the real one; the
  slot check, insertion point, parameters, versions, certificates,
  logging route, and resource budgets of the real staging configuration
  are owner preflight steps (P1–P9), not done here. The live test runs on
  loopback with a 10 s period and one key; it does not measure HAProxy CPU
  or memory cost. The U1 order rule is empirical. Phase 18's latency
  results are loopback measurements with thin margins, not staging
  figures. No support claim (phase 17).

Live trial: not requested or performed.

- Closeout (orchestrator, 2026-10-09): independent review (Fable)
  clean after two fix batches (F1: the static allowlist was looser than
  its claim on set-var, acl, and log-profile format surfaces, now parsed
  and mutation-tested; F2: a port-conflict preflight step; S1–S7). Final
  gates on the reviewed tree: `make check`
  (`artifacts/orch/19/check-fix2.log`), full `make lab-test` on both
  versions, exit 0 (`artifacts/lab-test-19-final.log`). Not exercised,
  recorded as such: a live reload from the shadow configuration back to
  the before file; the shadow's HAProxy CPU and memory cost.
- Remaining work / next action: owner steps only. Run preflight P1 to
  P3 against the real staging configuration (binary, matching limiter
  parameters, slot availability via `scripts/shadow-slot-check.sh`) and
  record them under the Later live trial record; then, only if the
  owner explicitly requests it, the staging trial following the runbook.
  Optional: pin the `key=` format field statically so "key only on a
  proposed denial" does not rely solely on the live test.
