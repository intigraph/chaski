# chaski

A post-commit and time-driven **reactor** for a [quipu](https://github.com/scbrown/quipu)
knowledge graph.

In the Inca empire, chaski were the relay runners who carried quipus between
stations. This one carries what the graph learned to the people and systems who
need to act on it.

## Stack overview

## What it does

quipu records facts. chaski watches for facts that call for action, and acts:

- **Event rules** fire when a write changes something that matters. For example,
  "a credential was verified and is now dead". chaski follows quipu's durable
  event feed (`GET /events` with a committed consumer offset), so a restart
  resumes exactly where it stopped.
- **Schedule rules** fire when time makes something true. For example, "a
  credential expires within 14 days". quipu has no timers of its own; chaski is
  the scheduler.

Rules are data. Each rule is a SPARQL `SELECT ?focus` whose result is the set of
nodes the rule is firing for **right now**. A node leaving the set resolves the
alert, so alerts resolve on their own.

## Design constraints

- **Public API only.** chaski never reads quipu's storage. A reactor that reads
  a store's internals dies the day the store changes.
- **Liveness is measured by output, not process.** A canary rule must fire every
  cycle. A chaski that is running but not evaluating alerts on itself.
- **Unknown is not "all clear".** A query that times out is counted as
  `unknown`, never as "not firing".
- **Writes are transitions only.** Steady state writes nothing to the graph.
- **Emission reuses Prometheus and Alertmanager.** chaski exports metrics; it
  does not invent notification plumbing.

## Status

Committed-change stream progress is exported as three scalar metrics:
`chaski_changes_stream_events_received_total` counts received SSE pages,
including refused or replayed deliveries; it does not prove processing.
`chaski_changes_cursor_offset` reports the last committed **transaction ID**,
not the legacy `/events` offset, and is `-1` until a commit is observed.
`chaski_changes_poll_fallback_events_total` counts records admitted through
polling, including startup catch-up for an existing cursor. The initial
tail bootstrap discards records and adds nothing to that counter.
Scrapes read in-memory values without touching SQLite or querying the server.
Counters reset on restart. Compare two scrapes from the same process: received
pages plus an advancing committed cursor and no additional poll records prove
stream progress. One INFO line per process names the first committed stream
transaction; later transactions use counters rather than per-page log traffic.

Stage 1: a read-only skeleton, with the event tail, schedule rules, metrics and
the canary. No writes and no pages yet.

Stage 2 (in progress): **emitters** (`emitter.py`). An emitter runs an external
verdict adapter on a schedule and turns its answers into transition events. A
first sighting is a baseline, "unknown" keeps the last verdict, and only a
known blocked-to-unblocked transition emits. Verdict and outbox commit in one
transaction. Delivery is at least once to a receiver that deduplicates on the
adapter's deterministic event id. Configure with `--emitters emitters.yaml`:

Scheduled adapters normally return a JSON list representing the complete
inventory. A partial observation may instead return
`{"records": [...], "scope": ["item-a", "item-b"]}` (at most 10,000 records and
unique scope keys). The existing partial-scope observation path updates only
those keys; absence outside the scope is UNKNOWN. An empty partial scope never
clears an earlier verdict. Conclusive records can still emit, while the runner
counts the tick as UNKNOWN and does not advance whole-inventory success time.
Malformed envelopes and records outside their scope refuse atomically. Existing
JSON-list adapters retain their full-inventory behavior.

```yaml
emitters:
  - label: workitem-unblocked
    command: [python3, /path/to/blocked_by.py]
    schedule: PT15M
    owner: someone
    event: unblocked
    sink: {jsonl: /var/lib/chaski/unblocked.jsonl}
```

## License

Apache-2.0. See [LICENSE](https://github.com/intigraph/chaski/blob/main/LICENSE).

### Incremental verdict adapters

An emitter can set `trigger: changes` and `schedule: PT24H`. The schedule then
means catalogue reconciliation, not a full verdict scan. The adapter must support
`--describe` (local subscription metadata) and `--changes` (JSON on stdin). Existing
scheduled adapters remain supported.

The version-1 protocol describes `attributes`, `types` and trusted `graphs`.
A request contains `now` plus one of:

- `discover: true`: return `items`, the complete catalogue of candidate keys.
- `route: [...]`: return `items` affected by the supplied fact changes. Retracted
  links carry `old_value`; adapters must include their former owners.
- `items: [...]`: return `scope`, `records` and `next_checks` (one future Unix
  deadline or null per record). Missing keys inside scope become untracked;
  keys outside scope retain their verdict. UNKNOWN preserves the last verdict.

Every response includes `version: 1`. The first discovery starts after a durable
feed-tail checkpoint; subsequent changes cannot fall through the bootstrap gap.
Chaski polls `/changes` with `old_and_new_values` at the existing 60-second floor,
committing the cursor and matching inbox records together. Routing atomically
moves inbox records into a persistent key queue. Two changed subjects and two
ready keys are processed per tick, with changed keys ahead of reconciliation.
Verdicts, future deadlines and transition outbox records commit together. A
failed operation leaves its work for retry, and restart does not repeat discovery.
The existing idempotent receiver and global write budget still govern delivery.

`chaski_changes_lag_transactions`, `chaski_changes_errors_total` and per-emitter
`changes_pending`, `deadlines`, `next_due_timestamp_seconds` expose feed and queue
health. The existing event lag/error signals also include the change feed. Idle
adapters make no queries until a matching change, deadline or reconciliation.

The change lag is the newest observed Quipu watermark minus the durable cursor. A
stream that delivers no page observes no watermark, so Chaski then reads the head
once a minute, failed reads included, as one request from the global budget when
that is enabled. A scrape never reads Quipu. When the last observation is older
than five minutes (three poll intervals, if longer, when polling), the lag is
UNKNOWN: `chaski_changes_lag_known` is 0, `chaski_changes_lag_transactions` is
absent, and `chaski_events_lag` is -1 unless events alone are behind.
`chaski_changes_head_unknown_total` counts head samples without a usable watermark.
Alert on `chaski_changes_lag_known == 0` as well as on the lag.

Catch-up is bounded to ten pages of 100 transactions per poll; sustained overload
is visible as lag rather than silently dropping work. Latency includes queueing
and adapter runtime; a large dependency fan-out can take multiple ticks.

Adapter state uses additive SQLite tables in the existing emitter database.
The first startup with the inbox frontier builds an additional index and
backfills entity minima and pending counts from retained records in one
transaction. Allow time and disk space for this migration on a large inbox;
failure rolls it back without changing inbox records or the cursor. Later
startups reuse the projection. SQLite triggers maintain it with normal inbox
inserts and acknowledgements, including when rolling back to an older binary.
Routing selects the two oldest entities by their minimum transaction and
minimum sequence, then supplies all retained changes for those entities. The
selection avoids scanning unrelated entities; a single large entity group can
still produce a large adapter request.
Rollback to a scheduled adapter preserves verdicts and delivered-event identities;
keep that database, and restore the previous code and emitter configuration.

### Authenticated external event sources

An authenticated webhook or local event source can queue an explicit event into
Chaski's existing emitter outbox with `external_event.py`. Authentication belongs
to that source; this local CLI exposes no network listener. Configure an external
emitter with `baseline_emits: true` so the first published event is delivered:

```yaml
emitters:
  - label: release-pin
    trigger: external
    schedule: PT24H # metadata only; no periodic verdict adapter is invoked
    owner: kit
    event: release.published
    from: ABSENT
    to: PUBLISHED
    baseline_emits: true
    sink: {jsonl: /var/lib/example/releases.jsonl}
```

```sh
printf '%s\n' '{"event_id":"repo-kit-1","type":"release.published","payload":{"tag":"v1.2.3"}}' |
  python external_event.py --emitters emitters.yaml --label release-pin --state emitter.db
```

Use the same emitter database and configuration as the running Chaski instance.
The existing runner delivers pending events on its next tick without running a
verdict adapter or scanning remote data. Existing graph, command, alert, retry,
write-budget and receiver-deduplication contracts remain in force. A command
receiver must return nonzero while held or on failed proof: exit zero is its
receipt and acknowledges delivery.

The receipt contains the original source ID only after a synchronous transaction
proves the exact outbox payload. A lost receipt may be retried with identical
bytes; restart and redelivery do not queue a second firing. Changed payload under
an existing source ID refuses. The outbox ID and graph focus use a hash scoped to
the emitter, so arbitrary source identifiers cannot become graph syntax and two
emitters can consume the same source event independently. Graph reaction metadata
records an event trigger for this mode. No webhook or installer is activated by
adding the source code.

### Kind-specific review signals

Verdict adapters may include a bounded `work_kind` token. The emitter freezes it
in the outbox with the event identity, so a retry cannot reclassify an event.
The Alertmanager sink accepts an optional `kind_overrides` map in deployment
configuration. Each exact kind may override only `severity` and `alertname`;
other labels and adapter-supplied severity are ignored. Missing and unknown kinds
retain the emitter's default policy. For example, a deployment can route
`DreamCycle` and `DreamLane` as informational signals while directives remain
warnings. Changing this map is a routing-policy change requiring review.

### Committed transaction stream

Incremental emitters use the read-only `/changes/stream` SSE endpoint by default.
`--changes-stream` remains accepted; `--no-changes-stream` explicitly selects the
legacy polling path for rollback. Stream startup resumes the existing durable
SQLite cursor without a preliminary `GET /changes`. Missing custody refuses to
start: it does not invent a cursor or skip history to the current tail. A new
installation needs a separately reviewed bootstrap before starting the stream.
Changing transport never resets an existing inbox or cursor. Transaction IDs
are local durable change cursors; they are not `/events/commit` event offsets.
An integer cursor alone is insufficient: startup also requires an immutable
`store_id`/`log_epoch` binding in that same inbox database. At a separately
reviewed stopped-consumer boundary, provide a protected JSON file with exactly
those two independently verified nonempty strings, and invoke the existing
command with `--bind-change-source identity.json --expected-change-cursor N`.
Use the normal `--state` and `--emitter-db` paths. This local transition holds
both consumer leases; it reads no rules or network, requires the exact current
cursor, and changes neither cursor nor pending inbox. Repeating the same binding
is idempotent; replacing it is refused. Normal startup never creates a binding.
Each delivered transaction must match both values before inbox or cursor changes
commit. Missing identity, a replaced store or a new epoch refuses admission;
restoring transport is not authority to adopt a new source. This source change
does not execute the transition on an installed consumer.

#### A record too large for the stream

Quipu splits a large transaction into parts, and Chaski reads those normally. It
cannot split one single record that is larger than a frame (1 MiB). It then answers
`quipu.changes.tx_too_large` and leaves the cursor where it is, so a reconnect gets
the same answer. Chaski stops the stream, logs one error with the transaction, and
sets `chaski_changes_stream_refused_transaction` to it. `chaski_changes_lag_known`
becomes 0. No change after the cursor is applied, and nothing is skipped.

Alert on `chaski_changes_stream_refused_transaction > 0`. To recover, the operator of
the consumer restarts it with `--no-changes-stream`: the polling path has no frame
limit. When `chaski_changes_cursor_offset` is at or after that transaction, restart
with the stream. Keep the same `--state` and `--emitter-db` paths both times.

#### Create an absent change-driven inbox

A new change-driven consumer has no inbox, and stream startup, `--once` and
`--bind-change-source` all refuse to create one. Run the init-only mode once,
with the normal `--quipu`, `--rules`, `--state` and `--emitter-db` arguments:

```
chaski ... --init-change-inbox [--change-source identity.json]
```

The command holds both consumer leases. It refuses an inbox that already holds
any state; there is no re-initialization or reset. A zero-length file counts as
absent, because acquiring the lease creates one. It reads the committed head
from one tail request (`GET /changes?since=<max>&limit=1`), so no history is
replayed. In one SQLite transaction it creates the schema and sets the cursor
to that head. It reads no rules, evaluates nothing and writes no inbox, outbox
or delivery rows. With `--change-source` it also stores that binding in the
same transaction. A head response that names a different source is refused.

Exit 0 prints `{"status":"INITIALIZED","cursor":N}`. Refusals exit 2 with a
JSON reason: `inbox_exists`, `lease_unavailable`, `head_unavailable`,
`head_invalid`, `identity_invalid` or `init_failed`. A refusal leaves the
inbox absent and the command can be retried. Without `--change-source`, bind
next with `--bind-change-source identity.json --expected-change-cursor N`.
Then `--check-change-source` reports `READY`.

#### Check an upgrade before changing the active release

Run the staged candidate's `--check-change-source identity.json` mode before
changing the active release link or restarting the serving consumer. Pass the
usual `--quipu`, `--rules`, `--state` and `--emitter-db` arguments. This mode
does not read rules, contact a server, acquire consumer leases or initialize
storage. It opens the existing inbox read-only and checks its cursor and source
binding in one SQLite read transaction. It can therefore run while the old
consumer continues to hold both leases.

Exit 0 and `{"status":"READY","cursor":N,"binding_matches":true}` mean
the stored binding matches the supplied file at that snapshot. They do not
authenticate the file's origin, verify the server's current identity, authorize
a transition or prove downstream delivery. Refusals exit 2 with a bounded JSON
reason, including `source_unbound`, `source_mismatch` or `cursor_invalid`.
An upgrade must stop before changing the active link when this check refuses;
it must leave the old consumer serving. Do not make normal deployment bind an
unbound source automatically.

For an unbound predecessor, the separately reviewed maintenance sequence is:

1. Qualify the candidate and the existing transition command against a fixture
   produced by the predecessor, including pending inbox/outbox/deadline rows.
   Rehearse candidate startup and return to the old release while retaining all
   state. Merely importing the candidate does not exercise this precondition.
2. Independently verify the exact source store and log epoch through the
   authenticated reader route. Protect the two-field identity file and retain
   its provenance in the admission packet. Do not infer identity from a URL,
   a transaction number or an empty response.
3. At the admitted stopped-consumer boundary, confirm the primary has ended
   and read the exact existing durable SQLite cursor. Invoke the staged,
   reviewed candidate with `--bind-change-source identity.json` and
   `--expected-change-cursor N`, using the normal state and inbox paths. The
   command holds both leases and refuses a changed cursor, a different existing
   binding or a missing inbox. Do not delete, replay or bootstrap the inbox.
4. Run the read-only check again and compare retained state with the before
   snapshot. End the maintenance boundary by restoring the previously serving
   consumer. Subsequent candidate adoption needs its own normal admission and
   preflight; an earlier READY snapshot is not a later deployment authority.

Rollback restores the predecessor's complete runtime manifest and pin together.
Retain the source binding as well as the cursor and queues; rollback is not
permission to remove or replace a binding. A store or epoch mismatch needs a
new reviewed disposition. No command in this section grants live maintenance
authority or bypasses the deployment window and reservation gates.

The reader queues one complete frame and waits for the reactor thread to commit
both routed inbox records and the cursor before accepting another. The reactor drains up to64 pages in a50ms burst
(budget checked between commits), then gives adapters/deadlines their turn.
New delivery wakes the reactor instead of waiting for its five-second idle
sleep; only one frame stays queued. Disconnects,
invalid frames and failed local commits retain the last applied cursor and
reconnect with 1–60 second backoff. A frame is bounded to 1 MiB; heartbeat
comments perform no graph read. The network thread never accesses SQLite.

Scheduled rules, incremental adapter deadlines and bounded catalogue
reconciliation retain their existing behavior. This flag does not move the
separate ROOT event-rule consumer to SSE. Closing a network reader can wait for
its bounded 45-second socket timeout. Source tests are not permission to enable
this flag, replay production history or claim natural scheduled acceptance.

The standard-library-only `change_frames` module is the canonical SSE and
multipart decoder. `frames(response, max_transaction_bytes=...)` permits a
consumer to lower the staging budget, never raise it. It yields only complete,
digest-verified transactions; callers close `StagedRecords` after durable local
custody. Consumers still validate their selected graph, source identity and
cursor before acknowledging. The decoder does not project RDF or advance state.

### Repeated command failures

`failure_family_adapter.py` consumes the `dp failure-families` JSON report and a directly typed Quipu `ConfigSetting` containing a single JSON description. Policy fields are `default_threshold`, `window_seconds`, `default_owner`, optional `family_thresholds` (hashed family ID to threshold), and `tool_owners` (tool name to crew owner). Invalid/missing/ambiguous policy or failed aggregation exits nonzero, leaving the emitter UNKNOWN. Ownership comes from this graph policy, with an explicit crew fallback; human recipients are refused.

Configure the emitter with `from: BELOW`, `to: ABOVE`, `resolve_recovery: true`, `generation_event_ids: true`, and `missing_is_from: true`. Keep `baseline_emits: false`: first sighting above threshold is a baseline, not an observed crossing. A complete successful rolling-window inventory can resolve absent families; partial observations and failed runs cannot. Unsupported program shapes are a separate disclosed measurement population, not silently attributed to a known family. Each actual crossing gets a generation-bound identity, stable across retries and restarts. Recovery refers to the original frozen firing labels and cannot overtake its receipt. The existing Alertmanager sink retains its finite TTL; scheduled delivery and producer-liveness monitoring are still deployment requirements. This adapter is not scheduled or enabled by the repository itself.

### Exclusive consumer custody

The `chaski.py` CLI takes non-blocking process-lifetime locks before loading
rules or reading its persistent cursor and emitter inbox. A second consumer
using those paths refuses loudly with exit code 2, including `--once`. Use
separate private state paths for an independent diagnostic invocation.

The inbox lock follows the database inode, so symbolic-link and hard-link
aliases do not admit a second owner. On Darwin, custody uses an inode-keyed
kernel lock in the real account home's private `.local/state/chaski/inode-leases`
directory, while retaining an open database descriptor. This avoids an exclusive
`flock` on the database conflicting with SQLite WAL locking. The real account
home is resolved independently of environment overrides, so changing `HOME` does
not split custody. Never unlink these inode lease files while consumers run.
Linux retains its direct database inode lock. The legacy cursor also has a stable
`.consumer-lease` sidecar beside its canonical path. Keep the sidecar in place;
unlinking or replacing a live lease or database can split ownership. Kernel
locks release on process exit, including crashes, and acquisition failures
release any earlier locks. These locks serialize cooperating CLI consumers;
they do not exclude arbitrary privileged tools or authorize stream activation.

Deployments must include `consumer_lease.py` with the matching `chaski.py` pin.

## Development

Python 3.11 or newer and [uv](https://docs.astral.sh/uv/) are required.
The distribution is named `chaski-reactor`; its commands are `chaski`,
`chaski-event` and `chaski-once`.

```sh
uv run --locked python -m pytest
uv run --locked ruff check .
uv build
```

An offline canary exercises the actual reaction engine with controlled query
answers. It fires, preserves its firing state on UNKNOWN, then resolves after a
successful empty answer. It does not connect to a graph or deliver notifications.
The receipt is separate from live consumer state:

```sh
uv run --locked chaski demo status
uv run --locked chaski demo run --focus example-canary
uv run --locked chaski demo status
```

CI builds the wheel and installs it into an isolated environment on Linux and
macOS. Its smoke check verifies module bytes against the wheel RECORD, checks
all console entry points, and reads the measured canary receipt back.

### Scheduled receiver admission (library)

`slot_receiver.SlotLedger` supplies durable, at-most-once admission for a
scheduled command receiver. `slot_id(job, revision, scheduled_at)` identifies a
UTC schedule slot independently of delivery retries. Bind each claim to the
admitted host and immutable manifest. A lost reply replays the stored command
outcome; a crash after claiming leaves `SlotUnknown` and requires reconciliation,
never automatic re-execution. Preserve the ledger across rollback.

This library does not schedule jobs, authenticate senders, admit executable
manifests, sign transitions, or export runs. Those remain the integrating
receiver's responsibilities. A stored outcome is not signed workflow acceptance.
No runtime configuration enables this library automatically.

## Agent orientation

Use [Chaski prime](agent-primer.md) for read-only orientation, explicit definition
counts and reported cursor state. `chaski prime --static` skips all live reads.
No state path is discovered implicitly. Prime does not bootstrap a stream, take
custody, open inbox SQLite or contact a graph. An optional metrics URL makes one
bounded GET and does not establish stream freshness or delivery acceptance.

Maintainers edit `primer.md`, then run `python3 scripts/sync-primer.py`. Normal
pytest CI rejects stale installed-module, docs or skill copies; wheel smoke
checks exercise the installed prime outside the checkout.
