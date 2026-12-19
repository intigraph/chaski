# Stale work producer

`chaski-stale-deadlines` is the producer for [stale work](stale-work.md).
It turns current GitHub and Forgejo state into complete observations for
`chaski-stale-work`, and keeps each subject's ROOT
`https://quipu.dev/ontology/expiresAt` fact in step with the consumer's
answers. It owns no tiers, routes, alerts, recruitment or consumer receipts.

It is disabled by default (`enabled: false`). With `--plan` it prints the
observations it would send and writes nothing.

## Inputs

Run it on the PR lifecycle emitter's schedule with the same lifecycle configs
(one per forge). It adds no poller or background scan. Each tick makes one
GitHub GraphQL request per configured repository set. It reads open PRs,
least recently updated first, plus their labels, head commit, latest label
application events, the default branch and up to 100 branches. Forgejo reads
use the same REST endpoints as the lifecycle reader, plus branches, the
repository and, for held PRs only, the issue timeline.

| Subject | Clock | Notes |
|---|---|---|
| `pr` | latest of update time and head commit | Drafts use the head commit only (the stale-draft rule). Comments do not reset a draft. Bots, untrusted authors, skipped branches and merge-queue entries are out of scope. |
| `label` | the latest application of that label | One subject per PR for each consumer label, `hold` and `blocked`, at `<pr subject>/label/<name>`. Ordinary PR updates leave it alone. A removed label is sent as `applied: false`. |
| `branch` | head commit | Explicit `deleted`, `merged` and `has_open_pr` booleans. Default, protected and skipped-prefix branches are out of scope. |

Subjects live under the configured `ns` (default the instance namespace):
`forge-pr/<forge>/<owner>/<name>/<number>` and
`forge-branch/<forge>/<owner>/<name>/<sha256(branch)[:32]>`.

**Unknown is not absence.** An unreadable or timezone-less timestamp,
unreadable labels or a truncated timeline makes that subject UNKNOWN. It
is not sent and its fact is left alone. A subject that is missing from a
repository read is treated as departed (closed, or a deleted branch) only
when the whole read was complete. GitHub reports truncation through
`hasNextPage`. Forgejo pages are bounded and raise rather than truncate.

**Holds and clearance.** Eligibility needs explicit, independent fields,
and clearance is never inferred:

* `labels` is sent only as the complete list. Unreadable labels are omitted.
* `held` is true for a hold label: lifecycle `hold_labels`, settings
  `held_labels`, or a consumer veto label (hold, held, blocked, parked,
  decision, desk, needs-stiwi, operator-hold; case and `:suffix` ignored).
  It is also true for a PR or item listed in the hold snapshot. It is false
  only with complete labels, no hold label and a fresh, complete snapshot
  that does not list the PR or its item. Otherwise it is omitted.
* `operator_hold` is true when the snapshot's `operator_holds` lists the PR
  or item. It is false only when a fresh, complete snapshot does not.
  Otherwise it is omitted.
* `trusted` is true only for a trusted author with a verified head and
  `held: false` and `operator_hold: false`. Label and branch subjects are
  always untrusted and carry no clearance.

The hold snapshot comes from `--holds FILE`, which must be published
atomically before each tick. If it is missing, incomplete, malformed, older
than five minutes or dated in the future, clearance is omitted for the tick:

```json
{"complete":true,"observed_at":"2026-12-18T12:00:00Z",
 "holds":{"prs":{"intigraph/quipu#7":"lead"},"items":{"example-1":"lead"}},
 "operator_holds":{"prs":{"forgejo:owner/name#3":"operator"},"items":{}}}
```

This producer never removes a hold and never makes a held PR or label
eligible for recruitment.

## Activity and lapses

Activity is sent only when a subject's clock or scope changes. Label edits
and new heads do not reset the consumer's tiers. For each change:

1. Read the current fact (`fact_tx`, `expires_at`).
2. Send `{"type":"activity","complete":true,"current":…}` to the consumer.
3. Replace the fact with the returned `expires_at`, or retract it when the
   value is null, conditional on the `fact_tx` read in step 1.

An `entity.lapsed` push is handed to this tool by the existing event delivery
through `--lapsed FILE` (JSONL, one push per line, with `type`, `subject` and
`payload`). For each push it:

1. Uses this tick's observation and a fresh read of the current fact. The
   observation and fact are never copied from the event.
2. Passes through the event's `type`, `subject` and `payload`. It attaches
   `complete: true` and `current`, which includes the fresh `fact_tx` and
   `expires_at`.
3. On `{"ignored":true}`, or when no fact remains (already retracted),
   acknowledges the push.
4. Otherwise it checks that `if_fact_tx` names the fact it read. It then
   applies the receipt's `expires_at` conditionally on that `fact_tx`. A
   refusal while the fact is unchanged is UNKNOWN. A refusal because the
   fact changed is a confirmed supersession.

Activity runs before lapses in each tick. A subject whose clock changed has
its fact replaced first, so the consumer ignores its stale lapse. A nonzero
consumer exit, an unreadable fact answer or a refused write is UNKNOWN. The
push stays in the producer state (`pending`, at most 500) and is retried on
the next tick. Pushes whose subject is not under this producer's namespace
are dropped.

## Settings

```yaml
enabled: false                         # default; nothing is sent or written
consumer: [chaski-stale-work, --config, /etc/chaski/emitters.yaml,
           --state, /var/lib/chaski/emitter.db]
facts: [/usr/local/libexec/chaski-expiry-facts]   # deployment-supplied, see below
state: /var/lib/chaski/stale-deadlines.json       # sent clocks and pending lapses
ns: http://aegis.gastown.local/ontology/
held_labels: [desk]                     # extra labels that block recruitment
timeout_s: 30
max_branches_per_repo: 100
```

```yaml
  - label: stale-deadlines
    schedule: PT2M
    owner: example
    command: [chaski-stale-deadlines, --settings, /etc/chaski/stale-deadlines.yaml,
              --config, /etc/chaski/pr-lifecycle.yaml,
              --config, /etc/chaski/pr-lifecycle-forgejo.yaml,
              --lapsed, /run/chaski/expiry-lapsed.jsonl, --holds, /run/chaski/holds.json]
```

## Deployment needs (role integration)

These belong to the deployment role and are not provided here.

* **Fact port.** The `facts` command takes one JSON request on stdin.
  `{"op":"read","subject","predicate"}` answers
  `{"fact_tx":int,"expires_at":str}` or `null`.
  `{"op":"replace","subject","predicate","expires_at":str|null,"if_fact_tx":int|null}`
  answers `{"applied":bool}`, and `if_fact_tx: null` means "only if no
  fact exists". It must write the ROOT graph through Quipu's authenticated,
  governed write path and verify the result. `conforms=false` or a missing
  transaction must exit nonzero. Whether Quipu offers an atomic conditional
  replace is **missing authority**. Without one, the port must serialize
  writes per subject and re-read before writing.
* **Lapse hand-off.** Subscribe to Quipu `entity.lapsed` for the predicate,
  authenticated, through existing event delivery. Write the pushes to the
  `--lapsed` file before the tick and acknowledge a push only after its
  tick exits 0. The producer's `pending` state keeps any UNKNOWN pushes.
* **Consumer.** `chaski-stale-work` and its emitter routes (#198) must be
  installed first, with the same `hours` that should project deadlines.
  Keep `recruit_enabled: false` and downstream admission off during
  alert-only operation.
* **Hold snapshot.** Publish the `--holds` JSON from current hold policy:
  custom holds, operator holds, desk items and active lead rulings. Without
  it, nothing is cleared, so nothing is recruited and alerts still flow.
* **Credentials.** GitHub `gh` and the Forgejo token come from the lifecycle
  configs. This tool reads no Quipu token itself.

## Consumer conflicts to resolve

Measured offline against the consumer's current `stale_work.plan`. Explicit
clearance, the label recruitment veto and the 72-hour owner alert now match
this producer.

1. **Held alert scope.** The requirement is an owner alert at 72 hours since
   the latest hold application, and nothing else. For label subjects, the
   consumer still adds the 168-hour escalation alert and lead brief, and the
   336-hour operator brief.
2. **Windows per kind.** The requirement is an unheld idle PR at 48 hours and
   an orphan branch at 7 days, each configurable. The consumer has a single
   `hours` list for every kind, so these windows cannot differ by kind
   without a consumer change.
3. **Label subjects.** The consumer accepts only `hold` and `blocked` label
   subjects. Other hold labels veto recruitment but get no label subject or
   held alert.
4. **Lane routing without labels.** The consumer's alert routing reads
   `labels`. When labels are unreadable they are omitted, so that PR's alert
   is UNKNOWN and is retried until labels are readable.

## Remaining slices

* The fact port and lapse subscription (deployment, above).
* Consumer changes for the conflicts above.
* GitHub labels read up to 20 per PR and the timeline the last 50 label
  events. Beyond that, the subject is UNKNOWN.
* Work-item subjects (`kind: item`) are out of scope for this producer.
