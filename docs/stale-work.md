# Stale work from Quipu expiry

Use [the example](../stale-work.example.yaml) as part of the reactor emitter
configuration. Set the repository lanes, lead names, escalation recipient,
Alertmanager endpoint, graph credentials and separate output paths locally.
The four increasing positive hour thresholds select these routes in order.

| Example age | Delivery |
| --- | --- |
| 24h | Optional finish-or-close candidate for capped admission |
| 72h | Alertmanager to the owning lane lead only |
| 168h | Alertmanager with the escalation keeper, plus a lead brief line |
| 336h | Operator brief line only |

The external trigger's schedule controls delivery retries. Quipu drives age
checks. No forge request or background scan runs in this adapter.

## Producer interface

From an authenticated event consumer, invoke
`chaski-stale-work --config emitters.yaml --state emitter.db` once per change
with one JSON object on stdin. Use the existing reactor database. Only a
trusted local producer may supply the current snapshot, subject and trust
decision. Join GitHub ingress facts, Forgejo lifecycle observations or work
item changes at the producer. Never use an unverified webhook as stdin.

On activity, send a complete, current observation. For example

```json
{"type":"activity","complete":true,"current":{
  "kind":"pr","subject":"urn:example:pr:42","forge":"github",
  "repo":"example/service","pr":42,"state":"open","draft":true,
  "last_activity":"2026-01-01T00:00:00Z","labels":["lane:product"],
  "trusted":false,"held":false,"operator_hold":false}}
```

Replace the subject's ROOT `https://quipu.dev/ontology/expiresAt` fact with
the returned RFC 3339 `expires_at` only while that observation is current.
A null value means retract it. Send activity only when the clock changes
or the object leaves scope. Reproject outstanding deadlines when changing
thresholds.

* Both draft and ready PRs use the latest activity. Use `github` or `forgejo`.
  Closed and merged PRs leave scope.
* Give each hold or blocked label its own subject distinct from the PR.
  Use `kind: label`, `label`, boolean `applied` and the latest application
  event's `labeled_at`. Ordinary PR updates leave this clock alone.
* Branches use `kind: branch`, forge, repo, branch, last_activity and explicit
  booleans deleted, merged and has_open_pr. All three must be false.
* Items use `kind: item`, item, status and updated_at. Only in_progress qualifies.
* Supply labels for lead routing. A single lane label takes precedence over
  the configured repository mapping. For recruitment, supply a trusted
  boolean from source policy, a verified head for trusted forge objects,
  and the tracked item when known.

On a Quipu `entity.lapsed` push, pass through type, subject and payload
(predicate, expires_at, fact_tx). Attach complete and current as above,
including the **current fact's** fact_tx and expires_at from a fresh read.
Never derive these fields by copying the event. A replaced fact or inactive
object yields `{"ignored":true}`. A delayed event selects the highest reached
tier. The outbox and next deadline receipt commit together. Apply the returned
deadline only if the current fact still matches if_fact_tx and the observed
object is unchanged. Acknowledge the push after that conditional replacement
or confirmed supersession. Retry on UNKNOWN (nonzero exit) or lost receipt.

## Hold and activation contract

Start with `stale_work.recruit_enabled: false` as in the example. Only
boolean true enables candidate creation. Missing or malformed settings
leave recruitment off. The first lapse still advances to the owner deadline
without a job. This switch leaves alerts and briefs enabled and does not
cancel previously queued work. Keep downstream admission disabled during
alert-only operation.

Before opting in, verify that each fresh snapshot supplies all of the following.

* `held: false` confirms that the subject and any linked PR or item are clear
  under current policy, including custom hold labels and active rulings.
* `operator_hold: false` separately confirms operator clearance. Omit either
  field or send null when its source is unknown. Never default it to false.
* `labels` is the complete list of nonempty label strings. Hold, held,
  blocked, parked, decision, desk, needs-stiwi and operator-hold labels
  veto recruitment even with explicit clearance. Matching ignores case,
  surrounding whitespace and suffixes after a colon. A non-null `held_by`
  or any supplied `hold`, `item_hold`, `pr_hold` or `blocked` flag other
  than boolean false also vetoes recruitment.

Label subjects never recruit. No tier removes a hold. With the example
thresholds a first delivery at 100h sends only the owner alert, even for
a held subject. At 180h it sends only the escalation alert and lead brief.
At 336h or later it sends only the operator brief. Replaying the same fact
returns the original receipt without adding actions. Verify the Alertmanager
keeper route reaches only the intended owner before enabling delivery.

## Deployment boundary

The adapter queues candidates and brief lines. Connect the candidate file
to the existing recruitment admission step, including live job exclusion,
per-tick and rolling hour caps and current head and hold eligibility checks.
Keep it separate from admitted jobs. Consumers deduplicate by event_id.
Render the brief's summary for its audience and remove resolved or superseded
entries using current observations. The deployment owns the subscription,
fact writes, admission, Alertmanager routes and brief renderer.
