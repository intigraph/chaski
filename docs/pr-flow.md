# Observed PR flow

This extends the existing GitHub routing adapter and work receiver. It does
not add a poller, a merge authority, or a second review verifier.

`stale_prs.enabled: true` on a repository enables conflict work for its declared
author. An approved, green head is landing work for the PR lifecycle (the
merge lane here, or `chaski-pr-lifecycle` auto-merge), never a lead item, so
the adapter emits no `merge-stalled` request; `--brief` still reports the
`approved` state and its age. `merge-stalled` stays a valid `enabled_kinds`
name and `approved_after_minutes` still parses, but neither emits work. A
`merge-stalled` request still pending from an older adapter is received
without filing an item or spawning a job. `review_after_minutes`
continues to govern the existing green/unreviewed deadline. Head changes and
closures retire candidates through the existing deadline protocol. Requests
reuse the existing deterministic request IDs and delivery ledger.
The receiver checks the current opt-in before claiming a conflict or stalled
request. Disabling it refuses pending requests before any ledger or item effect.
With the option off, conflict observations preserve the legacy decisions.

`crew_reviews.enabled: true` routes reviews to named crew instead of ephemeral
workers. In the candidate config, set an explicit `reviewers` list, the admitted
delivery SDK's `sdk_sha256`, and optionally `st_bin`. Before enabling or updating
this route, render the block on the crew host from the current registry.

```sh
st crew --local --json --no-priority-advice |
  chaski-github-routes --config candidate.yaml --render-reviewers
```

Replace the candidate's entire `crew_reviews` block with the output on success.
Repeat whenever roles change. The renderer removes leads using `tree_role`,
ignoring display tags, and fails on unknown reviewers or an empty result.
Enabled configurations now require the generated `reviewer_roles` mapping
with a worker or administrator entry for each remaining login. Parsing trusts
the operator's rendered snapshot. It does not query the registry at runtime.

The receiver
uses the bounded `st crew --review-routing --local --json` profile and refuses
incomplete, stale, held, wrong-SDK, busy or unchecked observations. It excludes
the declared author and reserves one recipient in its ledger before creating
the item. This queues work; ordinary crew dispatch still admits execution.
Other legacy job types retain their existing routing; disable their job routes
in a crew-only deployment until their own routing is admitted.

Run `chaski-github-routes --config CONFIG --quipu URL --brief` for the same
read-time state judgment as JSON. `--brief-output OWNED_PATH` atomically writes
a local, mode-0600 projection for an independently admitted static reader. It
does not publish a network endpoint. Missing repositories or absent PR facts
produce UNKNOWN, never a fabricated zero. Counts cover the configured activity
window, not a complete current-PR census.

Each record names the head, state, source observation, state age and responsible
role or declared agent. An observed-head-to-first-review duration is available
when a non-author review and declared author are known. It measures the bounded
observed head, not lifetime first review. Lifetime first-review and main-only
repush counts remain UNKNOWN: they require complete history and verified
unchanged-proposal refresh evidence. A head/base SHA change alone is insufficient.

All new behavior is opt-in. Live use also requires the additive Camayoc schema,
mergeability observations, trusted review/author producers, runner credentials,
reader registration and read-cost admission. Source tests do not prove those
runtime gates are satisfied. No timer, job or receiver is armed by this change.


## Staged event-to-review acceptance

The staged deployment routes conflict work to its declared author. It is not
counted as an ephemeral job. Restrict that Chaski lane with
`enabled_kinds: [conflict]` (a listed `merge-stalled` is accepted and inert);
keep its other job routes disabled. Approved heads land through the PR
lifecycle, not a lead.

The real event-launched-job acceptance belongs to the review lane: an exact
head that remains green and unreviewed for two hours becomes eligible for the
separately admitted scoped recruiter (aegis-cj5). Use that recruiter, rather
than enabling the legacy Chaski direct review spawner alongside it. The generic
adapter's `review_after_minutes: 120` can express the deadline; this alone does
not connect it to the recruiter's protected receiver or prove that interface
is installed. Preserve one owner for the request and the recruiter's existing
signed custody, exact-head/non-author checks, deduplication and native launch
gates. A source fixture or a routed work item does not satisfy acceptance.

Count success only after a real event is linked through the current eligible
head and admitted recruiter to a live native review-job ledger/card and verified
startup delivery. Retain refusal or unknown launch results without replaying
them as new attempts. Runtime installation and activation remain under their
own gates, together with the held Chaski restart/watch and brief serving cutover;
this documentation supplies no listener, credential move or activation.


## Lead routing

Leads dispatch ephemeral tasks and prepare their context; they do not monitor
PRs. Lifecycle work (review, merge, triage and release jobs, and approved or
change-requested heads) carries no person as the emitter event's recipient:
its receiver dispatches it. Only these name a person:

* an outside contribution, which needs an administrator decision;
* a conflict, which names the PR's declared author;
* `chaski-pr-lifecycle`'s `review-churn` action, the change-request cap
  escalation to the owning lead (docs/pr-lifecycle.md).

Ephemeral job results (DONE, BLOCKED) reach a lead through st's report path,
not through Chaski.
