# Forgejo default-branch completion input

`chaski-forgejo-main-red` maps one already authenticated Forgejo completion to
the existing [triage work request](github-routing.md#default-branch-failure-tasks).
It is an offline/event-input mapper: no listener, polling, graph write or spawn.
An upstream receiver must verify the raw webhook before invoking it. This source
does not select that receiver or establish live webhook delivery.

```sh
chaski-forgejo-main-red --config /etc/chaski/github-routing.yaml \
  --origin https://forge.example --repo owner/infra --input delivery.json
```

Input is one JSON document, capped at 64 KiB:

```json
{"event":"action_run_failure","payload":{"action":"failure","run":{
  "id":123,"index_in_repo":42,
  "repository":{"full_name":"owner/infra","default_branch":"main"},
  "workflow_id":"ci.yml","prettyref":"main","commit_sha":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "event":"push","is_fork_pull_request":false,"status":"failure",
  "stopped":"2026-12-01T12:00:00Z","html_url":"https://forge.example/owner/infra/actions/runs/42"
}}}
```

These are native Forgejo 15 `ActionPayload` / `ActionRun` fields, verified
against the upstream [hook structure](https://codeberg.org/forgejo/forgejo/src/tag/v15.0.10/modules/structs/hook.go)
and [run structure](https://codeberg.org/forgejo/forgejo/src/tag/v15.0.10/modules/structs/action.go).
The example and tests are structural fixtures, not recorded authenticated
production deliveries. Forgejo's coarse failure action can include cancelled
or skipped runs; the mapper requires the actual run status to be `failure`.
An explicit `timed_out` status from an authenticated normalizer maps to timeout.
Forgejo 15 reports timeouts represented as failure as failure; the mapper never
infers a timeout from duration. Newer webhook protocols require separate admission.

Both the explicit Forgejo repository allowlist and the shared routing rules
must contain the repository. Native default-branch metadata must agree with
the reviewed rules. Only push completions on that branch qualify. The shared
`required_checks` values for Forgejo are exact `workflow_id` file identifiers,
not a guessed translation of GitHub display names. Empty/disabled rules,
optional workflows, other branches, PR events, cancelled/skipped and nonterminal
runs produce no record. Malformed identity, timestamps or mismatched run URL
produce UNKNOWN/nonzero with no stdout. The URL must bind the configured origin,
repository and repository run index.

The shared triage builder returns the existing work-request schema and facts
(repository, branch, exact SHA, required workflows and failed run details), with
`forge: forgejo` and type `ForgejoWorkflowRun`. The item key begins `forgejo:`;
GitHub keys stay unchanged. The existing receiver verifies the forge/key/type
agreement and shares its work-item/job ledger. Replays and multiple failed
required workflows at one repository/branch/SHA recruit one pinned task.

Configure the receiver with the same HTTPS origin under the repository's
`triage` rule, for example `triage: {enabled: true, forgejo_url: https://forge.example}`.
Without this setting the receiver accepts only GitHub triage for that repository.
The receiver checks the run URL against that origin and reads
`GET /api/v1/repos/{owner}/{repo}/commits/{sha}/pull` using the existing
Forgejo reader (`FORGEJO_TOKEN` when set, redirects refused). An unsupported
endpoint, mismatched merge or unknown chronology leaves delivery retryable.
The task still checks the parent and classifies the failure.
There is no automatic revert here and no live job is created by the mapper.
The current Forgejo PR-lifecycle API reader remains a separate scoped polling
path; it must never be described as authenticated completion ingress.

Validate with `pytest -q test_forgejo_main_red.py test_github_routes.py
test_github_work.py`. Operational acceptance still needs a selected authenticated
receiver, a recorded real delivery and a natural main-red-to-job receipt.
