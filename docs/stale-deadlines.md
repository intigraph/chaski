# GitHub PR deadlines

Run `chaski-stale-deadlines` on the lifecycle schedule with one GitHub
`--config` and a producer `--settings` file. The producer is disabled by
default. [Stale work](stale-work.md) owns the tiers, outbox and routing.
No Forgejo, branch, label or item deadlines are produced. Labels still veto
recruitment.

```yaml
enabled: false
consumer: [chaski-stale-work, --config, /etc/chaski/emitters.yaml,
           --state, /var/lib/chaski/emitter.db]
facts: [/usr/local/libexec/chaski-expiry-facts]
state: /var/lib/chaski/stale-deadlines.json
held_labels: [desk]
timeout_s: 30
```

## Identity contract

The authenticated lifecycle GraphQL read selects open pull requests under
each configured repository. Its returned nameWithOwner must match exactly.
The producer takes the positive integer number and opaque id from the same
PR node. Camayoc's github_ingress.node_name prefixes safe IDs matching
`[A-Za-z0-9_-]+` with `github.`. For legacy base64 IDs containing padding,
plus or slash, append the first 32 lowercase hex characters of SHA-256 over
the original UTF-8 bytes to `github.b`. Use the fixed ontology namespace.
Never derive a subject from a URL, event, title, repository or number.

The six fields below form the current mapping shared by observations and
conditional replacements. Only the authenticated reader supplies the
additional class field shown here.

```json
{
  "subject": "http://aegis.gastown.local/ontology/github.PR_example-7",
  "node_id": "PR_example-7",
  "forge": "github",
  "kind": "pr",
  "repo": "example/service",
  "pr": 7,
  "class": "http://aegis.gastown.local/ontology/GitHubPullRequest"
}
```

## Protected fact adapter

Deployment must supply the facts command. Each call takes one JSON object
on stdin and writes one JSON result to stdout. Keep the executable, config,
hold source, event input and single-writer state protected. Configure the
operational GitHub graph and repository allowlist independently in the
adapter. The caller cannot select a graph, class or grant.

* `{"op":"resolve","subject":"…"}` returns the object above from a fresh,
  unambiguous protected lookup. Check explicit GitHubPullRequest type,
  githubNodeId and githubNumber on the exact subject, and githubFullName
  through GitHubActivity's aboutGitHubEntity and inGitHubRepository links.
  Require a unique current repository and positive PR number, allowlisted
  repo and kind, and recompute the subject. Reject missing, ambiguous,
  truncated or conflicting evidence. Never echo caller data as proof.
* `read` takes subject and predicate. Return null for confirmed absence
  or an object with positive integer fact_tx and timezone-aware expires_at.
* `replace` takes subject, predicate, mapping (six fields), if_fact_tx
  (null requires absence) and expires_at (null retracts). Revalidate the
  mapping and apply only against the expected singleton or absence.
  Return `{"applied":true}` on success and false in the same field for
  a confirmed comparison conflict.

For both fact operations require a predicate-scoped grant that checks
explicit class membership only in its configured operational GitHub
class_graph. The sole writable predicate is
`https://quipu.dev/ontology/expiresAt` in ROOT with dateTime values.
Never mint types or fall back to another graph or broader writer. Refusal,
unknown identity and read failures must exit nonzero. Leave disabled until
the adapter, grant and authenticated lapse delivery are available.

## Safety and delivery

`--plan` prints candidate rows without admission or writes. Only this mode
accepts `--fixture` JSON with a prs array of normalized observations.
Never treat plan output as authorization.

Provide `--holds` atomically before each tick. Both tables are required.

```json
{"complete":true,"observed_at":"2026-12-18T12:00:00Z",
 "holds":{"prs":{"example/service#7":"lead"},"items":{}},
 "operator_holds":{"prs":{},"items":{}}}
```

Only complete labels and a complete snapshot at most five minutes old,
without future timestamps or holds, permit recruitment of a trusted PR.
Draft clocks use the latest head commit. Other clocks use the latest
update or commit. Changed clocks start a new deadline. Only a complete
repository read and revalidated mapping can retire a missing PR. An
unadmitted mapping cannot clear a hold or retract a deadline.

Pass authenticated entity.lapsed events as JSON lines via `--lapsed`.
The producer matches the exact subject against current observations,
rechecks admission and reads the current fact before calling the consumer.
It applies the returned deadline conditionally on if_fact_tx. Unknown
lapses retry from local state (last 500 pending events). Retain the
upstream replay log. Old synthetic subjects are outside this producer's
authority and require separate reconciliation.
