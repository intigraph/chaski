# GitHub routing: activity facts to work requests

**Status: source only (aegis-c01c.4).** Nothing here runs until an emitter
names it. See [Enabling](#enabling).

This is step 2 of the pipeline GitHub -> Quipu -> chaski -> st (aegis-c01c).
camayoc's GitHub ingress writes each GitHub change as an append-only
`aegis:GitHubActivity` record into one `github` graph (camayoc
`docs/design/github-ingress.md`). Chaski reads those facts and files one work
request per piece of work. shantytown's `st agent spawn --ephemeral`
(shantytown #406) runs the job.

```text
quipu github graph --/changes--> chaski ChangeRunner --> github_routes.py (adapter, read-only)
                                        |  WAIT -> READY, one event id per item
                                        v
                         command sink: github_work.py deliver (receiver)
                           ledger + merge lane -> seeds item -> st agent spawn --ephemeral
```

## Rules

All of them are declared in one YAML file (`github-routing.example.yaml`):
defaults, then per-repository overrides.

| kind | READY when | job |
|---|---|---|
| `review` | PR open, not draft, CI green on its head, and no non-author review of that head for `review_after_minutes` (timer starts at the later of CI green and the head's first sighting) | `st … --job review` |
| `merge` | An approving verdict from an agent other than the PR's author agent, and CI green, both on the **same head**; the author is a declared member; the PR holds the head of its repo's merge lane | `st … --job merge` |
| `outside-contribution` | Same condition, but the author is not in `members` | none: a seeds item assigned to the administrator |
| `triage` | The latest completed run of an explicitly required workflow on the default branch concludes `failure` or `timed_out` (a newer green run or passing re-run supersedes it) | `st … --job task --head <sha>` |
| `install`, `announce` | A release was published inside `window_hours` (prereleases only if `include_prereleases`) | `st … --job task` |
| `release-assets` | **Opt-in only.** A release published inside `window_hours` and either its `release_assets.trigger_check_run` succeeded on the release tag's commit, or `backstop_minutes` passed since publication | the checker first; `st … --job task` only when it judges incomplete |

Before filing or spawning a triage request, the receiver reads the failing
commit's associated PRs once through `gh api` on GitHub (a full page of 100
rows is inconclusive) or the [Forgejo commit lookup](forgejo-main-red.md).
Exactly one closed, merged PR must have that exact merge commit and target the
configured repository and default branch. Every failed run must have a known
completion time at or after the merge. Missing, ambiguous, malformed or truncated
evidence leaves the request retryable without filing an item or spawning a job.
Two further reads verify the commit parents and the current default-branch tip.
A squash must still match a merged PR. Direct pushes, superseded commits, root
commits and merges with more than two parents cannot recruit a job.
The first parent, parent count, PR number, title, URL, merge SHA and merge time go under
`facts.merge` in the private work item. Replayed dispatched requests do not read
the forge again. This check proves merge identity; it does not classify a flake
or establish that the parent was green. The task still performs those checks
and the revert guard before proposing a revert.

CI green means every workflow run and check run reported for that commit has
completed with success, skipped or neutral, at least one exists, and every
name in `required_checks` is among them. A run's latest attempt counts.

Anything the facts do not show is WAIT, never READY. A Quipu read that fails
or comes back truncated makes the whole adapter call fail, so chaski records
UNKNOWN and keeps every previous verdict.

Every read is bounded and attributed. The activity read names the one
`graph` and declares `LIMIT 10001`, and reaching the limit counts as
truncation (UNKNOWN). Verdict, author and repository lookups are keyed by
exact values (signed targets of open heads, PR IRIs, activity IRIs) in chunks
of at most 50, each with a LIMIT in the same configured graph. A
triage-only config reads only workflow and check runs, never verdicts or
authors. The standalone `pr-check-failure-trigger.py` reads those runs plus
pull request heads and skips both approval lookups. Its default operation
is `github-pr-check-red`. Each request carries `X-Quipu-Operation`: `github-main-red` for a
triage-only config, otherwise `github-routes`, or set it with `--operation`.
The client deadline (`--quipu-timeout`, default 5 s) must stay below
Quipu's 15 s server deadline. After consecutive UNKNOWN ticks, the change
emitter backs off exponentially, starting at the drain bound, doubling each
time and capped at one hour, and the change inbox keeps the work.

## Approval: signed agent verdicts, not GitHub reviews

Every PR and every review comes from one shared GitHub account. A GitHub
"APPROVE" by a non-author therefore never exists, and the login cannot tell
the author from the reviewer. The merge rule keys on **quipu signed
verdicts** instead (`approval_sources: [verdict]`, the default).

A review verdict is a stored `aegis:Verdict` in the configured GitHub graph.
Store author declarations there too. Facts in other graphs are ignored.
The verdict fields are listed below.

| predicate | value |
|---|---|
| `aegis:predicateId` | `review_predicate` (default `chaski:github:pr-review/v1`) |
| `aegis:targetRef` | `github:pr:<owner/name>#<n>@<head sha>`, which binds the repo, the PR and the exact head |
| `aegis:outcome` | `satisfied` = approve, `unsatisfied` = changes; `unknown` counts for nothing |
| `aegis:evidenceHash`, `aegis:tier` | the evidence the reviewer read |
| `aegis:verifier` | the reviewing agent's verifier IRI. Its local name is the agent |
| `aegis:signature` | the signature over the fields above, from a key registered to that verifier for `review_predicate` |

**Only trusted verdicts count.** Each candidate verdict on a PR's current
head goes through quipu's `POST /verdict/verify`, passing `verdict: <IRI>`.
That request verifies the record as of the instant the store recorded its
signature, against the verifier registry. The adapter accepts a record only
when the answer is `trusted: true` with `as_of.basis: recorded`.

Each of these counts as no verdict at all, not even as a review:
- a record with no signature;
- a record whose signature does not verify, or whose key or registration
  does not authorize the predicate;
- a record quipu refuses.

The graph a record sits in is never trusted, because any writer can type
fields, but no writer can forge a registered signature. The ordering
timestamp is verify's `as_of.at`, which the signer cannot choose.

**The author agent is only the declared fact** `?pr aegis:authoredByAgent
?agent`. A verdict never states who the author is. That field would not be
covered by the signature, and a reviewer must not pick its own counterparty.
Then:

- If no author agent is declared, or the PR has two of them (ambiguous), the
  PR counts as reviewed, so no second review job is filed, but it is never
  approved. There is no fallback. Fail closed.
- A verdict whose verifier is the author agent never counts.
- For each other verifier, its latest verdict on the head counts. An approval
  with no later `unsatisfied` verdict from anyone approves.
- A verdict on another head is not even verified. A new push is a new head,
  so the old approval falls away by itself.

`github_review` can be added to `approval_sources` for repositories where
reviewers have their own GitHub logins. Then a GitHub APPROVE by a login
other than the PR author's counts the same way.

**Writers needed (not in this change).**
- The review job must record its verdict as a signed `aegis:Verdict` as
  above, with a verifier registration for `review_predicate`.
- Whoever opens a crew PR must record `aegis:authoredByAgent`.

Until both exist, the merge rule never fires. Tonight's reviewers post a PR
comment headed "APPROVE" or "REQUEST CHANGES". The adapter never parses
comments: they are unsigned and unattributable.

## Idempotency

The item key is `github:<kind>:<owner/name>:<subject>:<revision>`, where:

- for a PR, the subject is `pr/<n>` and the revision is the head sha;
- for the default branch, `branch/<name>` and the commit sha;
- for a release, `release/<tag>` and the release node id.

The event id, which is also the request id, is
`sha256("chaski.github.work-request/v1\n" + key)`.

So there is one request per (repository, PR, head sha, kind), and the
duplicates are refused at three layers:

1. **Emitter outbox.** The outbox is keyed on the event id. A replay, a
   restart or a WAIT/READY flap on the same head re-derives the same id, and
   `INSERT OR IGNORE` keeps one row. This is `baseline_emits: true`, so work
   that is already due when chaski first meets it is not lost.
2. **Receiver ledger.** A request that has been dispatched or routed is
   acknowledged and does nothing else.
3. **Tracker.** Each seeds item carries the label
   `chaski-req:<first 16 hex of the id>`. On a replay the receiver looks the
   item up before it creates one, so a crash between create and ledger write,
   or even a lost ledger, files no second item.

A request that already got its job is never re-requested on the same head. A
retry is the administrator's call: `st agent spawn --retry`.

## The merge lane

There is ONE lane per repository. For `intigraph/quipu`, `spacing_minutes:
10` replaces hammond's scratchpad `quipu-merge.sh`.

- **Lock.** The receiver takes the lane in one `BEGIN IMMEDIATE`
  transaction on its ledger. It refuses while another merge for the repo is
  in flight, or while less than `spacing_minutes` has passed since the last
  merge. A refusal exits 75, and chaski re-delivers later with backoff.
- **Order.** The adapter reads the lane table read-only. It marks READY only
  the head of line: the oldest approval first, then the lowest PR number.
  Even then, only when the lane is free and spacing has elapsed. A waiting
  item gets a `next_checks` deadline: the spacing end, the in-flight lease,
  or a 5-minute recheck. Nothing polls GitHub.
- **Completion from facts.** When the PR in flight shows up closed (merged
  or not) in the activity facts, the adapter attaches
  `lane.completed: [{request_id, outcome, at}]` to the next merge request.
  The receiver releases that turn in the same transaction that takes the
  next one. Spacing counts every merge the facts show, including hand
  merges, as well as the lane's own.
- **Endings the facts cannot show.** A merge job that reports `blocked` or
  `failed` leaves the PR open, and the lane cannot see that. The turn is
  released by
  `chaski-github-work --config C lane release --request <id> --outcome blocked`
  (the job's report hook, or the administrator), or by `lease_minutes`
  (default 75, above st's 60-minute job deadline). A head that had its turn
  never gets a second one, so the lane moves on to the next PR.
- **A refused spawn** (cap, governor) drops the lane turn it took, so the
  lane never waits behind a job that did not start.

st #406 also holds a per-repo lane at spawn admission
(`merge_spacing_minutes`), and its guarded merge re-checks everything
against fresh forge reads. The two lanes are deliberately redundant. Chaski
owns the queue and its order. st refuses anything that slipped through, and
st's refusal is a retry here.

Not modelled: wu's quipu rule "merge only after the previous merge's deploy
is served" (aegis-6ye comment 11). Spacing stands in for it. A served-SHA
check belongs in the merge job's preflight or a later rule input.

## Handoff contract

**Work request.** The seeds item body carries this JSON, and so does the
`evidence` of the chaski event:

```json
{"schema": "chaski.github.work-request/v1", "request_id": "<64 hex>", "item": "github:merge:intigraph/quipu:pr/812:<sha>",
 "kind": "merge", "repo": "intigraph/quipu", "subject": "pr/812", "revision": "<head sha>",
 "route": "spawn", "administrator": "hammond",
 "facts": {"pr": 812, "url": "...", "head_sha": "<sha>", "author": "scbrown", "base_ref": "main",
           "ci": {"state": "green", "green_at": "...", "checks": [...]},
           "approval": {"approvals": [{"by": "sattler", "source": "verdict", "record": "<iri>", "at": "..."}],
                        "blocking": [], "author_agent": "lex", "approved_at": "..."},
           "lane": {"spacing_minutes": 10, "last_merge_at": "...", "completed": [], "in_flight": [], "position": 0}}}
```

The item is titled `[<kind>] <repo>#<n> @ <sha12> (chaski github routing)`.
It is assigned to the administrator and labelled `chaski-github`,
`job:<kind>` and `chaski-req:<id16>`. Its external ref is the PR or release
URL.

The receiver adds one `repo:<owner>/<name>` from the forge's `full_name`.
It replaces any static `repo:` defaults so a transfer cannot add a second
owner. It caches confirmed names for five minutes per forge and requested
name. A failed lookup (five-second timeout) or invalid name leaves the
item without a repository label. Replay leaves existing items unchanged.

After deployment, use the configured receiver ledger to count distinct
items filed or recovered without a repository label. This cumulative count
starts with the upgraded receiver. Compare a new item's labels with the
forge's current full name using the second command.

```sh
sqlite3 -readonly "$LEDGER" 'SELECT count(*) AS filed_without_repo FROM unlabeled_items;'
sd show "$WORK_ITEM" --json
```

**Spawn.** The receiver runs exactly the flags shantytown #406 defines:

```sh
SHANTY_AGENT=<administrator> st agent spawn --ephemeral --job <review|merge|triage|task> --item <seed id> --repo <owner/name> [--pr <n>] [--head <sha>]
```

`--head` is passed on every merge job. It is the exact sha the verdict and CI
were checked on.

| exit code | meaning here |
|---|---|
| 0 | spawned: `dispatched` |
| 1 | refused (cap, governor, lane) |
| 2 | could not tell |

Exit codes 1 and 2 leave the request `refused`, release any lane turn and
exit 75, so chaski retries. `install` and `announce` run as `task` jobs.

`spawner: {kind: st}` is the only spawner: the stub that recorded argv and
started nothing was removed (aegis-dja). New GitHub-event recruitment goes
through the chaski emitter -> `st agent spawn --drain-events` path instead:
open PRs in [pr-lifecycle.md](pr-lifecycle.md), a red default branch in
[main-red.md](main-red.md).

A `dispatched` request's ledger `detail` starts with
`event_to_spawn_s=<n> trigger=<iso>`: seconds from the natural GitHub event
(the later of CI green and approval for PR jobs, the newest red run for
triage, publication for release jobs) to the accepted spawn. Without an event
time it reads `event_to_spawn_s=UNKNOWN`. The receiver's stdout carries the
same value for chaski's sink log.

**What the st side must do (shantytown #406 follow-ups; hard requirements before `spawner.kind: st`):**

1. **`spawn --ephemeral --job merge` takes `--head <sha>` and pins it.** The
   merge job may merge only that sha (`gh pr merge --match-head-commit`). If
   the PR's head moved, it refuses and reports `blocked`. Nothing on the
   chaski side re-checks after the handoff.
2. **The guarded merge accepts the verdict source.** `st agent spawn --merge
   --head SHA` counts GitHub APPROVE reviews by login today, and with one
   shared account that can never pass. It must instead require a verdict that
   `/verdict/verify` calls trusted:
   - its target is `github:pr:<repo>#<n>@<SHA>`;
   - its verifier is not the PR's declared author agent;
   - no later trusted `unsatisfied` verdict exists on that head.

   This is the same check `github_routes.py` makes (`verdict_query` plus
   `QuipuFacts.verify`).
3. **The review job writes that signed verdict**, as well as its PR comment.
4. **Crew PRs get an `aegis:authoredByAgent` fact** when they are opened.
5. **A merge job that ends without merging calls `lane release`**, or leaves
   the turn to the lease.

## Concurrency

Chaski delivers serially: one consumer lease per state directory, and one
tick thread that runs each emitter's deliveries in order. The receiver does
not rely on that. Before any tracker or spawn call, `deliver` claims the
request in a `BEGIN IMMEDIATE` transaction (`claimed_until`, 20 minutes,
which is longer than the sink's 900 s timeout). A second delivery of the same
request while the claim is live exits 75 and is retried. A crashed
delivery's claim lapses. Four concurrent deliveries file one item and start
one job (`test_concurrent_deliveries_of_one_request_file_one_item`).

## Enabling

Not done here; each step is a separate, reviewed change.

1. camayoc ingress running and its Quipu schema proposal accepted
   (aegis-c01c.6), so `GitHubActivity` facts exist.
2. The signed verdict writer and verifier registration for the review job, the
   `authoredByAgent` writer, and shantytown #406 merged with the follow-ups above.
3. Copy `github-routing.example.yaml`. Set `members`, `repos`, `ledger`,
   `work_items` and the `spawner` (`st`).
4. Add the emitter to chaski's emitters file:

   ```yaml
   emitters:
     - label: github-routing
       trigger: changes
       schedule: PT24H            # catalogue reconciliation only
       owner: hammond
       command: [chaski-github-routes, --config, /etc/chaski/github-routing.yaml, --quipu, http://quipu.svc:3030]
       key: item
       event: work_requested
       from: WAIT
       to: READY
       baseline_emits: true
       timeout_s: 60
       sink:
         graph:
           severity: info
           action: [bead]
           condition: "SELECT ?focus WHERE { ?focus a <http://aegis.gastown.local/ontology/GitHubActivity> } LIMIT 0"
           comment: GitHub work requests (aegis-c01c.4); one firing per request.
           token_file: /etc/chaski/quipu-token
         command:
           argv: [env, SHANTY_AGENT=hammond, chaski-github-work, --config, /etc/chaski/github-routing.yaml, deliver]
           timeout_s: 900
   ```

   A command sink is only accepted beside a graph sink, which records each
   firing in Quipu. The receiver must run where `st` and `sd` are configured
   for the administrator.
5. Dry run first: `work_items: {kind: jsonl}` with `spawner: {kind: st,
   argv_prefix: [<a recording script>]}`. Then compare the recorded requests
   with what hammond would have spawned by hand. After that, switch
   `work_items` to `seeds` and drop the `argv_prefix` override.
6. Retire `quipu-merge.sh` once the quipu lane has merged on its own.

Offline check against the recorded facts:

```sh
chaski-github-routes --config github-routing.example.yaml --fixture facts.json --describe
echo '{"now": 1793124689, "discover": true}' | chaski-github-routes --config github-routing.example.yaml --fixture facts.json --changes
```

`facts.json` is `{"episodes": [{"episode": <camayoc /episode body>}], "verdicts": [...], "authors": {...}}`.
Fixture verdicts carry `trusted` and `at`, the answer `/verdict/verify` would give;
see `fixtures/github/` and the tests.

## Operating

```sh
chaski-github-work --config C lane status [--repo owner/name] [--json]
chaski-github-work --config C lane release --request <id> --outcome blocked|failed|stopped|closed|merged
```

The ledger (`ledger:`, mode 0600) holds two tables:

- `requests`: state `filing`, `filed`, `waiting-lane`, `refused`, `retry`,
  `dispatched`, `routed` or `spent`, plus the attempt count and the last
  detail;
- `lane`: one row per merge turn.

Chaski's emitter metrics (`chaski_emitter_*{emitter="github-routing"}`)
count the queued, pending and delivered requests.


### Restricting a staged lane

`defaults.enabled_kinds` and each repository's `enabled_kinds` accept a list of
work kinds. Omitted lists preserve all existing kinds; a repository list replaces
the default, and `[]` disables all work for that repository. Unknown kinds and
duplicates are configuration errors. For a conflict-only first lane:

```yaml
defaults:
  enabled_kinds: [conflict]
  stale_prs:
    enabled: true
    approved_after_minutes: 120
```

Both adapter candidate discovery and receiver admission enforce this list. Omitted lists never include the opt-in
`release-assets` kind. Old
pending requests for a disabled kind are refused before a receiver ledger claim,
item creation or dispatch. Existing `stale_prs.enabled` remains required too.
This restriction does not activate an emitter, bind a receiver or authorize a
restart. Conflict requests still route to named crew work and do not launch
ephemeral jobs. `merge-stalled` emits nothing: landing belongs to the PR
lifecycle (pr-flow.md). A job-launch acceptance requires a separately
reviewed execution path and observed real delivery.


## Release asset judgments (`release-assets`, opt-in)

The kind replaces a polling asset observation (aegis-7zkl). It is off unless a
repository names it in `enabled_kinds`. It also needs a trigger and the
receiver's checker:

```yaml
repos:
  intigraph/quipu:
    enabled_kinds: [release-assets]
    release_assets:
      trigger_check_run: Trusted repository share   # quipu release.yml repository-share
      backstop_minutes: 180
release_assets:                                     # the receiver's checker
  checker_argv: [python3, /path/to/camayoc/scripts/release_asset_check.py]
  release_argv: [gh, api]                           # reads repos/<repo>/releases/tags/<tag>
  actor: hammond                                    # optional; defaults to administrator
```

**Trigger.** The release's commit is the `after` sha of the tag push fact
(`GitHubPush`, `githubRef` = `refs/tags/<tag>`). The trigger is the latest
**successful** `GitHubCheckRun` named `trigger_check_run` on that sha, completed
after publication. A failed, cancelled or unfinished check never judges, because
it does not prove that an asset is missing. With no such success, the request becomes READY at published + `backstop_minutes`. That is the
only time arm, and it covers a dead event path. Without a tag push fact the
request waits for the backstop. It never guesses by time window.
`backstop_minutes` must be shorter than `release.window_hours`; otherwise a
release with no trigger would leave the window before its backstop arms. Keep it
equal to the checker rule's `backstop_seconds`, or the checker answers too-early
(exit 4) and the receiver retries until the rule's deadline.

**One request per release.** The item key is
`(release-assets, repo, release/<tag>, release node)`. The trigger is not in
it, so the check run, the backstop and every replay produce one request id and
at most one job. Each successful check has its own event id, so a success after
the backstop still reaches the receiver. The receiver judges once:

| checker exit | receiver |
|---|---|
| 0 complete | state `complete`, receipt, nothing filed |
| 3 incomplete | state `incomplete`, then ONE item and ONE ephemeral `task` job; a refused spawn retries the job, never the judgment |
| 4 too early | state `too-early`, exit 75 (retry) |
| 2 quarantined | state `unknown`, receipt, never paged |
| other / read failure | state `check-retry`, exit 75 |

One case is judged again: the release is not complete, and a check succeeded
after the recorded judgment. That happens when the trigger job is re-run after a
late upload. Complete closes the request as `complete`. Still incomplete keeps
the one existing job. A success older than the recorded judgment, or a replay,
changes nothing. The receiver does not close an item or stop a job that it
already started, so a fix job must read the assets first. The checker writes one
governed fact per judgment, and the current verdict is the latest one, read at
query time.

Enabling it is a deployment step, kept separate from this source.

### Before an upgrade or a rollback: drain waiting events

This applies only where `release-assets` is enabled, and only to a change
between a version that judges on the first completed check, also a failed one,
and a version that judges on a successful check.

**Why.** The two versions give a check-triggered event different ids. The older
version uses the request id. The newer one gives each successful check its own
id. The receiver recomputes the id and refuses one that it does not know (exit
2). The event then stays in the outbox and is retried without end.

- *Upgrade.* The newer receiver still accepts an older waiting event. If its
  check succeeded after publication, the event judges at once. Otherwise it
  stands in for the backstop: exit 75 until published + `backstop_minutes`, then
  one judgment. Retries are at most one hour apart, so the judgment can be up to
  an hour late. Drain anyway, so that no release depends on this.
- *Rollback.* The older receiver refuses every waiting check event of the newer
  version. Nothing in the older version can repair that, and the judgment or
  correction that the event carries is lost. Draining is required.

**See what waits.** Ask the emitter's database (`--emitter-db`, by default
`emitter.db` beside the `--state` file):

```sh
sqlite3 -readonly "$EMITTER_DB" "SELECT event_id, item, attempts, datetime(next_attempt,'unixepoch') AS next_try, last_error FROM outbox WHERE delivered_at IS NULL AND item LIKE '%:release-assets:%';"
```

No rows means that none waits. An error is not an empty result.

**Drain.**

1. Leave the old version running and the kind enabled. A receiver with the kind
   disabled refuses the waiting events too.
2. Remove the cause in `last_error`: a failed release read, a checker that is
   missing or exits with an error, or a refused spawn. "Too early" ends by
   itself at the time limit.
3. Repeat the query until it returns no rows.
4. Stop chaski and run the query once more, because a new event can arrive in
   between. If it returns a row, start the old version again and go back to
   step 2.
5. Change the version and start chaski.

**An event that is already stuck** has a `last_error` with `request id does not
match its item key`.

- *After an upgrade:* install a receiver that accepts older events, as described
  above. The next retry delivers the event. Do nothing else.
- *After a rollback:* return to the newer version, let it deliver the event,
  then drain and roll back again. If that is not possible, read the release's
  assets by hand and file the work yourself if one is missing. The row stays in
  the outbox, and the newer version delivers it after the next upgrade.

Never delete the row, mark it as delivered or change its id. The row is the only
record that this release still needs a judgment.

### Default-branch failure tasks

The graph change route recruits a task pinned to the failed commit. Configure
`required_checks` with the required **workflow names** to enable this route;
an empty list recruits no red-branch tasks. Only completed workflow failures
and timeouts qualify. Optional workflows, individual check events, cancelled
runs and nondefault branches do not recruit a task. The receiver validates the
branch, exact SHA, required workflow and run URL before filing or spawning.

The existing `(kind, repo, branch, sha)` request key and receiver ledger deduplicate
multiple failures and replays at one SHA. The filed item carries failed run URLs
and a bounded procedure: verify the merged PR and merge commit, reject automatic
reverts of reverts, compare the same jobs on the parent, rerun once, then record
FLAKE or open a revert PR for a proven REAL regression. Landing follows the normal
repository lane and completion events; the task must never poll CI. Unknown
merge identity or parent results block a revert.

This is source support for the GitHub graph route. It does not install a rule,
provide a Forgejo ingress mapper, implement a completion-event continuation in
the job controller, or demonstrate a natural red run. The merge-commit and
parent-result guards are instructions to the recruited task, not facts proven by
the adapter. Keep operational acceptance open until the deployed event path and
job ledger show one natural failure producing one verdict or landed revert.
Do not retire existing operational duties based on source tests alone.
