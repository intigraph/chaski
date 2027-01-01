# PR lifecycle: chaski recruits review, fix and merge jobs

Current handoff (`aegis-cx2`): review satisfaction emits
`job: auto-merge`, `reason: review-satisfied`, even while required CI runs.
This is a controller action, not an agent job. Shantytown rechecks the exact
head and approval policy, then enables `gh pr merge --auto --match-head-commit`.
GitHub waits on checks and uses its merge queue where configured. Mode-none
repositories emit this action for ready heads without a review. Red checks
and change requests still recruit fix tasks. Unknown verdicts still wait.
Install the Shantytown consumer first; it accepts old merge events without
spawning agents, so the producer can be upgraded afterward.

The historical merge-event descriptions below are superseded by this handoff;
no separate merge job is emitted.


**Status: source (aegis-za4f.21, half A).** Nothing runs until the emitter
below is added to a deployed rules file. Half B, the consumer that turns each
line into `st agent spawn --ephemeral`, lives in shantytown
(`st agent spawn --drain-events <jsonl>`).

```text
chaski emitter pr-lifecycle (PT2M)
  -> chaski-pr-lifecycle --config C        (verdict adapter, GitHub GraphQL reads and optional REST warnings)
  -> sink jsonl {path, project: action}    (one contract line per event_id, ever)
  -> st agent spawn --drain-events <jsonl> (half B, shantytown)
```

## Event contract

One JSONL line per needed action:

```json
{"event_id": "<sha256 of repo|pr|head|job>", "repo": "intigraph/quipu", "pr": 1354,
 "head": "<40-hex>", "job": "review|task|merge", "item": "<seed id or null>",
 "reason": "new-head-unreviewed|changes-requested|green-and-approved|ci-red",
 "observed_at": "<UTC>"}
```

`item` is the first seed id (`item_prefixes`, default `aegis`) in the PR
title, then the branch, then the body.

### Private publication records

For GitHub, optionally set `publication_dir` to the absolute path of the
controller's trusted, read-only task ledger directory. Leave it unset unless
the reader already has access to records for the configured project. The
directory (0700) and regular files (0600, at most 1 MiB each) must belong
to the reader's effective user. Symlinks anywhere in the path are rejected.
Use a separate directory from the merge inbox. Keep the action stream private.

When the title, branch and body have no item, a trusted same-repository
`wt/<owner_job>` branch selects `<owner_job>.binding-v1.json` directly.
The controller atomically publishes this UTF-8 JSON object only after it
verifies a final, completed publication. Exactly these fields are required,
each once.

| Field | Required value |
| --- | --- |
| `version`, `forge` | Integer `1` and string `github` |
| `repo`, `pr`, `branch`, `head` | Observed repository, positive integer PR number, exact branch and full lowercase 40-hex head |
| `owner_job`, `publisher_job` | Valid job names for the branch owner and final publisher: `<word>-<6 hex>` such as `raptor-3f9a1c`, or `eph-task-<token>` |
| `items` | Ordered array of one to five distinct item IDs matching configured prefixes |
| `verified`, `final` | Both JSON `true` |

A successor may publish a refreshed head on the original branch. The
controller keeps the original task first even if the successor worked on
another task. Only explicit trusted controller input can add items. Review
and triage use the first item. Merge processing checks each item separately.

Only a missing sidecar allows lookup of the legacy `<owner_job>.json`.
The completed task must name one valid item. Its verified final `publication`,
`publication_binding` and published `end_publication` must agree with the
observed PR identity. A stale, invalid or unreadable sidecar leaves the PR
unbound even if the legacy record matches. An open PR needs the exact published
head. A merged one may have later commits, see **Observation and recovery**. The reader never enumerates jobs.

The record can stand in this file or, with exactly the same fields, in the notes
of an item on the board. For an open PR the reader uses only the file and never
searches the board. For a merged one it makes an exact search when this host has
no record of the job, see **Jobs of another host**.

### GitHub PRs without a visible work item

Each tick reports a separate `WAIT` row keyed by `owner/repo#number:unbound`
for trusted, same-repository PRs without a visible or privately verified seed ID, including drafts.
Bot and branch exclusions still apply, and GitHub Actions release candidates
never appear here. Inspect the emitter's tracked verdicts
for evidence `unbound-pr` or `unbound-triage-due`. The latter appears after
`unbound_hours` (default 48) since GitHub's last update. Missing or invalid
timestamps leave the PR in attention. A private binding may already exist.

Reporting alone leaves job selection unchanged. Set `unbound_triage: true`
after the consumer accepts the `unbound-triage` task reason. For an idle,
unheld, ready PR with complete history the task asks for a private binding
check before review or merge. Change requests, failed checks and lead
interventions retain priority. Triage has its own event ID per head so it
cannot consume a later repair. Existing inventory limits still apply.

## Rules, per open PR and its current head

Drafts (unless enabled below), bot authors (`[bot]` or a GitHub Bot), `skip_authors`,
`release-please--` branches and PRs by untrusted authors (see **Trust**) are
skipped. One exception allows the GitHub Actions bot on same-repository
`release-please--`, `release-plz-` or `release-plz/` branches. The adapter
requires a complete, nonempty list of added or modified files whose names
appear in `RELEASE_FILES` in `pr_lifecycle.py`. It checks paths, not file
contents. The branch and head must match across reads. Explicit author
exclusions and additional branch exclusions still apply. This grants no
reviewer trust and leaves repository review policy unchanged.

In order, the first that applies:

| state of the current head | job | reason |
|---|---|---|
| latest verdict is REQUEST CHANGES | `task` | `changes-requested` |
| a required check failed | `task` | `ci-red` |
| no verdict | `review` | `new-head-unreviewed` |
| latest verdict is APPROVE and required checks green | `merge` | `green-and-approved` |

### Optional lead intervention for review churn

Use the existing lifecycle emitter and the same per-forge configuration
for the backstop. Enable individual repositories only after the drain
supports the lead action. For example, with `example/tools` in `repos`,

```yaml
repo_lanes: {example/tools: product}
lane_leads: {product: maintainer}
churn_bot_logins: ["checks[bot]"]
```

Supply both maps from reviewed ownership data. A repository without a
lane keeps its ordinary behavior. A mapped lane without a lead logs a
diagnostic and emits nothing on churn. PR labels, branch names, text
and authors cannot select the recipient.

For an eligible open, non-draft PR outside the merge queue, the adapter
counts distinct entries across heads. Either threshold triggers intervention,
including on a held PR. GitHub returns the last 100 reviews and last 100
comments. When either list is truncated, counts are lower bounds. A proven
threshold still triggers intervention with `changes_requested: true` because
a veto cannot be ruled out. Below threshold, a routed PR waits without
ordinary actions, even on red CI.

* Three change requests from trusted non-author formal reviews or
  `REQUEST CHANGES at head` verdicts from `verdict_logins`.
* Six issue comments from trusted logins, trusted GitHub associations or
  `churn_bot_logins`. This last list grants no verdict or PR author trust.

The lifecycle action has `job: lead`, `reason: review-churn`, `lane`,
`lead`, `change_rounds`, `trusted_comments`, `held`, `changes_requested`
and fixed diagnostic instructions in `task`. It replaces ordinary actions
while the threshold holds. The backstop also defers. The observed head
is evidence only. The event ID uses an empty head and job `lead` with
the usual forge-scoped repository and PR number. Keep the durable outbox
and deduplicate by event ID in the drain, including after pushes.

The consumer must recheck open state, current ownership, holds and vetoes,
then notify the owning lead to diagnose and coordinate correction. Never
convert this action to a review, fix worker or merge. A later approval
does not reset historical counts. The lead must coordinate any remaining
steps through the attended path. To roll back, remove the repository from
`repo_lanes` in both readers and reconcile pending lead events before
removing drain support.

### Optional stale draft tasks

Leave `stale_drafts: false` until the role supplies a fresh, per-forge
`draft_jobs` JSON file and the drain supports the action below. Example snapshot
with no current work or previous offers:

```json
{"complete":true,"observed_at":"2026-12-17T12:00:00Z","jobs":[],
 "recruits_last_hour":0,"offered":[]}
```

Publish atomically before each tick. Include every live or queued job with
`state` equal to `live` or `queued`, its `repo` and numeric `pr` and/or its
`item`. Include ended author jobs as `state: author-ended` with `repo`, `pr`
and full `head`. Absence alone does not establish an ended job. Incomplete,
future, unreadable or older than five minutes disables draft offers for that tick.

Use `pr_lifecycle.stale_draft` for expiry alerts too. A trusted, unheld draft
without a busy PR or item qualifies on an ended author job at this head or
strictly more than 48 hours since the head commit. Comments do not reset age.
The action has `job: task`, `reason: stale-draft` and a fixed `task` instruction
to finish and mark ready for normal review and auto-merge or close a superseded
draft with a one-line reason. Use `stale-draft` as the job component of the
key and event ID so later fixes at that head remain possible.

Supply prior draft event IDs in `offered` from the durable outbox and the
shared rolling recruitment count in `recruits_last_hour`. Repeated offers
keep their IDs and consume no new slots. New offers respect `max_per_tick`
(default 2) and remaining `max_per_hour` (default 6). The drain must recheck
current draft, head, ownership, deduplication and shared caps atomically.
Keep the independent backstop from recruiting the same drafts. Enable only
in a reviewed rollout and watch offers, queue and duplicates for one hour.

**Hold label.** A red head on a PR carrying a `hold_labels` label (default
`hold`) recruits no `ci-red` fix task: a hold gate fails its own check by
design, so the red is the hold working. Labels that could not be read in full
(more than 20, or missing from the answer) count as held, so unknown never
emits. A change request still recruits a fix and an unreviewed head still
recruits a review. Removing the label lets the next run emit `ci-red` for the
same head, once.

A held head also makes no landing request (`auto-merge`, or `merge` on
Forgejo). A head has one landing request, ever. If it were spent during the
hold, the consumer would refuse it, let it expire, and nothing would be left
to send when the label came off. No label event is needed: the first run that
reads the PR without the label emits the request, and the consumer lands it
with its usual guards. An opt-in backstop finds the same PR as `unarmed`.
Where review is waived, such a head gets no review request either, unless
`held_reviews` is on (see "Reviews of held pull requests").

Labels are read again just before a landing request is written, together with
the head, draft flag and state. A hold that arrived since the first read, a
moved head or an answer that cannot be read in full sends nothing. The request
stays unspent, so a later run can make it.

Two cases are not covered here. If the request was already sent before the
hold, no second one is made for that head: the consumer must arm it again, or
a push gives a new head. A change under `.github/` still needs the attended
workflow approval, with or without a hold.

A red head gets a fix task rather than a review, so a review and a fix do not
race on the same head; the fix's push re-arms the review. Approved with
pending checks waits; the run after the last required check goes green
emits the merge (within the 2 minute schedule).

**Trust.** These jobs run with no crew in the loop, so only trusted GitHub
input recruits one. A login is trusted when its `authorAssociation` on the
repo is in `trusted_associations` (default `OWNER`, `MEMBER`,
`COLLABORATOR`) or it is listed in `trusted_logins` or `verdict_logins`. A
missing association is untrusted. A PR by an untrusted author gets no job (no
auto review of a diff an outsider controls), and a review by an untrusted
login is not a verdict: a drive-by CHANGES_REQUESTED does not recruit a fix
task that would act on the reviewer's text, and a drive-by APPROVE does not
replace the independent review.

**Verdicts.** A GitHub review (APPROVED / CHANGES_REQUESTED) on the head
commit by a trusted login other than the PR author, or a comment by a
`verdict_logins` login whose first line is `APPROVE at head <40-hex>` or
`REQUEST CHANGES at head <40-hex>`, which is how crew review jobs record their
verdicts under the shared operator login. On GitHub an explicit
`trusted_logins` entry also permits a structured change request. Comment
approval still requires `verdict_logins`. A verdict for an older head does
not count, except across a main sync (below).

**Main moving does not re-arm review.** Stiwi 2026-11-28: "Stop re reviewing
things, even when main change[s]". A verdict on an earlier PR commit can
count for the head when every commit from it to the head, along the first
parent, is a merge commit whose other parents are not in the PR's own commit
list. GitHub lists every commit reachable from the head and not from the
base, so a parent outside that list is already on the base branch: the merge
brought main in (GitHub's "Update branch").

- A REQUEST CHANGES carries on that shape alone, so the head still gets a
  `task`. Carrying a block can only cost a fix job, never an unreviewed merge.
- An APPROVE carries only across merges that are **proved clean** (sattler
  2026-11-28): the merge has exactly two parents and its tree equals
  `git merge-tree --write-tree <p1> <p2>` of them, with no conflict. A merge
  with a conflict resolution, or with any edit beyond the automatic merge
  (`git merge --no-commit` plus a change), is new code, so it gets a
  `review`. The proof runs in a blobless bare mirror per repo under
  `git_cache` (fetched over HTTPS with `gh auth git-credential`), and only
  for a PR whose APPROVE sits on an earlier commit of that merge line. A tick
  with no main sync runs no git. No `git_cache`, a git failure or an octopus
  merge means unproved, and unproved does not carry.

A fresh review is still needed for an ordinary commit after the verdict,
merging another branch whose commits are in the PR, a rebase or force-push
(the reviewed commit is gone), a commit list over 100 or a parent list over
5 (unknown), an unproved merge, or `carry_verdicts_over_base_merges: false`.

**Merge path dependency.** st's merge gate (`st agent spawn --merge`,
`ephemeral.merge_gate`) accepts a GitHub APPROVE or a signed verdict only on
the **exact** head. A merge job recruited on a carried approval in a
review-required repo is therefore refused by st until st applies the same
clean-merge rule, and the job reports blocked rather than merging. Today the
only review-required repo is `intigraph/quipu`, and the deploy already drops
quipu merge events (`--skip-merge-repo intigraph/quipu`), so nothing stalls.
Enable it for another review-required repo only after st accepts carried
approvals.

**Review policy from Quipu.** Stiwi 2026-11-28 again: re-reviews waste tokens.
Each run asks Quipu's stored query `repo_review_mode` (`POST
<quipu_url>/ask`, the same query and the same fail-closed rule as st's merge
gate) once per repo that has a PR to judge. A unanimous `none` waives ordinary
review. On GitHub the adapter also reads the changed-file inventory in the
same detail query as the head. The waiver applies only when that complete
inventory proves the PR does not touch `.github/`. Workflow changes recruit
an exact-head review for the attended landing lane, even in an exempt repo.
A new head needs its own workflow approval; earlier REQUEST CHANGES still
carries across base-only merges as a veto.

| state of an ordinary exempt head | job | reason |
|---|---|---|
| latest verdict REQUEST CHANGES (carried as above) | `task` | `changes-requested` |
| required checks red | `task` | `ci-red` |
| verdicts readable, including while CI runs | `auto-merge` | `review-satisfied` |
| unreadable verdicts | none | |

A missing, malformed or truncated file inventory keeps review required.
GraphQL omits renamed files' old paths, so a rename also keeps review required
unless a current path already proves a workflow change. This conservative
classification recruits a reviewer; it does not grant workflow approval or
arm a merge. The st consumer independently verifies the exact head and the
attended approval. The merge-skip projection excludes merge jobs only and
continues to pass review and task events.

Any other policy answer (`non-author`, no row, conflicting rows), an unreadable
policy read (timeout, refusal, truncation) or no `quipu_url` keeps review
required. Forgejo's existing review policy behavior is unchanged.

**Diagnosing a missing review.** Check the contract sink before treating a
missing review job as a missing repository. A ready ordinary PR in a
`review_mode: none` repository emits `auto-merge`, not `review`, including
repositories under a personal owner alongside organization repositories.
That event proves observation, not successful arming. Read the consumer's
receipt separately: `allow_auto_merge` alone does not prove that required
checks or a merge queue protect the branch. Preserve an admission refusal
rather than changing review policy to work around it.

**Independence rests on the merge job.** Crew share one operator login, so
the PR author and a `verdict_logins` reviewer are the same GitHub login. This
adapter cannot tell an author agent's own `APPROVE at head` comment from an
independent reviewer's; either emits a `merge`. The merge job (`st agent
spawn --merge`) re-verifies head, checks and that the verdict came from a
different session than the author. Half B must not skip that check.

**Checks.** The newest run of each check name counts (a superseded CANCELLED
or FAILURE run does not linger). Required = contexts GitHub marks required
for the PR. A repo with no required checks falls back to all reported
checks. FAILURE, ERROR, TIMED_OUT, ACTION_REQUIRED and STARTUP_FAILURE are
red. CANCELLED and STALE are neither red nor green.

### Reviews of held pull requests

A hold stops the merge. In a repository with review mode `none` it also
stopped the review: the head counts as `review-satisfied`, the hold removes
that landing request, and nothing else is sent. A red hold gate and a draft
ended the same way. So a finished pull request could wait for a review that
nobody had ordered.

`held_reviews` closes that gap. It is off by default and is set for each
repository. The value is the time of the switch-on:

```yaml
draft_jobs: /run/chaski/draft-jobs.json
held_reviews:
  example/project: "2026-01-01T00:00:00Z"
held_review_metrics: /var/lib/node_exporter/textfile/chaski-held-reviews.prom
```

A held head, draft or not, gets one action with `job: review` and
`reason: held-unreviewed` when all of these are true:

- A finished job published this head. The `draft_jobs` snapshot has an
  `author-ended` row for it. A later merge that only brought the base in does
  not change that.
- No live or queued job names the pull request. A job that names only its item
  counts as well, because it can still push to the branch. This covers a
  running review and a running repair.
- The head has no verdict.
- No required check is red, apart from the checks in `hold_gates`. Pending
  checks do not delay the request, as for any other review.
- There is no line `no review yet`. It must stand alone on a line of the
  description or be the first line of a comment by a trusted login.
- The branch is not a release branch and the author is trusted.
- The pull request changed after the switch-on.

The hold stays. Nothing is merged or armed, and the landing request of the head
is not used up. The rule runs in the existing tick on the pull requests that it
reads anyway. It adds no timer and no list read. Held drafts add their detail
read.

**Once for each head.** The action has the key and the event ID of an ordinary
`review`, so the durable emitter state and the event file both stop a second
one, also after a restart. While the setting is on, an ordinary review request
for a held head waits when a job is running or the snapshot is unknown.
Otherwise it would use up the only request.

**Consumer first.** `held-unreviewed` is a new reason. A consumer that does not
know it must refuse the line. It must start a review and must not read the
review mode `none` as permission to arm: that is why the reason differs from
`new-head-unreviewed`. Publish `draft_jobs` before each tick, no more than five
minutes before it is read, and install both before the first entry.

**Switching on.** Pull requests that were held before get no event. Name them
once and order those reviews by hand:

```bash
chaski-pr-lifecycle --config /etc/chaski/pr-lifecycle.yaml --held-list
```

It reads once, sends nothing and writes nothing. `before` marks those that get
no request, `request` those that do. `not-finished` means that no finished job
is known for this head, for example after a push by hand. The other states name
what the head waits for. Exit 1 means that the snapshot was not usable.

**The number.** Each run prints, and with `held_review_metrics` publishes:

| metric | meaning |
|---|---|
| `chaski_held_unreviewed` | held, finished, no verdict, no job in progress (`request` and `before`) |
| `chaski_held_unreviewed_oldest_age_seconds` | age of the oldest head among them |
| `chaski_held_unreviewed_known` | 0 when the run could not count, then the two above are absent |
| `chaski_held_unreviewed_last_pass_timestamp_seconds` | time of the last run |

The count is unknown when the snapshot is not usable, when details are missing
or when a repository has at least `max_prs_per_repo` open pull requests. Raise
that limit above the real number. On Forgejo only a run with `merge_inbox`, and
so a tick budget, can prove that it saw every open pull request. A head with a
red check is not counted. The list shows it as `checks-red`.

To switch it off, remove the repository from `held_reviews`.

## Code-change transitions (optional)

st keeps one signed Shuttle run of `st-code-change-v1` per repository and
pull request (`code-change-<owner>--<name>-pr<N>`, with a `forgejo-` prefix on
Forgejo). Each job signs only the steps it witnessed. With
`code_change: {enabled: true}` the adapter reads `shuttle status` once per
run and recruits the job the PR's last signed transition calls for
(`code_change_routes.py`):

| Run state (last step) | Next job |
|---|---|
| `authored`, `pr-open`, or no run | the rules above, unchanged |
| `ci-green` (`ci-passed`), review mode `none` | landing |
| `ci-green` (`ci-passed`), review mode `non-author` | `review`; landing once approved on the head |
| `ci-green` (`modify`) | fix `task` while REQUEST CHANGES stands on the head; `review` for a pushed, green, unreviewed head |
| `risk-classified`, `review-required`, `reviewed`, `no-review` | nothing: a review job is between its own steps |
| `enqueued` (`approve` or `enqueue`) | landing at the head |
| `rejected` | nothing; a WAIT record `rejected` |
| `merged` | nothing; a WAIT record `deploy-verify` (`merged-awaiting-driver`) |

A landing is `auto-merge`/`review-satisfied` on GitHub and `merge`/`ci-green`
on Forgejo, the pairs st's PR-event drain admits. The drain stays the one
spawner (`st agent spawn --ephemeral`). Fix work from the rules above (red
checks, a standing REQUEST CHANGES, churn) always wins over a transition.

Every action keeps the event contract, so a transition route and the rules
above produce the SAME event id for the same head and job. Landings are
serialized per repository: at most one new landing per run, lowest PR number
first; the others are WAIT records `lane-busy` until a later run.

The last step comes from st's per-PR ledger (`ledger_dir`), and only when it
agrees with Shuttle's state. An unknown last step on `ci-green` recruits
nothing. An unreadable `shuttle status` falls back to the rules above for
every PR and logs `code-change runs UNKNOWN`. Deploy and verify are the
driver's steps: no job is spawned for them yet, because st's drain has no
reason that recruits one.

## Once, never twice; unknown never emits

- The emitter key is `repo#pr@head:job` and the event id is the contract's
  sha256, so a pair is one event ever and a new head re-arms. The outbox
  (`INSERT OR IGNORE`), the projecting JSONL sink (skips an id already in the
  file) and half B's ledger each deduplicate on it.
- `baseline_emits: true`: a needed action already true at first sight is an
  event (chaski did not watch it become needed, but it is still needed). The
  first run after enabling therefore emits a `review` for every unreviewed
  open PR across all configured repos at once. Half B's existing eph cap and
  governor bound how many run (refused events stay queued); the deploy step
  should still enable a few repos first, or accept the backlog draining at
  the cap.
- Events fire once per `(repo, pr, head, job)`, so a crashed job is not
  re-emitted for that head. Half B's ledger owns retries.
- A failed run exits non-zero, which leaves every item unchanged. A repo or
  PR the API could not read, a head that moved between the two reads,
  truncated reviews/comments (over 100) or checks, or a head with no checks
  produce no record for the step that needed them.

## Cost

Two GraphQL calls per run for up to 20 non-draft PRs (one more per further
20): an open-PR list across all repos, then head checks, the PR's commit list
(last 100, with parents), reviews and comments. A run with a landing request
adds one small call per 20 of them to read the labels again (on Forgejo, one
read per PR).
At PT2M that is about 60 calls an hour, far below the 5000 an hour limit.
It uses the `gh` login of the chaski runner. Quipu: one `/ask` per repo with
a judged PR per run (at most 10). Git: only when an APPROVE would carry
across a main sync; the first proof for a repo clones a blobless mirror, and
later ones fetch only missing commits.

## Enabling (separate, reviewed steps)

1. Install this chaski version (goldblum `automation_servers` chaski role pin
   bump; named rollback = previous pin) with an authenticated `gh` for the
   runner user.
2. Install `pr-lifecycle.example.yaml`'s top half as
   `/etc/chaski/pr-lifecycle.yaml` and its `emitters:` block into the rules
   file.
3. Point half B at `/var/lib/chaski/pr-lifecycle.jsonl`.
4. Live acceptance (source does not show it): push a commit to an open PR
   and a `review` line for the new head appears within 2 minutes, then a
   review job, with no crew action.

`chaski-pr-lifecycle --config C --fixture prs.json` runs offline against a
JSON list of normalized PRs (see `test_pr_lifecycle.py`).

## Forgejo source

Run a separate adapter/emitter with `forge: forgejo` and `forgejo_url` set to
its HTTP(S) origin, for example `https://forge.example`. `repos` remains a list
of `owner/name` strings, so the same source can monitor multiple repositories.
GitHub remains the default. Example Forgejo adapter configuration:

```yaml
forge: forgejo
forgejo_url: https://forge.example
forgejo_token_env: FORGEJO_TOKEN
repos: [owner/infra, owner/config]
trusted_logins: [operator, reviewer]
verdict_logins: [operator]
max_prs_per_repo: 30
timeout_s: 60
```

Supply the read token through the named environment variable, never YAML or
command arguments. The token needs repository/issue read access for private
PRs and comments. Redirects are refused. Forgejo supplies no GitHub author
association: only explicit `trusted_logins` and `verdict_logins` recruit work.
Review policy still comes from `quipu_url`; an absent or unreadable policy
keeps review required.

The source reads open pulls, native reviews, issue comments and head commit
statuses through `/api/v1`. Native `REQUEST_CHANGES` maps to the shared
change-request verdict; dismissed reviews do not count. The newest status ID
for each context wins. All reported contexts are considered, since this
source does not read branch-protection requiredness. Approvals are tied to
the exact head; GitHub's base-merge carry proof is not used for Forgejo.

Open PRs, reviews and statuses use at most 11 pages of 50 rows, including
an empty terminal page. Overlapping pages are deduplicated by PR number or
record ID. Issue comments are read once under the response size cap because
the endpoint repeats the thread for page parameters. Conflicting verdict or
status IDs skip that PR. A missing terminal page skips the affected repository
for open lists or the affected PR for details. Any other failed read of an open
list aborts the run, and so does one of a detail unless the run can
[resume](#time-limit-of-a-forgejo-run).

The reader sorts the full open inventory by PR number and reads at most
`max_prs_per_repo` of them per repository and run. With a `merge_inbox` it
saves the last PR it finished in the hidden file `.open-pulls` there, and the
next run continues after that one and wraps around. Without a `merge_inbox` it
rotates through groups every two minutes (UTC epoch time), so run it on the
two-minute schedule to visit every group.
A final PR read rejects closed, merged, changed-head or changed-draft PRs.

### Time limit of a Forgejo run

One PR takes about eight requests, one after the other, so a slow forge can
make a run longer than its caller allows. A killed run prints nothing. A
Forgejo source with a `merge_inbox` therefore ends its own reads:

```yaml
tick_budget_s: 75   # default. 10 to 600, below the timeout of the caller
```

- Merges get the first `merge_budget_s`, at most half of the run. The scan of
  closed PRs gets half of that and tracker reads the rest.
- Open PRs get five sixths of the time that is left, review policy included. The
  rest is for the second read before each landing request. The run then prints the
  records of the PRs it read completely. A half-read PR is dropped and is the
  first one of the next run.
- A landing request whose second read did not fit is not printed. Its PR does not
  count as done, so the next run starts with it. Requests that were confirmed are
  kept.
- Each run starts with another repository, so a large one cannot starve the rest.
- The place is saved after the records are printed. If that fails, the next run
  offers the same PRs again under the same event IDs.
- A tracker write can start only in the first half and ends with the run. The
  pending receipt then settles its outcome as usual.

A PR that cannot be read does not stop the others. The run names it, goes on
and tries it again in the next round. After three such PRs the run stops
reading and prints what it has.

Each PR without a final answer has a `WAIT` record in the output, with the key
`forgejo:owner/repo#number:read` and one of these as `evidence`:

| Evidence | Meaning |
| --- | --- |
| `landing-postponed` | no time for the second read, first in the next run |
| `landing-unreadable` | the second read failed, tried again in the next round |
| `pull-unreadable` | the PR could not be read, tried again in the next round |

A run exits with an error and prints nothing when it could not read a single PR,
when it could not confirm any landing request and finished no other PR, or when
an open list could not be read. The next run then starts after the PR that
failed. An unreadable open list fails every run until that repository can be read
or is removed from `repos`. Use `chaski-run-streak` below to get an alert when
runs keep failing.

GitHub sources have no such budget, because their reader cannot resume.

Forgejo has no auto-merge, so a Forgejo source never emits `auto-merge`.
Instead, a head whose every reported status context is terminal success (none
pending, none unknown) emits `job: merge`, `reason: ci-green`, once per head,
unless a REQUEST CHANGES verdict stands on that head, a hold label (or an
unreadable label list) parks the PR, the verdict lists could not be read, or
the head is queued. A red head still recruits the `ci-red` fix task; pending
or unknown checks emit no merge. An unreviewed head in a review-required repo
still recruits its `review` beside the merge. The `merge` action is for the
deterministic pr-risk lane (`pr-risk.py classify --forge forgejo`, then
`merge --execute` only when the dry run reports ready at the same head), not
an agent: pr-risk decides the tier and refuses anything it does not admit.
The consumer must accept `merge` + `ci-green` only for `"forge": "forgejo"`.
GitHub records are unchanged.

Forgejo actions otherwise use the same fields and job/reason values as the
current handoff above, plus `"forge": "forgejo"`. Their event IDs hash
`forgejo:repo|pr|head|job`, and emitter item keys start with `forgejo:` to avoid
colliding with GitHub. GitHub IDs and records are unchanged. Configure a
separate JSONL sink and a consumer that recognizes the Forgejo discriminator
before enabling this emitter; source publication does not install that
consumer or deploy the configuration.

## Ready work

Like [main-red](main-red.md), ready work proposes a task without a PR.
Run `chaski-ready-work --config pr-lifecycle.example.yaml` for JSONL.
Set `sd` to an executable or argv list, `quipu` (or the shared `quipu_url`)
to the server, and `graph` to the project graph. Set the required
`focus_epics` list to your epic IDs. Use an empty list to disable epic matches.

The optional `focus_items` list adds exact standalone revisions, for example
`focus_items: [{id: demo-other.4, revision: 3}]`. Each entry requires an item
ID and a positive integer revision. It adds no descendants or hauls. A later
revision must independently match an epic or another entry. An item matching
both selectors emits once in tracker order.

Each invocation runs `sd --quipu SERVER --graph GRAPH ready --json` once.
The result must be a complete list with an ID, positive integer revision,
status and labels on every row. A timeout, command failure, stderr diagnostic
or malformed snapshot fails the whole run without output. Use `--fixture FILE`
to replay a JSON list offline.

One warning is accepted. When sd 0.54 cannot read the evidence for the
directive order, it returns the same rows in the ordinary order, warns on
stderr and sets `"directive_ordering": "unavailable"` on every row. Ready work
continues if the warning has one of the fixed reasons of sd and every row has
the mark. It then logs `directive_ordering=unavailable` on stderr and adds it
to the `evidence` of each `--emitter` record. The actions and event IDs do not
change. A `partial` mark, any other reason or warning, and a mark or warning
without the other still fail the run.

Epic selection uses a dotted ID prefix or exact parent. Only open items qualify. Holds, blockers,
parked work and decision labels suppress it. A single valid `repo:owner/name`
or `project:owner/name` is required. Missing, invalid or ambiguous routes
produce no event.

Unassigned items pass the ownership check. Assigned items require a fresh
list of stopped local owners. Configure `stopped_crew_command`
as an argv list in the ready-work config. For example, on the drain host
with the same registry and socket access, use

```yaml
stopped_crew_command: [/path/to/drain/python, /path/to/scripts/stopped_crew.py, /path/to/fleet/root]
```

The helper runs in the drain's Python environment and returns a JSON array
of names. It checks both pane IDs and session names in one local snapshot.
The emitter requests the roster at most once per run with a ten-second timeout or
`timeout_s`, whichever is shorter. Missing configuration, failed reads,
diagnostics and offline fixtures leave assigned items ineligible.
Live emission also requires this helper for unassigned items. Install the
matching script with the emitter. It receives `--reports` once per candidate
batch and uses the drain's hot and archived task history, newest-report
selection and retry predicate. A done or merged report suppresses the item.
A blocked report requires the exact `retry-after:<job>:<ended>` label and a
timezone-aware update later than the report. The helper has `timeout_s`
seconds. Missing configuration, incomplete history or an invalid response
suppresses affected candidates and logs `report_state_unknown` on stderr.
Offline fixtures bypass this live read. Run the integration test with
`ST_PYTHON` set to the drain's Python executable.
Keep the drain's independent checks enabled to catch changes after emission.

The example emitter uses `--emitter` to wrap each action in a READY verdict
keyed by item and revision. Its sink projects the action to JSONL.
Repeated reads yield the same event ID for the same item revision, even
when observation time changes. The consumer checks liveness, claims, PRs
and previous job results before acting.

### Stale work blockers

Run `chaski-stale-blocker --config FILE` with the ready-work configuration.
The adapter shares its Seeds connection settings. Focus epics apply only
to ready work. Use `--emitter` for verdicts in place of action JSONL.

The adapter reads up to 512 blocked items, then reads up to 512 distinct
blockers in batches of 32. Truncated lists or incomplete batches fail the
run before output. Gate descriptions and external references are skipped.
Open work must have gone more than 24 hours since both the last update
and the latest comment. The adapter skips blockers with pending dependencies,
gates, deferrals, or decision labels.

Each action targets the blocker. The ID hashes the condition, blocker ID,
revision and task kind. Multiple dependents share that identity. The
`dependent` field supplies one witness for the drain to recheck. Before
admission the consumer must verify the live edge, revision, activity,
eligibility and job ownership. Emitting a verdict alone launches no job.

### Shared REST quota

The GitHub adapter uses GraphQL. A deployment that also checks workflow
paths over REST can construct one `pr_rest.TickBudget(limit, reserve, gh)`
per observation and pass its `requires_review` callback to the projector.
Append the resulting events before handing `budget.drain_args()` to a
compatible consumer. Keep pending events when the budget runs out. A missing
supplementary observation cannot waive a consumer's review or head checks.

The helper charges each detail and file page, checks the core balance
before dispatch and stops on an unreadable balance. At most half the tick
allocation goes to workflow probes. A positive path needs a second head
read to exclude races. Duplicate actions share one observation for the
same repository, number and head within that tick. For cross-tick ETags,
use a conditional GET transport in front of gh that scopes cached output
to the credential and exact arguments and only reuses it on HTTP 304.
The helper always makes plain single-page API requests through that
transport. It does not persist PR data or credentials.

### Investigate alerts (opt-in)

Keep this rule disabled until the protected poller export and the alert-aware
drain have been verified together. Use the ready-work connection settings
with the ordinary work board. A sample emitter for a one-minute poll is

```yaml
  - label: investigate-alert
    schedule: PT1M
    owner: example
    command: [chaski-investigate-alert, --config, /etc/chaski/pr-lifecycle.yaml,
              --generation, /run/chaski/alerts.json, --max-age-s, "60", --emitter]
    key: item
    event: investigate_alert
    from: WAIT
    to: READY
    baseline_emits: true
    timeout_s: 60
    sink:
      jsonl:
        path: /var/lib/chaski/investigate-alert.jsonl
        project: action
```

The input file must be atomically replaced by the trusted poller and
protected against worker writes. Set the age limit to one poll interval.
The JSON object contains the exact board `graph`, integer Unix nanoseconds
`observed_ns`, a boolean `complete` and up to 512 `alerts`. Only mark a
generation complete after matching bridge and Alertmanager observations
by exact fingerprint and onset. Each row follows this example

```json
{"kind":"bridge","fingerprint":"abc","startsAt":"2026-01-01T00:00:00.12Z",
 "ack_window_s":60,"sre_action":"investigate","active":true,"suppressed":false,
 "firing":true,"ack_state":"known","acked":false,"adopted":false,"test":false,
 "canary":false,"item":"work-1","keeper":"db"}
```

The poller supplies the existing tracked item or null for unbound
episodes. The adapter checks that the open item is assigned to the
keeper. It emits only when the observation is strictly past the window
from onset. The event ID hashes the condition and compact JSON tuple
of kind, fingerprint and canonical UTC onset. Board edits and repeat
polls preserve the ID. Omit `--emitter` for action JSONL.

Treat the action as a hint. The shared lifecycle drain must revalidate
the protected observation and owner at admission and dequeue, deduplicate
by event ID across queued, live and completed jobs, and retain Chaski
requester provenance. The triage job reads the runbook, measures and
reports the cause on the bound item. It must never acknowledge, silence
or edit alert rules. Disable the rule and hold pending admissions and
dequeues on rollback. Preserve the event ledger.

### PR state backstop (opt-in)

`chaski-pr-state-backstop` gives every open PR exactly one next action, so a
red, conflicted, unarmed, unreviewed or abandoned PR does not wait for a person
to notice it. It reads GitHub and Forgejo through the same readers as
`chaski-pr-lifecycle`: pass one `--config` per forge (at most one each). Each
PR gets one class. The first that applies wins:

| class | state | job | action |
|---|---|---|---|
| `held` | a hold label (`hold_labels` or settings `held_labels`), unreadable labels, or a listed operator hold, desk item or lead ruling | none | report the holder |
| `unknown` | incomplete checks, unreadable reviews or comments, or a moved head | none | none |
| `changes-requested` | latest verdict on the head requests changes | none | handled by the lifecycle adapter |
| `draft-or-stale` | draft | `task` | `finish-or-close` |
| `ci-red` | a required check on the head failed | `task` | `fix` on that head |
| `conflict-or-behind` | conflicted, or behind a base that must be current | `task` | `rebase` |
| `unarmed` | green, approved (or review mode none), auto-merge off | `arm` | `arm` through pr-risk |
| `unreviewed` | green, no verdict on the head | `review` | `review` |
| `draft-or-stale` | no commit on the head for `stale_days` | `task` | `finish-or-close` |

Everything else gets no action: `armed`, `pending`, `queued`,
`changes-requested` (the lifecycle adapter recruits that fix), `not-judged`
(bot, untrusted or release branches) and `unknown` (any unreadable fact).
Unknown never acts. Unreadable mergeability is not a conflict.

An admitted `arm` is checked once more before it is written: the PR must be
open, not a draft, on the same head and free of every hold above. Otherwise
the census shows `recheck-refused`, the ledger gets no line and a later tick
can offer it again.

The item comes from a `Bead:` line in the PR body, then the title, branch and
body. Arm actions carry `lane`: `pr-risk-arm` on GitHub (with `diff_bound`
for the repositories in `diff_bound_repos`) and `pr-risk-merge` on Forgejo,
which merges at complete green and never sets `merge_when_checks_succeed`.
Forgejo reports no "behind base" state; only an unmergeable PR is
`conflict-or-behind` there. A rebase job takes a branch checkpoint first and
never force-pushes over another author's unpublished work.

Settings live in their own file (`--settings`):

```yaml
enabled: false            # default; nothing is dispatched until true
per_tick: 2               # actions admitted per tick
per_hour: 6               # tick actions admitted per rolling hour
stale_days: 3
held_labels: [hold, needs-stiwi, desk]
holds:
  prs: {"intigraph/quipu#1654": operator}   # forgejo PRs: "forgejo:owner/name#N"
  items: {example-1: lead}
diff_bound_repos: [intigraph/quipu]
```

#### Optional inactivity thresholds

Set `stale_hours` in the backstop settings to restrict this backstop to the
listed repositories. Use the same repository keys as `holds.prs` without
the PR number. Each value must be a positive integer.

```yaml
stale_hours:
  example/project: 12
  "forgejo:example/library": 8
holds:
  labels: {hold: release-manager}
```

In this mode the backstop waits until both the PR update and head commit
are older than the threshold. Later timestamps on checks, reviews or
comments restart the wait. For a held PR, a red required check or a
conflict, only a new commit or check run restarts it: re-arming, queue
entries and notices change the PR without unblocking it. Auto-merge being
armed never suppresses that repair. Missing update or commit time, changed activity
between reads, and incomplete labels suppress recruitment. Drafts stay
with the draft workflow. Pending CI alone never recruits a finish task.
Normal lifecycle processing continues independently. Supply all active
and queued jobs from the shared pool, including ordinary lifecycle jobs.
The drain must still recheck ownership, queue, head and gates atomically
at admission. The ledger suppresses repeats for the same head and class
even if a worker exits. A changed head can qualify after its idle interval.

A stale hold emits an informational `action: hold-notice` with `job: null`
once per PR per UTC date. Route it to the owner display and retain it in
the same ledger. It consumes no job slot and never clears a hold.
`held_by` prefers the configured PR owner, then item owner, then a
`holds.labels` owner. Each mapped label also counts as a hold. An
unmapped hold shows `label:<name>` as evidence when the owner is unknown.
Omit `stale_hours` to restore the original all-repository classification
and `stale_days` fallback. Set `enabled: false` to stop backstop dispatch.

#### Admission

`--jobs` is one snapshot of every live and queued job on every forge, and
`--ledger` is the JSONL the drain reads. An action is skipped when its PR or
item already has a job, or its event is already in the ledger. The event id
hashes the forge, repository, PR, head and class, so a new head re-arms.
Initialize an empty ledger once before first use. Restore a lost ledger from
backup to preserve deduplication and hourly counts.

```json
{"schema": "chaski.live-jobs/v1", "complete": true,
 "observed_at": "2026-12-16T18:00:00Z", "expires_at": "2026-12-16T18:05:00Z",
 "jobs": [{"state": "live", "forge": "github", "repo": "example/project", "pr": 7, "item": "example-1"},
          {"state": "queued", "item": "example-2"}]}
```

`observed_at` is when the producer started to read, and `expires_at` is at most
five minutes later. Each job is `live` or `queued` and names an item, or a
forge, repository and positive PR number. State the forge in `forge` or as a
prefix (`forgejo:example/library`); a bare name alone is refused. Publish the
file with an atomic replace, and set `complete` to false when any read failed
or a job cannot be described. An empty `jobs` list is valid only in a complete
and current snapshot.

A missing, incomplete, expired, future or malformed snapshot, an unknown or
repeated field, or an unusable ledger admits nothing and exits non-zero. The
plain list accepted by earlier versions is refused too: replace the producer
before upgrading. Expiry is checked when the snapshot is used, after the PR
reads and the ledger lock, never from the file time.

Settings, snapshots, PRs and ledger lines compare repositories by forge and
name without regard to case. In settings a bare name means GitHub. Two keys for
the same repository in `stale_hours`, `holds.prs` or `diff_bound_repos` are a
configuration error, as is a `holds.prs` key that is not `owner/name#number`.
A renamed repository is a different name: use the current one everywhere.

Tick mode (the default) is run by the emitter on the same schedule as the
lifecycle adapter, so it adds no poller. With `--emitter` it prints READY
records keyed by `forge:repo#pr@head:class`, and a JSONL sink projecting
`action` appends them to the ledger.

```yaml
  - label: pr-state-backstop
    schedule: PT2M
    owner: example
    command: [chaski-pr-state-backstop, --settings, /etc/chaski/pr-state-backstop.yaml,
              --config, /etc/chaski/pr-lifecycle.yaml, --config, /etc/chaski/pr-lifecycle-forgejo.yaml,
              --jobs, /run/chaski/live-jobs.json, --ledger, /var/lib/chaski/pr-state-backstop.jsonl,
              --emitter]
    key: item
    event: pr_state_backstop
    from: WAIT
    to: READY
    baseline_emits: true
    timeout_s: 120
    sink:
      jsonl:
        path: /var/lib/chaski/pr-state-backstop.jsonl
        project: action
```

Backlog mode (`--backlog`) classifies every open PR once and prints a TSV
census: `repo pr class action item held_by dispatch`. It is a dry run unless
`--execute`, which needs `enabled: true`, takes an exclusive lock on the
ledger and appends each admitted action with `mode: backlog`. This explicit
one-shot lifts the per-tick and per-hour caps; the drain's pool cap still
paces the jobs, and the rest wait in its queue. Backlog actions do not count
against the hourly tick cap. Raise `max_prs_per_repo` in the forge configs
for a backlog run so the census covers every open PR; a truncated list is
reported on stderr.

### Preview hold endings

Set these keys in the backstop settings and run `--backlog`. Leave
`hold_end` at its default `off` to retain the original seven columns.
List mode refuses `--execute`. It sends no notices, changes no labels and
writes no ledger entries. It leaves the scheduled tick unchanged.

```yaml
hold_end: list
hold_start: "2026-01-01T00:00:00Z"
hold_gates: [hold-gate, hold-dequeue]
freeze: []
private_repos: []
```

Use the actual rollout instant for `hold_start`. An undated rollout treats
all uncommented holds as legacy. The freeze and private repository lists use `owner/name` for GitHub
and `forgejo:owner/name` for Forgejo. Only PRs carrying the `hold` label
exclude checks named in `hold_gates` (defaults shown above). Names match
exactly. For a Forgejo context like `workflow / hold-gate (pull_request)`,
the reader compares the job name `hold-gate`. With multiple ` / ` separators,
only the complete context (including the event suffix) can match. If the
context ends in a configured gate name before the event suffix, the reader
reports `hold check name ambiguous` unless the complete context is configured.

After applying the `hold` label, a trusted author can put this on the
**first line** of a PR comment.

```text
hold-v1 {"owner":"lead","kind":"order","reason":"Land the prerequisite first.","until":{"pr":"example/widget#12"}}
```

Each field must occur exactly once. Use one line of JSON.

* `owner` is a role, one of `author`, `lead` or `administrator`.
* `kind` is `order`, `window`, `review`, `workflow`, `security`, `permissions`,
  `credentials` or `decision`. Deployment stops are separate.
* `reason` is one sentence of at most 200 characters. Keep tracker IDs,
  hosts and personal names out of it. The reader checks configured names
  and prefixes and never copies the sentence into the report.
* `until` has one key. Use `{"time":"2026-01-02T10:00Z"}` within 24 hours
  of posting, `{"pr":"example/widget#12"}` for a merge on the same forge,
  or `{"item":"ID"}` for closure in the configured tracker, only in a
  repository listed in `private_repos`. PR and item waits expire after
  24 hours even if still open. Renew with a fresh comment and reason.
  Only `decision` can use `{"decision":true}`.

The newest trusted marker at or after the latest label application
wins, including the same second. A malformed newest marker, a tie between
newest comments, incomplete history or an
exhausted read budget gives `unknown`. The reader reuses lifecycle
comments and checks the label history only for held PRs. Supplemental
reads share the lifecycle `merge_budget_s` time allowance across rows,
bounded by any earlier read or tick deadline. Each call has at most 20
seconds. A full 100-event GitHub page or an incomplete Forgejo timeline
cannot establish the latest label change.

The extra TSV columns are `hold_owner`, `hold_kind`, `hold_until`,
`hold_state`, `would`, `would_reason` and `reason`. A dash means inapplicable.
Only `--backlog` with `hold_end: list` appends `reason` after all existing
columns. Read by header or ignore trailing columns. `would_reason` explains
the hold preview. `reason` explains the census classification.

The list includes each distinct observed open forge, repository and PR number
once. `not-judged` distinguishes `bot`, `skip-author`, `untrusted`,
`skip-branch`, `closed`, `not-open` and `merged`, plus `unmapped-repo` and
`draft` under stale-hour rules. A verified release head keeps its usual
exception. `unknown` includes missing or incomplete evidence and changes
between reads such as `head-drift` and `draft-drift`. Neither class dispatches.

Check exit status even when the TSV contains rows. A truncated GitHub open
page, unfinished Forgejo inventory, failed detail read or unstable snapshot
returns nonzero with an incomplete census warning. Forgejo IDs outside
the rotating detail window appear as `unknown` with `detail-limit` and also
signal incomplete coverage. No extra pages are fetched. Confirmed closure
and deliberate exclusions alone do not signal missing coverage.

States are `running`, `overdue`, `no-comment` and `unknown`. Review
`notify` and `no-comment` rows immediately. Only an uncommented hold set
strictly after rollout gets a 12-hour deadline. Older ones stay listed.

* `lift` requires an elapsed deadline, approval on the exact head, green
  required checks excluding the configured hold gates, and a mergeable, current PR.
  A draft qualifies for `lift` or `repair` only with a valid trusted
  `hold-v1` comment for the current hold. A draft lift includes “also mark ready”
  in the reason. Drafts without that evidence get `notify`.
* `repair` covers conflicts and red required checks even during a hold.
  Supply `--jobs` for a fresh snapshot of running and queued work. Missing
  job evidence prevents a repair. Supply `--ledger` to count previous
  fixes and rebases against the three per repository per UTC day. Without
  a ledger the cap applies to the preview alone. Online previews reread
  each repair candidate once before counting it, even without a hold.
  A conflict that has cleared consumes no repair slot.
* Security, permissions, credentials, decisions, frozen repositories,
  operator holds and other hold labels require attention. Workflow holds
  and workflow changes need exact-head approval. Unreadable evidence
  cannot authorize a lift or repair. `nothing` includes ordinary running
  holds, occupied jobs and exhausted repair slots.

## Close tracked work on merge

### Deployment admission contract

Use the existing lifecycle tick and its existing service identity. Set the
following keys in each forge's adapter YAML. Substitute the actual repository
allowlist, project graph, endpoint, command paths and trusted logins.

```yaml
forge: github
repos: [example/project]
gh: [gh]
quipu_url: https://tracker.example
graph: https://tracker.example/project/demo
sd: [sd]
merge_inbox: /var/lib/chaski/merges/github/demo
merge_metrics: /var/lib/node_exporter/textfile/chaski-merges-github.prom
item_prefixes: [demo]
trusted_logins: [maintainer]
hold_labels: [hold]
max_prs_per_repo: 30
timeout_s: 60
```

For Forgejo set `forge: forgejo`, `forgejo_url: https://git.example`,
`forgejo_token_env: FORGEJO_TOKEN` and a **different** directory such as
`/var/lib/chaski/merges/forgejo/demo`. Supply the read token in the named
environment variable. Only explicit trusted or verdict logins qualify there.
GitHub uses the runner's authenticated `gh api --hostname github.com`
and also honors `trusted_associations`. Admit read access to the configured
repositories' closed pull lists and individual pulls on that origin.
Forgejo uses the existing non-redirecting client under `/api/v1`.

Provision one persistent, absolute, service-owned directory (0700) per
forge and graph. Grant the service read/write access including under any
filesystem sandbox. Serialize ticks and keep clocks synchronized. Protect
the directory as tracker write authority. No webhook, new service or second
flag is needed. Removing `merge_inbox` disables both polling and draining.
Fixture mode skips both. Keep state when disabling the tick, as restoring
the same directory resumes the gap.

Admit the existing tracker command with the configured endpoint and graph,
using `sd --quipu URL --graph GRAPH <operation> --result-json`. Required
reads are `show ITEM`, `list --id ITEM --deferred --limit 1` for the reverse
edge count, and `search ITEM --full --deferred --limit 100` for implicit
dotted descendants. With `publication_dir` set, also admit
`list --all --notes-contains KEY --limit 20`, see **Jobs of another host**. Remote search requires a ready substring index. Each
linked item uses at most two exact reads and one indexed search. Across
five items this uses ten of the 25 allowed exact reads and all five searches.
An uncertain earlier write needs one `show ITEM --all-comments` instead.
A timeout, unavailable index, partial or paged response, or 100 search hits
even with `has_more=false` leaves that item unresolved until a later tick. The exact list
must return one matching row. Writes are `close ITEM --reason TEXT`
and `comments add ITEM TEXT`. Require a successful result for that graph
with no stderr diagnostics. The sole exception is one successful read-stream
client timing line for the matching `show` or `list` command. A slow read can
emit this line independently of the result envelope. All envelope and
eligibility checks still apply.

### Observation and recovery

The first tick records a local UTC starting point per origin, graph and
repository in a hidden `*.cursor` file. It imports no historical merges.
Subsequent ticks scan closed pulls by descending update time, including a
two-minute overlap bounded by that starting point. The actual merge time
must be after enrollment and no later than tick start. Each scan requests
at most 11 pages of 50 and at most `max_prs_per_repo` detail reads per
repository. Allow for these calls in the tick timeout and API budget.
A scan that reaches the detail bound or the time limit of the run delivers the
merges it verified, lists their numbers in the cursor file and logs `merge scan
... continues in the next run`. The next tick reads only the others. The
starting point moves once the whole gap is covered.
The same happens when the list changed while it was read or exceeds the page
bound. A gap beyond the page bound needs manual review.
If the list itself cannot be read, the scan keeps its previous cursor, delivers
nothing and logs `unresolved merge scan`. Existing deliveries and open PRs still
run. Deleting a cursor would discard coverage of the gap.

One bad PR never stops the scan. When its detail cannot be read or verified, the
tick logs `unresolved merge OWNER/REPO#NUMBER` with the reason, keeps the number
under `unresolved` and the time under `first_seen` in the cursor file and goes
on. Every tick tries up to three of them again per repository until they verify.

A forge writes the merge time and the update time one after the other, so a merge
up to 60 seconds later than the last update is normal. A larger difference
is unresolved. Any later change of that PR, such as a comment, gives it a new
update time, and the next tick delivers the merge. A PR whose update time is
so old that the scan ends before its page is not seen at all.

Unresolved merges and unfinished scans count in the metrics below, a scan with
the age of its cursor.

The tick verifies closed and merged detail, head and merge commits, trusted
author and matching head and base repositories. It skips drafts, held PRs,
unreadable labels and excluded authors or branches. Distinct item references
come from the branch and body. Keep **at most 5 items in the text**, counting
the branch too. Repeated references count once. Keep the body under 20,000
characters. The reader counts only the first 20,000 characters of the body.
If neither the branch nor that visible text names an item, only a job branch
qualifies for a warning or settlement. Held PRs, drafts and outside
contributions receive no warning.

With a merge inbox, a live tick warns once per eligible open PR on either
forge if either limit is exceeded. The comment gives the count and the rule
without naming items. It requires permission to post issue comments. It does
not block merging. A corrected description needs no further comment.

An over-limit merge is **settled**. The tick records the forge, repository,
number, head, reason, count, time and notice outcome in a private
`receipts/*.settled` file and removes the delivery without touching the tracker.
The same head on that PR stays settled even if the description changes.
The repository's mapped lead receives one inbox notice to close finished
items by hand. Without a mapped lead the notice goes to the log. The tick
reserves each notice or warning before sending. A failed or uncertain send
stays in the receipt and is never retried, even after a crash. Settlements
do not contribute to the unresolved count or age.

A title alone
cannot close an item. When no explicit reference exists, the same optional
private lookup can supply up to five merge targets under the same closure rules.

For a merge, the published head in the record must be the merged head or an
ancestor of it, so a commit pushed after the job ended does not lose the item.
When the two differ, the tick reads
`repos/OWNER/REPO/compare/PUBLISHED...MERGED` once per pass, within
`merge_budget_s`. Only `ahead` or `identical` with the published head as merge
base is a match. Admit that read on the same origin.

#### Jobs of another host

The record file of a job stays on the host that ran it. So a controller can also
keep the record on the board, in the `notes` of a closed item that it writes under
the name of the publisher job. The notes hold two lines and nothing else:

```text
binding-v1 github:OWNER/REPO#NUMBER;
{"version":1,"forge":"github","repo":"OWNER/REPO","pr":NUMBER,"branch":"wt/<owner_job>","head":"<40 hex>","owner_job":"<owner_job>","publisher_job":"<publisher_job>","items":["demo-12"],"verified":true,"final":true}
```

Line 1 is the search key. Its semicolon keeps `#24` from finding `#245`. Line 2 is
the record of **Private publication records** as one line of JSON, with the same
fields and the same check.

The tick reads the board only when both `<job>.binding-v1.json` and `<job>.json`
are missing here. Any record on this host, also one that does not match, is used
instead. The search is `sd list --all --notes-contains KEY --limit 20` with the
configured `sd` reader, within `merge_budget_s`. Only items whose first line is
exactly the key count, and a full page is no answer. Each matching item must
have status `closed`. An open, unknown or missing status leaves the merge unresolved. The author (`created_by`) of
each must be the `publisher_job` of its record.

A repair job publishes a newer head of the same branch, so there can be several
records. They must name the same items. Then only the newest one counts, by the
`created_at` of its item, and the merged head must fit it by the rule above. An
older record is never used, also when it would fit. One bad record among them
leaves the merge unresolved.

A merge without a match is searched at most four times, in its first pass
and then after pauses of 1, 6 and 24 hours. In between and afterwards each pass
logs the last reason, with the time of the next search or `no more board searches`.
The delivery keeps only the failed search count, last search time and reason
under `record_search`. These survive a restart. A new delivery or invalid state
starts the search schedule over.

A match uses none of the four failed searches. If a read or write leaves closure
unfinished, the next pass searches again, then once an hour while matches continue.
Only a fresh match in the current pass can supply items for closure, so a newer
publication always counts. The usual checks still decide whether each item closes.

A merge from a job branch (`wt/<job>`) that names no item in its branch or body
and has no match is never dropped. It stays in the inbox as an unresolved merge,
counts in the metrics below, and every pass looks for a record on this host again.
No item is written. The log line gives the reason:

| Reason | What settles it |
| --- | --- |
| `the publication record is unreadable`, `... is not final or does not agree with this pull request`, `the publication was refused` | a final record for this pull request |
| `the job has no publication record here or on the board` | a record on this host, or one on the board by the next search |
| `the board cannot be read: ...` | the next readable search |
| `a record on the board is unreadable`, `... was not written by its publisher`, `the records on the board name different items`, `the newest records on the board name different heads` | a person |
| `the publication folder does not exist` | a correct `publication_dir`. No record can be read until then |
| `the branch does not name a job` | a person. The branch starts with `wt/eph-task-`, but the rest is not a valid job name |
| `cannot compare the merged head with the published head ...` | the next readable comparison |
| `the merged head does not contain the published head ...` | the branch was rewritten: a record of the new head, or a person |
| `only the title names an item` | a person |
| `the branch and body name no item, and there are no publication records` | a person. This includes every such merge on Forgejo, which has no record lookup |

To settle one by hand, finish the item in the tracker and then remove the
`*-<number>.json` delivery of that pull request from the inbox, and its
`webhook-*.json` if the webhook command is in use. Merges from other branches
without an item are ignored, as are held ones. A job branch is `wt/eph-task-...` or
`wt/<word>-<6 hex>` with one of the known job words. Any other `wt/` branch without
an item is ignored without a log line.

The tick atomically publishes private (0600) JSON
deliveries before advancing the cursor, then drains them before listing
open PRs. Existing authenticated deliveries must include head and base
repository names and a complete labels array.

Epics, held, deferred or blocked items and parents with active children stay
open. So do items with an acceptance or after line or explicit post-merge
proof. Each of these gets one comment per merge that says why, for example
`Left open because child demo-ab.1 is open`. The close reason or comment
records the PR, head and merge commit. An item that is already closed gets
no write.

An open `blocks` dependency holds the item that waits, and an open
`parent-child` dependency holds the parent. `related`, `discovered-from` and
`in-haul`, the membership of a haul, hold nothing. An item with any other
dependency type stays unresolved, and each pass logs the item once with
`unknown dependency type` and the names.

A merge leaves items of type `ask` untouched. Set `no_touch_labels` to
extend this protection to items with any exact matching label (default `[]`).
This takes precedence over `keep_open_labels`. The handler logs the skip and
records a completion receipt without closing or commenting on the item.

Set `keep_open_labels` to the item labels that mean work continues after the
merge, for example `[post-merge-acceptance]`. The list is empty by default and
names match exactly. An item with such a label gets the comment `Left open
because it has the label post-merge-acceptance`, keeps its status and owner,
and counts as resolved. These are labels on the tracker item. `hold_labels`
also covers labels on the pull request. The labels are read again on every
pass until the merge is resolved. If they cannot be read in full, the item
stays unresolved and nothing is closed.

Each linked item is handled for itself. An ID the tracker reports as absent
is logged as `skipped merge reference` and does not stop the others. Only a
complete `NOT_FOUND` result for that exact item and graph proves absence. A
timeout, refusal or unreadable result is unknown and is read again.

Successful processing removes the delivery. Keep the receipts directory
across restarts to suppress redelivery even if an item is reopened.

Reads reserve nothing. An unresolved delivery stays in the inbox and every
tick tries its unfinished items again. New merges go first. The backlog then
resumes after the last delivery attempted, whose name is in `.last-delivery`.
One tick spends at most `merge_budget_s` (default 30) on tracker reads, so a
slow tracker cannot keep it from the open PRs. Keep the budget well below the
timeout of the whole tick. Writes keep the full `timeout_s`, except that a
Forgejo run with a `tick_budget_s` ends them with the run. `.read` and
`.started` files from earlier versions have no effect.

An exclusive `.pending` receipt is made only around a write and becomes the
finished receipt after a verified result. When a tick finds one, the outcome
of that write is uncertain, so it reads the item. A closed item, or a comment
starting with this merge's evidence, proves the write and finishes the
receipt. Otherwise the item stays unresolved, because a crash before the write
looks the same as a lost write. The write is never sent again. Check the
item's history, close or comment by hand as needed, and the next tick
finishes the receipt once the item is closed or has that comment.

Log lines name the repository, PR number, item and reason:

```text
pr-lifecycle: unresolved merge example/project#12 demo-ab: TrackerReadError: tracker show failed, ...
pr-lifecycle: skipped merge reference example/project#12 demo-exec: not in the tracker
pr-lifecycle: unresolved merge example/project#14: UnmatchedMerge: the job has no publication record here or on the board (next board search after 2026-01-01T10:00Z)
```

Set the optional `merge_metrics` to an absolute `.prom` path in the
node_exporter textfile directory, a different file per config. The service
needs write access to that directory. Each tick replaces the file, with
`forge` and `graph` labels:

| Metric | Value |
| --- | --- |
| `chaski_merge_settled` | private settlement receipts by forge, graph and reason, with no alert |
| `chaski_merge_protected` | newly handled merge targets left untouched by policy in the last pass |
| `chaski_merge_unresolved` | merged PRs that still need a pass, and scans that are not finished |
| `chaski_merge_unresolved_new` | those merged over an hour ago and first seen in the last 24 hours, and scans over an hour behind |
| `chaski_merge_oldest_unresolved_age_seconds` | time since the oldest of them merged or the cursor moved, 0 when there are none |
| `chaski_merge_last_pass_timestamp_seconds` | end of the last completed pass |

`monitoring/chaski-alerts.yml` alerts when `chaski_merge_unresolved_new` is not 0
and when passes stop, since the file keeps its last values then. The total and
the oldest age are for display. So an old merge that waits for a person does not
keep the alert on and hide a new one. A scan that is behind counts as new for as
long as it lasts, because it hides merges that nobody has seen.

The scan writes the time it first saw a merge into the delivery as `first_seen`,
and later passes keep it. A delivery without that field, from the webhook or an
earlier version, uses the time its file was written. Install the program before
this alert rule, because an earlier version does not write the new metric.

### Alert when runs keep failing

`chaski-run-streak` runs any scheduled command and counts its failed runs in a
row. Put it around the whole tick, inside the lock that keeps ticks apart:

```sh
flock --nonblock --no-fork /var/lib/chaski/merges/forgejo/demo \
  chaski-run-streak --metrics /var/lib/node_exporter/textfile/chaski-run-forgejo.prom \
  --name forgejo-pr-lifecycle -- TICK_COMMAND
```

The command keeps its output and exit code. Any exit code but 0 is a failure,
and so is a command that cannot start. A run that was killed together with the
counter is counted when the next one starts. Use one file per name.

| Metric | Value |
| --- | --- |
| `chaski_run_consecutive_failures{run}` | failed runs since the last success, 0 after a success |
| `chaski_run_in_progress{run}` | 1 while the command runs |

`ChaskiRunFailing` in `monitoring/chaski-alerts.yml` fires at three failures in
a row and clears after the next success. A timer that no longer starts keeps the
last value, so watch the timer itself separately.

### Provision the optional merge webhook command

The wheel includes a one-request stdin adapter. Installation starts no service,
adds no hooks and enables no lifecycle writes. Attach it only to a reviewed
ingress with TLS, bounded concurrency, request timeouts and access controls.
The tick already observes recent merges and needs no webhook. This adapter is
an optional second source. It queues deliveries and never starts a tick.
Keep both routes disabled until the installed forge versions, credentials,
directory custody, tracker permissions and offline tests have been verified.

1. Prepare independent GitHub and Forgejo lifecycle configs with explicit
   `forge`, exact `repos`, trusted authors, item prefixes, `graph`, `quipu_url`,
   `sd` and different absolute `merge_inbox` paths. Set `forgejo_url` for
   Forgejo. Use one stable service UID per route for both processes, umask
   077 and private persistent local storage supporting flock, hard links and
   directory fsync. Reuse the 0700 inbox already admitted for that forge and
   graph, keeping its cursors and receipts, or precreate an empty one under
   trusted parents without symlinks. Write a private regular `.merge-route`
   file containing the lowercase forge, LF, exact graph URI, LF. For example
   use `printf '%s\n' github https://tracker.example/project` as its content.
   Never reuse a directory for a different graph or forge. Only the adapter
   and its matching lifecycle tick may write there.
2. Use a separate high-entropy webhook secret for each route, independent
   of API and tracker tokens. Mount outside the inbox as an absolute,
   single-link regular file owned by the service UID, mode 0400 or 0600.
   Use 32 to 4096 bytes including any terminal LF, with at least 32 bytes
   after removing one optional LF. Keep command arguments and config paths
   fixed by the supervisor. Do not pass secret values in arguments or logs.
3. Accept only POST application/json pull request hooks. Reject repeated
   headers, ambiguous framing, encoded bodies and requests over 1 MiB before
   invoking the adapter. Pipe the exact body bytes to stdin through EOF.
   Start with a clean environment and map only the three headers for the
   fixed route to CGI variables (uppercase, replace hyphens by underscores
   and prepend `HTTP_`). Never use a request to choose a route's config,
   executable, environment names or credential.

| Route | Event header | Delivery UUID header | HMAC-SHA256 over raw bytes |
| --- | --- | --- | --- |
| [GitHub](https://docs.github.com/en/webhooks/using-webhooks/validating-webhook-deliveries) | X-GitHub-Event | X-GitHub-Delivery | X-Hub-Signature-256 with `sha256=` plus lowercase hex |
| [Forgejo](https://forgejo.org/docs/latest/user/repository/webhooks/) | X-Forgejo-Event | X-Forgejo-Delivery | X-Forgejo-Signature with plain lowercase hex |

Example fixed commands for the installed Python environment:

```sh
python -I -m merge_webhook --forge github --config /etc/chaski/github.yaml --secret-file /run/credentials/github-hook
python -I -m merge_webhook --forge forgejo --config /etc/chaski/forgejo.yaml --secret-file /run/credentials/forgejo-hook
```

Require `pull_request`, a closed merged PR matching the tick's targeting
policy (an item in the branch or body, or a job branch) and a signed `pull_request.merged_at` within five minutes past or
30 seconds future. Keep clocks synchronized. No backfill. Confirm actual
header and payload shapes before activation. Never substitute compatibility
headers or relax signature verification. Suppress request, header, body,
environment and credential logging. Exit 0 acknowledges durable admission,
not tracker success. Exit 1 rejects input or policy. Exit 2 indicates input
unavailability, duplicate or uncertain publication. Record only coarse
outcome counts and reconcile uncertain results privately before any retry.

The producer reserves `.delivery-*` and `.pr-*` before linking a synced
temporary file as `webhook-*.json`. Preserve both sets of reservations,
`.merge-route`, `*.cursor`, queued files and the consumer's entire `receipts/`
together across upgrades and restarts. Monitor disk capacity. A crash can leave
reservations without a queued file or an orphan `.incoming-*`. Stop both
processes and compare reservations, receipts and tracker history before
manual reconciliation. Never promote a temporary file or clear reservations
automatically.

A merge can arrive through both the webhook and the tick's scan. Both use the
same receipts, so the second delivery causes no further tracker access after
the first completes. The tick refuses to run while `.merge-route` names
another forge or graph, or is missing with webhook deliveries queued.

For rollback, disable ingress first and let a tick drain queued deliveries.
Ordinary ticks keep observing merges, so leave `merge_inbox` configured.
Removing it also stops that observation. To stop all merge processing, stop
both processes, preserve a private snapshot and then remove the key. Revoke or
rotate each hook credential separately with its route stopped. Review
outstanding deliveries and pending receipts before any reactivation. Rolling
back code does not undo tracker writes.
