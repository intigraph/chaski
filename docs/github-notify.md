# GitHub notify: a push for each outside activity on a public repo

**Status: source only (aegis-za4f.7).** Nothing here runs until an emitter
names it. This is the notifier half of the public-repo watcher. The ingress
half (the discussion and discussion_comment mappings) is camayoc #272. The
webhook events are owned by goldblum.

```text
camayoc ingress -> quipu github graph --/changes--> chaski ChangeRunner
   -> chaski-github-notify --changes            (adapter, read-only)
   -> command sink: chaski-github-notify deliver (ledger -> ntfy push | digest)
```

## What notifies

There is one READY item for each `aegis:GitHubActivity` record of these kinds
in a configured repo: `issues.opened|reopened|closed`,
`pull_request.opened|reopened|closed|ready_for_review`, `issue_comment.created`,
`pull_request_review.submitted`, `pull_request_review_comment.created`,
`discussion.created` and `discussion_comment.created`. `kinds:` narrows the
list. Edits and CI activity never notify.

| actor | route |
|---|---|
| in `crew`, in `bots`, or a login ending in `[bot]` | `digest`: recorded, never pushed |
| anyone else, including an actor the facts do not name | `push`: one ntfy message |

The receiver recomputes the route from its own crew list. A stale adapter
config therefore cannot page about crew activity.

A push's title is `<repo>#<n> <kind label> by <actor>`. Its body holds the
first line, the event kind and time, and the link, and its ntfy `Click`
header is the link. Camayoc never stores text: it keeps only @-mentions. So
the first line comes from an optional `first_line.argv` reader, which is given
the URL. Without a reader, the push says the text is not stored.

## Once, never twice

- **Item key** `github-notify:<owner/name>:github.activity.<key>`. The
  activity name is camayoc's per-delivery activity key, so a re-sent GitHub
  delivery or a replay is the same item. The event id is
  `sha256("chaski.github.notify/v1\n" + item)`. The emitter outbox keeps one
  row per event id.
- **Ledger** (`ledger:`, SQLite, mode 0600). The delivery is claimed before
  the HTTP call. Once an earlier delivery of the same id reached `sent`,
  `digest` or `ambiguous`, any later one is a receipted duplicate.
- **Retry versus ambiguous.** A delivery that fails for sure is retried
  (exit 75): a refused connection, an unresolvable host or an HTTP error
  status. When the push may have gone out, the delivery is recorded
  `ambiguous` and is never re-sent. That covers a timeout or reset after the
  request was sent, and a delivery that died mid-send (its claim lapsed while
  in `sending`). `chaski-github-notify --config C status` lists these rows.
- **Age bound.** An activity older than `max_age_minutes` (default 180) is not
  a candidate. A first start with `baseline_emits: true`, or a long outage,
  therefore cannot replay weeks of history to the phone.

## Digest

`chaski-github-notify --config C digest` prints the crew and bot rows not yet
digested. `digest --send` pushes them as one message and marks them. A
schedule for `--send` is a deployment choice. It is not set here.

## Enabling (separate, reviewed steps)

1. Deploy camayoc #272. Add the `discussion` and `discussion_comment` events
   to every public repo's ingress webhook through goldblum, never by hand.
2. Copy `github-notify.example.yaml` and set `repos`, `crew`, the ntfy topic
   and the token file.
3. Add the emitter:

   ```yaml
   emitters:
     - label: github-notify
       trigger: changes
       schedule: PT24H
       owner: stiwi
       command: [chaski-github-notify, --config, /etc/chaski/github-notify.yaml, --quipu, http://quipu.svc:3030, --changes]
       key: item
       event: activity_observed
       from: WAIT
       to: READY
       baseline_emits: true
       timeout_s: 60
       sink:
         graph:
           severity: info
           action: [notify]
           comment: Public repo activity (aegis-za4f.7)
           condition: "SELECT ?focus WHERE { ?focus a <http://aegis.gastown.local/ontology/GitHubActivity> } LIMIT 0"
           token_file: /etc/chaski/quipu-token
         command:
           argv: [chaski-github-notify, --config, /etc/chaski/github-notify.yaml, deliver]
           timeout_s: 60
   ```

4. Live acceptance (this source does not show it): a test comment on a
   scratch discussion and a test issue comment each reach the phone within
   2 minutes as exactly one push, and a crew comment produces no push.

The drafting watch job (item 3) is `chaski-github-watch`. It reads this same
config file; see `docs/github-watch.md`.

The adapter runs offline against `{"episodes": [{"episode": ...}]}` with
`--fixture`. See `test_cli_adapter_runs_offline_against_the_fixture`.

## Durable issue inbox

Use a separate instance of the change emitter above with its own label
(`github-issue-inbox`), ledger and config path in both commands. Replace
the ntfy settings with the administrator binding from deployment configuration.
For example, a sandbox config looks like this.

```yaml
version: 1
graph: https://camayoc.local/operational/github
repos: [example/sandbox]
crew: [example-maintainer]
bots: []
ledger: ~/.local/state/chaski/github-issue-inbox.db
issue_inbox:
  administrator: example-admin
```

Populate `repos` with every managed repository covered by ingress. Update
the administrator binding when the role changes. The service needs read
access through `gh` and permission to use durable `st inbox broadcast`.

Every issue opening qualifies. An outside comment on an older issue can
also trigger its first pointer. Comments need an actor outside the configured
crew and bots and a matching issue URL. Pull request comments are excluded.
The receiver uses one key per repository and issue number across both events.
It reads the issue author and title with `gh issue view` on demand because
ingress omits the title. There is no GitHub polling. Failed lookups retry,
and send retries reuse the stored message and delivery key.

After deployment, open an issue in a configured sandbox. Check that exactly
one durable administrator pointer arrives within five minutes with the
repository, number, author, title and link. Replay the opening and add an
outside comment. The inbox should still contain one pointer for that issue.

### Delivering the issue inbox through Alertmanager

When the chaski host has no inbox tooling, set `issue_inbox.delivery:
alertmanager` and give the emitter an `alertmanager` sink in place of the
command sink. The deployment's existing alert route then delivers the
pointer, so no `gh` or `st` runs on the chaski host.

- Items are keyed per issue (`github-notify:<owner/name>:github.issue.<n>`).
  The opening, a replay and any later outside comment share one item, one
  event id and one alert. The item keeps its first activity.
- Each record names `issue_inbox.administrator` as recipient. The sink turns
  that into the alert's `keeper` label.
- The sink's `summary` can use `evidence_<field>` for the request fields,
  for example:

```yaml
    sink:
      graph: { ... }
      alertmanager:
        url: http://alertmanager.example:9093
        alertname: GitHubIssueOpened
        severity: warning      # an info route may be silenced
        ttl_s: 420             # resolve before the escalation timer pages a second tier
        labels: {component: github-issue}
        summary: "GitHub {evidence_label} on {evidence_repo}#{evidence_number} by @{evidence_actor}: {evidence_url}"
```

The title is not in the pointer: ingress does not carry it, and this path
makes no GitHub call. The link is the payload. Route the alert on its own
matcher with `group_by` that includes `item`, so a second issue is not held
behind the first group's `group_interval`.
