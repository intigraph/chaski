<p align="center"><img src="https://raw.githubusercontent.com/intigraph/chaski/main/assets/thread-workshop/chaski.png" width="704" alt="chaski: A winged envelope carries an event onward. Original pixel art in the Thread Workshop style."/></p>

# Chaski

Reactions and notifications when your knowledge graph changes. Chaski keeps
notification delivery separate from the facts that triggered it.

## Why you would want it

- **React to graph changes:** evaluate rules when relevant facts change.
- **Handle time-based conditions:** schedule checks for deadlines and expiry.
- **Preserve uncertainty:** a timed-out query does not resolve a firing condition.

## Install

```sh
curl -fsSL https://raw.githubusercontent.com/intigraph/chaski/main/install.sh | sh
```

Python 3.11+ with venv/pip, curl, and a Linux or macOS shell. Downloads the latest checksummed wheel into its own virtual environment;
command links go in `~/.local/bin`. Add that directory to `PATH`.

Set `STACK_INSTALL_ROOT` on the receiving shell for another prefix.
Pinned releases, alternatives, configuration and removal are in the
[installation and usage reference](https://github.com/intigraph/chaski/blob/main/docs/installation-reference.md).

## First success in three commands

![Animated terminal: Chaski preserves a firing state through UNKNOWN, then resolves it](https://raw.githubusercontent.com/intigraph/chaski/main/docs/demos/terminal/demo.svg)

The real reactor uses synthetic offline query outcomes; no graph or notification
sink is connected. [Read the transcript](https://github.com/intigraph/chaski/blob/main/docs/demos/terminal/transcript.txt) or
[reproduce the recording](https://github.com/intigraph/chaski/blob/main/docs/demos/terminal.md).

Inspect the installed receiver's options:

```sh
chaski --help
```

Then choose an explicit source and sink in the [configuration guide](https://github.com/intigraph/chaski/blob/main/docs/installation-reference.md).
Installation alone starts no receiver or scheduled job.

![Conceptual mechanism: Unknown preserves the last known verdict](https://raw.githubusercontent.com/intigraph/chaski/main/docs/demos/mechanism.svg)

## On your own data

Choose a rule, source and notification sink in the
[configuration guide](https://github.com/intigraph/chaski/blob/main/docs/installation-reference.md). Rules select the nodes
currently firing; a conclusive result can resolve them, while UNKNOWN retains
the prior verdict. Use the [offline demo](https://github.com/intigraph/chaski/blob/main/docs/demos/terminal.md) to observe that
lifecycle before configuring a receiver. Adapter setup and actual event coverage
must be verified separately.

See [GitHub merge notices](https://github.com/intigraph/chaski/blob/main/docs/github-merge-notice.md) to show a short text
notification on a PiPup-compatible display after a pull request merges.

## Wire it into your agent

Run `chaski prime` (`--brief`, `--json`, `--static`, or `--section core`) before
receiver setup. See the [primer](https://github.com/intigraph/chaski/blob/main/docs/agent-primer.md) and
[skill](https://github.com/intigraph/chaski/blob/main/skills/chaski/SKILL.md). Prime reads only explicit sources and starts no
receiver, adapter or delivery. Give the agent the explicit source and sink
configuration rather than assuming installation activated them.

## Before you start

The installer needs Python 3.11+ with venv/pip, curl and Linux or macOS.
A live receiver needs a configured source, rule inventory and sink. Review
credentials and delivery behavior before starting it. The embedded demo uses
synthetic offline query outcomes and sends no notifications.

## What's next

- [Documentation](https://github.com/intigraph/chaski/blob/main/docs/installation-reference.md): receiver and adapter setup.
- [Configuration inventory and proposed shapes](https://github.com/intigraph/chaski/blob/main/docs/configuration/README.md) for review.
- [Agent primer](https://github.com/intigraph/chaski/blob/main/docs/agent-primer.md): bounded orientation.
- [Offline demo](https://github.com/intigraph/chaski/blob/main/docs/demos/terminal.md): reproduce the lifecycle without a graph or sink.

A published book root has not been verified; these links use checked-in source.

### Related tools and repository knowledge

- [Tambo](https://github.com/intigraph/tambo): guided stack installation and verification.
- [Camayoc](https://github.com/intigraph/camayoc): governed memory and vocabulary.
- [Detailed examples and agent setup](https://github.com/intigraph/chaski/blob/main/docs/installation-reference.md).

**Load this repository’s graph:** public repository-pendant assets have not yet been verified. When a release supplies the archive, checksum and provenance, follow the [verified import workflow](https://intigraph.github.io/quipu/sharing/index.html): extract the share directory and use `quipu import SHARE_DIR --db repository.db`. Import stages knowledge; ROOT stays unchanged.

## 🧺 The stack

<!-- stack-table:start -->

The Quipu stack is built around a governed, bitemporal knowledge store: shared
facts, decisions and work history your agents can query. Quipu can check writes
against your rules, records where each fact came from, and answers what was true
when.

| tool | what it gives your agents |
|---|---|
| [tambo](https://github.com/intigraph/tambo) | 🧰 Agent Platform Toolkit - installs and configures the quipu stack |
| [quipu](https://github.com/intigraph/quipu) | stores shared facts with provenance and history; can check writes against your rules |
| [camayoc](https://github.com/intigraph/camayoc) | prepares knowledge and vocabulary for Quipu, with checks before it is admitted |
| [quechua](https://github.com/intigraph/quechua) | shared vocabulary and shapes for interoperable knowledge |
| [chaski](https://github.com/intigraph/chaski) | reacts to graph changes and delivers governed notifications |
| [bobbin](https://github.com/intigraph/bobbin) | indexes your codebase and injects context from that index and Quipu knowledge |
| [yupana](https://github.com/intigraph/yupana) | shows code impact and can read policies from Quipu to govern agent actions |
| [desire-path](https://github.com/intigraph/desire-path) | turns agent mistakes into feature requests; works on its own without Quipu |
| [seeds](https://github.com/intigraph/seeds) | a work item tracker backed by the Quipu knowledge base |
| [shantytown](https://github.com/intigraph/shantytown) | runs crews of AI agents on work items, triggered by hand, on a schedule or by events; can share work and memory through Quipu |
| [rikuy](https://github.com/intigraph/rikuy) | live brief: status, graphs, watches and signed decisions over Quipu |
| [shuttle](https://github.com/intigraph/shuttle) | runs signed agent workflows and keeps their records in Quipu |

<!-- stack-table:end -->


## Contributing

See the repository tests and documentation checks before submitting a change.

## 📜 License

[License](https://github.com/intigraph/chaski/blob/main/LICENSE).

### Directive deadline conflicts

For incremental trace and lapse views, `chaski_emitter_deadline_conflicts_total{emitter="..."}`
counts each committed UNKNOWN observation marked as conflicting traceability
deadlines. Repeated observations count again. The counter resets on runner
restart. A successful batch can include conflicts. The prior verdict and outbox
remain intact while other items proceed. A later change or reconciliation can
supply a definitive verdict.

To collect evidence, pass an authorized text stream to
`ChangeRunner(..., deadline_stream=stream)`. The runner writes and flushes
each diagnostic directly. The caller owns the stream and its access controls.
Without a stream, the runner only counts conflicts. A write or flush exception
increments `chaski_emitter_deadline_write_failures_total{emitter="..."}`.
Neither the exception nor the evidence goes to application logs or stderr.
Each warning includes a bounded item key and the first two timestamps. Unsafe keys and
malformed dates are suppressed. Metrics contain only the emitter label.

### Daily directive backlog

For a verdict adapter that distinguishes `NOT_LAPSED` from `LAPSED`, set
`directive_backlog_jsonl` to a dedicated local file. For example, this
configuration uses two local receivers for a dry run.

```yaml
emitters:
  - label: directives
    schedule: PT15M
    owner: triage
    command: [directive-inventory, --json]
    event: lapse
    from: NOT_LAPSED
    to: LAPSED
    baseline_emits: true
    generation_event_ids: true
    resolve_recovery: true
    directive_backlog_jsonl: /var/lib/chaski/directive-list.jsonl
    sink:
      jsonl: /var/lib/chaski/transitions.jsonl
```

For rollout, keep the existing label, adapter, state database and firing
sink. Create a writable parent directory and point a read-only daily report
at the list file. Keep that file out of alert and command pipelines. The
list bypasses the firing sink entirely. Each JSON line contains a stable
`event_id`, UTC `day`, `emitter`, snapshot time (`observed_at`) and sorted
`items` with item key, evidence and first observation time. Retain the file
for deduplication. A failed append retries the frozen snapshot with backoff.

The first tick with unresolved backlog each UTC day freezes that day's list.
Later additions appear the next day if still open. Empty days produce no
line. UNKNOWN and failed reads preserve last known state. Use the adapter's
`{"scope": [...], "records": [...]}` envelope for sparse updates. Omission
within scope or from a complete list ends tracking. A returning overdue item
starts another baseline. Only an observed NOT_LAPSED to LAPSED transition
pages, even if the adapter changes its event ID while overdue. Transition IDs
include the generation so reopening can page again. Routing uses recipient,
assignee, owner, then the configured owner. Keep supplying deterministic
event IDs for all LAPSED records. Leave `missing_is_from` disabled.

On upgrade, tracked generation-zero lapses join the backlog using the last
stored update as the best available observation time. Later generations
retain their existing routing. Historical pending deliveries still retry
unchanged. To roll back, remove `directive_backlog_jsonl` and restart with
the same database. Keep `generation_event_ids: true` while any policy-era
firings are open. Switching to raw adapter IDs can make an unchanged lapse
look like a new event. Removing the list option pauses list retries and
restores ordinary baseline behavior. Review `baseline_emits` before restarting.
