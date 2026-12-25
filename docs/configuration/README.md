# Moving reaction configuration into Quipu

**Opt-in runtime reader.** The draft vocabulary still requires review. The
reader installs no schema and activates only with `--definitions`. A person must accept the vocabulary and [Core shapes](proposal.ttl)
before adoption. Scope is the installed commands in [pyproject.toml](../../pyproject.toml)
plus the standalone runtime adapters in this checkout. Build tools, the installer,
test runners and the private configuration of child programs are outside that boundary.

## Running from a named graph

Use `chaski --quipu URL --definitions host.yaml --state cursor.json` with a
dedicated definitions graph and the usual initialized, source-bound change
inbox. Use `--once` to read and evaluate rules without starting the stream.
The following example binds one reviewed adapter and sink on the host.

```yaml
graph: urn:example:definitions
profile: "urn:example:reaction-profile:"
members: [operator]
adapters:
  "https://example.org/config/reader":
    [chaski-github-routes, --quipu, "https://example.org", --config-json, "{routing}"]
sinks:
  audit:
    graph: {token_file: /etc/chaski/token}
```

Use the rule, emitter, sink and policy fields in [the example](example.ttl).
The runtime subset requires a positive integer `p:definitionTx` on each
declaration. The trusted publisher supplies the source transaction that
last changed that record, including reverts. Do not infer it from the
consumer cursor. The loader rejects a revision regression or changed fields
at the same revision. It relies on the publisher for the initial revision.
Exclude draft recruitment links and AgentType records, and explicitly enable
at least one rule. The disabled design example alone cannot activate.
Graph sinks link to an enabled rule. Adapter IRIs and sink names resolve
only against host bindings. A routing adapter receives the effective repository
policies as one JSON argument at `{routing}`. The host retains the membership
list. The existing routing parser supplies its defaults. Review them before
cutover. Keep scheduled jobs in their own graph and use the existing
`scheduled_jobs` host block for their pins.

The reader requires a complete flat query response with a matching count and
`truncated: false`. A startup failure exits with UNKNOWN. A failed refresh
keeps the last complete snapshot and retries after the poll interval. In
stream mode committed writes to the configured graph wake the reactor.
A pending delivery delays replacement of its runner. Each new outbox entry
records the latest transaction across its emitter and referenced definitions.
Graph sink receipts check that value. The rule firing metric
`chaski_rule_firing_definition_tx` retains the starting revision until resolution.

File rules, emitters and routing remain available with a startup deprecation
warning until all hosts have migrated. Do not combine `--definitions` with
`--rules` or `--emitters`. Hosts requiring the global request budget should
keep file mode until graph refresh supports that budget.

## Who sets the values today?

The following is an inventory of readers and deployment sources. A template
establishes the writer and possible inputs. It cannot establish what a running
process loaded. No live unit, launch agent or rendered file was available in
this checkout. Keep these distinctions when comparing the two hosts.

Every chaski process of one deployment also reads the file named by
`CHASKI_OPERATOR_CONFIG`: `operator_names` (label `needs-<name>`, title prefix
`ask <name>`, reserved owner) and `legacy_vocabulary` (address of older stored
facts). Set the variable for every unit before installing a release that needs
it: without it the neutral defaults apply, so older hold labels no longer hold
and older facts are not found. A named file that is missing or invalid stops
the process.

| Host or role | Authority to check for effective values | Inputs and custody |
|---|---|---|
| Crew host user services | The workstation operator sets overrides in the deployment's configuration. Service templates render the files. | Under `~/.config/chaski/`, timer adapters use `pr-lifecycle.yaml` and `forgejo-pr-lifecycle.yaml`. Graph service uses `github-routing-rules.yaml`, `github-routing-emitters.yaml`, `github-change-source.json` and `github-routing.yaml`. The latter feeds both route selection and delivery. Optional check-failure helper owns `pr-check-failure-trigger.yaml` and its spool. |
| Crew host routing | Portfolio owner supplies required workflows by repository, administrator and verdict logins. Template selects triage, disables merge and clears release jobs. Only repositories with selections enter the map. | The deployment supplies executable prefixes for the work-item client and spawner, graph credential path and metrics port. User service owns `~/.local/state/chaski/` including `github-cursor.json`, `github-emitter.db`, `github-work.db`, git cache and PR, main-red and ready-work JSONL files. Effective flags, overrides and enablement require unit read-back. |
| Mac | Local installation operator controls service arguments, environment, credential references and state root. Actual writer, enrollment, overrides and enabled readers **unknown**. | Earlier enrollment evidence concerns package selection only. No confirmed Mac plist or rendered configuration. Apply every reader row below to the Mac as well. Neither a Linux path nor a sample notification file is evidence of a Mac installation. |
| Automation host | The deployment operator manages the service, rule and emitter templates. Ingress portfolio supplies activity repos. | System unit uses `/etc/chaski/rules.yaml` (canary), optional `emitters.yaml`, credential files and activity config, `/var/lib/chaski/{cursor.json,emitter.db,github-notify.db}`. Unit sets endpoint, metrics and poll flags, optional budgets, write interval and explicit stream choice. Do not attribute these to either workstation without evidence. |

The crew host's graph unit template checks the source identity with
`--check-change-source` before starting the stream. It sets `--quipu`, `--rules`,
`--state`, `--emitters`, `--emitter-db`, `--metrics-port`, `--changes-stream`
and optionally `--adapter-drain-interval`. The optional trigger helper's graph,
repos, default_branch, max_age_minutes and window_days belong to routing
policy. Its spool directory stays local.

For each host, reconcile the service manager's effective argv and environment
**names**, release and service user against the rendered files and their managing
role. Follow each adapter's config argument and sink path. Record setting name,
writer, override source, active/disabled and last observation in private deployment
evidence. Compare non-secret values locally. Never export credentials, environment
contents or ledger rows. An unresolved owner or source blocks that host's cutover.

## Property register for both hosts

**G** moves to a governed declaration in the named graph. The declaration owner
approves its meaning. **H** stays under the host operator's control, including
local trust limits, executable bindings and the paths to mutable state. The
process owns state contents. One-shot inputs and outputs are marked H because
they never become desired configuration. A flag naming a file is H even where
the file's policy becomes G. Defaults come from the cited reader until overridden.
Groups below use dotted paths relative to each record.

### Reactor and emitters

| Reader / record | G and owner | H |
|---|---|---|
| [Rule.from_dict](../../chaski.py), rules YAML `rules[]` | ReactionRule owner sets label, owner, condition, severity, action, triggerKind, schedule, eventTypes, enabled, comment. Normalize scalar action to a set and split comma-separated eventTypes. | File selection. interval_s is computed. Preserve the old enabled default explicitly during review, load new records disabled. |
| Same file `scheduled_jobs`, [runner](../../quipu_scheduled_jobs.py) and standalone job YAML | ScheduledJob owner supplies label, owner, recurrence/start/timezone or deadline, grace, host scope, workflow/version/digest, focus, params, enabled and shadow per [schedule contract](../quipu-scheduled-jobs.md). | Block enabled and shadow are local gates. graph, host, pins, state (default sibling scheduled-jobs.db in reactor), ns, token_file, textfile, shuttle_argv, shuttle_agent, terms, timeout_s, retry_s, outcome_poll_s. Standalone quipu or reactor endpoint. |
| [Reaction reader](../../quipu_reactions.py) standalone YAML | Reaction owner supplies rule identity and trigger, enabled/shadow, assignsWorkflow, workflowVersion, workflowDigest and recruitsJob. | quipu, graph (trusted read scope), pins, terms (all vocabulary overrides), state (damper), ns, token_file, shuttle_argv, st_argv, timeout_s. |
| [load_emitters](../../chaski.py), emitter YAML `emitters[]` | Emitter owner sets label, owner, trigger, schedule (also change backstop), key, event, from, to, baseline_emits, generation_event_ids, missing_is_from, resolve_recovery, renew_interval_s, drain_interval_s, sink links and logical adapter. | command argv, timeout_s and directive_backlog_jsonl path. External trigger omits command. resolve_event is rejected. |
| [commands](../../camayoc_command_sink.py) map | Command publisher owns name, parameters by name (positional, type, optional), idempotent, dedup. Bind by command identity. | Installed cy executable and PATH. |
| sink.jsonl | Sink owner sets project and logical destination. | Scalar path or path key, append log and replay index derived from event_id. |
| sink.graph | Reaction owner sets severity, action, condition, comment. Inherit emitter label, schedule, owner and external event type. | token_file, vocabulary (explicit receiver compatibility), endpoint. |
| sink.alertmanager | Alert owner sets alertname, severity, labels, kind_overrides, summary, ttl_s. | url, user, password_file. |
| sink.command and sink.camayoc-command | Command owner sets logical command, bind by parameter (path or const), match guards. | Legacy argv, both timeout_s values and call ledger. |
| [sink.scheduled](../../scheduled_sink_factory.py) | Schedule owner sets scope.job, revision, host, agent, workflow and delivery_ttl_s. | scope.manifest_sha256 pin, ledger, workers, capacity, shuttle.{executable,config,config_sha256,timeout_s}, execute.{argv,cwd,env,result_fd_env,timeout_s,output_limit}. Verify config bytes on each use. |
| [Catalogue JSON](../../scheduled_catalogue_adapter.py) | Same scope split. Schedule owner sets version, projection.{graph,target,owner,anchor_s,timezone,effective_at,max_lateness_s}, v1 interval_s, v2 weekday/local_time or v3 repeat_count. | File pin and reader.{executable,root,env,timeout_s,output_limit}. |

### Routing and sidecars

| Reader / record | G and owner | H |
|---|---|---|
| [github-routing.yaml](../../github_routes.py) | RoutingPolicy administrator sets version, graph (source data), administrator, members, review_predicate, window_days, defaults and repos keyed by repository. | ledger shared with [github_work](../../github_work.py). |
| defaults and each repos override | Portfolio owner sets enabled_kinds, default_branch, review_after_minutes, required_checks, approval_sources, merge.{enabled,spacing_minutes,lease_minutes}, triage.enabled, stale_prs.{enabled,approved_after_minutes}, release.{jobs,include_prereleases,window_hours}, release_assets.{trigger_check_run,backstop_minutes}. Merge per section before validation. | triage.forgejo_url. |
| Top-level delivery blocks | Administrator sets crew_reviews.{enabled,reviewers,reviewer_roles}, release_assets.actor, work_items.{kind,labels,priority,parent}, spawner.kind and recruitment target. | crew_reviews.{sdk_sha256,st_bin}, release_assets.{checker_argv,release_argv,timeout_s}, work_items.{argv_prefix,env,path}, spawner.{argv_prefix,env,timeout_s}. Child identity and grants stay locally bounded. |
| [PR lifecycle](../../pr_lifecycle.py), including Forgejo variant and main_red | Forge policy owner sets repos, forge, verdict_logins, trusted_associations, trusted_logins, item_prefixes, skip_authors, skip_branch_prefixes, hold_labels, max_prs_per_repo and carry_verdicts_over_base_merges. | gh, git, git_cache, quipu_url, forgejo_url, forgejo_token_env and referenced credential, timeout_s. |
| [ready_work](../../ready_work.py) and stale_blocker / investigate_alert | Work queue owner sets graph and focus_epics. | sd, quipu or quipu_url, timeout_s. |
| [PR backstop settings](../../pr_state_backstop.py) | Review owner sets enabled, per_tick, per_hour, stale_days, stale_hours, held_labels, holds.{items,prs,labels}, diff_bound_repos. | Jobs snapshot, lifecycle configs, ledger and locks. |
| [Stale work producer settings](../../stale_deadlines.py) | Review owner sets enabled and held_labels. | consumer and facts argv, state path, timeout_s and GitHub lifecycle config. |
| [Activity / notify](../../github_notify.py) and [watch](../../github_watch.py) YAML | Notification owner sets version, graph, repos, crew, bots, kinds, max_age_minutes, issue_inbox.{administrator,delivery}, ntfy.priority, watch.{item,job}. | ledger, first_line.argv, ntfy.{url,topic,token_file,timeout_s}. Treat topic as a private delivery address. |
| [Merge notice](../../github_merge_notice.py) YAML | Display owner sets version, enabled, graph, repos, max_age_minutes, window_minutes, timezone, quiet_start, quiet_end, device.{name,denylist}, display.{duration,position,title,titleColor,titleSize,messageColor,messageSize,backgroundColor}. | ledger, sentinel kill switch, first_line.argv, device.{host,port,timeout_s}. |
| [Failure families](../../failure_family_adapter.py) | Policy owner already supplies ConfigSetting description with window_seconds, default_threshold, family_thresholds, default_owner and tool_owners. | Local aggregation database, executable and trusted policy selector. |

## Invocation register

Every option below is **H** unless marked **G**. The service operator sets
persistent arguments, the invoking operator owns diagnostic, migration and
offline inputs. Output paths are included to distinguish them from sources.
All parsers have local help (`-h`, `--help`), with `--version` where registered.
Names below use module paths without the .py suffix, with command aliases for prime, demo and disposition. See the script table for installed aliases.

| Entry | Flags and actions |
|---|---|
| chaski_version | Shared --version option |
| chaski | --quipu --rules --definitions --state (legacy cursor JSON) --metrics-port --event-poll --once --emitters --emitter-db (default sibling emitter.db, SQLite inbox/outbox, receipts and transaction cursor) --emitter-write-interval --adapter-drain-interval |
| Resource and stream controls | --request-budget-rate --request-budget-burst --request-budget-max-window-rate --adapter-call-requests --reconcile --no-reconcile --reconcile-max-lag-tx --reconcile-max-backlog --reconcile-cooldown --changes-stream --no-changes-stream |
| Source custody | --bind-change-source --check-change-source --init-change-inbox --change-source --expected-change-cursor. Identity JSON contains store_id and log_epoch. Never infer either from the last cursor. |
| chaski prime | --brief --json --static --section --rules --emitters --state --emitter-db (alias --inbox) --metrics-url. Reads package metadata or pyproject.toml and selected local metadata. |
| chaski demo | run/status --state --focus. Synthetic demo.json under XDG_STATE_HOME or ~/.local/state, in chaski/. |
| once | --emitters --label --state (emitter database) --quipu --metrics --write-interval and a sibling .lock. |
| external_event | --emitters --label --state (emitter database). Event JSON comes from stdin. |
| quipu_reactions / quipu_scheduled_jobs | --config --dry-run |
| github_routes | --config --config-json --quipu --quipu-timeout (seconds, default 5, greater than 0 and below 15) --operation (X-Quipu-Operation label) --fixture (episode JSON) --describe --changes --brief --brief-output --render-reviewers (render crew_reviews from a complete local crew registry JSON on stdin; leads are excluded and an empty pool is refused) |
| github_watch | --config --quipu --fixture (episode JSON) --describe --changes |
| github_notify | --config --quipu --fixture (episode JSON) --describe --changes deliver/digest/status --send |
| github_merge_notice | --config --quipu --fixture (episode JSON) --describe --changes deliver |
| github_work | --config deliver or lane status --repo --json or lane release --request --outcome |
| pr_lifecycle / main_red | --config --fixture (PR or head rows respectively) |
| merge_webhook | --forge (github or forgejo), --config (lifecycle configuration) and --secret-file (path to the webhook secret) are required. Read the raw request body from stdin. See the [webhook setup](../pr-lifecycle.md#provision-the-optional-merge-webhook-command) for signature headers and inbox requirements. |
| ready_work | --config --fixture (ready rows) --emitter |
| stale_blocker | --config --emitter |
| stale_work | --config --state |
| forgejo_main_red | --config (routing) --origin --input (run JSON), **G** --repo allowlist |
| pr_state_backstop | --settings --config (repeatable) --fixture --jobs --ledger --emitter --backlog --execute |
| stale_deadlines | --settings --config --fixture --lapsed --holds --plan |
| investigate_alert | --config --generation (JSON) --emitter, **G** --max-age-s (freshness policy) |
| failure_family_adapter | --quipu-server --policy-iri --dp --db |
| scheduled_catalogue_adapter | --config --config-sha256 --describe --changes |
| emitter disposition | list/plan/apply/verify --db --cursor --plan --expected-plan-sha256 --reason --ruling-ref --emitter --created-before --expected-count |
| scheduled_expiry | plan/apply/verify --db --cursor --plan --expected-plan-sha256 --reason --ruling-ref --slots --emitter --created-before --expect-never-claimed --expect-claimed-unknown |
| recovery_migration | plan/apply/verify --db --cursor --plan --expected-plan-sha256 --reason --ruling-ref --log --expect-refreeze --expect-null-scope --expect-missing-prior |
| state_key_migration | --db --plan --plan-json --apply --dry-run --backup |
| source_epoch_migration | plan/apply/promote --db --before --after (protected source backups) --plan --operation --expected-cursor --state --expected-plan-sha256 --origin-db --origin-inode --staged --expected-staged-sha256 |

The host owns SQLite sidecars and lease files. [consumer_lease.py](../../consumer_lease.py)
uses the inbox inode on Linux and separate device/inode locks under the real
account home at `.local/state/chaski/inode-leases` on macOS. Other H inputs
include QUIPU_AGENT, QUIPU_HARNESS and QUIPU_HOST for writer identity,
CHASKI_ADAPTER_STDERR_TAIL_BYTES for diagnostics, the selected Forgejo token
variable and inherited child environment (including QUIPU_SERVER for adapters).
Never copy a token or arbitrary argv/env into a declaration.

## One declaration format

Use **typed RDF instances in Turtle, shipped in one versioned source pack**
with a manifest listing data, SHACL Core shapes, queries and provenance, as in
[Camayoc's jobs pack](https://github.com/intigraph/camayoc/tree/main/packs/jobs).
The installed representation is the same linked data in a reviewed named graph.
A ScheduledJob, a job definition and a reaction differ in type and required
properties. All use stable IRIs, an identified owner, versioned evidence and
the same validation and installation path. A change to one job is one governed
declaration update. No separate YAML copy, per-job loader or server extension.
This is a proposed convergence contract. Existing YAML and standalone readers
continue to work as documented.

### Proposed Quechua vocabulary

`p:` in [proposal.ttl](proposal.ttl) is a temporary namespace for vocabulary
review. Resolve ownership before minting. Existing terms keep the published
owners in the [writer map](../../tests/fixtures/chaski-ownership.json).
Validate a complete declaration graph plus trusted referenced records.
See [a disabled example](example.ttl). Reject a missing upstream shape before
validation. An unresolved sh:node reference can otherwise impose no constraints.

* **ReactionRule** is a configuration profile of `q:Reaction`. Explicitly type
  it as both so old snapshots stay outside this stricter shape. Map label and
  comment to RDFS, use the writer predicates for the other rule fields and
  core:enabled for activation. One observed firing remains `q:ReactionFiring`
  with core:firedBy pointing to the Reaction, eventId, focus and startedAt.
  No parallel Firing class. Keep the [writer compatibility gate](../stable-vocabulary.md).
* **Emitter** selects a logical adapter, transition and one or more sinks.
  A graph sink names its Reaction through p:reaction. A routing emitter links
  p:policy to **RoutingPolicy**. Expand defaults into one effective policy per
  repository, with p:repository, p:administrator and repeated p:requiredCheck.
  **Sink** identifies one kind and an opaque host binding name.
* For remaining G fields propose matching lower camel case predicates under
  p: on their respective records. Use named linked nodes for sections,
  repeated values for sets and explicit positions for ordered parameters.
  Use existing ScheduledJob, command and recruitment profiles first.
  The open shapes cover required structure. Nested policy details, trigger
  syntax, unique labels, sink combinations, renewals and timeout bounds still
  require client checks. Reject unrecognized fields and unresolved bindings.
* **JobDefinition** uses the jobs pack's accepted recruitment contract.
  The historical WorkflowDefinition-only design was superseded. Keep workflow
  assignment distinct from performer selection. Resolve the proposed
  p:recruitsAgentType to a jobs-pack AgentType. **UNVERIFIED** — the served
  jobs namespace and recruitment shape could not be confirmed against Quipu's
  `/shapes` vocabulary. The offline example uses `p:AgentType` solely as a
  placeholder for the class check. Before adoption, verify the published class
  IRI, replace the placeholder and validate with the pinned upstream shapes.
  The reference grants no capabilities. Keep workflow,
  version and pin checks in the existing resolver. The new link needs human
  acceptance before translating any recruitsJob, watch.job or spawner choice.
  Do not silently alias legacy recruitment and published writer terms.

Quipu stores, queries and validates generic RDF. Chaski resolves host bindings,
checks the complete pinned snapshot and applies policy. Start disabled, compare
shadow decisions with file readers and require explicit operator activation.
An incomplete read, incompatible vocabulary, ambiguous reference or failed pin
must inhibit dispatch. Keep the previous approved snapshot for deliberate
rollback. Preserve outbox, leases and deduplication state across transitions.

Run `uv run --no-project --with pyshacl==0.40.2 python docs/configuration/check.py`
from the repository root for offline structure and CLI inventory checks. Full recruitment
validation requires the upstream pack and served-profile review.

## Offline command admission

[Definition governance](../../definition_governance.py) is an opt-in command
boundary for already matched graph events. No daemon registers it. File readers,
the existing reaction reader and delivery remain unchanged.

The [ReactionRule](ReactionRule.ttl) and [Emitter](Emitter.ttl) Quipu policy
candidates use the example base namespace and profile above. Each targets a
single class. The compliant condition requires one p:command with one p:reach
of read or write. Act, outward and spend require approval. Missing or ambiguous
reach cannot pass directly. Keep command declarations in a trusted catalogue
and use a resolved snapshot for evaluation. Validate cardinality and reject
unknown reaches before constructing a Definition. Use a reviewed namespace
and Quipu's governed policy promotion path before any installation. A backtest
does not install policy or satisfy a refused write.

1. The host pins the definitions graph, chain limit and validated Camayoc
   binding. Supply the effective writer grants from Quipu on that graph.
   Access to watched facts confers no right to edit definitions. Resolve reach
   from the bound command. Advance revision at every change to the definition
   or its dependencies, including a revert. Retain existing enabled checks.
2. Call `deliver` without review for advisory operation. Supply a durable
   append function as `record` that raises on failure. The audit identifies
   the version, event, command and fingerprint of bound arguments. Keep
   original event history separately for replay.
3. Run `backtest` with this directory as `policy_dir`, a local Quipu history
   database, inclusive transaction bounds and the corresponding recorded
   Facts selected by the candidate trigger. It invokes `quipu policy backtest`
   and independently replays binding and causal checks without dispatch.
   Empty history, unrecognized output and missing coverage cannot qualify.
   Run `present_for_review` in an authenticated operator session. Store the
   returned Review with the Report under host control. Only supply current
   verified records to delivery. For higher reaches, also resolve an independent
   Approval for this pin from the trusted approval store. Never accept records,
   identity, grants or provenance from event fields or definition authors.
4. Resolve Fact.ancestors from trusted command-call provenance. Use an empty
   tuple only for a verified root and None for unknown provenance. The host
   dispatch callback receives the pinned definition, event and extended chain.
   It must associate that chain with the outgoing CommandCall and resulting
   writes and use the existing command sink ledger. Leave dispatch disconnected
   until that association is available. The root call counts as depth one.
   Any repeated definition or call beyond the limit records a refusal.

Run `uv run --locked python -m pytest -q test_definition_governance.py`.
With Quipu installed the integration test creates an isolated local history
and checks both candidates against all five reaches and ambiguous reach.
