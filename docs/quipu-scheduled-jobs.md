# Quipu-declared scheduled jobs (default off)

`quipu_scheduled_jobs.py` lets one typed Quipu node declare a scheduled job, with
no per-job catalogue JSON, emitter entry or Shuttle config file. The file-config
scheduled path is unchanged and remains the default. `chaski.py` loads this
module only when its rules file carries an enabled `scheduled_jobs:` block
(see [Turning it on in chaski](#turning-it-on-in-chaski)).

## Declaration

One `quipu:ScheduledJob` node in the configured named graph:

| Field | Term | Notes |
|---|---|---|
| name | `rdfs:label` | the pin key |
| owner | `quipu:owner` | required |
| schedule | `schema:repeatFrequency` + `schema:startDate`, or `core:nextDeadline` | exactly one form; ISO 8601 duration in weeks, days, hours, minutes or seconds (no months), at least 60 s |
| timezone | `schema:scheduleTimezone` | IANA name; required for a time without an offset; whole-day periods keep wall-clock time across DST |
| grace | `core:graceSeconds` | default 900, at most 7 days |
| host scope | `core:hostScope` | must equal the configured `host` |
| workflow | `core:assignsWorkflow`, `core:workflowVersion`, `core:workflowDigest` | digest is a SHA-256 |
| focus / params | `core:focus`, `core:params` | params is a JSON object of name to IRI, passed as `--with name=IRI` |
| enabled / shadow | `core:enabled`, `core:shadow` | absent means off |

Every term can be overridden in config (`terms:`).

## Gates

A job acts only when the operator pinned its label to `job_digest` of the
canonical fields, the served fields hash to that pin, its host scope matches,
and a single unambiguous `enabled true` is served. `shadow true` writes
would-start firings only. Ambiguous or invalid fields are refused.

## Firing

When a due time lapses: a `quipu:ScheduleFiring` (job, due, fired at), then
`shuttle start --version --digest <workflow> <run>`, then `<run> core:firedBy
<firing>`. The run id is derived from (job, due), and a SQLite slot ledger keyed
on (job, due) keeps a restart from firing twice. A terminal run state reported
by `shuttle status` is written back as `core:runOutcome`.

## Missed deadlines

A due time without a firing by due + grace gets one `core:ScheduleStale` fact
and is not fired late. With `textfile:` set, each pass writes the
`scheduled_job_registered_timestamp_seconds`, `scheduled_job_last_run_timestamp_seconds`
and `scheduled_job_max_age_seconds` (period + grace) series that the existing
ScheduledJobStale alert reads.

## One pass

```sh
python quipu_scheduled_jobs.py --config scheduled-jobs.yaml [--dry-run]
```

Config keys: `quipu`, `graph`, `host`, `pins`, `state`, `ns`, optional
`token_file`, `textfile`, `shuttle_argv`, `terms`, `timeout_s`.

## Turning it on in chaski

Add one block to the file chaski already reads with `--rules`:

```yaml
scheduled_jobs:
  enabled: true                 # only an explicit true turns it on
  graph: urn:graph:scheduled-jobs
  host: host-a                  # must equal each job's core:hostScope
  ns: "urn:chaski:"             # IRI prefix for firing, stale and refusal facts
  pins:
    weekly-digest: <job_digest of the job's canonical fields>
  shadow: true                  # optional: demote enabled jobs to would-start only
  # optional: state (slot ledger, default scheduled-jobs.db beside --state),
  # token_file, textfile, shuttle_argv, shuttle_agent, terms, timeout_s,
  # retry_s (default 60), outcome_poll_s (default 300)
```

With the block absent, or with `enabled` anything but `true`, chaski does not
import the module and makes no scheduled-job reads. An enabled block with a
missing `graph`, `host` or `ns`, an unknown key, or a pin that is not a SHA-256
is refused at start. Rules in the same file load exactly as before.

When enabled, the runner rides chaski's existing deadline heap; there is no
separate tick loop. It reads the job graph once at start, again at each due
wakeup, and again when the committed change stream delivers a write in that
graph, so a newly declared (and pinned) job is picked up without a restart. A
chaski with no change-driven emitter has no change stream: edits then load at
the next due wakeup or restart. Between those events it reads nothing. A failed
read keeps the loaded set and retries after `retry_s`; while a fired run awaits
its terminal state, `shuttle status` is asked every `outcome_poll_s`. Reads
spend the process-wide request budget when one is configured. `--once` runs one
scheduled pass after the rules. Metrics: `chaski_scheduled_jobs{mode}` and
`chaski_scheduled_job_reads_total{result}`.

The recommended first activation is `shadow: true`: each due slot writes one
would-start `ScheduleFiring` and starts nothing.

## Rollback

Remove the `scheduled_jobs:` block (or set `enabled: false`) and restart chaski.
No Quipu facts or slot-ledger rows need deleting; a later re-enable resumes from
the same ledger, so no (job, due) fires twice.

