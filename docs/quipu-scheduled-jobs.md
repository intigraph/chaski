# Quipu-declared scheduled jobs (default off)

`quipu_scheduled_jobs.py` lets one typed Quipu node declare a scheduled job, with
no per-job catalogue JSON, emitter entry or Shuttle config file. The file-config
scheduled path is unchanged and remains the default; nothing in `chaski.py`
loads this module.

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
