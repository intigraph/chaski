"""Quipu-held ScheduledJobs: load, fire at the deadline, start a signed Shuttle run.

The file-configured scheduled path (catalogue + emitters + per-job Shuttle
config) stays the default and is untouched. This module reads ScheduledJob
facts back from ONE named graph and acts on a job only when all of these hold:

- the operator pinned the job's label to the SHA-256 of its canonical fields
  (``job_digest``), and the served fields hash to that pin;
- the job's host scope names this host;
- the job carries an explicit, unambiguous ``enabled true`` fact (default OFF),
  or a ``shadow true`` fact, in which case it records would-start facts only.

A job's schedule is either ``schema:repeatFrequency`` (an ISO 8601 duration)
anchored at ``schema:startDate``, or one explicit ``nextDeadline``. When a due
time lapses the pipeline is: ScheduleFiring fact (job, due, fired at) ->
``shuttle start --version --digest`` of the pinned workflow -> ``<run> firedBy
<firing>``. The signed run is the record; ``record_outcomes`` writes the run's
terminal state back once Shuttle reports it.

The slot ledger is a small SQLite file keyed on (job, due), so a restart never
fires the same deadline twice. A due time with no firing by due + grace is a
missed deadline: a ScheduleStale fact is written once (the slot is not fired
late) and the textfile metrics feed the existing ScheduledJobStale alert. A read
that fails is UNKNOWN: the previously loaded set is kept, never "no jobs".
"""
from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import re
import sqlite3
import subprocess
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Callable
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

LOG = logging.getLogger("chaski.quipu_scheduled_jobs")

CORE = "https://w3id.org/intigraph/camayoc/core/ns#"
QUIPU = "https://w3id.org/intigraph/quipu/ns#"
SCHEMA = "https://schema.org/"
RDFS_LABEL = "http://www.w3.org/2000/01/rdf-schema#label"
XSD_DATETIME = "http://www.w3.org/2001/XMLSchema#dateTime"
IRI = re.compile(r"[A-Za-z][A-Za-z0-9+.-]*:[^\s<>\"{}|^`\\]+")
SHA256 = re.compile(r"[0-9a-f]{64}")
RUN_ID = re.compile(r"[A-Za-z0-9._-]{1,128}")
PARAM_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,63}")
DURATION = re.compile(r"P(?:(\d+)W)?(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?)?")
MIN_PERIOD_S = 60
MAX_GRACE_S = 7 * 86400
DEFAULT_GRACE_S = 900

DEFAULT_TERMS = {
    "ScheduledJob": QUIPU + "ScheduledJob",
    "ScheduleFiring": QUIPU + "ScheduleFiring",
    "ScheduleStale": CORE + "ScheduleStale",
    "ScheduleRefusal": CORE + "ScheduleRefusal",
    "owner": QUIPU + "owner",
    "repeatFrequency": SCHEMA + "repeatFrequency",
    "startDate": SCHEMA + "startDate",
    "timezone": SCHEMA + "scheduleTimezone",
    "nextDeadline": CORE + "nextDeadline",
    "graceSeconds": CORE + "graceSeconds",
    "hostScope": CORE + "hostScope",
    "focus": CORE + "focus",
    "params": CORE + "params",
    "enabled": CORE + "enabled",
    "shadow": CORE + "shadow",
    "assignsWorkflow": CORE + "assignsWorkflow",
    "workflowVersion": CORE + "workflowVersion",
    "workflowDigest": CORE + "workflowDigest",
    "scheduledJob": CORE + "scheduledJob",
    "dueAt": CORE + "dueAt",
    "firedAt": CORE + "firedAt",
    "firedBy": CORE + "firedBy",
    "wouldStart": CORE + "wouldStart",
    "detectedAt": CORE + "detectedAt",
    "refusalReason": CORE + "refusalReason",
    "runOutcome": CORE + "runOutcome",
    "finishedAt": CORE + "finishedAt",
}

# A change to any of these changes the digest, so the operator must re-pin.
DIGEST_FIELDS = ("label", "owner", "repeatFrequency", "startDate", "timezone", "nextDeadline",
                 "graceSeconds", "host", "workflow", "workflowVersion", "workflowDigest",
                 "focus", "params")

# Field name -> term key used by the loader query.
FIELD_TERMS = {"owner": "owner", "repeatFrequency": "repeatFrequency",
               "startDate": "startDate", "timezone": "timezone",
               "nextDeadline": "nextDeadline", "graceSeconds": "graceSeconds",
               "host": "hostScope", "workflow": "assignsWorkflow",
               "workflowVersion": "workflowVersion", "workflowDigest": "workflowDigest",
               "focus": "focus", "params": "params", "enabled": "enabled", "shadow": "shadow"}


class Unknown(RuntimeError):
    """A read could not be completed; the answer is UNKNOWN, not empty."""


def _iri(value: str) -> str:
    if not isinstance(value, str) or not IRI.fullmatch(value):
        raise ValueError(f"not an absolute IRI: {str(value)[:80]!r}")
    return f"<{value}>"


def _lit(value) -> str:
    return json.dumps(str(value))


def _stamp(ts: float) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts))


def _dt_lit(ts: float) -> str:
    return f"\"{_stamp(ts)}\"^^<{XSD_DATETIME}>"


def _truthy(values: set[str]) -> bool:
    """Only one unambiguous true literal counts; anything else stays off."""
    return values == {"true"} or values == {"1"}


def job_digest(fields: dict) -> str:
    canon = {k: fields.get(k, "") for k in DIGEST_FIELDS}
    raw = json.dumps(canon, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(raw.encode("ascii")).hexdigest()


def parse_duration(text: str) -> tuple[int, int]:
    """ISO 8601 duration -> (whole days, seconds). Months and years are refused."""
    m = DURATION.fullmatch(text or "")
    if not m or text in ("P", "PT") or text.endswith("T"):
        raise ValueError(f"unsupported repeatFrequency {text!r}")
    w, d, h, mi, s = (int(g or 0) for g in m.groups())
    return w * 7 + d, h * 3600 + mi * 60 + s


def _parse_time(text: str, tz: ZoneInfo | None) -> datetime:
    raw = (text or "").split("^^")[0].strip('"')
    dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        if tz is None:
            raise ValueError(f"{raw!r} has no offset and the job names no timezone")
        dt = dt.replace(tzinfo=tz)
    return dt


@dataclass(frozen=True)
class Schedule:
    """Deterministic due times: anchor + k * period, or one deadline."""

    anchor: datetime
    days: int = 0
    seconds: int = 0
    tz: ZoneInfo | None = None
    once: bool = False

    @property
    def period_s(self) -> int:
        return self.days * 86400 + self.seconds

    def _slot(self, k: int) -> datetime:
        if self.tz is not None and self.days:
            # Whole days step on the wall clock, so 09:00 stays 09:00 across DST.
            local = self.anchor.astimezone(self.tz).replace(tzinfo=None)
            local += timedelta(days=self.days * k, seconds=self.seconds * k)
            return local.replace(tzinfo=self.tz)
        return self.anchor + timedelta(days=self.days * k, seconds=self.seconds * k)

    def due_at_or_before(self, now: float) -> float | None:
        """The latest due time <= now, or None before the first one."""
        first = self.anchor.timestamp()
        if now < first:
            return None
        if self.once:
            return first
        k = int((now - first) // self.period_s)
        while k > 0 and self._slot(k).timestamp() > now:
            k -= 1
        while self._slot(k + 1).timestamp() <= now:
            k += 1
        return self._slot(k).timestamp()

    def next_after(self, now: float) -> float | None:
        """The earliest due time strictly after now, or None for a lapsed one-shot."""
        first = self.anchor.timestamp()
        if now < first:
            return first
        if self.once:
            return None
        k = int((now - first) // self.period_s)
        while k > 0 and self._slot(k).timestamp() > now:
            k -= 1
        while self._slot(k).timestamp() <= now:
            k += 1
        return self._slot(k).timestamp()

    def previous(self, due: float) -> float | None:
        if self.once:
            return None
        return self.due_at_or_before(due - 1)


def schedule_for(fields: dict) -> Schedule:
    tz = None
    if fields.get("timezone"):
        try:
            tz = ZoneInfo(fields["timezone"])
        except (ZoneInfoNotFoundError, ValueError):
            raise ValueError(f"unknown timezone {fields['timezone']!r}") from None
    freq, deadline = fields.get("repeatFrequency"), fields.get("nextDeadline")
    if bool(freq) == bool(deadline):
        raise ValueError("exactly one of repeatFrequency or nextDeadline is required")
    if deadline:
        return Schedule(_parse_time(deadline, tz), tz=tz, once=True)
    if not fields.get("startDate"):
        raise ValueError("repeatFrequency needs a startDate anchor")
    days, seconds = parse_duration(freq)
    if days * 86400 + seconds < MIN_PERIOD_S:
        raise ValueError(f"repeatFrequency shorter than {MIN_PERIOD_S}s")
    return Schedule(_parse_time(fields["startDate"], tz), days, seconds, tz)


def grace_for(fields: dict) -> int:
    raw = fields.get("graceSeconds") or str(DEFAULT_GRACE_S)
    grace = int(str(raw).split("^^")[0].strip('"'))
    if not 0 <= grace <= MAX_GRACE_S:
        raise ValueError(f"graceSeconds outside 0..{MAX_GRACE_S}")
    return grace


def params_for(fields: dict) -> list[tuple[str, str]]:
    out = []
    if fields.get("focus"):
        _iri(fields["focus"])
        out.append(("focus", fields["focus"]))
    if fields.get("params"):
        data = json.loads(fields["params"])
        if not isinstance(data, dict):
            raise ValueError("params must be a JSON object of name -> IRI")
        for name in sorted(data):
            if not PARAM_NAME.fullmatch(name) or name == "focus":
                raise ValueError(f"param name {name!r} not allowed")
            _iri(data[name])
            out.append((name, data[name]))
    return out


@dataclass(frozen=True)
class QuipuScheduledJob:
    iri: str
    fields: dict
    digest: str
    mode: str  # "active" | "shadow" | "off" | "refused"
    reason: str = ""
    schedule: Schedule | None = None
    grace_s: int = DEFAULT_GRACE_S
    params: tuple = ()

    @property
    def label(self) -> str:
        return self.fields["label"]


def load_jobs(query: Callable[[str], list[dict]], graph: str, pins: dict[str, str], host: str,
              terms: dict[str, str] | None = None) -> list[QuipuScheduledJob]:
    """Read ScheduledJobs from one named graph and classify each against its pin.

    Raises Unknown when the read fails or is truncated: the caller keeps its
    previously loaded set rather than treating "could not look" as "none".
    """
    t = {**DEFAULT_TERMS, **(terms or {})}
    props = {"label": RDFS_LABEL, **{k: t[v] for k, v in FIELD_TERMS.items()}}
    values = " ".join(f"(<{iri}> {_lit(name)})" for name, iri in props.items())
    sparql = (f"SELECT ?j ?k ?v WHERE {{ GRAPH {_iri(graph)} {{ ?j a <{t['ScheduledJob']}> . "
              f"VALUES (?p ?k) {{ {values} }} ?j ?p ?v }} }} LIMIT 2001")
    try:
        rows = query(sparql)
    except Exception as exc:  # noqa: BLE001 - any failure is UNKNOWN
        raise Unknown(f"scheduled job read failed: {type(exc).__name__}: {str(exc)[:200]}") from None
    if len(rows) > 2000:
        raise Unknown("scheduled job read truncated")
    found: dict[str, dict[str, set[str]]] = {}
    for row in rows:
        try:
            found.setdefault(str(row["j"]), {}).setdefault(str(row["k"]), set()).add(str(row["v"]))
        except KeyError:
            raise Unknown("scheduled job read returned a malformed row") from None
    out = []
    for iri in sorted(found):
        vals = found[iri]
        single = {k: next(iter(v)) for k, v in vals.items() if len(v) == 1}
        fields = {k: single.get(k, "") for k in DIGEST_FIELDS}
        digest = job_digest(fields)
        out.append(_classify(iri, vals, fields, digest, pins, host))
    return out


def _classify(iri, vals, fields, digest, pins, host) -> QuipuScheduledJob:
    def made(mode, reason="", **kw):
        return QuipuScheduledJob(iri, fields, digest, mode, reason, **kw)

    ambiguous = sorted(k for k in DIGEST_FIELDS if len(vals.get(k, ())) > 1)
    if ambiguous:
        return made("refused", f"ambiguous field(s) {ambiguous}")
    if not fields["label"]:
        return made("refused", "no label")
    pin = pins.get(fields["label"])
    if pin is None:
        return made("off", "not pinned by the operator")
    if pin != digest:
        return made("refused", "served fields differ from the pinned digest")
    if fields["host"] != host:
        return made("off", "host scope names another host")
    if not fields["owner"]:
        return made("refused", "owner is required")
    if not (fields["workflow"] and fields["workflowVersion"]
            and SHA256.fullmatch(fields["workflowDigest"])):
        return made("refused", "workflow name, version and digest must be pinned")
    try:
        schedule = schedule_for(fields)
        grace = grace_for(fields)
        params = tuple(params_for(fields))
    except ValueError as exc:
        return made("refused", f"invalid: {str(exc)[:160]}")
    ok = {"schedule": schedule, "grace_s": grace, "params": params}
    if _truthy(vals.get("enabled", set())):
        return made("active", **ok)
    if _truthy(vals.get("shadow", set())):
        return made("shadow", **ok)
    return made("off", "no enabled fact (default off)", **ok)


class SlotLedger:
    """(job, due) -> state. A restart neither repeats a firing nor a stale fact."""

    def __init__(self, path: Path | str):
        self.db = sqlite3.connect(str(path))
        self.db.execute("CREATE TABLE IF NOT EXISTS slots (job TEXT, due REAL, state TEXT,"
                        " at REAL, run TEXT, outcome TEXT, PRIMARY KEY (job, due))")
        self.db.execute("CREATE TABLE IF NOT EXISTS registered (job TEXT PRIMARY KEY, at REAL)")
        self.db.commit()

    def register(self, job: str, now: float) -> float:
        self.db.execute("INSERT OR IGNORE INTO registered VALUES (?, ?)", (job, now))
        self.db.commit()
        return self.db.execute("SELECT at FROM registered WHERE job=?", (job,)).fetchone()[0]

    def has(self, job: str, due: float) -> bool:
        return self.db.execute("SELECT 1 FROM slots WHERE job=? AND due=?",
                               (job, due)).fetchone() is not None

    def record(self, job: str, due: float, state: str, now: float, run: str = "") -> None:
        self.db.execute("INSERT OR IGNORE INTO slots VALUES (?, ?, ?, ?, ?, NULL)",
                        (job, due, state, now, run))
        self.db.commit()

    def last_fired(self, job: str) -> float | None:
        return self.db.execute("SELECT MAX(at) FROM slots WHERE job=? AND state='fired'",
                               (job,)).fetchone()[0]

    def awaiting_outcome(self) -> list[tuple[str, float, str]]:
        return self.db.execute("SELECT job, due, run FROM slots WHERE state='fired'"
                               " AND outcome IS NULL ORDER BY due").fetchall()

    def set_outcome(self, job: str, due: float, outcome: str) -> None:
        self.db.execute("UPDATE slots SET outcome=? WHERE job=? AND due=?", (outcome, job, due))
        self.db.commit()


def run_id_for(job: str, due: float) -> str:
    key = json.dumps([job, _stamp(due)], separators=(",", ":"))
    return "schedule-" + hashlib.sha256(key.encode()).hexdigest()[:32]


@dataclass
class Pipeline:
    """One evaluation pass over the loaded Quipu ScheduledJobs."""

    write: Callable[[str, str], None]  # (turtle, snapshot) -> raises on failure
    ledger: SlotLedger
    ns: str
    shuttle_argv: list[str] = field(default_factory=lambda: ["shuttle"])
    shuttle_agent: str = "chaski"
    run_ns: str = "urn:shuttle:run:"
    terms: dict[str, str] = field(default_factory=dict)
    run: Callable[..., subprocess.CompletedProcess] = subprocess.run
    timeout_s: float = 600.0

    def __post_init__(self):
        self.t = {**DEFAULT_TERMS, **self.terms}

    def tick(self, jobs: list[QuipuScheduledJob], now: float | None = None) -> list[dict]:
        now = time.time() if now is None else now
        results = []
        for job in jobs:
            if job.mode not in ("active", "shadow"):
                continue
            registered = self.ledger.register(job.iri, now)
            due = job.schedule.due_at_or_before(now)
            if due is None:
                continue
            prev = job.schedule.previous(due)
            # A slot skipped entirely (host down across it) is a missed deadline too.
            if prev is not None and prev >= registered and not self.ledger.has(job.iri, prev):
                results.append(self.stale(job, prev, now))
            if self.ledger.has(job.iri, due):
                continue
            if now > due + job.grace_s:
                if due >= registered or job.schedule.once:
                    results.append(self.stale(job, due, now))
                else:
                    self.ledger.record(job.iri, due, "before-registration", now)
                continue
            results.append(self.fire(job, due, now))
        return results

    def stale(self, job: QuipuScheduledJob, due: float, now: float) -> dict:
        t = self.t
        run_id = run_id_for(job.iri, due)
        iri = f"{self.ns}schedule-stale-{run_id.removeprefix('schedule-')}"
        turtle = (f"{_iri(iri)} a <{t['ScheduleStale']}> ;\n"
                  f"  <{t['scheduledJob']}> {_iri(job.iri)} ;\n"
                  f"  <{t['dueAt']}> {_dt_lit(due)} ;\n"
                  f"  <{t['graceSeconds']}> {int(job.grace_s)} ;\n"
                  f"  <{t['detectedAt']}> {_dt_lit(now)} .\n")
        base = {"job": job.label, "due": _stamp(due)}
        try:
            self.write(turtle, f"chaski-schedule-stale-{run_id}")
        except Exception as exc:  # noqa: BLE001 - no ledger record, retried next tick
            LOG.error("%s: stale fact not written: %s", job.label, type(exc).__name__)
            return {**base, "outcome": "stale-unwritten"}
        self.ledger.record(job.iri, due, "stale", now)
        return {**base, "outcome": "stale"}

    def fire(self, job: QuipuScheduledJob, due: float, now: float) -> dict:
        run_id = run_id_for(job.iri, due)
        firing = f"{self.ns}schedule-firing-{run_id.removeprefix('schedule-')}"
        run_iri = self.run_ns + run_id
        base = {"job": job.label, "due": _stamp(due), "run": run_iri}
        shadow = job.mode == "shadow"
        try:
            self.write(self._firing_turtle(job, firing, due, now, shadow),
                       f"chaski-schedule-{'shadow' if shadow else 'firing'}-{run_id}")
        except Exception as exc:  # noqa: BLE001 - nothing started; retried next tick
            LOG.error("%s: firing fact not written: %s", job.label, type(exc).__name__)
            return {**base, "outcome": "firing-unwritten"}
        if shadow:
            self.ledger.record(job.iri, due, "shadow", now)
            return {**base, "outcome": "would-start"}
        started, detail = self._shuttle_start(job, run_id)
        if not started:
            # The firing stands; no ledger record, so the next tick retries
            # (shuttle start is idempotent on the run id).
            self._refusal(job, due, detail, now)
            return {**base, "outcome": "start-failed", "reason": detail}
        try:
            self.write(f"{_iri(run_iri)} <{self.t['firedBy']}> {_iri(firing)} .\n",
                       f"chaski-schedule-run-{run_id}")
        except Exception as exc:  # noqa: BLE001 - retried; the start is idempotent
            LOG.error("%s: firedBy not written: %s", job.label, type(exc).__name__)
            return {**base, "outcome": "link-unwritten"}
        self.ledger.record(job.iri, due, "fired", now, run_id)
        return {**base, "outcome": "started"}

    def shuttle_start_argv(self, job: QuipuScheduledJob, run_id: str) -> list[str]:
        f = job.fields
        withs = [arg for name, iri in job.params for arg in ("--with", f"{name}={iri}")]
        return [*self.shuttle_argv, "start", "--agent", self.shuttle_agent,
                "--version", f["workflowVersion"], "--digest", f["workflowDigest"],
                *withs, f["workflow"], run_id]

    def record_outcomes(self, now: float | None = None) -> list[dict]:
        """Write each fired run's terminal state back once Shuttle reports it."""
        now = time.time() if now is None else now
        out = []
        for job, due, run_id in self.ledger.awaiting_outcome():
            code, text = self._call([*self.shuttle_argv, "status", run_id])
            if code != 0:
                continue  # UNKNOWN: ask again next pass
            state = _terminal_state(text, run_id)
            if state is None:
                continue
            run_iri = self.run_ns + run_id
            try:
                self.write(f"{_iri(run_iri)} <{self.t['runOutcome']}> {_lit(state)} ;\n"
                           f"  <{self.t['finishedAt']}> {_dt_lit(now)} .\n",
                           f"chaski-schedule-outcome-{run_id}")
            except Exception as exc:  # noqa: BLE001 - retried next pass
                LOG.error("%s: outcome not written: %s", run_id, type(exc).__name__)
                continue
            self.ledger.set_outcome(job, due, state)
            out.append({"run": run_iri, "outcome": state})
        return out

    def _call(self, argv: list[str]) -> tuple[int, str]:
        try:
            p = self.run(argv, capture_output=True, text=True, timeout=self.timeout_s,
                         check=False)
        except (OSError, subprocess.TimeoutExpired) as exc:
            return -1, f"{argv[0]}: {type(exc).__name__}"
        return p.returncode, ((p.stdout or "") + (p.stderr or "")).strip()[-2000:]

    def _shuttle_start(self, job, run_id):
        if not RUN_ID.fullmatch(run_id):
            return False, "run id malformed"
        code, out = self._call(self.shuttle_start_argv(job, run_id))
        if code == 0 or f"run '{run_id}' already exists" in out:
            return True, out
        return False, f"shuttle start exited {code}: {out[-300:]}"

    def _firing_turtle(self, job, firing, due, now, shadow):
        t = self.t
        lines = [f"{_iri(firing)} a <{t['ScheduleFiring']}> ;",
                 f"  <{t['scheduledJob']}> {_iri(job.iri)} ;",
                 f"  <{t['dueAt']}> {_dt_lit(due)} ;",
                 f"  <{t['firedAt']}> {_dt_lit(now)}"]
        if shadow:
            lines[-1] += " ;"
            lines.append(f"  <{t['wouldStart']}> {_lit(job.fields['workflow'])}")
        return "\n".join(lines) + " .\n"

    def _refusal(self, job, due, reason, now):
        key = json.dumps([job.iri, _stamp(due), reason, int(now)])
        iri = f"{self.ns}schedule-refusal-{hashlib.sha256(key.encode()).hexdigest()[:32]}"
        t = self.t
        turtle = (f"{_iri(iri)} a <{t['ScheduleRefusal']}> ;\n"
                  f"  <{t['scheduledJob']}> {_iri(job.iri)} ;\n"
                  f"  <{t['dueAt']}> {_dt_lit(due)} ;\n"
                  f"  <{t['refusalReason']}> {_lit(reason)} ;\n"
                  f"  <{t['detectedAt']}> {_dt_lit(now)} .\n")
        try:
            self.write(turtle, iri.rsplit("/", 1)[-1])
        except Exception as exc:  # noqa: BLE001 - logged; the slot retries next tick
            LOG.error("%s: refusal fact not written (%s): %s", job.label, reason,
                      type(exc).__name__)


def _terminal_state(text: str, run_id: str) -> str | None:
    """Parse ``shuttle status <run>``: run, definition, state, terminal|active."""
    for line in text.splitlines():
        cols = line.split("\t")
        if len(cols) >= 4 and cols[0] == run_id and cols[3].strip() == "terminal":
            return cols[2].strip()
    return None


def metrics_text(jobs: list[QuipuScheduledJob], ledger: SlotLedger) -> str:
    """node_exporter textfile series the existing ScheduledJobStale alert reads.

    max age is one period plus grace, so the alert fires when a due time passes
    with no firing. One-shot jobs have no recurring age and are omitted.
    """
    lines = ["# HELP scheduled_job_registered_timestamp_seconds First time chaski loaded the job.",
             "# TYPE scheduled_job_registered_timestamp_seconds gauge",
             "# HELP scheduled_job_last_run_timestamp_seconds Last ScheduleFiring that started a run.",
             "# TYPE scheduled_job_last_run_timestamp_seconds gauge",
             "# HELP scheduled_job_max_age_seconds Period plus grace.",
             "# TYPE scheduled_job_max_age_seconds gauge"]
    for job in jobs:
        if job.mode != "active" or job.schedule is None or job.schedule.once:
            continue
        label = job.label.replace("\\", "\\\\").replace('"', '\\"').replace("\n", " ")
        sel = f'{{scheduled_job="{label}",source="quipu"}}'
        registered = ledger.register(job.iri, time.time())
        lines.append(f"scheduled_job_registered_timestamp_seconds{sel} {registered:.0f}")
        last = ledger.last_fired(job.iri)
        if last is not None:
            lines.append(f"scheduled_job_last_run_timestamp_seconds{sel} {last:.0f}")
        lines.append(f"scheduled_job_max_age_seconds{sel} {job.schedule.period_s + job.grace_s}")
    return "\n".join(lines) + "\n"


def write_textfile(path: Path, text: str) -> None:
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    tmp.write_text(text)
    os.replace(tmp, path)


CONFIG_REQUIRED = ("graph", "host", "ns")
CONFIG_KEYS = {"enabled", "graph", "host", "pins", "state", "ns", "token_file", "textfile",
               "shuttle_argv", "shuttle_agent", "terms", "timeout_s", "shadow", "retry_s",
               "outcome_poll_s"}
DEFAULT_RETRY_S = 60
DEFAULT_OUTCOME_POLL_S = 300
SETTLED = {"started", "would-start", "stale"}


def config_block(doc: dict) -> dict | None:
    """The ``scheduled_jobs:`` block, or None when it is absent or not enabled.

    Only an explicit ``enabled: true`` turns it on; absent, false or anything
    else is off and chaski makes no scheduled-job reads at all.
    """
    block = (doc or {}).get("scheduled_jobs")
    if block is None:
        return None
    if not isinstance(block, dict):
        raise ValueError("scheduled_jobs must be a mapping")
    unknown = sorted(set(block) - CONFIG_KEYS)
    if unknown:
        raise ValueError(f"scheduled_jobs: unknown key(s) {unknown}")
    if block.get("enabled") is not True:
        return None
    missing = [k for k in CONFIG_REQUIRED if not block.get(k)]
    if missing:
        raise ValueError(f"scheduled_jobs: missing {missing}")
    pins = block.get("pins") or {}
    if not isinstance(pins, dict) or not all(
            isinstance(k, str) and isinstance(v, str) and SHA256.fullmatch(v)
            for k, v in pins.items()):
        raise ValueError("scheduled_jobs: pins must map a job label to a SHA-256")
    _iri(block["graph"])
    for key in ("retry_s", "outcome_poll_s"):
        if key in block and (type(block[key]) is not int or block[key] < MIN_PERIOD_S):
            raise ValueError(f"scheduled_jobs: {key} must be an integer >= {MIN_PERIOD_S}")
    return block


class Runner:
    """Drives the Pipeline from chaski's deadline heap; it owns no loop or timer.

    ``step(now)`` returns the next time it needs to run (the earliest next due
    time, a retry or an outcome check) or None when nothing is pending. The job
    set is read at startup, at each due wakeup and after ``mark_changed`` (the
    change stream saw a write in the job graph); between those it reads nothing.
    A failed read keeps the previously loaded set and retries after ``retry_s``.
    """

    def __init__(self, conf: dict, query: Callable[[str], list[dict]],
                 write: Callable[[str, str], None], ledger: SlotLedger,
                 admit: Callable[[float], bool] = lambda now: True,
                 run: Callable[..., subprocess.CompletedProcess] = subprocess.run):
        self.conf, self.query, self.admit = conf, query, admit
        self.graph, self.host = conf["graph"], conf["host"]
        self.pins = dict(conf.get("pins") or {})
        self.terms = dict(conf.get("terms") or {})
        self.shadow_all = conf.get("shadow") is True
        self.retry_s = int(conf.get("retry_s", DEFAULT_RETRY_S))
        self.outcome_poll_s = int(conf.get("outcome_poll_s", DEFAULT_OUTCOME_POLL_S))
        self.textfile = Path(conf["textfile"]) if conf.get("textfile") else None
        self.ledger = ledger
        self.pipeline = Pipeline(write, ledger, conf["ns"],
                                 shuttle_argv=list(conf.get("shuttle_argv") or ["shuttle"]),
                                 shuttle_agent=conf.get("shuttle_agent") or "chaski",
                                 terms=self.terms, run=run)
        self.jobs: list[QuipuScheduledJob] | None = None
        self.stale = True
        self.next_due: float | None = None
        self.reads = self.unknown_reads = 0
        self.last: list[dict] = []

    def mark_changed(self) -> None:
        self.stale = True

    def _load(self, now: float) -> bool:
        if not self.admit(now):
            return False
        self.reads += 1
        try:
            jobs = load_jobs(self.query, self.graph, self.pins, self.host, self.terms)
        except Unknown as exc:
            self.unknown_reads += 1
            LOG.warning("scheduled jobs UNKNOWN (keeping %d loaded): %s",
                        len(self.jobs or []), exc)
            return False
        if self.shadow_all:
            jobs = [QuipuScheduledJob(j.iri, j.fields, j.digest, "shadow", j.reason, j.schedule,
                                      j.grace_s, j.params) if j.mode == "active" else j
                    for j in jobs]
        for j in jobs:
            if j.mode == "refused":
                LOG.warning("scheduled job %s refused: %s", j.iri, j.reason)
        self.jobs, self.stale = jobs, False
        return True

    def step(self, now: float) -> float | None:
        due_wake = self.next_due is not None and now >= self.next_due
        loaded = True
        if self.stale or due_wake or self.jobs is None:
            loaded = self._load(now)
        jobs = self.jobs or []
        fired = self.pipeline.tick(jobs, now)
        results = [*fired, *self.pipeline.record_outcomes(now)]
        for r in results:
            LOG.info("scheduled job %s", json.dumps(r, sort_keys=True))
        self.last = results
        if self.textfile is not None:
            try:
                write_textfile(self.textfile, metrics_text(jobs, self.ledger))
            except OSError as exc:
                LOG.error("scheduled job textfile not written: %s", type(exc).__name__)
        nexts = [j.schedule.next_after(now) for j in jobs
                 if j.mode in ("active", "shadow") and j.schedule is not None]
        self.next_due = min((n for n in nexts if n is not None), default=None)
        wake = [self.next_due]
        if not loaded or any(r["outcome"] not in SETTLED for r in fired):
            wake.append(now + self.retry_s)
        if self.ledger.awaiting_outcome():
            wake.append(now + self.outcome_poll_s)
        return min((w for w in wake if w is not None), default=None)


def main(argv: list[str] | None = None) -> int:
    """One pass: `python quipu_scheduled_jobs.py --config scheduled-jobs.yaml`."""
    import yaml

    import chaski
    from quipu_reactions import _knot_writer

    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--config", type=Path, required=True)
    ap.add_argument("--dry-run", action="store_true", help="load and classify only")
    a = ap.parse_args(argv)
    conf = yaml.safe_load(a.config.read_text()) or {}
    quipu = chaski.Quipu(conf["quipu"], float(conf.get("timeout_s", 10)))

    def query(sparql: str) -> list[dict]:
        out = quipu._request("POST", "/query", {"query": sparql})
        if out.get("truncated") or out.get("rows") is None:
            raise Unknown("query truncated or without rows")
        return out["rows"]

    loaded = load_jobs(query, conf["graph"], dict(conf.get("pins") or {}), conf["host"],
                       conf.get("terms"))
    for j in loaded:
        print(json.dumps({"job": j.label, "iri": j.iri, "mode": j.mode, "digest": j.digest,
                          "reason": j.reason}, sort_keys=True))
    if a.dry_run:
        return 0
    ledger = SlotLedger(conf["state"])
    pipe = Pipeline(_knot_writer(conf), ledger, conf["ns"],
                    shuttle_argv=list(conf.get("shuttle_argv") or ["shuttle"]),
                    terms=dict(conf.get("terms") or {}))
    for result in [*pipe.tick(loaded), *pipe.record_outcomes()]:
        print(json.dumps(result, sort_keys=True))
    if conf.get("textfile"):
        write_textfile(Path(conf["textfile"]), metrics_text(loaded, ledger))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
