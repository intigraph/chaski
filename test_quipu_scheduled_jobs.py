"""Quipu-held ScheduledJobs: one node, digest pin, default off, fire once, stale."""
import subprocess
from datetime import datetime, timezone
from pathlib import Path

import pytest

import quipu_scheduled_jobs as qs

GRAPH = "urn:graph:scheduled-jobs"
J = "urn:x:job-weekly-digest"
HOST = "host-a"
WF_DIGEST = "c" * 64
FIELDS = {"label": "weekly-digest", "owner": "operator", "repeatFrequency": "P7D",
          "startDate": "2026-12-01T14:00:00Z", "timezone": "", "nextDeadline": "",
          "graceSeconds": "600", "host": HOST, "workflow": "weekly-digest-v1",
          "workflowVersion": "3", "workflowDigest": WF_DIGEST,
          "focus": "urn:x:digest-feed", "params": ""}
DUE = datetime(2026, 12, 8, 14, 0, tzinfo=timezone.utc).timestamp()


def rows_for(fields=FIELDS, enabled=None, shadow=None, extra=()):
    rows = [{"j": J, "k": k, "v": v} for k, v in fields.items() if v]
    if enabled is not None:
        rows.append({"j": J, "k": "enabled", "v": enabled})
    if shadow is not None:
        rows.append({"j": J, "k": "shadow", "v": shadow})
    return rows + list(extra)


def pin(fields=FIELDS):
    return {fields["label"]: qs.job_digest(fields)}


def load(rows, pins=None, host=HOST):
    return qs.load_jobs(lambda q: rows, GRAPH, pin() if pins is None else pins, host)


class FakeQuipu:
    def __init__(self):
        self.writes = []

    def __call__(self, turtle, snapshot):
        self.writes.append((snapshot, turtle))

    def of(self, kind):
        return [t for s, t in self.writes if kind in t]


class FakeShuttle:
    def __init__(self, start_code=0, status=""):
        self.calls, self.start_code, self.status = [], start_code, status

    def __call__(self, argv, **kw):
        self.calls.append(argv)
        if argv[1] == "start":
            return subprocess.CompletedProcess(argv, self.start_code, "", "")
        return subprocess.CompletedProcess(argv, 0, self.status, "")

    def starts(self):
        return [c for c in self.calls if c[1] == "start"]


def pipeline(tmp_path, quipu=None, shuttle=None):
    quipu = quipu or FakeQuipu()
    shuttle = shuttle or FakeShuttle()
    pipe = qs.Pipeline(quipu, qs.SlotLedger(tmp_path / "slots.db"), "urn:chaski:",
                       run=shuttle)
    return pipe, quipu, shuttle


# --- loader and refusals ---------------------------------------------------

def test_default_off_without_enabled_fact():
    [j] = load(rows_for())
    assert j.mode == "off" and "default off" in j.reason


def test_enabled_and_pinned_is_active():
    [j] = load(rows_for(enabled="true"))
    assert j.mode == "active" and j.schedule.period_s == 7 * 86400 and j.grace_s == 600


def test_unpinned_job_stays_off_even_when_enabled():
    [j] = load(rows_for(enabled="true"), pins={})
    assert j.mode == "off" and "not pinned" in j.reason


def test_digest_mismatch_is_refused():
    changed = {**FIELDS, "repeatFrequency": "P1D"}
    [j] = load(rows_for(changed, enabled="true"))
    assert j.mode == "refused" and "pinned digest" in j.reason


@pytest.mark.parametrize("extra", ["false", "yes"])
def test_ambiguous_enabled_stays_off(extra):
    [j] = load(rows_for(enabled="true", extra=[{"j": J, "k": "enabled", "v": extra}]))
    assert j.mode == "off"


def test_ambiguous_schedule_field_is_refused():
    [j] = load(rows_for(enabled="true", extra=[{"j": J, "k": "repeatFrequency", "v": "P1D"}]))
    assert j.mode == "refused" and "ambiguous" in j.reason


def test_other_host_stays_off():
    [j] = load(rows_for(enabled="true"), host="host-b")
    assert j.mode == "off" and "host" in j.reason


@pytest.mark.parametrize("change", [
    {"workflowDigest": ""}, {"owner": ""}, {"repeatFrequency": "P1M"},
    {"repeatFrequency": "PT10S"}, {"nextDeadline": "2026-12-09T00:00:00Z"},
    {"startDate": "2026-12-01T14:00:00"}, {"params": "{\"focus\": \"urn:x:y\"}"},
    {"params": "{\"feed\": \"not an iri\"}"}, {"graceSeconds": "99999999"},
])
def test_invalid_declarations_are_refused(change):
    fields = {**FIELDS, **change}
    [j] = load(rows_for(fields, enabled="true"), pins=pin(fields))
    assert j.mode == "refused", j.reason


def test_failed_or_truncated_read_is_unknown():
    def boom(q):
        raise TimeoutError
    with pytest.raises(qs.Unknown):
        qs.load_jobs(boom, GRAPH, pin(), HOST)
    with pytest.raises(qs.Unknown):
        qs.load_jobs(lambda q: [{"j": J, "k": "label", "v": "x"}] * 2001, GRAPH, pin(), HOST)


def test_loader_query_is_bounded_to_one_named_graph():
    seen = []
    qs.load_jobs(lambda q: seen.append(q) or [], GRAPH, {}, HOST)
    assert f"GRAPH <{GRAPH}>" in seen[0] and "LIMIT 2001" in seen[0]


# --- firing ----------------------------------------------------------------

def test_one_node_fires_once_at_its_deadline(tmp_path):
    [j] = load(rows_for(enabled="true"))
    pipe, quipu, shuttle = pipeline(tmp_path)
    # Loaded after the previous slot lapsed: that slot is neither fired nor stale.
    assert pipe.tick([j], now=DUE - 60) == []
    assert quipu.writes == [] and shuttle.calls == []
    [result] = pipe.tick([j], now=DUE + 5)
    assert result["outcome"] == "started" and result["due"] == "2026-12-08T14:00:00Z"
    assert pipe.tick([j], now=DUE + 30) == []
    assert len(quipu.of("ScheduleFiring")) == 1
    assert len(shuttle.starts()) == 1
    assert len(quipu.of("camayoc/core/ns#firedBy")) == 1
    firing = quipu.of("ScheduleFiring")[0]
    assert f"<{J}>" in firing and "2026-12-08T14:00:00Z" in firing
    argv = shuttle.starts()[0]
    assert argv[argv.index("--version") + 1] == "3"
    assert argv[argv.index("--digest") + 1] == WF_DIGEST
    assert argv[argv.index("--with") + 1] == "focus=urn:x:digest-feed"
    assert argv[-2] == "weekly-digest-v1" and argv[-1] == result["run"].rsplit(":", 1)[-1]


def test_explicit_deadline_fires_once(tmp_path):
    fields = {**FIELDS, "repeatFrequency": "", "startDate": "",
              "nextDeadline": "2026-12-08T09:00:00", "timezone": "America/New_York",
              "params": "{\"feed\": \"urn:x:feed\"}"}
    [j] = load(rows_for(fields, enabled="true"), pins=pin(fields))
    pipe, quipu, shuttle = pipeline(tmp_path)
    due = datetime(2026, 12, 8, 14, 0, tzinfo=timezone.utc).timestamp()
    assert pipe.tick([j], now=due - 1) == []
    assert pipe.tick([j], now=due + 1)[0]["outcome"] == "started"
    assert pipe.tick([j], now=due + 86400 * 30) == []
    assert len(shuttle.starts()) == 1
    assert "feed=urn:x:feed" in shuttle.starts()[0]


def test_shadow_writes_would_start_and_no_start(tmp_path):
    [j] = load(rows_for(shadow="true"))
    pipe, quipu, shuttle = pipeline(tmp_path)
    [result] = pipe.tick([j], now=DUE + 5)
    assert result["outcome"] == "would-start"
    assert shuttle.starts() == [] and quipu.of("firedBy") == []
    assert "wouldStart" in quipu.of("ScheduleFiring")[0]


@pytest.mark.parametrize("rows,pins", [
    (rows_for(enabled="true"), {}),
    (rows_for(enabled="true"), {"weekly-digest": "0" * 64}),
    (rows_for(), None),
    (rows_for(enabled="true", extra=[{"j": J, "k": "enabled", "v": "false"}]), None),
])
def test_refused_or_off_jobs_never_start(tmp_path, rows, pins):
    jobs = load(rows, pins=pins)
    pipe, quipu, shuttle = pipeline(tmp_path)
    assert pipe.tick(jobs, now=DUE + 5) == []
    assert shuttle.starts() == [] and quipu.writes == []


def test_restart_does_not_fire_the_same_due_twice(tmp_path):
    [j] = load(rows_for(enabled="true"))
    pipe, _, shuttle = pipeline(tmp_path)
    pipe.tick([j], now=DUE - 60)
    pipe.tick([j], now=DUE + 5)
    restarted, quipu2, shuttle2 = pipeline(tmp_path)  # same ledger file
    assert restarted.tick([j], now=DUE + 30) == []
    assert shuttle2.starts() == [] and quipu2.writes == []
    assert len(shuttle.starts()) == 1


def test_failed_start_retries_and_is_idempotent_on_run_id(tmp_path):
    [j] = load(rows_for(enabled="true"))
    pipe, quipu, shuttle = pipeline(tmp_path, shuttle=FakeShuttle(start_code=1))
    pipe.ledger.register(j.iri, DUE - 3600)
    assert pipe.tick([j], now=DUE + 5)[0]["outcome"] == "start-failed"
    assert quipu.of("ScheduleRefusal")
    pipe.run = FakeShuttle()
    assert pipe.tick([j], now=DUE + 60)[0]["outcome"] == "started"
    assert pipe.tick([j], now=DUE + 120) == []
    runs = {c[-1] for c in shuttle.starts() + pipe.run.starts()}
    assert len(runs) == 1


# --- missed deadline -------------------------------------------------------

def test_missed_deadline_writes_one_stale_fact_and_no_late_start(tmp_path):
    [j] = load(rows_for(enabled="true"))
    pipe, quipu, shuttle = pipeline(tmp_path)
    pipe.ledger.register(j.iri, DUE - 3600)
    [result] = pipe.tick([j], now=DUE + 601)
    assert result["outcome"] == "stale"
    assert pipe.tick([j], now=DUE + 700) == []
    [stale] = quipu.of("ScheduleStale")
    assert f"<{J}>" in stale and "2026-12-08T14:00:00Z" in stale
    assert shuttle.starts() == []


def test_slot_skipped_while_down_is_stale(tmp_path):
    [j] = load(rows_for(enabled="true"))
    pipe, quipu, shuttle = pipeline(tmp_path)
    pipe.ledger.register(j.iri, DUE - 3600)
    outcomes = [r["outcome"] for r in pipe.tick([j], now=DUE + 7 * 86400 + 5)]
    assert outcomes == ["stale", "started"]
    assert len(quipu.of("ScheduleStale")) == 1 and len(shuttle.starts()) == 1


def test_slot_before_registration_is_not_stale(tmp_path):
    [j] = load(rows_for(enabled="true"))
    pipe, quipu, shuttle = pipeline(tmp_path)
    assert pipe.tick([j], now=DUE + 3600) == []
    assert quipu.writes == [] and shuttle.starts() == []


def test_metrics_feed_the_stale_alert(tmp_path):
    [j] = load(rows_for(enabled="true"))
    pipe, _, _ = pipeline(tmp_path)
    pipe.tick([j], now=DUE + 5)
    text = qs.metrics_text([j], pipe.ledger)
    sel = '{scheduled_job="weekly-digest",source="quipu"}'
    assert f"scheduled_job_max_age_seconds{sel} {7 * 86400 + 600}" in text
    assert f"scheduled_job_last_run_timestamp_seconds{sel} {DUE + 5:.0f}" in text
    assert f"scheduled_job_registered_timestamp_seconds{sel}" in text
    out = tmp_path / "scheduled.prom"
    qs.write_textfile(out, text)
    assert out.read_text() == text


# --- outcome and schedule arithmetic --------------------------------------

def test_terminal_outcome_is_written_back_once(tmp_path):
    [j] = load(rows_for(enabled="true"))
    pipe, quipu, shuttle = pipeline(tmp_path)
    [r] = pipe.tick([j], now=DUE + 5)
    run_id = r["run"].rsplit(":", 1)[-1]
    shuttle.status = f"{run_id}\tweekly-digest-v1\trunning\tactive\n"
    assert pipe.record_outcomes(now=DUE + 60) == []
    shuttle.status = f"{run_id}\tweekly-digest-v1\tcompleted\tterminal\n"
    assert pipe.record_outcomes(now=DUE + 120) == [{"run": r["run"], "outcome": "completed"}]
    assert pipe.record_outcomes(now=DUE + 180) == []
    assert len(quipu.of("runOutcome")) == 1


def test_daily_wall_clock_holds_across_dst():
    fields = {**FIELDS, "repeatFrequency": "P1D", "startDate": "2026-03-07T09:00:00",
              "timezone": "America/New_York"}
    sched = qs.schedule_for(fields)
    after_dst = datetime(2026, 3, 9, 13, 30, tzinfo=timezone.utc).timestamp()
    due = sched.due_at_or_before(after_dst)
    assert datetime.fromtimestamp(due, timezone.utc).hour == 13  # 09:00 EDT


def test_file_config_path_loads_quipu_jobs_only_behind_the_config_block():
    src = Path(qs.__file__).with_name("chaski.py").read_text()
    top = src.split("\nclass ", 1)[0]
    assert "quipu_scheduled_jobs" not in top  # never imported at module load
    assert qs.config_block({"rules": []}) is None
    assert qs.config_block({"scheduled_jobs": {"enabled": False}}) is None
