"""Quipu ScheduledJobs driven by chaski's own reactor: config block, deadline
heap, change-stream wakeups. A real HTTP fake of Quipu, a fake shuttle script."""
import json
import stat
import sys
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

import chaski
import quipu_scheduled_jobs as qs

GRAPH = "urn:graph:scheduled-jobs"
J = "urn:x:job-weekly-digest"
HOST = "host-a"


def fields(start):
    return {"label": "weekly-digest", "owner": "operator", "repeatFrequency": "P1D",
            "startDate": start, "timezone": "", "nextDeadline": "", "graceSeconds": "900",
            "host": HOST, "workflow": "weekly-digest-v1", "workflowVersion": "3",
            "workflowDigest": "c" * 64, "focus": "urn:x:digest-feed", "params": ""}


def rows_for(f, **flags):
    rows = [{"j": J, "k": k, "v": v} for k, v in f.items() if v]
    return rows + [{"j": J, "k": k, "v": v} for k, v in flags.items()]


class FakeQuipu:
    """POST /query serves job rows; POST /knot records the governed write."""

    def __init__(self, rows=()):
        self.rows, self.queries, self.knots, self.requests = list(rows), [], [], []
        self.fail = False
        fake = self

        class H(BaseHTTPRequestHandler):
            def _send(self, obj):
                body = json.dumps(obj).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_POST(self):  # noqa: N802
                body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))))
                fake.requests.append("POST " + self.path)
                if self.path == "/knot":
                    fake.knots.append(body)
                    return self._send({"tx_id": len(fake.knots), "conforms": True})
                fake.queries.append(body["query"])
                if fake.fail:
                    return self._send({"truncated": True})
                if "ScheduledJob" in body["query"]:
                    return self._send({"rows": fake.rows})
                return self._send({"rows": []})

            def do_GET(self):  # noqa: N802
                fake.requests.append("GET " + self.path)
                self._send({"events": [], "next_offset": 0, "lag": 0})

            def log_message(self, *_):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_port}"

    def job_reads(self):
        return [q for q in self.queries if "ScheduledJob" in q]

    def written(self, kind):
        return [k for k in self.knots if kind in k["turtle"]]


@pytest.fixture
def quipu():
    q = FakeQuipu()
    yield q
    q.server.shutdown()


@pytest.fixture
def shuttle(tmp_path):
    log = tmp_path / "shuttle.log"
    script = tmp_path / "shuttle"
    script.write_text(f"#!{sys.executable}\nimport sys\n"
                      f"open({str(log)!r}, 'a').write(' '.join(sys.argv[1:]) + '\\n')\n")
    script.chmod(script.stat().st_mode | stat.S_IEXEC)
    return script, log


def calls(log):
    return log.read_text().splitlines() if log.exists() else []


def start_now(offset=-60):
    return datetime.fromtimestamp(time.time() + offset, timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%SZ")


def rules_file(tmp_path, block=None):
    doc = {"rules": [{"label": "canary", "triggerKind": "schedule", "schedule": "PT1M",
                      "condition": "SELECT ?focus WHERE { ?focus a ?t } LIMIT 1",
                      "severity": "info", "action": "alert", "owner": "ops"}]}
    if block is not None:
        doc["scheduled_jobs"] = block
    path = tmp_path / "rules.yaml"
    path.write_text(json.dumps(doc))  # JSON is YAML
    return path


def block(tmp_path, shuttle_script, f, **kw):
    return {"enabled": True, "graph": GRAPH, "host": HOST, "ns": "urn:chaski:",
            "pins": {f["label"]: qs.job_digest(f)}, "state": str(tmp_path / "slots.db"),
            "shuttle_argv": [str(shuttle_script)], **kw}


def run_once(quipu, tmp_path, rules):
    return chaski.main(["--quipu", quipu.url, "--rules", str(rules),
                        "--state", str(tmp_path / "cursor.json"), "--once",
                        "--no-changes-stream"])


def test_shadow_end_to_end_through_chaski_main(quipu, shuttle, tmp_path, capsys):
    script, log = shuttle
    f = fields(start_now())
    quipu.rows = rows_for(f, enabled="true")
    rules = rules_file(tmp_path, block(tmp_path, script, f, shadow=True))
    assert run_once(quipu, tmp_path, rules) == 0
    assert len(quipu.written("ScheduleFiring")) == 1
    assert "wouldStart" in quipu.written("ScheduleFiring")[0]["turtle"]
    assert calls(log) == []  # no shuttle start, no firedBy
    assert quipu.written("firedBy") == []
    assert 'chaski_scheduled_jobs{mode="shadow"} 1' in capsys.readouterr().out
    # A second pass on the same due slot writes nothing new.
    assert run_once(quipu, tmp_path, rules) == 0
    assert len(quipu.written("ScheduleFiring")) == 1


def test_job_level_shadow_fact_also_never_starts(quipu, shuttle, tmp_path):
    script, log = shuttle
    f = fields(start_now())
    quipu.rows = rows_for(f, shadow="true")
    assert run_once(quipu, tmp_path, rules_file(tmp_path, block(tmp_path, script, f))) == 0
    assert len(quipu.written("ScheduleFiring")) == 1 and calls(log) == []


def test_active_job_starts_once_through_chaski_main(quipu, shuttle, tmp_path):
    script, log = shuttle
    f = fields(start_now())
    quipu.rows = rows_for(f, enabled="true")
    rules = rules_file(tmp_path, block(tmp_path, script, f))
    assert run_once(quipu, tmp_path, rules) == 0
    assert run_once(quipu, tmp_path, rules) == 0  # restart: same (job, due)
    starts = [c for c in calls(log) if c.startswith("start ")]
    assert len(starts) == 1 and "--digest " + "c" * 64 in starts[0]
    assert len(quipu.written("ScheduleFiring")) == 1
    assert len(quipu.written("firedBy")) == 1


@pytest.mark.parametrize("conf", [None, {"enabled": False, "graph": GRAPH}, {"graph": GRAPH}])
def test_absent_or_disabled_block_makes_zero_scheduled_job_reads(quipu, tmp_path, conf):
    quipu.rows = rows_for(fields(start_now()), enabled="true")
    assert run_once(quipu, tmp_path, rules_file(tmp_path, conf)) == 0
    assert quipu.job_reads() == [] and quipu.knots == []
    assert any("POST /query" == r for r in quipu.requests)  # rules still evaluated


def test_absent_block_does_not_import_the_module(tmp_path, monkeypatch):
    monkeypatch.delitem(sys.modules, "quipu_scheduled_jobs", raising=False)
    assert chaski.scheduled_jobs_config(rules_file(tmp_path)) is None
    assert "quipu_scheduled_jobs" not in sys.modules


@pytest.mark.parametrize("bad", [
    {"enabled": True, "host": HOST, "ns": "urn:c:"},
    {"enabled": True, "graph": GRAPH, "host": HOST, "ns": "urn:c:", "pins": {"x": "nope"}},
    {"enabled": True, "graph": GRAPH, "host": HOST, "ns": "urn:c:", "typo": 1},
    {"enabled": True, "graph": GRAPH, "host": HOST, "ns": "urn:c:", "retry_s": 1},
])
def test_an_enabled_block_with_bad_config_is_refused_at_start(tmp_path, bad):
    with pytest.raises(chaski.RuleError):
        chaski.scheduled_jobs_config(rules_file(tmp_path, bad))


def test_rules_file_without_block_still_loads_the_same_rules(tmp_path):
    plain = chaski.load_rules(rules_file(tmp_path))
    f = fields(start_now())
    with_block = chaski.load_rules(rules_file(tmp_path, block(tmp_path, "shuttle", f)))
    assert [r.label for r in plain] == [r.label for r in with_block] == ["canary"]


# --- the reactor's deadline heap drives it, not a tick loop ------------------

class FakeFeed:
    def __init__(self):
        self.watch_graphs, self.watched, self.ready = set(), False, True

    def take_dirty(self):
        return set()

    def take_watched(self):
        w, self.watched = self.watched, False
        return w

    def poll(self, now):
        pass


def reactor_with(quipu, tmp_path, script, f, feed=None, **kw):
    r = chaski.Reactor(chaski.Quipu(quipu.url), [], tmp_path / "cursor.json", 60)
    r.change_feed = feed
    args = type("A", (), {"quipu": quipu.url, "state": tmp_path / "cursor.json"})
    chaski.attach_scheduled_jobs(args, r, block(tmp_path, script, f, **kw))
    return r


def test_reactor_wakes_at_the_next_due_time_and_fires_there(quipu, shuttle, tmp_path):
    script, log = shuttle
    start = time.time() + 3600
    f = fields(datetime.fromtimestamp(start, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))
    quipu.rows = rows_for(f, enabled="true")
    r = reactor_with(quipu, tmp_path, script, f)
    now = time.time()
    r.tick(now)
    assert len(quipu.job_reads()) == 1 and calls(log) == []
    assert r.wait_timeout(now) == pytest.approx(int(start) - now, abs=1)
    r.tick(now + 10)  # not due: the heap does not wake the runner
    assert len(quipu.job_reads()) == 1
    r.tick(int(start) + 1)
    assert len([c for c in calls(log) if c.startswith("start ")]) == 1
    assert len(quipu.job_reads()) == 2  # re-read at the due wakeup only


def test_a_write_in_the_job_graph_reloads_without_restart(quipu, shuttle, tmp_path):
    script, log = shuttle
    f = fields(start_now())
    feed = FakeFeed()
    r = reactor_with(quipu, tmp_path, script, f, feed=feed)
    now = time.time()
    r.tick(now)  # no job declared yet
    assert calls(log) == [] and feed.watch_graphs == {GRAPH}
    assert ("scheduled", "") not in r.deadlines._current  # nothing pending: no wakeup
    quipu.rows = rows_for(f, enabled="true")  # the one governed write lands
    feed.watched = True
    r.tick(now + 5)
    assert len([c for c in calls(log) if c.startswith("start ")]) == 1


def test_failed_read_keeps_the_loaded_set_and_retries(quipu, shuttle, tmp_path):
    script, _ = shuttle
    f = fields(start_now())
    quipu.rows = rows_for(f, enabled="true")
    r = reactor_with(quipu, tmp_path, script, f, shadow=True)
    now = time.time()
    r.tick(now)
    quipu.fail = True
    r.scheduled.mark_changed()
    wake = r.scheduled.step(now + 1)
    assert r.scheduled.unknown_reads == 1 and len(r.scheduled.jobs) == 1
    assert wake == pytest.approx(now + 1 + qs.DEFAULT_RETRY_S)


def test_missed_deadline_writes_the_stale_fact_through_the_reactor(quipu, shuttle, tmp_path):
    script, log = shuttle
    now = time.time()
    f = fields(datetime.fromtimestamp(int(now) - 3 * 86400 - 60, timezone.utc)
               .strftime("%Y-%m-%dT%H:%M:%SZ"))
    quipu.rows = rows_for(f, enabled="true")
    textfile = tmp_path / "jobs.prom"
    r = reactor_with(quipu, tmp_path, script, f, textfile=str(textfile))
    r.tick(now - 2 * 86400)  # registered two days ago, fired that slot
    r.tick(now)  # the host slept across yesterday's slot; today's is in grace
    assert len(quipu.written("ScheduleStale")) == 1
    assert len([c for c in calls(log) if c.startswith("start ")]) == 2
    assert "scheduled_job_max_age_seconds" in textfile.read_text()


def test_change_feed_flags_only_watched_graph_writes(tmp_path):
    import incremental
    feed = incremental.ChangeFeed.__new__(incremental.ChangeFeed)
    feed.watch_graphs, feed.watched = {GRAPH}, False
    assert feed.take_watched() is False
    feed.watched = True
    assert feed.take_watched() is True and feed.take_watched() is False
