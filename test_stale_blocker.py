import datetime as dt
import json
import subprocess

import pytest

import emitter
import stale_blocker as sb

NOW = dt.datetime(2026, 1, 3, tzinfo=dt.UTC)
OLD = "2026-01-01T00:00:00Z"
EDGES = {"a": {"b"}, "c": {"b"}}


def blocker(**changes):
    row = dict(id="b", revision=2, status="open", issue_type="task", labels=[], title="fix", lane="now",
               defer_until=None, updated_at=OLD, comments=[], comments_total=0, dependencies=[], dependency_count=0,
               gates=dict(status="exact", gates=[]), external_blockers=dict(status="exact", blockers=[]))
    return {**row, **changes}


def test_shared_blocker():
    first, = sb.records(EDGES, {"b": blocker()}, NOW)
    assert first["action"]["item"] == "b"
    assert first["action"]["dependent"] == "a"
    assert first["event_id"] == sb.records({"c": {"b"}}, {"b": blocker()}, NOW)[0]["event_id"]
    assert first["event_id"] != sb.records(EDGES, {"b": blocker(revision=3)}, NOW)[0]["event_id"]


@pytest.mark.parametrize("changes", [
    dict(status="closed"), dict(issue_type="decision"), dict(labels=["blocked:human"]),
    dict(title="ASK Stiwi - go?"), dict(gates=dict(status="exact", gates=["approval"])),
    dict(external_blockers=dict(status="unknown", blockers=[])),
    dict(updated_at="2026-01-02T00:00:00Z"),
    dict(comments_total=1, comments=[dict(created_at="2026-01-02T01:00:00Z")]),
    dict(dependency_count=1, dependencies=[dict(dependency_type="blocks", status="open")]),
])
def test_no_fire(changes):
    assert not sb.records(EDGES, {"b": blocker(**changes)}, NOW)


def test_partial(monkeypatch):
    page = dict(issues=[dict(id="a", blocked_by=["b"], blocked_by_count=1, status="open")],
                has_more=True, total=1, offset=0, limit=sb.LIMIT)
    monkeypatch.setattr(sb, "read", lambda cfg, op, *args: page if op == "blocked" else [])
    with pytest.raises(ValueError):
        sb.snapshot(None)
    page["has_more"] = False
    with pytest.raises(ValueError):
        sb.snapshot(None)
    with pytest.raises(ValueError):
        sb.records(EDGES, {"b": blocker(comments_total=1)}, NOW)


def test_mixed_edges(monkeypatch):
    row = dict(id="a", status="open", blocked_by_count=3, blocked_by=["gate:owner until tomorrow", "external:x", "b"])
    page = dict(issues=[row], has_more=False, total=1, offset=0, limit=sb.LIMIT)

    def read(cfg, op, *args):
        if op == "blocked":
            return page
        assert args == ("--comments-limit", "1", "b")
        return [blocker()]

    monkeypatch.setattr(sb, "read", read)
    assert sb.snapshot(None) == ({"a": {"b"}}, {"b": blocker()})


@pytest.mark.parametrize(("updated_at", "fires"), [
    ("2026-01-02T00:00:00Z", False),  # exactly 24 h idle is not stale
    ("2026-01-01T23:59:59Z", True),
])
def test_strict_day_boundary(updated_at, fires):
    assert bool(sb.records(EDGES, {"b": blocker(updated_at=updated_at)}, NOW)) is fires


@pytest.mark.parametrize("changes", [dict(lane="later"), dict(defer_until="2026-02-01T00:00:00Z")])
def test_parked_blocker_no_fire(changes):
    assert not sb.records(EDGES, {"b": blocker(**changes)}, NOW)


def test_self_edge_only_no_fire():
    assert not sb.records({"b": {"b"}}, {"b": blocker()}, NOW)


def test_icebox_blockers_leave_both_recruitment_slots_available():
    details = {
        "a": blocker(id="a", lane="icebox"),
        "b": blocker(id="b", lane="icebox"),
        "c": blocker(id="c"),
        "d": blocker(id="d"),
    }
    records = sb.records({"parent": set(details)}, details, NOW)
    assert [record["action"]["item"] for record in records] == ["c", "d"]


@pytest.fixture
def tick(tmp_path, monkeypatch):
    config = tmp_path / "config.yaml"
    config.write_text("quipu: https://tracker.example\ngraph: https://tracker.example/project\nfocus_epics: []\n")
    monkeypatch.setattr(sb, "load_config", lambda path: sb.Config("server", "graph", ()))
    return lambda *args: sb.main(["--config", str(config), *args])


def reply(stdout=b"{}", stderr=b"", error=None):
    def run(cmd, **kwargs):
        if error:
            raise error
        return subprocess.CompletedProcess(cmd, 0, stdout, stderr)
    return run


@pytest.mark.parametrize("answer", [
    dict(stderr=b"partial"), dict(), dict(stdout=b""), dict(error=subprocess.TimeoutExpired("sd", 1)),
])
def test_unverified_read_is_unknown_not_a_failure_or_an_empty_queue(tick, monkeypatch, capsys, answer):
    monkeypatch.setattr(sb.subprocess, "run", reply(**answer))
    assert tick("--emitter") == 0
    out, err = capsys.readouterr()
    assert "stale-blocker: UNKNOWN" in err and "Traceback" not in err
    records = emitter.decode_adapter_output(out)
    assert records == [] and records.scope == frozenset()

    # Action lines cannot say UNKNOWN, so an empty success would claim no work.
    assert tick() == 1
    assert capsys.readouterr().out == ""


def test_refused_tracker_read_still_fails(tick, monkeypatch, capsys):
    monkeypatch.setattr(sb.subprocess, "run", reply(error=subprocess.CalledProcessError(1, "sd")))
    assert tick("--emitter") == 1
    assert capsys.readouterr().out == ""


def board(**answers):
    def run(cmd, **kwargs):
        op = "blocked" if "blocked" in cmd else "show"
        doc = dict(schema="tracker-result/v1", ok=True, operation=op, graph="graph", phase="READ", error=None,
                   exit_code=0, mutation_outcome="NOT_APPLICABLE", data=answers[op])
        return subprocess.CompletedProcess(cmd, 0, json.dumps(doc).encode(), b"")
    return run


def blocked_page(**changes):
    row = dict(id="a", status="open", blocked_by=["b"], blocked_by_count=1)
    return dict(issues=[row], has_more=False, total=1, offset=0, limit=sb.LIMIT, **changes)


@pytest.mark.parametrize("page, details, reason", [
    (blocked_page(truncated=True), [blocker()], "incomplete page"),
    (blocked_page() | dict(has_more=True), [blocker()], "incomplete page"),
    (blocked_page() | dict(total=2), [blocker()], "incomplete page"),
    (None, [blocker()], "incomplete page"),
    (blocked_page(), [], "incomplete blocker details"),
    (blocked_page(), [blocker(id="c")], "incomplete blocker details"),
])
def test_an_incomplete_inventory_is_unknown(tick, monkeypatch, capsys, page, details, reason):
    monkeypatch.setattr(sb.subprocess, "run", board(blocked=page, show=details))
    assert tick("--emitter") == 0
    out, err = capsys.readouterr()
    assert json.loads(out) == dict(records=[], scope=[]) and reason in err
    assert tick() == 1
    assert capsys.readouterr().out == ""


def test_the_runner_counts_an_unread_tracker_as_unknown(tick, monkeypatch, capsys, tmp_path):
    spec = emitter.Emitter(label="stale-blocker", command=["unused"], interval_s=1, owner="example",
                           from_verdict="WAIT", to_verdict="READY")
    conn = emitter.connect(tmp_path / "state.db")
    runner = emitter.Runner(spec, conn, emitter.JsonlSink(tmp_path / "events.jsonl"))

    codes = []

    def adapter(_):
        codes.append(tick("--emitter"))
        return emitter.decode_adapter_output(capsys.readouterr().out)

    monkeypatch.setattr(emitter, "run_adapter", adapter)

    def verdicts():
        return conn.execute("SELECT item, verdict, tracked FROM verdicts").fetchall()

    empty = dict(issues=[], has_more=False, total=0, offset=0, limit=sb.LIMIT)
    monkeypatch.setattr(sb.subprocess, "run", board(blocked=blocked_page(), show=[blocker()]))
    runner.tick(10)
    assert runner.runs == dict(ok=1, unknown=0) and runner.last_success == 10
    before = verdicts()
    assert before == [("b@2:task", "READY", 1)]

    monkeypatch.setattr(sb.subprocess, "run", reply(error=subprocess.TimeoutExpired("sd", 1)))
    runner.tick(20)
    assert runner.runs == dict(ok=1, unknown=1) and runner.last_success == 10
    assert verdicts() == before

    # Only a complete answer without blocked items says that nothing is blocked.
    monkeypatch.setattr(sb.subprocess, "run", board(blocked=empty))
    runner.tick(30)
    assert runner.runs == dict(ok=2, unknown=1) and runner.last_success == 30
    assert verdicts() == [("b@2:task", "READY", 0)]
    assert codes == [0, 0, 0]
