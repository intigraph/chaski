import datetime as dt
import hashlib
import json
import subprocess
from unittest.mock import patch

import pytest

import ready_work as rw

CFG = rw.Config("server", "graph", focus_epics=("demo-one",))
ROW = dict(id="demo-one.2", revision=3, status="open", labels=["project:org/repo"])
NOW = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)


def test_revision_identity():
    first, second = rw.records(CFG, [ROW, ROW, dict(ROW, revision=4)], NOW)
    eid = hashlib.sha256(b"chaski.ready-work/v1\ndemo-one.2|3|task").hexdigest()
    assert first["action"] == dict(item="demo-one.2", revision=3, event_id=eid, repo="org/repo", pr=None,
                                   reason="ready-work", job="task", observed_at="2026-01-01T00:00:00Z")
    assert first["event_id"] == rw.records(CFG, [ROW], NOW + dt.timedelta(days=1))[0]["event_id"]
    assert second["event_id"] != eid and second["item"] != first["item"]


@pytest.mark.parametrize("changes", [
    dict(id="demo-one2.1"), dict(status="closed"), dict(held=True), dict(blocked=True),
    dict(labels=["hold"]), dict(labels=["blocked"]), dict(labels=["parked"]), dict(labels=["decision:needed"]),
    dict(open_blockers=["demo-other"]),
])
def test_no_fire(changes):
    assert rw.records(CFG, [dict(ROW, **changes)], NOW) == []


@pytest.mark.parametrize("labels,repo", [([], None), (["repo:bad"], None), (["repo:a/b"], "a/b"),
                                         (["repo:a/b", "project:c/d"], None)])
def test_parent_and_repo(labels, repo):
    row = dict(ROW, id="demo-other", parent="demo-one", labels=labels)
    assert [r["action"]["repo"] for r in rw.records(CFG, [row], NOW)] == ([] if repo is None else [repo])


@pytest.mark.parametrize("owner", ["live", "unknown", False, [], 1])
def test_assigned_requires_positive_evidence(owner):
    assert rw.records(CFG, [dict(ROW, assignee=owner)], NOW, stopped_crew=frozenset({"offline"})) == []


def test_owner_change_without_revision_change():
    row = dict(ROW, assignee=" offline ")
    assert rw.records(CFG, [row], NOW) == []
    event, = rw.records(CFG, [row, row], NOW, stopped_crew=frozenset({"offline"}))
    assert event == rw.records(CFG, [dict(ROW, assignee=None)], NOW)[0]


@pytest.fixture
def config(tmp_path):
    path = tmp_path / "config.yaml"
    path.write_text("sd: [wrapper, sd]\nquipu: server\ngraph: graph\nfocus_epics: [demo-one]\n")
    return ["--config", str(path)]


PHASE = (b"sd read-stream: phase_span side=client category=ready "
         b"connect_ms=0 connect_to_reply_ms=12 observed_ms=13 failed=false\n")
FRESHNESS = b"sd: push read source tx 42, local tx 41, freshness bound <= 100 ms\n"


@pytest.mark.parametrize("stderr", [b"", PHASE, FRESHNESS, PHASE + b"\n" + FRESHNESS])
def test_one_read(config, capsys, stderr):
    with patch("ready_work.subprocess.run", return_value=subprocess.CompletedProcess(
            [], 0, json.dumps([ROW, dict(ROW, revision=4)]), stderr)) as run:
        assert rw.main(config) == 0
    run.assert_called_once_with(["wrapper", "sd", "--quipu", "server", "--graph", "graph", "ready", "--json"],
                                capture_output=True, timeout=60, check=True)
    assert [json.loads(line)["revision"] for line in capsys.readouterr().out.splitlines()] == [3, 4]


@pytest.mark.parametrize("result", [
    subprocess.TimeoutExpired("sd", 60), subprocess.CalledProcessError(1, "sd"),
    subprocess.CompletedProcess([], 0, json.dumps([ROW]), PHASE + b"partial\n" + FRESHNESS),
    subprocess.CompletedProcess([], 0, json.dumps([ROW]), PHASE.replace(b"false", b"true")),
    subprocess.CompletedProcess([], 0, json.dumps([ROW]), PHASE.replace(b"ready", b"list")),
    subprocess.CompletedProcess([], 0, json.dumps([ROW]), FRESHNESS.rstrip() + b" partial"),
    subprocess.CompletedProcess([], 0, "[", b""),
    subprocess.CompletedProcess([], 0, json.dumps({"items": [ROW], "partial": True}), b""),
    subprocess.CompletedProcess([], 0, json.dumps([ROW, {}]), b""),
    subprocess.CompletedProcess([], 0, json.dumps([ROW, dict(ROW, revision=True)]), b""),
])
def test_unknown_is_atomic(config, capsys, result):
    with patch("ready_work.subprocess.run", side_effect=[result]):
        assert rw.main(config) != 0
    assert capsys.readouterr().out == ""


@pytest.mark.parametrize("response,expected", [
    (subprocess.CompletedProcess([], 0, '["offline"]', b""), [3, 5]),
    (subprocess.CompletedProcess([], 0, '["offline", null]', b""), [3]),
    (subprocess.CompletedProcess([], 0, '["offline"]', b"partial"), [3]),
    (subprocess.TimeoutExpired("snapshot", 10), [3]),
])
def test_single_crew_read(config, capsys, response, expected):
    with open(config[1], "a") as stream:
        stream.write("stopped_crew_command: [snapshot, local]\n")
    rows = [ROW, dict(ROW, revision=4, assignee="live"), dict(ROW, revision=5, assignee="offline"),
            dict(ROW, revision=6, labels=[])]
    ready = subprocess.CompletedProcess([], 0, json.dumps(rows), b"")
    with patch("ready_work.subprocess.run", side_effect=[ready, response]) as run:
        assert rw.main([*config, "--emitter"]) == 0
    assert run.call_count == 2
    run.assert_called_with(("snapshot", "local"), capture_output=True, timeout=10, check=True)
    assert [r["action"]["revision"] for r in json.loads(capsys.readouterr().out)] == expected


def test_stopped_names_match_session_and_pane():
    from types import SimpleNamespace
    from unittest.mock import Mock

    from scripts.stopped_crew import stopped_names

    cards = [SimpleNamespace(name=name, pane=pane) for name, pane in
             [("one", "%1"), ("two", "session"), ("three", None), ("four", "%4")]]
    panes = Mock()
    with patch("subprocess.run", return_value=subprocess.CompletedProcess([], 0, "%1\tsession\n", "")) as run:
        assert stopped_names(cards, panes) == ["three", "four"]
        run.assert_called_once()
        run.return_value.stdout = "incomplete"
        with pytest.raises(ValueError):
            stopped_names(cards, panes)
