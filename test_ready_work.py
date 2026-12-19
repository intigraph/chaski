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
    assert rw.records(CFG, [row], NOW)[0]["action"]["repo"] == repo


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
