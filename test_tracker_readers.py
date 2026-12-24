"""Refuse malformed tracker responses before acting on a queue."""
import json
import subprocess

import pytest

import github_work
import ready_work
import stale_blocker

GRAPH = "https://example.org/project/demo"
REQUEST = {"request_id": "1234567890abcdef"}
EMPTY = dict(issues=[], has_more=False, offset=0, total=0, limit=0)


@pytest.mark.parametrize("reply", [
    "", "{}", "null", "[]", '{"issues":null}',
    *[json.dumps({**EMPTY, **change}) for change in (
        dict(has_more=True), dict(total=1), dict(partial=True), dict(truncated=True),
        dict(error="denied"), dict(ok=False), dict(offset=1), dict(issues=[{"id": ""}], total=1),
    )],
])
def test_intake_requires_complete_answer(monkeypatch, reply):
    monkeypatch.setattr(github_work, "_run", lambda *a: subprocess.CompletedProcess([], 0, reply, ""))
    with pytest.raises(github_work.Refused, match="sd list"):
        github_work.SeedsItems({}, "admin").find(REQUEST)


def test_intake_diagnostics_are_not_an_empty_queue(monkeypatch):
    result = subprocess.CompletedProcess([], 0, json.dumps(EMPTY), "partial")
    monkeypatch.setattr(github_work, "_run", lambda *a: result)
    with pytest.raises(github_work.Refused, match="sd list"):
        github_work.SeedsItems({}, "admin").find(REQUEST)


@pytest.mark.parametrize("change", [dict(partial=True), dict(error="denied"), dict(operation="list"),
                                    dict(data={**EMPTY, "limit": 512, "truncated": True})])
def test_blocked_requires_complete_answer(monkeypatch, change):
    doc = dict(schema="tracker-result/v1", ok=True, operation="blocked", graph=GRAPH, phase="READ",
               error=None, exit_code=0, mutation_outcome="NOT_APPLICABLE", data={**EMPTY, "limit": 512})
    result = subprocess.CompletedProcess([], 0, json.dumps({**doc, **change}), b"")
    monkeypatch.setattr(subprocess, "run", lambda *a, **kw: result)
    with pytest.raises(ValueError):
        stale_blocker.snapshot(ready_work.Config("server", GRAPH, ()))


def span(op, failed="false"):
    return (f"sd read-stream: phase_span side=client category={op} "
            f"connect_ms=0 connect_to_reply_ms=1521 observed_ms=1521 failed={failed}\n").encode()


def tracker_reply(monkeypatch, op, data, stderr):
    doc = dict(schema="tracker-result/v1", ok=True, operation=op, graph=GRAPH, phase="PREPARE",
               error=None, exit_code=0, mutation_outcome="NOT_APPLICABLE", data=data)
    monkeypatch.setattr(subprocess, "run",
                        lambda *a, **kw: subprocess.CompletedProcess([], 0, json.dumps(doc).encode(), stderr))


@pytest.mark.parametrize("op", ["blocked", "show"])
def test_a_slow_read_is_still_a_complete_read(monkeypatch, op):
    cfg = ready_work.Config("server", GRAPH, ())
    tracker_reply(monkeypatch, op, [op], span(op))
    assert stale_blocker.read(cfg, op) == [op]


@pytest.mark.parametrize("stderr", [
    b"partial", span("show"), span("blocked", "true"), span("blocked") * 2, span("blocked") + b"partial",
])
def test_other_diagnostics_are_refused_and_named(monkeypatch, stderr):
    tracker_reply(monkeypatch, "blocked", {**EMPTY, "limit": 512}, stderr)
    with pytest.raises(ValueError, match="tracker blocked returned diagnostics: ."):
        stale_blocker.snapshot(ready_work.Config("server", GRAPH, ()))
