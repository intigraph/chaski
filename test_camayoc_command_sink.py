"""Camayoc command sink: a reaction calls a declared command with bound arguments.

The consumer case is the intigraph/rikuy release: github_routes turns a
release.published and a release.released activity for one stable tag into one
READY request, and the reaction calls the declared command brief.rikuy-pin with
the tag bound from the event. `cy` here is a real executable that records its
argv and answers like Camayoc does: exit 0 with the receipt evidence, or exit 2
with a REFUSED line (a rejected receipt, for example a pin not landed yet).
"""
from __future__ import annotations

import copy
import json
import sqlite3
import subprocess
import sys
from datetime import datetime
from pathlib import Path

import pytest

import camayoc_command_sink as ccs
import chaski
import github_routes as gr
from emitter import connect, deliver_pending, observe

HERE = Path(__file__).parent
EPISODES = {e["delivery"].removesuffix(".json"): e["episode"]
            for e in json.loads((HERE / "fixtures/github/episodes.json").read_text())["episodes"]}
RIKUY = "intigraph/rikuy"
TAG = "rikuy-v1.2.3"
PUBLISHED_AT = "2026-10-20T21:41:34Z"
PIN = {"pinSha": "a" * 40, "artifactSha256": "b" * 64, "stagingPath": "/srv/rikuy/staging",
       "rehearsalRun": "run-1", "noOp": False}


def ts(text):
    return datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()


def release(kind, tag=TAG, prerelease=False):
    """The recorded release episode, moved to intigraph/rikuy with one tag.
    Each kind is its own activity about the SAME release entity."""
    body = copy.deepcopy(EPISODES["release.published"])
    act, rel, repo = body["nodes"]
    old = act["name"]
    act["name"] = f"{old}.{kind}"
    act["properties"].update(githubEventKind=kind, githubPrerelease=prerelease)
    rel["properties"].update(githubTagName=tag, githubUrl=f"https://github.com/{RIKUY}/releases/tag/{tag}")
    repo["properties"]["githubFullName"] = RIKUY
    for edge in body["edges"]:
        if edge["source"] == old:
            edge["source"] = act["name"]
    return body


def routing(**release_cfg):
    return gr.parse_config({
        "version": 1, "graph": "https://camayoc.local/operational/github", "administrator": "hammond",
        "members": ["scbrown"], "window_days": 30,
        "repos": {RIKUY: {"enabled_kinds": ["install"], "release": {"jobs": ["install"], **release_cfg}}}})


@pytest.fixture(autouse=True)
def cy_path(tmp_path, monkeypatch):
    monkeypatch.setenv("PATH", str(tmp_path))


def fake_cy(tmp_path, answers):
    """A recording `cy`: answers are consumed in order, the last one repeats."""
    calls, plan = tmp_path / "calls.jsonl", tmp_path / "answers.json"
    plan.write_text(json.dumps(answers))
    exe = tmp_path / "cy"
    exe.write_text(f"""#!{sys.executable}
import json, sys
calls, plan = {str(calls)!r}, {str(plan)!r}
n = sum(1 for _ in open(calls)) if __import__('os').path.exists(calls) else 0
open(calls, 'a').write(json.dumps(sys.argv[1:]) + '\\n')
answers = json.load(open(plan))
code, out = answers[min(n, len(answers) - 1)]
print(out)
sys.exit(code)
""")
    exe.chmod(0o755)
    return calls


def recorded(calls):
    return [json.loads(line) for line in calls.read_text().splitlines()] if calls.exists() else []


def rules(tmp_path, commands=None, sink=None):
    path = tmp_path / "emitters.yaml"
    path.write_text(json.dumps({
        "commands": commands if commands is not None else {
            "brief.rikuy-pin": {"idempotent": True, "parameters": {"tag": {"positional": True}}}},
        "emitters": [{
            "label": "rikuy-release-pin", "command": ["unused"], "trigger": "changes",
            "schedule": "PT1H", "owner": "hammond", "event": "work_requested",
            "from": gr.WAIT, "to": gr.READY, "baseline_emits": True,
            "sink": {"camayoc-command": sink or {
                "command": "brief.rikuy-pin", "ledger": str(tmp_path / "calls.db"),
                "bind": {"tag": {"path": "evidence.facts.tag"}},
                "match": {"evidence.facts.prerelease": False}}}}]}))
    return path


def pipeline(tmp_path, episodes, cfg=None):
    (e, sink_cfg), = chaski.load_emitters(rules(tmp_path))
    sink = chaski.make_sink(e, sink_cfg, "http://quipu.invalid")
    conn = connect(tmp_path / "emitter.db")
    cfg = cfg or routing()
    adapter = gr.Adapter(cfg, gr.FixtureFacts(episodes))
    now = ts(PUBLISHED_AT) + 600
    items = adapter.discover(now)
    out = adapter.evaluate(items, now)
    observe(conn, e, out["records"], now, scope=set(out["scope"]))
    return conn, e, sink, now


def test_published_and_released_pair_yields_one_pin_call_with_the_tag(tmp_path):
    calls = fake_cy(tmp_path, [[0, json.dumps(PIN)]])
    conn, e, sink, now = pipeline(tmp_path,
                                  [release("release.published"), release("release.released")])
    assert deliver_pending(conn, sink, now, e.label) == (1, 0)
    assert recorded(calls) == [["brief", "rikuy-pin", TAG]]
    # A replay of the same event (a crash before the emitter's checkpoint) is a no-op.
    (event_id, payload), = conn.execute("SELECT event_id, payload FROM outbox").fetchall()
    sink.deliver(json.loads(payload))
    assert deliver_pending(conn, sink, now + 10, e.label) == (0, 0)
    assert len(recorded(calls)) == 1
    state, _digest, attempts, outcome = sink.ledger.get(e.label, event_id)
    assert (state, attempts) == ("done", 1) and json.loads(outcome)["pinSha"] == PIN["pinSha"]


def test_a_pending_landing_retries_by_the_same_event_and_never_pins_twice(tmp_path):
    calls = fake_cy(tmp_path, [[2, "REFUSED: external command failed"],
                                    [0, json.dumps(PIN)]])
    conn, e, sink, now = pipeline(tmp_path, [release("release.published")])
    assert deliver_pending(conn, sink, now, e.label) == (0, 1)
    (event_id, attempts, error), = conn.execute("SELECT event_id, attempts, last_error FROM outbox").fetchall()
    assert attempts == 1 and "REFUSED" in error
    assert sink.ledger.get(e.label, event_id)[0] == "pending"
    assert deliver_pending(conn, sink, now + 1, e.label) == (0, 0)  # backing off, not re-minted
    assert deliver_pending(conn, sink, now + 3600, e.label) == (1, 0)
    assert recorded(calls) == [["brief", "rikuy-pin", TAG]] * 2
    assert conn.execute("SELECT COUNT(*) FROM outbox").fetchone()[0] == 1
    assert sink.ledger.get(e.label, event_id)[:3:2] == ("done", 2)
    assert deliver_pending(conn, sink, now + 7200, e.label) == (0, 0)
    assert len(recorded(calls)) == 2


def test_a_prerelease_does_nothing(tmp_path):
    calls = fake_cy(tmp_path, [[0, json.dumps(PIN)]])
    pre = [release("release.published", "rikuy-v1.3.0-rc.1", prerelease=True),
           release("release.released", "rikuy-v1.3.0-rc.1", prerelease=True)]
    conn, e, sink, now = pipeline(tmp_path, pre)
    assert conn.execute("SELECT COUNT(*) FROM outbox").fetchone()[0] == 0
    # Even when the routing admits prereleases, the reaction's match holds it back.
    admit = tmp_path / "admit"
    admit.mkdir()
    conn, e, sink, now = pipeline(admit, pre, routing(include_prereleases=True))
    assert deliver_pending(conn, sink, now, e.label) == (1, 0)
    assert recorded(calls) == []
    (event_id,), = conn.execute("SELECT event_id FROM outbox").fetchall()
    assert sink.ledger.get(e.label, event_id)[0] == "skipped"


def binding(tmp_path, idempotent=True, dedup=None, **sink):
    spec = {"idempotent": idempotent, "parameters": {"tag": {"positional": True}}}
    if dedup:
        spec["dedup"] = dedup
    declared = ccs.parse_declarations({"brief.rikuy-pin": spec})
    return ccs.parse_binding({"command": "brief.rikuy-pin", "ledger": str(tmp_path / "l.db"),
                              "bind": {"tag": {"path": "evidence.facts.tag"}}, **sink}, declared)


def event(event_id, tag=TAG):
    return {"event_id": event_id, "evidence": json.dumps({"facts": {"tag": tag, "prerelease": False}})}


@pytest.mark.parametrize("dedup, count", [(None, 2), ("args", 1)])
def test_distinct_events_with_identical_arguments(tmp_path, dedup, count):
    calls = fake_cy(tmp_path, [[0, json.dumps(PIN)]])
    sink = ccs.CamayocCommandSink("rikuy-release-pin", binding(tmp_path, dedup=dedup))
    sink.deliver(event("published"))
    sink.deliver(event("released"))
    sink.deliver(event("released"))
    assert recorded(calls) == [["brief", "rikuy-pin", TAG]] * count
    assert sink.ledger.get("rikuy-release-pin", "released")[0] == "done"
    sink.deliver(event("next", "rikuy-v1.2.4"))
    assert recorded(calls)[-1] == ["brief", "rikuy-pin", "rikuy-v1.2.4"]


def test_no_observed_outcome_is_never_rerun_for_a_non_idempotent_command(tmp_path):
    calls = fake_cy(tmp_path, [[0, json.dumps(PIN)]])

    def timeout(argv, **kw):
        subprocess.run(argv, **kw)
        raise subprocess.TimeoutExpired(argv, kw["timeout"])

    once = ccs.CamayocCommandSink("r", binding(tmp_path, idempotent=False), run=timeout)
    with pytest.raises(ccs.ExecutionUnknown):
        once.deliver(event("e1"))
    again = ccs.CamayocCommandSink("r", binding(tmp_path, idempotent=False))
    with pytest.raises(ccs.ExecutionUnknown):
        again.deliver(event("e1"))
    assert len(recorded(calls)) == 1 and again.ledger.get("r", "e1")[0] == "unknown"
    # A declared idempotent command may be called again: Camayoc returns its no-op receipt.
    idem = ccs.CamayocCommandSink("r", binding(tmp_path, idempotent=True))
    idem.deliver(event("e1"))
    assert len(recorded(calls)) == 2 and idem.ledger.get("r", "e1")[0] == "done"


def test_an_undeclared_command_is_refused_at_load_and_never_run(tmp_path):
    calls = fake_cy(tmp_path, [[0, json.dumps(PIN)]])
    with pytest.raises(chaski.RuleError, match="undeclared command 'brief.other'"):
        chaski.load_emitters(rules(tmp_path, sink={
            "command": "brief.other", "ledger": str(tmp_path / "x.db"),
            "bind": {"tag": {"path": "evidence.facts.tag"}}}))
    with pytest.raises(chaski.RuleError, match="undeclared command"):
        chaski.load_emitters(rules(tmp_path, commands={}))
    assert recorded(calls) == []


@pytest.mark.parametrize("bind, message", [
    ({"tag": "evidence.facts.tag"}, "exactly one of path or const"),
    ({"tag": {"path": "evidence.facts.tag", "const": "x"}}, "exactly one of path or const"),
    ({"tag": {"path": "evidence.facts['tag']"}}, "no expressions"),
    ({"tag": {"path": "evidence.facts.tag | upper"}}, "no expressions"),
    ({"tag": {"const": ["a"]}}, "a constant is"),
    ({}, "missing required parameters"),
    ({"tag": {"const": TAG}, "argv": {"const": "/bin/sh"}}, "undeclared parameters"),
])
def test_the_bind_is_a_dotted_path_or_a_constant(tmp_path, bind, message):
    with pytest.raises(chaski.RuleError, match=message):
        chaski.load_emitters(rules(tmp_path, sink={
            "command": "brief.rikuy-pin", "ledger": str(tmp_path / "x.db"), "bind": bind}))


def test_constants_options_and_flags_build_a_fixed_cy_argv(tmp_path):
    calls = fake_cy(tmp_path, [[0, "{}"]])
    declared = ccs.parse_declarations({"st.ephemeral-recruit": {"parameters": {
        "kind": {"positional": True}, "pr": {"optional": True}, "dry_run": {"type": "boolean"}}}})
    b = ccs.parse_binding({"command": "st.ephemeral-recruit", "ledger": str(tmp_path / "l.db"),
                           "bind": {"kind": {"const": "triage"}, "pr": {"path": "facts.pr"},
                                    "dry_run": {"const": True}}}, declared)
    sink = ccs.CamayocCommandSink("r", b)
    sink.deliver({"event_id": "a", "facts": {"pr": 17}})
    sink.deliver({"event_id": "b", "facts": {}})
    assert recorded(calls) == [["st", "ephemeral-recruit", "triage", "--pr", "17", "--dry-run"],
                               ["st", "ephemeral-recruit", "triage", "--dry-run"]]
    sink.deliver({"event_id": "c", "facts": {"pr": "--exec=/bin/sh"}})
    assert sink.ledger.get("r", "c")[0] == "rejected"
    assert len(recorded(calls)) == 2


def test_the_legacy_argv_sink_still_loads_beside_graph(tmp_path):
    path = tmp_path / "legacy.yaml"
    path.write_text(json.dumps({"emitters": [{
        "label": "legacy", "command": ["adapter"], "schedule": "PT1H", "owner": "hammond",
        "sink": {"graph": {"severity": "info", "action": ["bead"], "condition": "SELECT ?focus WHERE {}",
                           "comment": "c"}, "command": {"argv": ["deliver"]}}}]}))
    (_, sink_cfg), = chaski.load_emitters(path)
    assert sink_cfg["command"] == {"argv": ["deliver"]}
    with pytest.raises(chaski.RuleError):
        path.write_text(json.dumps({"emitters": [{
            "label": "both", "command": ["adapter"], "schedule": "PT1H", "owner": "hammond",
            "sink": {"command": {"argv": ["deliver"]}, "camayoc-command": {"command": "brief.rikuy-pin"}}}]}))
        chaski.load_emitters(path)


def test_reaction_cannot_select_executable(tmp_path):
    with pytest.raises(chaski.RuleError, match="camayoc-command"):
        chaski.load_emitters(rules(tmp_path, sink={
            "command": "brief.rikuy-pin", "cy": "/bin/sh", "ledger": str(tmp_path / "l.db"),
            "bind": {"tag": {"const": TAG}}}))


def test_usage_error_settles_outbox_and_surfaces_rejection(tmp_path, caplog):
    calls = fake_cy(tmp_path, [[2, "REFUSED: invalid tag"]])
    conn, e, sink, now = pipeline(tmp_path, [release("release.published")])
    assert deliver_pending(conn, sink, now, e.label) == (1, 0)
    (event_id, payload), = conn.execute("SELECT event_id, payload FROM outbox")
    state, _, attempts, outcome = sink.ledger.get(e.label, event_id)
    assert (state, attempts) == ("rejected", 1)
    assert "invalid tag" in outcome and event_id in caplog.text and "rejected" in caplog.text
    sink.deliver(json.loads(payload))
    assert deliver_pending(conn, sink, now + 3600, e.label) == (0, 0)
    assert len(recorded(calls)) == 1


def test_missing_field_rejected_after_ledger_upgrade(tmp_path, caplog):
    calls = fake_cy(tmp_path, [[0, "{}"]])
    with sqlite3.connect(tmp_path / "l.db") as db:
        db.execute("""CREATE TABLE command_calls (reaction TEXT, event_id TEXT, command TEXT,
            args_sha256 TEXT, state TEXT CHECK(state IN ('claimed','pending','done','skipped','unknown')),
            attempts INTEGER, first_at REAL, last_at REAL, outcome TEXT, PRIMARY KEY (reaction,event_id))""")
        db.execute("INSERT INTO command_calls VALUES ('r','old','brief.rikuy-pin','','done',1,1,1,'ok')")
    sink = ccs.CamayocCommandSink("r", binding(tmp_path))
    sink.deliver({"event_id": "bad"})
    assert sink.ledger.get("r", "bad")[0:3:2] == ("rejected", 0)
    assert "bind tag" in caplog.text
    sink.close()
    again = ccs.CamayocCommandSink("r", binding(tmp_path))
    again.deliver(event("bad"))
    again.deliver(event("old"))
    assert recorded(calls) == []


def test_program_path_is_fixed_at_declaration_load(tmp_path, monkeypatch):
    calls = fake_cy(tmp_path, [[0, "{}"]])
    configured = binding(tmp_path)
    monkeypatch.setenv("PATH", str(tmp_path / "empty"))
    ccs.CamayocCommandSink("r", configured).deliver(event("a"))
    assert recorded(calls) == [["brief", "rikuy-pin", TAG]]
