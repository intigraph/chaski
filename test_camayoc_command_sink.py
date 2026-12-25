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
import logging
import os
import signal
import sqlite3
import subprocess
import sys
import threading
import time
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


def fake_cy(tmp_path, answers, caller="none", then="answer"):
    """A recording `cy`: answers are consumed in order, the last one repeats.

    `caller` is what this cy knows about the caller options: none (a cy from
    before them), both, reaction (half a pair), hang (help never answers) or
    swap (help lists both, then an older cy takes its place). `then` is what a
    call does once it is recorded: answer, hold (wait for the release file) or
    kill-parent (the caller dies while the command runs)."""
    calls, plan = tmp_path / "calls.jsonl", tmp_path / "answers.json"
    plan.write_text(json.dumps(answers))
    mode = tmp_path / "caller-mode"
    mode.write_text(caller)
    source = f"""#!{sys.executable}
import json, os, signal, sys, time
calls, plan, mode = {str(calls)!r}, {str(plan)!r}, {str(mode)!r}
args, caller, then = sys.argv[1:], open(mode).read(), {then!r}
if args[-1] == '--help':
    open({str(tmp_path / "probes.jsonl")!r}, 'a').write(json.dumps(args) + '\\n')
    if caller == 'hang':
        time.sleep(60)
    print('usage: cy brief [-h] VERB ...')
    if caller != 'none':
        print('  --caller-reaction LABEL  attribution only')
    if caller in ('both', 'swap'):
        print('  --caller-event EVENT_ID  attribution only')
    if caller == 'swap':
        open(mode, 'w').write('none')
    sys.exit(0)
if args[1].startswith('--caller-') and caller != 'both':
    print('usage: cy brief [-h] VERB ...', file=sys.stderr)
    print(f'cy brief: error: argument interface_verb: invalid choice: {{args[2]!r}}', file=sys.stderr)
    sys.exit(2)
n = sum(1 for _ in open(calls)) if os.path.exists(calls) else 0
open(calls, 'a').write(json.dumps(args) + '\\n')
if then == 'kill-parent':
    os.kill(os.getppid(), signal.SIGKILL)
while then == 'hold' and not os.path.exists({str(tmp_path / "release")!r}):
    time.sleep(0.01)
code, out = json.load(open(plan))[min(n, len(json.load(open(plan))) - 1)]
if code < 0:
    os.kill(os.getpid(), -code)
print(out)
sys.exit(code)
"""
    # Replaced by rename, as an installer does: a running cy keeps its own file.
    fresh = tmp_path / "cy.new"
    fresh.write_text(source)
    fresh.chmod(0o755)
    fresh.replace(tmp_path / "cy")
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


# --- caller attribution -------------------------------------------------------

PLAIN = ["brief", "rikuy-pin", TAG]


def attributed(event_id, reaction="r"):
    return ["brief", "--caller-reaction", reaction, "--caller-event", event_id, "rikuy-pin", TAG]


def sink_for(tmp_path, reaction="r", **kw):
    return ccs.CamayocCommandSink(reaction, binding(tmp_path, **kw))


def rows(tmp_path, sql, *args):
    with sqlite3.connect(tmp_path / "l.db") as db:
        return db.execute(sql, args).fetchall()


def test_reaction_and_event_are_forwarded_as_a_pair(tmp_path):
    calls = fake_cy(tmp_path, [[0, json.dumps(PIN)]], caller="both")
    conn, e, sink, now = pipeline(tmp_path, [release("release.published")])
    assert deliver_pending(conn, sink, now, e.label) == (1, 0)
    (event_id,), = conn.execute("SELECT event_id FROM outbox").fetchall()
    assert recorded(calls) == [attributed(event_id, "rikuy-release-pin")]


def test_cy_replaced_while_chaski_runs_is_detected_on_the_next_call(tmp_path, caplog):
    calls = fake_cy(tmp_path, [[0, "{}"]])
    sink = sink_for(tmp_path)
    sink.deliver(event("e1"))
    fake_cy(tmp_path, [[0, "{}"]], caller="both")
    sink.deliver(event("e2"))
    fake_cy(tmp_path, [[0, "{}"]])
    sink.deliver(event("e3"))
    assert recorded(calls) == [PLAIN, attributed("e2"), PLAIN]
    # A call without attribution is never silent.
    assert "e1" in caplog.text and "e3" in caplog.text and "e2" not in caplog.text


@pytest.mark.parametrize("idempotent", [False, True])
def test_a_capability_timeout_leaves_the_event_pending_and_unclaimed(tmp_path, idempotent):
    calls = fake_cy(tmp_path, [[0, "{}"]], caller="hang")
    hung = sink_for(tmp_path, idempotent=idempotent, timeout_s=1)
    with pytest.raises(ccs.Pending):
        hung.deliver(event("e1"))
    assert recorded(calls) == []
    assert rows(tmp_path, "SELECT state, attempts FROM command_calls WHERE state!='pending' OR attempts!=0") == []
    hung.close()
    fake_cy(tmp_path, [[0, "{}"]], caller="both")
    sink_for(tmp_path, idempotent=idempotent).deliver(event("e1"))
    assert recorded(calls) == [attributed("e1")]


@pytest.mark.parametrize("bad", ["two words", "-leading", "x" * 257, "caf\u00e9", "line\nbreak"])
def test_an_event_id_outside_the_caller_grammar_warns_and_is_not_forwarded(tmp_path, caplog, bad):
    calls = fake_cy(tmp_path, [[0, "{}"]], caller="both")
    with caplog.at_level(logging.WARNING):
        sink_for(tmp_path).deliver(event(bad))
    assert recorded(calls) == [PLAIN]
    warning, = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert repr(bad) in warning and "without caller attribution" in warning and "\n" not in warning


@pytest.mark.parametrize("caller", ["none", "reaction"])
def test_a_cy_without_both_options_is_called_as_before(tmp_path, caller):
    calls = fake_cy(tmp_path, [[0, "{}"]], caller=caller)
    sink_for(tmp_path).deliver(event("e1"))
    assert recorded(calls) == [PLAIN]


def test_an_older_cy_installed_between_check_and_call_does_not_lose_the_event(tmp_path):
    calls = fake_cy(tmp_path, [[0, "{}"]], caller="swap")
    sink = sink_for(tmp_path, idempotent=False)
    with pytest.raises(ccs.Pending):
        sink.deliver(event("e1"))
    assert recorded(calls) == []  # a usage error: the command never started
    assert sink.deliver(event("e1")).state == "done"
    assert recorded(calls) == [PLAIN]


def test_attribution_of_each_attempt_is_on_record(tmp_path):
    fake_cy(tmp_path, [[0, "{}"]])
    sink = sink_for(tmp_path)
    receipts = [sink.deliver(event("e1")), sink.deliver(event("two words"))]
    fake_cy(tmp_path, [[0, "{}"]], caller="both")
    receipts += [sink.deliver(event("e2")), sink.deliver(event("also bad"))]
    assert [sink.ledger.attempts(r.receipt_id)[0].attribution for r in receipts] == [
        "unsupported", "invalid-id", "passed", "invalid-id"]


# --- typed argument rejection -------------------------------------------------

def raw_binding(tmp_path, bind):
    """A binding that did not pass parse_binding, as a host adapter could build."""
    good = binding(tmp_path)
    return ccs.Binding(good.declaration, bind, (), good.ledger)


@pytest.mark.parametrize("bind, reason, argument", [
    ((("tag", "path", "evidence.facts.absent"),), "missing-argument", "tag"),
    ((), "missing-argument", "tag"),
    ((("tag", "const", TAG), ("force", "const", "yes")), "unknown-argument", "force"),
    ((("tag", "const", "--exec=/bin/sh"),), "invalid-argument", "tag"),
])
@pytest.mark.parametrize("idempotent", [False, True])
def test_a_bad_bound_argument_is_a_typed_rejection_before_anything_runs(
        tmp_path, caplog, bind, reason, argument, idempotent):
    calls = fake_cy(tmp_path, [[0, "{}"]], caller="both")
    bad = raw_binding(tmp_path, bind)
    sink = ccs.CamayocCommandSink("r", bad)
    receipt = sink.deliver(event("e1"))
    assert (receipt.state, receipt.reason, receipt.argument) == ("rejected", reason, argument)
    assert (receipt.reaction, receipt.event_id, receipt.command) == ("r", "e1", "brief.rikuy-pin")
    assert receipt.attempts == 0 and sink.ledger.attempts(receipt.receipt_id) == []
    assert reason in caplog.text and argument in caplog.text
    # No retry can mend it: the same event stays settled.
    assert sink_for(tmp_path, idempotent=idempotent).deliver(event("e1")) == receipt
    assert recorded(calls) == [] and not (tmp_path / "probes.jsonl").exists()


def test_a_refusal_by_cy_is_a_different_kind_from_a_bad_argument(tmp_path):
    fake_cy(tmp_path, [[2, "REFUSED: invalid parameter tag"]])
    receipt = sink_for(tmp_path).deliver(event("e1"))
    assert (receipt.state, receipt.reason, receipt.argument) == ("rejected", "command-refused", None)


@pytest.mark.parametrize("bind, reason, argument", [
    ({}, "missing-argument", "tag"),
    ({"tag": {"const": TAG}, "argv": {"const": "x"}}, "unknown-argument", "argv")])
def test_a_bad_bind_is_typed_when_the_rules_load(tmp_path, bind, reason, argument):
    with pytest.raises(ccs.ArgumentRejected) as refused:
        binding(tmp_path, bind=bind)
    assert (refused.value.reason, refused.value.argument) == (reason, argument)


# --- one receipt, separate attempts -------------------------------------------

def test_a_repeat_after_success_returns_the_existing_receipt(tmp_path):
    calls = fake_cy(tmp_path, [[0, json.dumps(PIN)]], caller="both")
    first = sink_for(tmp_path).deliver(event("e1"))
    assert first.state == "done" and json.loads(first.outcome)["pinSha"] == PIN["pinSha"]
    assert sink_for(tmp_path).deliver(event("e1")) == first
    assert len(recorded(calls)) == 1


def test_a_retry_adds_an_attempt_under_the_same_receipt(tmp_path):
    fake_cy(tmp_path, [[2, "REFUSED: external command failed"], [0, "{}"]])
    sink = sink_for(tmp_path)
    before = time.time()
    with pytest.raises(ccs.Pending):
        sink.deliver(event("e1"))
    pending = sink.ledger.receipt("r", "e1", "brief.rikuy-pin")
    done = sink.deliver(event("e1"))
    assert (pending.state, done.state, done.attempts) == ("pending", "done", 2)
    assert pending.receipt_id == done.receipt_id
    attempts = sink.ledger.attempts(done.receipt_id)
    assert [(a.number, a.result) for a in attempts] == [(1, "pending"), (2, "done")]
    assert "external command failed" in attempts[0].outcome
    assert before <= attempts[0].started_at <= attempts[0].ended_at <= attempts[1].started_at <= attempts[1].ended_at
    assert rows(tmp_path, "SELECT COUNT(*) FROM command_calls") == [(1,)]


def test_the_receipt_identity_is_stable_and_create_only(tmp_path):
    fake_cy(tmp_path, [[0, "{}"]])
    sink = sink_for(tmp_path)
    ids = {sink.deliver(event("e1")).receipt_id, sink.deliver(event("e2")).receipt_id,
           sink_for(tmp_path, reaction="other").deliver(event("e1")).receipt_id}
    assert len(ids) == 3
    with sqlite3.connect(tmp_path / "l.db") as db, pytest.raises(sqlite3.IntegrityError):
        db.execute("INSERT INTO command_calls SELECT * FROM command_calls LIMIT 1")
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    assert sink_for(elsewhere).deliver(event("e1")).receipt_id in ids


def crash(tmp_path, idempotent):
    """Deliver from a process that is killed while its command runs."""
    calls = fake_cy(tmp_path, [[0, "{}"]], then="kill-parent")
    script = ("import json, sys; import camayoc_command_sink as ccs\n"
              "spec = {'idempotent': json.loads(sys.argv[2]), 'parameters': {'tag': {'positional': True}}}\n"
              "declared = ccs.parse_declarations({'brief.rikuy-pin': spec})\n"
              "b = ccs.parse_binding({'command': 'brief.rikuy-pin', 'ledger': sys.argv[1],"
              " 'bind': {'tag': {'path': 'evidence.facts.tag'}}}, declared)\n"
              "ccs.CamayocCommandSink('r', b).deliver(json.loads(sys.argv[3]))\n")
    died = subprocess.run([sys.executable, "-c", script, str(tmp_path / "l.db"), json.dumps(idempotent),
                           json.dumps(event("e1"))],
                          env={**os.environ, "PYTHONPATH": str(HERE)}, capture_output=True, text=True, timeout=30)
    assert died.returncode == -signal.SIGKILL, died.stderr
    fake_cy(tmp_path, [[0, "{}"]])
    return calls


def lapse(tmp_path):
    """Time passes: the claim is older than its call could have run."""
    with sqlite3.connect(tmp_path / "l.db") as db:
        db.execute("UPDATE command_attempts SET started_at=started_at-3600, deadline_at=deadline_at-3600")


def test_a_crash_says_unknown_and_is_not_run_again_by_itself(tmp_path):
    calls = crash(tmp_path, idempotent=False)
    sink = sink_for(tmp_path, idempotent=False)
    lapse(tmp_path)
    for _ in range(2):
        with pytest.raises(ccs.ExecutionUnknown):
            sink.deliver(event("e1"))
    receipt = sink.ledger.receipt("r", "e1", "brief.rikuy-pin")
    attempt, = sink.ledger.attempts(receipt.receipt_id)
    assert (receipt.state, attempt.result, attempt.ended_at) == ("unknown", "unknown", None)
    assert len(recorded(calls)) == 1


def test_a_crash_of_a_repeatable_command_is_retried_under_the_same_receipt(tmp_path):
    calls = crash(tmp_path, idempotent=True)
    sink = sink_for(tmp_path)
    with pytest.raises(ccs.Pending):  # the first call may still be running
        sink.deliver(event("e1"))
    assert len(recorded(calls)) == 1
    lapse(tmp_path)
    receipt = sink.deliver(event("e1"))
    assert [a.result for a in sink.ledger.attempts(receipt.receipt_id)] == ["unknown", "done"]
    assert receipt.state == "done" and len(recorded(calls)) == 2
    assert rows(tmp_path, "SELECT COUNT(*) FROM command_calls") == [(1,)]


class Held:
    """A delivery in its own thread whose command waits for the release file."""

    def __init__(self, tmp_path, calls, **kw):
        self.tmp_path, self.result = tmp_path, []
        self.sink = sink_for(tmp_path, **kw)
        self.thread = threading.Thread(target=self._deliver)
        self.thread.start()
        deadline = time.time() + 20
        while not recorded(calls):
            assert time.time() < deadline
            time.sleep(0.01)

    def _deliver(self):
        try:
            self.result.append(self.sink.deliver(event("e1")))
        except Exception as exc:  # noqa: BLE001 - reported by the test
            self.result.append(exc)

    def finish(self):
        (self.tmp_path / "release").touch()
        self.thread.join(20)
        return self.result[0]


@pytest.mark.parametrize("idempotent", [False, True])
def test_an_overlapping_delivery_never_starts_a_second_call(tmp_path, idempotent):
    calls = fake_cy(tmp_path, [[0, "{}"]], then="hold")
    held = Held(tmp_path, calls, idempotent=idempotent)
    try:
        other = sink_for(tmp_path, idempotent=idempotent, timeout_s=5)
        with pytest.raises(ccs.Pending):
            other.deliver(event("e1"))
        assert other.ledger.receipt("r", "e1", "brief.rikuy-pin").state == "claimed"
    finally:
        first = held.finish()
    assert first.state == "done" and other.deliver(event("e1")) == first
    assert len(recorded(calls)) == 1 and first.attempts == 1


def test_a_late_failure_does_not_undo_a_later_success(tmp_path):
    calls = fake_cy(tmp_path, [[2, "REFUSED: external command failed"], [0, "{}"]], then="hold")
    held = Held(tmp_path, calls)
    try:
        lapse(tmp_path)
        fake_cy(tmp_path, [[2, "REFUSED: external command failed"], [0, "{}"]])
        done = sink_for(tmp_path).deliver(event("e1"))
    finally:
        late = held.finish()
    assert done.state == "done" and late == done
    assert [a.result for a in held.sink.ledger.attempts(done.receipt_id)] == ["pending", "done"]


@pytest.mark.parametrize("answer", [
    [1, "Traceback"], [-signal.SIGKILL, ""],
    [2, "REFUSED: local receipt could not be recorded; external outcome may be uncertain"]])
def test_an_uncertain_answer_is_unknown_and_retried_only_if_repeatable(tmp_path, answer):
    calls = fake_cy(tmp_path, [answer, [0, "{}"]])
    once = sink_for(tmp_path, idempotent=False)
    for _ in range(2):
        with pytest.raises(ccs.ExecutionUnknown):
            once.deliver(event("e1"))
    assert once.ledger.receipt("r", "e1", "brief.rikuy-pin").state == "unknown"
    assert len(recorded(calls)) == 1
    assert sink_for(tmp_path).deliver(event("e1")).state == "done"


def other_command(tmp_path):
    declared = ccs.parse_declarations({"brief.other": {"idempotent": True, "parameters": {}}})
    return ccs.CamayocCommandSink("r", ccs.parse_binding(
        {"command": "brief.other", "ledger": str(tmp_path / "l.db")}, declared))


def test_a_changed_reaction_does_not_run_a_second_command_for_a_settled_event(tmp_path):
    calls = fake_cy(tmp_path, [[0, "{}"], [1, "Traceback"], [0, "{}"]])
    sink = sink_for(tmp_path, idempotent=False)
    first = sink.deliver(event("e1"))
    assert other_command(tmp_path).deliver(event("e1")) == first
    with pytest.raises(ccs.ExecutionUnknown):
        sink.deliver(event("e2"))
    with pytest.raises(ccs.ExecutionUnknown):  # repeatable, but not the command that is unknown
        other_command(tmp_path).deliver(event("e2"))
    assert len(recorded(calls)) == 2


def test_an_existing_ledger_keeps_its_deliveries(tmp_path):
    calls = fake_cy(tmp_path, [[0, "{}"]])
    with sqlite3.connect(tmp_path / "l.db") as db:
        db.execute("""CREATE TABLE command_calls (reaction TEXT NOT NULL, event_id TEXT NOT NULL,
            command TEXT NOT NULL, args_sha256 TEXT NOT NULL,
            state TEXT NOT NULL CHECK(state IN ('claimed','pending','done','skipped','unknown','rejected')),
            attempts INTEGER NOT NULL DEFAULT 0, first_at REAL NOT NULL, last_at REAL NOT NULL,
            outcome TEXT, PRIMARY KEY (reaction, event_id))""")
        db.executemany("INSERT INTO command_calls VALUES ('r',?,'brief.rikuy-pin','',?,1,1,2,'ok')",
                       [("done", "done"), ("claimed", "claimed"), ("pending", "pending")])
    sink = sink_for(tmp_path, idempotent=False)
    assert sink.deliver(event("done")).outcome == "ok"
    with pytest.raises(ccs.ExecutionUnknown):
        sink.deliver(event("claimed"))
    assert recorded(calls) == []
    receipt = sink.deliver(event("pending"))
    assert (receipt.state, receipt.attempts) == ("done", 2)
    # The attempt from before attempts were recorded is counted, not invented.
    assert [a.number for a in sink.ledger.attempts(receipt.receipt_id)] == [2]
