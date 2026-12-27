"""Exercise the live decision path exclusively with synthetic command replies."""
import datetime as dt
import json
import subprocess
from unittest.mock import patch

import pytest

import ready_work as rw

ROW = dict(id="demo.1", revision=3, status="open", labels=["project:org/repo"], assignee=None)
REQUEST = dict(schema=rw.DECISION_SCHEMA, nonce="abc", graph="board", item="demo.1",
               revision=3, job="task", repo="org/repo")


@pytest.fixture
def config(tmp_path):
    path = tmp_path / "active.yaml"
    path.write_text("quipu: server\ngraph: board\nfocus_epics: [demo]\ntimeout_s: 7\nstopped_crew_command: [helper]\n")
    return path


def reply(data, stderr=b""):
    return subprocess.CompletedProcess([], 0, json.dumps(data).encode(), stderr)


def decide(config, *responses, request=REQUEST):
    with patch("ready_work.subprocess.run", side_effect=responses) as run:
        result = rw.decision(config, json.dumps(request))
    return result, run


def test_wire_and_read_bounds(config, capsys):
    before = config.read_bytes()
    with patch("ready_work.subprocess.run", side_effect=[reply([ROW]), reply(["clear"])]) as run:
        assert rw.main(["--config", str(config), "--decide", json.dumps(REQUEST)]) == 0
    out, err = capsys.readouterr()
    answer = json.loads(out)
    assert not err and answer == dict(schema=rw.DECISION_SCHEMA, request=REQUEST, revision=3, repo="org/repo",
                                     policy=answer["policy"], observed_at=answer["observed_at"],
                                     decision="eligible", reason="clear")
    assert len(answer["policy"]) == 64 and dt.datetime.fromisoformat(answer["observed_at"]).tzinfo == dt.UTC
    board, reports = run.call_args_list
    assert board.args == (["sd", "--quipu", "server", "--graph", "board", "ready", "--json"],)
    assert reports.args == (["helper", "--reports"],)
    assert json.loads(reports.kwargs["input"]) == [rw.report_candidate(ROW, rw.event_id("demo.1", 3), "org/repo")]
    assert 0 < reports.kwargs["timeout"] <= board.kwargs["timeout"] == 7
    assert config.read_bytes() == before and list(config.parent.iterdir()) == [config]


@pytest.mark.parametrize("changes,allowed", [
    ({}, True), (dict(id="demo2.1"), False), (dict(id="demo"), False),
    (dict(id="other", parent="demo"), True), (dict(id="other", parent="middle"), False),
    (dict(status="closed"), False), (dict(assignee="active"), False), (dict(assignee="gone"), True),
    (dict(open_blockers=["other"]), False), (dict(blocker_kind="external"), False),
    (dict(labels=["repo:org/repo", "project:org/repo"]), False), (dict(labels=[]), False),
    *[(dict(labels=["repo:org/repo", label + ":x"]), False) for label in sorted(rw.EXCLUDED)],
    *[({flag: True}, False) for flag in sorted(rw.EXCLUDED)],
])
def test_emission_parity(config, changes, allowed):
    row = dict(ROW, **changes)
    rows = [row, dict(ROW, id="middle", parent="demo", labels=[])]
    responses = [reply(rows)]
    if row.get("assignee"):
        responses.append(reply(["gone"]))
    if allowed:
        responses.append(reply(["clear"]))
    answer, run = decide(config, *responses, request=dict(REQUEST, item=row["id"]))
    assert run.call_count == len(responses)
    assert answer["decision"] == ("eligible" if allowed else "ineligible")
    with patch("ready_work.subprocess.run", side_effect=responses[1:]):
        assert bool(rw.records(rw.load_config(config), rows, dt.datetime.now(dt.UTC))) == allowed


@pytest.mark.parametrize("changes,reason", [
    (dict(graph="elsewhere"), "wrong_graph"), (dict(job="review"), "wrong_job"),
    (dict(revision=True), "invalid_request"), (dict(extra=True), "invalid_request"),
    (dict(schema="v2"), "invalid_request"), (dict(nonce=""), "invalid_request"),
])
def test_request_binding(config, changes, reason):
    answer, run = decide(config, request=dict(REQUEST, **changes))
    run.assert_not_called()
    assert answer["reason"] == reason and answer["decision"] != "eligible"


def test_current_binding(config):
    changed, _ = decide(config, reply([dict(ROW, revision=4)]))
    assert changed["reason"] == "revision_changed" and changed["revision"] == 4
    moved, _ = decide(config, reply([dict(ROW, labels=["repo:new/place"])]))
    assert moved["reason"] == "repo_changed" and moved["repo"] == "new/place"
    config.write_text(config.read_text().replace("[demo]", "[different]"))
    outside, _ = decide(config, reply([ROW]))
    assert outside["reason"] == "no_route" and outside["policy"] != moved["policy"]


def test_policy_changed_in_flight(config):
    def read(*args, **kwargs):
        config.write_text(config.read_text().replace("[demo]", "[]"))
        return reply(["clear"]) if "input" in kwargs else reply([ROW])

    with patch("ready_work.subprocess.run", side_effect=read):
        answer = rw.decision(config, json.dumps(REQUEST))
    assert answer["decision"] == "UNKNOWN" and answer["reason"] == "policy_changed"


@pytest.mark.parametrize("response", [
    reply([]), reply({"items": [ROW]}), reply([ROW, ROW]), reply([ROW, dict(ROW, revision=4)]),
    reply([ROW, {}]), reply([ROW, dict(ROW, id="other", partial=True)]),
    reply([dict(ROW, graph="other")]), reply([{k: v for k, v in ROW.items() if k != "assignee"}]),
    reply([ROW], b"sd: push read source tx 42, local tx 41, freshness bound <= 100 ms"),
    reply([dict(ROW, truncated=True)]), reply([dict(ROW, stale=True)]), reply([dict(ROW, assignee=False)]),
    reply([dict(ROW, unreadable_deps=1)]), reply([ROW], b"partial"),
    reply([ROW], b"sd: ready: typed operator Directive links are from a cached side-read 301 s old"),
    subprocess.TimeoutExpired("sd", 7), subprocess.CalledProcessError(5, "sd", stderr=b"reason=proof_budget"),
])
def test_unknown_never_retries_or_calls_helper(config, response):
    answer, run = decide(config, response)
    assert answer["decision"] == "UNKNOWN"
    run.assert_called_once()


def test_duplicate_assignee_stops_after_board_read(config):
    raw = '[{"assignee":"active",' + json.dumps(ROW)[1:] + ']'
    assert json.loads(raw) == [ROW]
    board = subprocess.CompletedProcess([], 0, raw.encode(), b"")
    answer, run = decide(config, board, reply(["clear"]))
    assert answer["decision"] == "UNKNOWN" and answer["reason"] == "read_failed"
    run.assert_called_once()
    assert run.call_args.args == (["sd", "--quipu", "server", "--graph", "board", "ready", "--json"],)


def test_duplicate_revision_stops_before_any_read(config):
    raw = '{"revision":2,' + json.dumps(REQUEST)[1:]
    assert json.loads(raw) == REQUEST
    with patch("ready_work.load_config") as load, patch("ready_work.subprocess.run") as run:
        answer = rw.decision(config, raw)
    assert answer["decision"] == "UNKNOWN" and answer["reason"] == "invalid_request"
    load.assert_not_called()
    run.assert_not_called()


@pytest.mark.parametrize("verdict,expected", [
    (["done-reported"], "ineligible"), (["blocked-reported"], "ineligible"),
    (["unknown"], "UNKNOWN"), ([], "UNKNOWN"), (["clear", "clear"], "UNKNOWN"),
])
def test_reports(config, verdict, expected):
    answer, _ = decide(config, reply([ROW]), reply(verdict))
    assert answer["decision"] == expected


def test_missing_evidence(config, capsys):
    answer, _ = decide(config, reply([dict(ROW, assignee="gone")]), OSError())
    assert answer["decision"] == "UNKNOWN"
    with patch("ready_work.subprocess.run") as run:
        args = ["--config", str(config), "--decide", json.dumps(REQUEST)]
        for flag in (["--emitter"], ["--fixture", str(config)]):
            with pytest.raises(SystemExit):
                rw.main(args + flag)
        assert rw.main(["--config", str(config), "--decide", "{"]) == 1
        assert json.loads(capsys.readouterr().out)["decision"] == "UNKNOWN"
        run.assert_not_called()


def test_ambiguous_config(config):
    config.write_text(config.read_text() + "graph: board\n")
    answer, run = decide(config)
    assert answer["decision"] == "UNKNOWN" and answer["reason"] == "invalid_config"
    run.assert_not_called()


def test_stale_observation(config):
    with patch("ready_work.time.monotonic", side_effect=[0, 6, 7]):
        answer, run = decide(config, reply([ROW]), reply(["clear"]))
    assert run.call_args.kwargs["timeout"] == 1
    assert answer["decision"] == "UNKNOWN" and answer["reason"] == "stale_observation"


def test_caps_and_event_unchanged(config):
    config.write_text(config.read_text() + "max_per_tick: 2\nmax_per_hour: 6\n")
    cfg = rw.load_config(config)
    now = dt.datetime.now(dt.UTC)
    before = rw.records(cfg, [ROW], now, offline=True)
    with patch("pathlib.Path.write_text") as write, patch("ready_work.records") as emit:
        answer, _ = decide(config, reply([ROW]), reply(["clear"]))
        assert answer["decision"] == "eligible"
        emit.assert_not_called()
        write.assert_not_called()
    assert rw.records(cfg, [ROW], now, offline=True) == before
    assert config.read_text().endswith("max_per_tick: 2\nmax_per_hour: 6\n")


@pytest.fixture
def haul_config(config):
    config.write_text(config.read_text() + "hauls: true\n")
    return config


@pytest.mark.parametrize("rows", [
    pytest.param([ROW, ROW], id="identical"),
    pytest.param([ROW, dict(ROW, revision=4)], id="different-revision"),
    pytest.param([dict(ROW, stale=False), dict(ROW, stale=0)], id="false-zero"),
    pytest.param([dict(ROW, stale=0), dict(ROW, stale=False)], id="zero-false"),
    pytest.param([dict(ROW, stale=0)], id="zero"),
    pytest.param([dict(ROW, stale=None)], id="null"),
    pytest.param([dict(ROW, stale="false")], id="string"),
])
def test_haul_snapshot_rejected_before_grouping(haul_config, rows):
    with patch("ready_work.records") as emit:
        answer, run = decide(haul_config, reply(rows), reply(["clear"]))
    assert answer["decision"] == "UNKNOWN"
    assert answer["reason"] == "invalid_snapshot"
    run.assert_called_once()
    assert run.call_args.args == (["sd", "--quipu", "server", "--graph", "board", "ready", "--hauls", "--json"],)
    emit.assert_not_called()


def test_haul_single_task_eligible(haul_config):
    answer, run = decide(haul_config, reply([dict(ROW, stale=False)]), reply(["clear"]))
    assert answer["decision"] == "eligible"
    assert run.call_count == 2
    assert run.call_args.args == (["helper", "--reports"],)


def test_haul_emission_still_deduplicates(haul_config):
    cfg = rw.load_config(haul_config)
    now = dt.datetime.now(dt.UTC)
    single = rw.records(cfg, [ROW], now, offline=True)
    assert len(single) == 1
    assert rw.records(cfg, [ROW, ROW], now, offline=True) == single
