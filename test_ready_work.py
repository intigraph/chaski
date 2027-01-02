import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import subprocess
from unittest.mock import patch

import pytest

import ready_work as rw

CFG = rw.Config("server", "graph", focus_epics=("demo-one",))
ROW = dict(id="demo-one.2", revision=3, status="open", labels=["project:org/repo"])
NOW = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)


def offline_records(*args, **kwargs):
    return rw.records(*args, offline=True, **kwargs)


def test_revision_identity():
    first, second = offline_records(CFG, [ROW, ROW, dict(ROW, revision=4)], NOW)
    eid = hashlib.sha256(b"chaski.ready-work/v1\ndemo-one.2|3|task").hexdigest()
    assert first["action"] == dict(item="demo-one.2", revision=3, event_id=eid, repo="org/repo", pr=None,
                                   reason="ready-work", job="task", observed_at="2026-01-01T00:00:00Z")
    assert first["event_id"] == offline_records(CFG, [ROW], NOW + dt.timedelta(days=1))[0]["event_id"]
    assert second["event_id"] != eid and second["item"] != first["item"]


@pytest.mark.parametrize("changes", [
    dict(id="demo-one2.1"), dict(status="closed"), dict(held=True), dict(blocked=True),
    dict(labels=["hold"]), dict(labels=["blocked"]), dict(labels=["parked"]), dict(labels=["decision:needed"]),
    dict(open_blockers=["demo-other"]),
])
def test_no_fire(changes):
    assert offline_records(CFG, [dict(ROW, **changes)], NOW) == []


@pytest.mark.parametrize("labels,repo", [([], None), (["repo:bad"], None), (["repo:a/b"], "a/b"),
                                         (["repo:a/b", "project:c/d"], None)])
def test_parent_and_repo(labels, repo):
    row = dict(ROW, id="demo-other", parent="demo-one", labels=labels)
    assert [r["action"]["repo"] for r in offline_records(CFG, [row], NOW)] == ([] if repo is None else [repo])


@pytest.mark.parametrize("owner", ["live", "unknown", False, [], 1])
def test_assigned_requires_positive_evidence(owner):
    assert offline_records(CFG, [dict(ROW, assignee=owner)], NOW, stopped_crew=frozenset({"offline"})) == []


def test_owner_change_without_revision_change():
    row = dict(ROW, assignee=" offline ")
    assert offline_records(CFG, [row], NOW) == []
    event, = offline_records(CFG, [row, row], NOW, stopped_crew=frozenset({"offline"}))
    assert event == offline_records(CFG, [dict(ROW, assignee=None)], NOW)[0]


@pytest.fixture
def config(tmp_path):
    path = tmp_path / "config.yaml"
    path.write_text("sd: [wrapper, sd]\nquipu: server\ngraph: graph\nfocus_epics: [demo-one]\n")
    return ["--config", str(path)]


PHASE = (b"sd read-stream: phase_span side=client category=ready "
         b"connect_ms=0 connect_to_reply_ms=12 observed_ms=13 failed=false\n")
FRESHNESS = b"sd: push read source tx 42, local tx 41, freshness bound <= 100 ms\n"


def cached(age):
    return f"sd: ready: typed operator Directive links are from a cached side-read {age} s old\n".encode()


@pytest.mark.parametrize("stderr", [
    b"", PHASE, FRESHNESS, PHASE + b"\n" + FRESHNESS,
    cached(0), PHASE + cached(7) + FRESHNESS, cached(299), cached(300),
])
@patch("ready_work.report_verdicts", return_value=["clear", "clear"])
def test_one_read(reports, config, capsys, stderr):
    with patch("ready_work.subprocess.run", return_value=subprocess.CompletedProcess(
            [], 0, json.dumps([ROW, dict(ROW, revision=4)]), stderr)) as run:
        assert rw.main(config) == 0
    reports.assert_called_once()
    run.assert_called_once_with(["wrapper", "sd", "--quipu", "server", "--graph", "graph", "ready", "--json"],
                                capture_output=True, timeout=60, check=True)
    assert [json.loads(line)["revision"] for line in capsys.readouterr().out.splitlines()] == [3, 4]


@pytest.mark.parametrize("stderr", [
    *(cached(age) for age in (-1, "+7", "07", "7.0", "７", 301, 9999)),
    cached(7).replace(b"ready:", b"list:"),
    cached(7).rstrip() + b" partial",
    cached(7) + b"sd: ready: directive ordering is PARTIAL: typed operator Directive links are UNKNOWN here, "
                b"so only label evidence ordered this page\n",
    PHASE + cached(7) + b"unknown warning\n" + FRESHNESS,
    cached(301) + cached(7),
])
def test_invalid_cached_receipt(stderr):
    with patch("ready_work.subprocess.run", return_value=subprocess.CompletedProcess([], 0, b"[]", stderr)):
        with pytest.raises(ValueError, match="diagnostics"):
            rw.read_ready(CFG)


@pytest.mark.parametrize("changes", [
    dict(directive_ordering="partial"), dict(partial=True), dict(truncated=True), dict(unreadable_deps=1),
])
def test_cached_receipt_cannot_validate_incomplete_rows(config, capsys, changes):
    rows = [ROW, dict(ROW, revision=4, **changes)]
    with patch("ready_work.subprocess.run", return_value=subprocess.CompletedProcess(
            [], 0, json.dumps(rows), cached(7))), patch("ready_work.report_verdicts") as reports:
        assert rw.main(config) == 1
    reports.assert_not_called()
    assert capsys.readouterr().out == ""


SD = json.loads((Path(__file__).parent / "tests/fixtures/sd-ready.json").read_text())
OLD, NEW = SD["0.47.0"], SD["0.54.0"]
WARNING = NEW["unavailable"]["stderr"].encode()
ORDINARY = "ready-work; directive_ordering=unavailable"


def tick(config, capsys, stdout, stderr, *, hauls=False):
    """Run one emitter tick on a captured tracker answer."""
    path = Path(config[1])
    path.write_text("quipu: server\ngraph: graph\nfocus_epics: [demo-167]\n" + "hauls: true\n" * hauls)
    reply = subprocess.CompletedProcess([], 0, stdout, stderr)
    with patch("ready_work.subprocess.run", return_value=reply), patch(
            "ready_work.report_verdicts", side_effect=lambda cfg, rows: ["clear"] * len(rows)):
        code = rw.main([*config, "--emitter"])
    out, err = capsys.readouterr()
    found = json.loads(out) if out else None
    for record in found or []:
        record["action"].pop("observed_at")
    return code, found, err


def captured(answer):
    return answer["stdout"], answer["stderr"].encode()


@pytest.mark.parametrize("kind", ["", "-hauls"])
def test_ordinary_order_hands_out_the_same_work(config, capsys, kind):
    hauls = bool(kind)
    code, before, err = tick(config, capsys, *captured(OLD["unavailable" + kind]), hauls=hauls)
    assert (code, err) == (0, "") and len(before) == (3 if hauls else 4)
    assert {r["evidence"] for r in before} == {"ready-work"}
    assert tick(config, capsys, *captured(OLD["ordered" + kind]), hauls=hauls) == (0, before, "")
    assert tick(config, capsys, *captured(NEW["ordered" + kind]), hauls=hauls) == (0, before, "")
    code, after, err = tick(config, capsys, *captured(NEW["unavailable" + kind]), hauls=hauls)
    assert code == 0 and after == [dict(r, evidence=ORDINARY) for r in before]
    assert err == "ready-work: directive_ordering=unavailable (read UNKNOWN), ordinary order used\n"


def test_ordinary_order_on_an_empty_page(config, capsys):
    code, found, err = tick(config, capsys, *captured(NEW["unavailable-empty"]))
    assert (code, found) == (0, []) and "ordinary order used" in err


def test_ordinary_order_is_stored_without_a_second_event(config, capsys):
    import emitter

    source = emitter.Emitter("ready", [], 60, "example", event="ready_work",
                             from_verdict="WAIT", to_verdict="READY", baseline_emits=True)
    db = emitter.connect(":memory:")
    stored = []
    for version in (OLD, NEW, OLD):
        _, found, _ = tick(config, capsys, *captured(version["unavailable"]))
        stored.append((len(emitter.observe(db, source, found, len(stored))),
                       {e for e, in db.execute("SELECT evidence FROM verdicts")}))
    db.close()
    assert stored == [(4, {"ready-work"}), (0, {ORDINARY}), (0, {"ready-work"})]


# Every fixed reason in directive_rank.rs, native/remote.rs and quipu_backend.rs of sd 0.54.0.
@pytest.mark.parametrize("reason", [
    "read UNKNOWN", "response UNKNOWN", "byte bound", "row bound", "malformed row", "link bound",
    "link reads took too long",
])
def test_ordinary_order_reasons(config, capsys, reason):
    warning = WARNING.replace(b"read UNKNOWN", reason.encode())
    code, found, err = tick(config, capsys, NEW["unavailable"]["stdout"], PHASE + warning + FRESHNESS)
    assert code == 0 and len(found) == 4 and f"({reason})" in err


def marked(*values):
    """The captured rows with these marks; None removes one."""
    rows = json.loads(NEW["unavailable"]["stdout"])
    for row, value in zip(rows, values, strict=False):
        row.pop("directive_ordering")
        if value is not None:
            row["directive_ordering"] = value
    return json.dumps(rows)


MARKED, UNMARKED = NEW["unavailable"]["stdout"], NEW["ordered"]["stdout"]


@pytest.mark.parametrize("stdout,stderr", [
    captured(OLD["partial"]), captured(NEW["partial"]),
    # One half without the other.
    (MARKED, b""), (MARKED, PHASE + FRESHNESS), (UNMARKED, WARNING),
    (marked(None), WARNING), (marked("unavailable", None), WARNING),
    # Another mark.
    *((marked(value), WARNING) for value in ("partial", "UNAVAILABLE", "unavailable ", "", True, ["unavailable"])),
    (MARKED, NEW["partial"]["stderr"].encode()), (NEW["partial"]["stdout"], WARNING),
    # Another warning.
    (MARKED, WARNING + NEW["partial"]["stderr"].encode()), (MARKED, WARNING + WARNING),
    (MARKED, WARNING + b"unknown warning\n"), (MARKED, WARNING.rstrip() + b" partial\n"),
    (MARKED, b"x" + WARNING), (MARKED, WARNING[:-10]), (MARKED, WARNING.replace(b"ready:", b"list:")),
    *((MARKED, WARNING.replace(b"directive rank read UNKNOWN", why)) for why in (
        b"", b"directive rank", b"directive rank new bound", b"directive rank read UNKNOWN; rows missing",
        b"quipu /query returned something that is not JSON: expected value at line 1 column 1")),
    # Broken answers.
    (MARKED[:-20], WARNING), ("{}", WARNING), ("null", WARNING), ("[null]", WARNING),
    (json.dumps({"items": json.loads(MARKED)}), WARNING),
    (json.dumps([dict(row, truncated=True) for row in json.loads(MARKED)]), WARNING),
])
def test_other_order_answers_stay_refused(config, capsys, stdout, stderr):
    code, found, err = tick(config, capsys, stdout, stderr)
    assert (code, found) == (1, None)
    assert err.endswith("ready snapshot unavailable\n")


def test_marked_member_or_offline_mark_stays_refused(config, capsys, tmp_path):
    rows = json.loads(NEW["unavailable-hauls"]["stdout"])
    group, = (row for row in rows if "bound_members" in row)
    group["bound_members"][1]["directive_ordering"] = "unavailable"
    assert tick(config, capsys, json.dumps(rows), WARNING, hauls=True)[:2] == (1, None)
    saved = tmp_path / "rows.json"
    saved.write_text(MARKED)
    assert rw.main([*config, "--fixture", str(saved)]) == 1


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
    reports = subprocess.CompletedProcess([], 0, json.dumps(["clear"] * len(expected)), b"")
    with patch("ready_work.subprocess.run", side_effect=[ready, response, reports]) as run:
        assert rw.main([*config, "--emitter"]) == 0
    assert run.call_count == 3
    assert run.call_args_list[1].args == (("snapshot", "local"),)
    assert run.call_args.args == (["snapshot", "local", "--reports"],)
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


@pytest.mark.parametrize("reply", [
    subprocess.TimeoutExpired("reports", 60),
    subprocess.CalledProcessError(1, "reports"),
    subprocess.CompletedProcess([], 0, '["clear"]', b"partial"),
    subprocess.CompletedProcess([], 0, '[]', b""),
    subprocess.CompletedProcess([], 0, '[null]', b""),
])
def test_unknown_reports(reply, capsys):
    cfg = rw.Config("server", "graph", CFG.focus_epics, stopped_crew_command=("helper",))
    with patch("ready_work.subprocess.run", side_effect=[reply]):
        assert rw.records(cfg, [ROW], NOW) == []
    assert "report_state_unknown=1" in capsys.readouterr().err


def test_report_filter():
    rows = [dict(ROW, revision=i) for i in range(1, 4)]
    with patch("ready_work.report_verdicts", return_value=["done-reported", "blocked-reported", "clear"]):
        event, = rw.records(CFG, rows, NOW)
    assert event["action"]["revision"] == 3


@pytest.mark.skipif(not os.getenv("ST_PYTHON"), reason="needs the drain Python environment")
def test_consumer_reports(tmp_path, capsys):
    helper = Path(__file__).parent / "scripts" / "stopped_crew.py"
    cfg = rw.Config("server", "graph", CFG.focus_epics,
                    stopped_crew_command=(os.environ["ST_PYTHON"], str(helper), str(tmp_path)))
    ledger = tmp_path / "ephemeral"
    month = ledger / "archive" / "2026-01"
    month.mkdir(parents=True)
    done = dict(name="eph-task-aaaaaa", job="task", item=ROW["id"], state="done",
                ended_at=10, result={"verdict": "merged"})
    (month / "eph-task-aaaaaa.json").write_text(json.dumps(done))
    (month.parent / "index.jsonl").write_text(json.dumps(dict(done, month=month.name)))
    blocked = dict(done, name="eph-task-bbbbbb", item="demo-one.3", ended_at=20.125, result={"verdict": "blocked"})
    path = ledger / "eph-task-bbbbbb.json"
    path.write_text(json.dumps(blocked))
    row = dict(ROW, id=blocked["item"], updated_at=NOW.isoformat())
    retry = dict(row, revision=4, labels=[*ROW["labels"], "retry-after:eph-task-bbbbbb:20.125"])
    stale = dict(retry, revision=5, updated_at="1970-01-01T00:00:20.125Z")
    wrong = dict(retry, revision=6, labels=[*ROW["labels"], "retry-after:eph-task-bbbbbb:20"])
    event, = rw.records(cfg, [ROW, row, retry, stale, wrong], NOW)
    assert event["action"]["revision"] == 4
    assert not capsys.readouterr().err
    (month / "eph-task-aaaaaa.json").write_text("{")
    event, = rw.records(cfg, [ROW, retry], NOW)
    assert event["action"]["revision"] == 4
    assert "report_state_unknown=1" in capsys.readouterr().err
    path.write_text(json.dumps(dict(blocked, result={"verdict": "unknown"})))
    assert rw.records(cfg, [retry], NOW) == []
    assert "report_state_unknown=1" in capsys.readouterr().err
    path.write_text("{")
    assert rw.records(cfg, [retry], NOW) == []
    assert "report_state_unknown=1" in capsys.readouterr().err


GROUPED = rw.Config("server", "graph", CFG.focus_epics, hauls=True)
HEAD = dict(ROW, id="m-1", revision=2, parent="demo-one", priority=1, rank="a")
TAIL = dict(ROW, id="m-2", priority=2)
HAUL = dict(ROW, id="h-1", revision=7, issue_type="haul", labels=["repo:org/repo"],
            priority=1, rank="a", bound_members=[HEAD, TAIL])


def test_haul_delivery(tmp_path):
    import emitter

    source = emitter.Emitter("ready", [], 60, "example", event="ready_work",
                             from_verdict="WAIT", to_verdict="READY", baseline_emits=True)
    db = emitter.connect(":memory:")
    sink = emitter.JsonlSink(tmp_path / "actions.jsonl", project="action")
    first, = offline_records(GROUPED, [HAUL, HAUL], NOW)
    eid = hashlib.sha256(b"chaski.ready-haul/v1\nh-1|7|m-1:2,m-2:3").hexdigest()
    assert first["event_id"] == eid
    assert first["action"] == dict(item="h-1", revision=7, event_id=eid, repo="org/repo", pr=None,
                                   reason="ready-work", job="task", observed_at="2026-01-01T00:00:00Z",
                                   bound_members=[dict(id="m-1", revision=2), dict(id="m-2", revision=3)])
    assert emitter.observe(db, source, [first], 1) == [eid]
    assert emitter.observe(db, source, offline_records(GROUPED, [HAUL], NOW + dt.timedelta(days=1)), 2) == []
    changed = dict(HAUL, bound_members=[HEAD, dict(TAIL, revision=4)])
    second, = offline_records(GROUPED, [changed], NOW)
    assert second["event_id"] != eid
    assert emitter.observe(db, source, [second], 3) == [second["event_id"]]
    for payload, in db.execute("SELECT payload FROM outbox ORDER BY created"):
        sink.deliver(json.loads(payload))
        sink.deliver(json.loads(payload))
    db.close()
    assert [json.loads(line) for line in sink.path.read_text().splitlines()] == [first["action"], second["action"]]


@pytest.mark.parametrize("changes", [
    dict(status="closed"), dict(open_blockers=["other"]), dict(held=True), dict(assignee="active"),
    dict(labels=["repo:other/project"]), dict(labels=["repo:org/repo", "decision:needed"]),
    dict(labels=["repo:org/repo", "project:org/repo"]),
])
@pytest.mark.parametrize("index", [0, 1])
def test_haul_member_gate(changes, index):
    members = [HEAD, TAIL]
    members[index] = dict(members[index], **changes)
    assert offline_records(GROUPED, [dict(HAUL, bound_members=members), ROW], NOW) == offline_records(CFG, [ROW], NOW)


def test_only_head_selects_focus():
    row = dict(HAUL, parent="demo-one", bound_members=[dict(HEAD, parent=None), dict(TAIL, parent="demo-one")])
    assert offline_records(GROUPED, [row], NOW) == []


@pytest.mark.parametrize("rows", [
    [HAUL, HEAD], [TAIL, HAUL], [HAUL, dict(HAUL, id="h-2")], [HAUL, dict(HAUL, revision=8)],
    [dict(HAUL, bound_members=[HEAD, HEAD])], [dict(HAUL, bound_members=[HEAD, HAUL])],
    [dict(HAUL, bound_members=[])], [dict(HAUL, bound_members=None)], [dict(HAUL, rank="b")],
    [dict(HAUL, bound_members=[HEAD, dict(TAIL, partial=True)])],
    [dict(HAUL, bound_members=[HEAD, dict(TAIL, revision=True)])],
    [dict(HAUL, bound_members=[HEAD, dict(TAIL, id="h-1")])],
    [dict(HAUL, issue_type="task")], [dict(HEAD, issue_type="haul")],
])
def test_haul_snapshot_atomic(config, capsys, rows):
    with open(config[1], "a") as stream:
        stream.write("hauls: true\n")
    result = subprocess.CompletedProcess([], 0, json.dumps([ROW, *rows]), b"")
    with patch("ready_work.subprocess.run", return_value=result), patch("ready_work.report_verdicts") as reports:
        assert rw.main(config) == 1
    reports.assert_not_called()
    assert capsys.readouterr().out == ""


def test_haul_opt_in(config):
    with pytest.raises(ValueError):
        offline_records(CFG, [HAUL], NOW)
    with open(config[1], "a") as stream:
        stream.write('hauls: "false"\n')
    with pytest.raises(ValueError):
        rw.load_config(config[1])
    with patch("ready_work.subprocess.run", side_effect=subprocess.CalledProcessError(2, "sd")) as run:
        with pytest.raises(subprocess.CalledProcessError):
            rw.read_ready(GROUPED)
    assert run.call_count == 1
    assert run.call_args.args[0][-3:] == ["ready", "--hauls", "--json"]


@pytest.mark.parametrize("reports,emits", [
    (["clear"] * 3, True), (["clear", "clear", "done-reported"], False),
    (["clear", "blocked-reported", "clear"], False), (["unknown", "clear", "clear"], False), (["clear"], False),
])
def test_haul_owner_and_reports(config, capsys, reports, emits):
    with open(config[1], "a") as stream:
        stream.write("hauls: true\nstopped_crew_command: [helper]\n")
    tail = dict(TAIL, assignee="offline", updated_at=NOW.isoformat(), labels=[*TAIL["labels"], "retry-after:x:1"])
    row = dict(HAUL, bound_members=[HEAD, tail])
    replies = [subprocess.CompletedProcess([], 0, json.dumps(v), b"") for v in ([row], ["offline"], reports)]
    with patch("ready_work.subprocess.run", side_effect=replies) as run:
        assert rw.main(config) == 0
    candidates = json.loads(run.call_args.kwargs["input"])
    assert [c["id"] for c in candidates] == ["h-1", "m-1", "m-2"]
    assert candidates[-1]["labels"] == ["retry-after:x:1"]
    assert candidates[-1]["updated_at"] == NOW.isoformat()
    assert [json.loads(line)["item"] for line in capsys.readouterr().out.splitlines()] == (["h-1"] if emits else [])


@pytest.mark.parametrize("bad", [
    dict(assignee=False), dict(unreadable_deps=None), dict(open_blockers={}), dict(truncated=0),
    dict(blocker_kind=False), dict(issue_type=[]), dict(directive_ordering="partial"),
])
def test_malformed_member_invalidates_even_unfocused_groups(bad):
    members = [dict(HEAD, parent="elsewhere"), dict(TAIL, **bad)]
    with pytest.raises(ValueError):
        offline_records(GROUPED, [ROW, dict(HAUL, bound_members=members)], NOW)


def test_haul_order_and_action_limit():
    other = dict(HEAD, id="m-3")
    first, = offline_records(GROUPED, [dict(HAUL, bound_members=[HEAD, other])], NOW)
    second, = offline_records(GROUPED, [dict(HAUL, bound_members=[other, HEAD])], NOW)
    assert first["event_id"] != second["event_id"]
    with pytest.raises(ValueError, match="action limit"):
        offline_records(GROUPED, [ROW, dict(HAUL, bound_members=[HEAD, dict(TAIL, id="x" * 4096)])], NOW)


def test_exact_focus_is_additive_and_preserves_order(config):
    path = Path(config[1])
    other = dict(ROW, id="demo-other.4")
    assert offline_records(rw.load_config(path), [other], NOW) == []
    path.write_text(path.read_text() + """focus_items:
  - {id: demo-one.2, revision: 3}
  - {id: demo-other.4, revision: 3}
""")
    rows = [other, dict(other, revision=4), dict(other, id="demo-other.40"),
            dict(other, id="demo-other.4.1"), dict(other, id="child", parent=other["id"]), ROW]
    expected = offline_records(rw.Config("server", "graph", ("demo-other", "demo-one")), [other, ROW], NOW)
    assert offline_records(rw.load_config(path), rows, NOW) == expected


@pytest.mark.parametrize("value", [
    "null", "demo-item", "[demo-item]", "[{id: demo-item}]", "[{id: '*', revision: 1}]",
    "[{id: 1, revision: 2}]", "[{id: demo-item, revision: 1, descendants: true}]",
    *[f"[{{id: demo-item, revision: {r}}}]" for r in ("true", "0", "-1", "1.0", "'1'")],
])
def test_invalid_exact_focus(config, value):
    path = Path(config[1])
    path.write_text(path.read_text() + f"focus_items: {value}\n")
    with pytest.raises(ValueError, match="focus_items"):
        rw.load_config(path)


@patch("ready_work.report_verdicts", return_value=["blocked-reported"])
def test_exact_focus_uses_normal_admission(reports):
    cfg = rw.Config("server", "graph", (), focus_items=frozenset({("demo-one.2", 3)}))
    for changes in (dict(held=True), dict(assignee="active"), dict(labels=[]), dict(open_blockers=["other"])):
        assert rw.records(cfg, [dict(ROW, **changes)], NOW) == []
    reports.assert_not_called()
    row = dict(ROW, labels=["repo:org/repo", "retry-after:tomorrow"])
    assert rw.records(cfg, [row], NOW) == []
    reports.assert_called_once()
    candidate, = reports.call_args.args[1]
    assert candidate["event_id"] == rw.event_id("demo-one.2", 3)
    assert candidate["labels"] == ["retry-after:tomorrow"]


def test_exact_focus_never_selects_haul():
    pairs = frozenset((r["id"], r["revision"]) for r in (HAUL, HEAD, TAIL))
    cfg = rw.Config("server", "graph", (), hauls=True, focus_items=pairs)
    assert offline_records(cfg, [HAUL], NOW) == []
    assert offline_records(cfg, [HEAD], NOW)[0]["action"]["item"] == HEAD["id"]
