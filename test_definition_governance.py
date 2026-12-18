from dataclasses import replace
from pathlib import Path
import shutil
import subprocess

import pytest

from camayoc_command_sink import Declaration, Parameter, parse_binding
import definition_governance as gov

POLICIES = Path(__file__).resolve().parent / "docs/configuration"
GRAPH = "urn:definitions"
EVENT = gov.Fact({"event_id": "one", "tag": "release", "state": "ready"}, ())


@pytest.fixture
def definition():
    cmd = Declaration("project.publish", (Parameter("tag"),), None)
    binding = parse_binding({"command": cmd.name, "ledger": "local",
                             "bind": {"tag": {"path": "tag"}}, "match": {"state": "ready"}},
                            {cmd.name: cmd})
    return gov.Definition(GRAPH, "urn:rule", "ReactionRule", 1, binding, "act", 2)


def reviewed(d):
    report = gov.Report(d.pin, "policy replay", (gov.evaluate(d, EVENT),))
    return dict(report=report, review=gov.Review(report.receipt, "reviewer"),
                approval=gov.Approval(d.pin, "urn:approval"))


def send(d, fact=EVENT, **kwargs):
    rows, calls = [], []
    kwargs.setdefault("writer_grants", {GRAPH})
    gov.deliver(d, fact, definitions_graph=GRAPH, record=rows.append,
                dispatch=lambda *args: calls.append(args), **kwargs)
    assert len(rows) == 1
    return rows[0], calls


@pytest.mark.parametrize("kind", ["ReactionRule", "Emitter"])
@pytest.mark.parametrize("reach", ["read", "write", "act", "outward", "spend"])
def test_admission(definition, kind, reach):
    d = replace(definition, kind=kind, reach=reach)
    row, calls = send(d)
    assert row["outcome"] == "would-call" and row["arguments"] and not calls
    evidence = reviewed(d)
    assert send(d, **evidence)[1] == [(d, EVENT.event, (d.subject,))]
    del evidence["approval"]
    row, calls = send(d, **evidence)
    if reach in ("read", "write"):
        assert calls
    else:
        assert row["reason"] == "require-approval" and not calls
    del evidence["review"]
    assert not send(d, **evidence)[1]


def test_pinning_and_authority(definition):
    d = definition
    evidence = reviewed(d)
    assert not send(d, writer_grants={"urn:data"}, **evidence)[1]
    assert not send(replace(d, revision=2), **evidence)[1]
    assert not send(replace(d, reach="read"), **evidence)[1]
    assert not send(replace(d, binding=replace(d.binding, match=())), **evidence)[1]
    evidence["approval"] = gov.Approval("old", "urn:approval")
    assert not send(d, **evidence)[1]
    evidence["report"] = replace(evidence["report"], policy_output="different")
    assert "review" in send(d, **evidence)[0]["reason"]
    with pytest.raises(ValueError):
        replace(d, reach="unknown")


@pytest.mark.parametrize("chain,reason", [(None, "unknown provenance"),
                                         (("urn:rule",), "re-entry"),
                                         (("urn:a", "urn:b"), "depth exceeded")])
def test_refusal(definition, chain, reason):
    row, calls = send(definition, replace(EVENT, ancestors=chain), **reviewed(definition))
    assert not calls and row["outcome"] == "refused" and row["reason"] == reason


def test_audit_before_command(definition):
    def failed(row):
        raise OSError

    with pytest.raises(OSError):
        gov.deliver(definition, EVENT, definitions_graph=GRAPH, writer_grants={GRAPH},
                    record=failed, dispatch=lambda *_: pytest.fail(), **reviewed(definition))


def test_replay(definition, tmp_path, monkeypatch):
    db = tmp_path / "history"
    db.touch()
    options = dict(database=db, policy_dir=POLICIES, from_tx=1, to_tx=3)
    with pytest.raises(ValueError):
        gov.backtest(definition, [], **options)
    result = subprocess.CompletedProcess([], 0, "across 0 evaluation(s)")
    monkeypatch.setattr(subprocess, "run", lambda *a, **kw: result)
    with pytest.raises(ValueError):
        gov.backtest(definition, [EVENT], **options)
    result.stdout = ("backtest of 'https://example.org/config/ApproveReactionRule' over tx 1..=3: "
                     "this rule would have fired 0 time(s) across 1 evaluation(s)")
    events = [EVENT, gov.Fact({"event_id": "two"}, ()), replace(EVENT, ancestors=None)]
    report = gov.backtest(definition, events, **options)
    assert [r["outcome"] for r in report.decisions] == ["would-call", "skipped", "refused"]


@pytest.mark.skipif(not shutil.which("quipu"), reason="requires local Quipu CLI")
def test_quipu_policy_replay(tmp_path, monkeypatch, definition):
    monkeypatch.chdir(tmp_path)
    Path(".bobbin").mkdir()
    Path(".bobbin/config.toml").write_text('[quipu]\nbase_ns = "https://example.org/config/"\n')
    db = tmp_path / "history.db"
    data = ["@prefix p: <urn:example:reaction-profile:> ."]
    for reach in ("read", "write", "act", "outward", "spend", "mixed"):
        data.append(f'p:{reach} a p:ReactionRule, p:Emitter ; p:command p:c{reach} .')
        data.append(f'p:c{reach} p:reach "{reach}" .')
    data.append('p:cmixed p:reach "read" .')
    Path("data.ttl").write_text("\n".join(data))
    subprocess.run(["quipu", "knot", "data.ttl", "--db", str(db)], check=True, timeout=60)
    for kind in ("ReactionRule", "Emitter"):
        report = gov.backtest(replace(definition, kind=kind), [EVENT], database=db,
                              policy_dir=POLICIES, from_tx=1, to_tx=1)
        assert "4 time(s) across 6 evaluation(s)" in report.policy_output
        for reach in ("act", "outward", "spend", "mixed"):
            assert f"fired on urn:example:reaction-profile:{reach}" in report.policy_output


def test_operator_review(definition):
    shown = []
    d = definition
    report = reviewed(d)["report"]
    assert gov.present_for_review(d, report, person="operator", show=shown.append,
                                  confirm=lambda _: "no") is None
    assert "would-call" in shown[0] and report.policy_output in shown[0]
    review = gov.present_for_review(d, report, person="operator", show=shown.append,
                                    confirm=lambda _: "reviewed")
    assert send(d, report=report, review=review, approval=gov.Approval(d.pin, "urn:ok"))[1]
