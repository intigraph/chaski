import hashlib
import json
import time

import pytest

import investigate_alert as alert
from ready_work import Config

CFG = Config("http://unused", "urn:board", ())
ROW = dict(kind="bridge", fingerprint="abc", startsAt="2026-01-01T00:00:00.120000000Z",
           ack_window_s=60, sre_action="investigate", active=True, suppressed=False,
           firing=True, ack_state="known", acked=False, adopted=False, test=False,
           canary=False, item="work-1", keeper="db")
NOW = 1767225660120000001
OWNER = dict(id="work-1", revision=1, status="open", assignee="db", issue_type="task")


def snapshot(**changes):
    return dict(complete=True, graph=CFG.graph, observed_ns=NOW, alerts=[ROW | changes])


def emit(generation):
    return alert.records(CFG, generation, 60, lambda: NOW)


def test_episode_key(monkeypatch):
    owner = OWNER.copy()
    monkeypatch.setattr(alert, "read", lambda *args: [owner])
    first, = emit(snapshot())
    expected = hashlib.sha256(b'chaski.investigate-unacked/v1\n["bridge","abc","2026-01-01T00:00:00.12Z"]').hexdigest()
    assert first["item"] == first["event_id"] == first["action"]["event_id"] == expected
    assert first["action"]["job"] == "triage"
    owner["revision"] += 1
    again, = emit(snapshot(startsAt="2026-01-01T00:00:00.12Z"))
    assert again["event_id"] == expected
    earlier, = emit(snapshot(startsAt="2026-01-01T00:00:00.119999999Z"))
    assert earlier["event_id"] != expected


@pytest.mark.parametrize("change", [
    dict(sre_action="notify"), dict(active=False), dict(suppressed=True), dict(firing=False),
    dict(ack_state="unknown"), dict(acked=True), dict(acked=0), dict(adopted=True), dict(test=True),
    dict(canary=True), dict(item=None), dict(ack_window_s=61), dict(startsAt="2026-01-01T00:00:00.120000001Z"),
])
def test_no_fire(change):
    assert emit(snapshot(**change)) == []


@pytest.mark.parametrize("change", [
    dict(complete=False), dict(graph="urn:ops"), dict(observed_ns=NOW + 1),
    dict(observed_ns=NOW - 61_000_000_000), dict(alerts=[ROW, ROW | dict(acked=True)]),
])
def test_invalid_generation(change):
    with pytest.raises(ValueError):
        emit(snapshot() | change)


@pytest.mark.parametrize("change", [dict(status="closed"), dict(assignee="other"), dict(issue_type="ops")])
def test_wrong_owner(monkeypatch, change):
    monkeypatch.setattr(alert, "read", lambda *args: [OWNER | change])
    assert emit(snapshot()) == []


def test_expired_during_read(monkeypatch):
    monkeypatch.setattr(alert, "read", lambda *args: [OWNER])
    with pytest.raises(ValueError, match="expired"):
        alert.records(CFG, snapshot(), 60, iter([NOW, NOW + 61_000_000_000]).__next__)


def test_emitter(tmp_path, monkeypatch, capsys):
    config = tmp_path / "config"
    config.write_text("quipu: http://unused\ngraph: urn:board\nfocus_epics: []\n")
    path = tmp_path / "generation"
    path.write_text(json.dumps(snapshot() | dict(observed_ns=time.time_ns(), alerts=[
        ROW | dict(startsAt="2020-01-01T00:00:00Z")])))
    args = ["--config", str(config), "--generation", str(path), "--max-age-s", "60", "--emitter"]
    monkeypatch.setattr(alert, "read", lambda *args: [OWNER])
    assert alert.main(args) == 0
    record, = json.loads(capsys.readouterr().out)
    assert record["verdict"] == "READY" and record["action"]["item"] == "work-1"
    monkeypatch.setattr(alert, "read", lambda *args: [])
    assert alert.main(args) == 1
    assert not capsys.readouterr().out
