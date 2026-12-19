import datetime as dt
import io
import json
from pathlib import Path

import pytest
import yaml

import emitter
import stale_work as sw
from alertmanager_sink import AlertmanagerSink

CONFIG = Path(__file__).with_name("stale-work.example.yaml")
START = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)


def at(hours):
    return START + dt.timedelta(hours=hours)


@pytest.fixture
def cfg():
    return yaml.safe_load(CONFIG.read_text())


@pytest.fixture
def conn(tmp_path):
    db = emitter.connect(tmp_path / "state")
    yield db
    db.close()


@pytest.fixture
def row():
    return dict(kind="pr", subject="urn:test:pr:42", repo="example/service", pr=42, state="open",
                forge="github", draft=True, last_activity=START.isoformat(), labels=[],
                head="a" * 40, trusted=True)


def lapse(row, hours, tx=1):
    row.update(expires_at=at(hours).isoformat(), fact_tx=tx)
    return dict(type="entity.lapsed", subject=row["subject"], current=row, complete=True,
                payload=dict(predicate=sw.EXPIRES, expires_at=row["expires_at"], fact_tx=tx))


def events(conn):
    return [json.loads(r[0]) for r in conn.execute("SELECT payload FROM outbox ORDER BY rowid")]


@pytest.mark.parametrize("forge,draft", [("github", True), ("forgejo", False)])
def test_progression_and_replay(conn, cfg, row, forge, draft, tmp_path):
    row.update(forge=forge, draft=draft)
    result = sw.receive(conn, cfg, dict(type="activity", complete=True, current=row), START)
    assert not events(conn)
    for tx, hours in enumerate([24, 72, 168, 336], 1):
        assert result["expires_at"] == at(hours).isoformat()
        event = lapse(row, hours, tx)
        result = sw.receive(conn, cfg, event, at(hours))
        assert result["if_fact_tx"] == tx
        assert sw.receive(conn, cfg, event, at(hours + 1)) == result
    assert result["expires_at"] is None
    job, lead, escalation, brief, operator = events(conn)
    assert job["event"] == "stale.recruit" and job["action"]["reason"] == "finish-or-close"
    assert job["action"]["head"] == row["head"]
    alert = cfg["emitters"][1]["sink"]["alertmanager"]
    sink = AlertmanagerSink("unused", alert, "stale-alert")
    for record, who, age in [(lead, "product-lead", 72), (escalation, "coordinator", 168)]:
        assert record["event"] == "stale.alert"
        notice = sink.payload(record)
        assert notice["labels"]["keeper"] == who
        assert notice["annotations"]["summary"] == f"{forge} example/service#42 stale for {age}h"
    path = tmp_path / "brief"
    for record in [brief, operator]:
        assert record["event"] == "stale.brief"
        emitter.JsonlSink(path, project="action").deliver(record)
    lines = list(map(json.loads, path.read_text().splitlines()))
    assert [(r["audience"], r["age_hours"]) for r in lines] == [("lead", 168), ("operator", 336)]


def test_activity_supersedes_lapse(conn, cfg, row):
    old = lapse(row, 24)
    row["last_activity"] = at(23).isoformat()
    assert sw.receive(conn, cfg, old, at(24)) == {"ignored": True}
    row.update(fact_tx=2, expires_at=at(47).isoformat())
    assert sw.receive(conn, cfg, old, at(50)) == {"ignored": True}
    assert not events(conn)


@pytest.mark.parametrize("label", ["hold", "blocked"])
def test_label_has_independent_clock(conn, cfg, row, label):
    row.update(kind="label", label=label, applied=True, labeled_at=START.isoformat(),
               last_activity=at(71).isoformat(), labels=["lane:ops"])
    sw.receive(conn, cfg, lapse(row, 72), at(72))
    event, = events(conn)
    assert event["recipient"] == "ops-lead"
    assert event["action"]["summary"].endswith(f" {label} stale for 72h")


def test_branch_and_item(conn, cfg, row):
    row.update(kind="branch", branch="topic", deleted=False, merged=False, has_open_pr=False)
    sw.receive(conn, cfg, lapse(row, 72), at(72))
    row["has_open_pr"] = True
    assert sw.receive(conn, cfg, lapse(row, 168), at(168)) == {"ignored": True}
    item = dict(kind="item", item="task-1", status="in_progress", updated_at=START.isoformat(),
                subject="urn:test:item:1", labels=["lane:ops"])
    sw.receive(conn, cfg, lapse(item, 72), at(72))
    branch, work = events(conn)
    assert branch["action"]["summary"] == "github example/service:topic stale for 72h"
    assert work["action"]["summary"] == "task-1 stale for 72h"
    assert work["recipient"] == "ops-lead"


def test_late_delivery_only_current_tier(conn, cfg, row):
    cfg["stale_work"]["hours"] = [1, 2, 3, 4]
    sw.receive(conn, cfg, lapse(row, 1), at(5))
    event, = events(conn)
    assert event["event"] == "stale.brief" and event["action"]["age_hours"] == 5


def test_untrusted_never_recruits(conn, cfg, row):
    row["trusted"] = False
    assert sw.receive(conn, cfg, lapse(row, 24), at(24))["expires_at"] == at(72).isoformat()
    assert not events(conn)


def test_fanout_rolls_back(conn, cfg, row):
    cfg["emitters"].pop()
    with pytest.raises(ValueError):
        sw.receive(conn, cfg, lapse(row, 168), at(168))
    assert not events(conn)


@pytest.mark.parametrize("raw", [b"bad", b'{"complete":false,"current":{}}'])
def test_unknown(conn, tmp_path, monkeypatch, capsys, raw):
    monkeypatch.setattr(sw.sys, "stdin", io.TextIOWrapper(io.BytesIO(raw)))
    assert sw.main(["--state", tmp_path.joinpath("state").as_posix(), "--config", str(CONFIG)]) == 1
    out, err = capsys.readouterr()
    assert not out and "UNKNOWN" in err and not events(conn)


def test_lost_receipt_across_tiers(conn, cfg, row):
    source = lapse(row, 24)
    receipt = sw.receive(conn, cfg, source, at(24))
    assert sw.receive(conn, cfg, source, at(337)) == receipt
    assert [r["event"] for r in events(conn)] == ["stale.recruit"]


def test_no_paging_on_final_tier(conn, cfg, row):
    cfg["emitters"][2]["sink"] = cfg["emitters"][1]["sink"]
    with pytest.raises(ValueError):
        sw.receive(conn, cfg, lapse(row, 336), at(336))
    assert not events(conn)


@pytest.mark.parametrize("field,value", [("state", "unknown"), ("labels", ["lane:ops", "lane:product"]),
                                         ("last_activity", "bad")])
def test_incomplete_current_fails_closed(conn, cfg, row, field, value):
    row[field] = value
    with pytest.raises(ValueError):
        sw.receive(conn, cfg, lapse(row, 72), at(72))
    assert not events(conn)
