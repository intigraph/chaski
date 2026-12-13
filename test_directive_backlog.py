"""Local fixtures for the opt-in directive policy."""
import json

import pytest
import yaml

import chaski
import emitter as em

DAY = 86400


def definition(tmp_path, **kwargs):
    return em.Emitter("directives", [], 60, "fallback", event="lapse", from_verdict="NOT_LAPSED",
                      to_verdict="LAPSED", baseline_emits=True, resolve_recovery=True,
                      directive_backlog_jsonl=str(tmp_path / "list.jsonl"), **kwargs)


def lapse(item, **fields):
    return {"item": item, "verdict": "LAPSED", "event_id": item, **fields}


def lines(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def test_daily_restart_sparse_and_recovery(tmp_path, monkeypatch):
    d = definition(tmp_path)
    sink = em.JsonlSink(tmp_path / "alerts")
    db = tmp_path / "state"
    c = em.connect(db)
    runner = em.Runner(d, c, sink)
    records = [lapse("b"), lapse("a", evidence="old"), {"item": "c", "verdict": "UNKNOWN"}]
    monkeypatch.setattr(em, "run_adapter", lambda _: records)
    runner.tick(DAY)
    runner.tick(DAY + 60)
    assert not sink.path.exists()
    assert c.execute("SELECT count(*) FROM outbox").fetchone() == (0,)
    c.close()
    c = em.connect(db)
    runner = em.Runner(d, c, sink)
    records = em.decode_adapter_output(json.dumps({
        "scope": ["a", "c"], "records": [lapse("a", event_id="changed", evidence="new"), lapse("c")]}))
    runner.tick(DAY + 120)
    records = em.decode_adapter_output('{"scope":["b"],"records":[{"item":"b","verdict":"UNKNOWN"}]}')
    runner.tick(2 * DAY)
    first, second = lines(tmp_path / "list.jsonl")
    assert [i["item"] for i in first["items"]] == ["a", "b"]
    assert [i["item"] for i in second["items"]] == ["a", "b", "c"]
    assert second["items"][0] == {"item": "a", "first_observed_at": DAY, "evidence": "new"}
    assert first["event_id"] != second["event_id"]
    records = [{"item": "a", "verdict": "NOT_LAPSED"}]
    runner.tick(3 * DAY)
    assert not sink.path.exists()
    assert len(lines(tmp_path / "list.jsonl")) == 2
    records = [lapse("a", recipient="reviewer"), lapse("b")]
    runner.tick(3 * DAY + 60)
    assert [i["item"] for i in lines(tmp_path / "list.jsonl")[-1]["items"]] == ["b"]
    assert [e["recipient"] for e in lines(sink.path)] == ["reviewer"]
    records = [{"item": "a", "verdict": "NOT_LAPSED"}]
    runner.tick(3 * DAY + 120)
    records = [lapse("a")]
    runner.tick(3 * DAY + 180)
    firing, recovery, reopened = lines(sink.path)
    assert recovery["prior"] == firing
    assert reopened["recipient"] == "fallback"
    assert firing["event_id"] != reopened["event_id"]


def test_digest_lost_ack_and_failed_adapter(tmp_path, monkeypatch):
    d = definition(tmp_path)
    db = tmp_path / "state"
    c = em.connect(db)
    sink = em.JsonlSink(tmp_path / "alerts")
    runner = em.Runner(d, c, sink)
    monkeypatch.setattr(em, "run_adapter", lambda _: [lapse("a")])
    original = em.JsonlSink.deliver

    def lose_ack(self, event):
        original(self, event)
        raise ConnectionError("lost receipt")

    monkeypatch.setattr(em.JsonlSink, "deliver", lose_ack)
    runner.tick(DAY)
    assert runner.delivery_due(DAY) == DAY + em.BASE_BACKOFF_S
    c.close()
    c = em.connect(db)
    runner = em.Runner(d, c, sink)
    monkeypatch.setattr(em.JsonlSink, "deliver", original)

    def failed(_):
        raise TimeoutError

    monkeypatch.setattr(em, "run_adapter", failed)
    runner.tick(DAY + 1)
    assert c.execute("SELECT delivered_at FROM directive_digests").fetchone() == (None,)
    runner.tick(DAY + 30)
    assert c.execute("SELECT delivered_at FROM directive_digests").fetchone() == (DAY + 30,)
    assert len(lines(tmp_path / "list.jsonl")) == 1
    assert not sink.path.exists()


def test_migration_preserves_pending_and_known_transition(tmp_path):
    c = em.connect(tmp_path / "state")
    old = definition(tmp_path)
    old.directive_backlog_jsonl = None
    assert em.observe(c, old, [lapse("old"), {"item": "new", "verdict": "NOT_LAPSED"}], DAY) == ["old"]
    pending = c.execute("SELECT * FROM outbox").fetchall()
    c.execute("ALTER TABLE verdicts DROP COLUMN backlog_since")
    c.close()
    c = em.connect(tmp_path / "state")
    d = definition(tmp_path)
    assert not em.observe(c, d, [lapse("old", event_id="other"), {"item": "new", "verdict": "UNKNOWN"}], DAY+1)
    assert c.execute("SELECT * FROM outbox").fetchall() == pending
    assert c.execute("SELECT item FROM verdicts WHERE backlog_since IS NOT NULL").fetchall() == [("old",)]
    assert len(em.observe(c, d, [lapse("new", owner="keeper")], DAY+2, scope={"new"})) == 1
    assert json.loads(c.execute("SELECT payload FROM outbox WHERE item='new'").fetchone()[0])["recipient"] == "keeper"


def test_config_is_opt_in_and_requires_dedicated_output(tmp_path):
    cfg = tmp_path / "config"
    row = {"label": "directives", "schedule": "PT1M", "command": ["adapter"], "owner": "fallback",
           "from": "NOT_LAPSED", "to": "LAPSED", "sink": {"jsonl": "alerts"}}

    def load(**fields):
        cfg.write_text(yaml.safe_dump({"emitters": [{**row, **fields}]}))
        return chaski.load_emitters(cfg)[0][0]

    assert load().directive_backlog_jsonl is None
    assert load(directive_backlog_jsonl="list").directive_backlog_jsonl == "list"
    for path in (None, True, "", "alerts"):
        with pytest.raises(chaski.RuleError):
            load(directive_backlog_jsonl=path)
    with pytest.raises(chaski.RuleError):
        load(directive_backlog_jsonl="list", to="UNBLOCKED")


def test_rollback_keeps_open_generation_and_restores_baselines(tmp_path):
    d = definition(tmp_path, generation_event_ids=True)
    c = em.connect(":memory:")
    em.observe(c, d, [{"item": "a", "verdict": "NOT_LAPSED"}], DAY)
    assert len(em.observe(c, d, [lapse("a"), lapse("b")], DAY + 1)) == 1
    d.directive_backlog_jsonl = None
    assert not em.observe(c, d, [lapse("a"), lapse("b")], DAY + 2)
    assert len(em.observe(c, d, [lapse("a"), lapse("b"), lapse("c")], DAY + 3)) == 1
    assert c.execute("SELECT item FROM outbox ORDER BY item").fetchall() == [("a",), ("c",)]


def test_idle_change_runner_reports_retained_items_without_an_adapter_read(tmp_path, monkeypatch):
    import incremental

    def adapter(_, request=None):
        if request is None:
            return {"version": 1, "attributes": ["status"], "graphs": ["ROOT"]}
        if request.get("discover"):
            return {"items": ["a", "b"]}
        return {"scope": ["a", "b"], "records": [lapse("a"), lapse("b")], "next_checks": {"a": None, "b": None}}

    monkeypatch.setattr(incremental, "call", adapter)
    d = definition(tmp_path, change_driven=True, drain_interval_s=0)
    d.interval_s = 3 * DAY
    c = em.connect(tmp_path / "db")
    runner = incremental.ChangeRunner(d, c, em.JsonlSink(tmp_path / "alerts"))
    runner.tick(4 * DAY)
    assert runner.next_wakeup(4 * DAY) == 5 * DAY
    monkeypatch.setattr(incremental, "call", lambda *_: pytest.fail("unexpected adapter read"))
    runner.tick(5 * DAY)
    first, second = lines(tmp_path / "list.jsonl")
    assert first["items"] == second["items"]
    assert not (tmp_path / "alerts").exists()
