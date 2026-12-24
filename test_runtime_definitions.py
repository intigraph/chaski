import json

import pytest

import emitter
from runtime_definitions import CORE, QUIPU, RDFS_LABEL, TYPE, load

P = "urn:profile:"
HOST = {"profile": P, "graph": "urn:definitions", "members": ["tester"],
        "adapters": {"urn:reader": ["reader", "--config-json", "{routing}"]},
        "sinks": {"audit": {"jsonl": "unused"}}}


class Store:
    def __init__(self):
        self.flags = {}
        self.nodes = {}

    def add(self, kind, tx, /, **fields):
        self.nodes["urn:" + kind] = {
            TYPE: P + kind, RDFS_LABEL: kind, QUIPU + "owner": "tester", P + "definitionTx": str(tx),
            **{P + k: v for k, v in fields.items()}}

    def _request(self, method, path, body):
        assert "GRAPH <urn:definitions>" in body["query"]
        rows = [dict(subject=s, key=k, value=v) for s, fields in self.nodes.items() for k, v in fields.items()]
        rows.append(dict(subject="urn:ReactionRule", key=TYPE, value=QUIPU + "Reaction"))
        return {"rows": rows, "count": len(rows), "truncated": False, **self.flags}


@pytest.fixture
def store():
    q = Store()
    q.add("ReactionRule", 1)
    q.nodes["urn:ReactionRule"].update({CORE + "enabled": "true", CORE + "condition": "SELECT ?focus WHERE {}",
                                        CORE + "action": "alert", CORE + "triggerKind": "schedule",
                                        QUIPU + "severity": "warning", QUIPU + "schedule": "PT1M"})
    q.add("RoutingPolicy", 4, graph="https://example.org/events", repository="example/project",
          administrator="tester", windowDays="30", requiredCheck="tests")
    q.add("Sink", 2, kind="jsonl", binding="audit")
    q.add("Emitter", 3, trigger="changes", key="item", event="ready", baselineEmits="true",
          adapter="urn:reader", policy="urn:RoutingPolicy", sink="urn:Sink", **{"from": "WAIT", "to": "READY"})
    q.nodes["urn:Emitter"][QUIPU + "schedule"] = "PT1H"
    return q


def test_linked_policy_pinned_before_delivery(store):
    first = load(store, HOST)
    assert first.rules[0].definition_tx == 1
    source, sink = first.emitters[0]
    assert sink == {"jsonl": "unused"}
    assert json.loads(source.command[-1])["repos"]["example/project"]["required_checks"] == ["tests"]
    db = emitter.connect(":memory:")
    emitter.observe(db, source, [{"item": "one", "verdict": "READY", "event_id": "event"}], 10)
    policy = store.nodes["urn:RoutingPolicy"]
    policy[P + "requiredCheck"] = "lint"
    with pytest.raises(ValueError, match="stale"):
        load(store, HOST, first)
    policy[P + "definitionTx"] = "5"
    second = load(store, HOST, first)
    assert second.emitters[0][0].definition_tx == 5
    assert json.loads(db.execute("SELECT payload FROM outbox").fetchone()[0])["definition_tx"] == 4


@pytest.mark.parametrize("flags", [{"truncated": True}, {"partial": True}, {"count": 1}, {"rows": [], "count": 0}])
def test_requires_complete_graph(store, flags):
    store.flags = flags
    with pytest.raises(ValueError):
        load(store, HOST)


def test_stream_reload_keeps_previous_on_unknown_then_retries(store, tmp_path, caplog):
    from types import SimpleNamespace

    import chaski
    import incremental

    del store.nodes["urn:Emitter"]
    store.base = "https://example.org"
    store.select_focus = lambda query: {"urn:first"}
    args = SimpleNamespace(emitter_write_interval=10, adapter_drain_interval=60)
    reactor = chaski.Reactor(store, [], tmp_path / "cursor", 60)
    conn = emitter.connect(":memory:")
    runtime = chaski.GraphDefinitions(reactor, HOST, conn, args)
    identity = {"store_id": "fixture", "log_epoch": "one"}
    conn.execute("INSERT INTO change_cursor VALUES(1,4)")
    incremental.bind_stream_source(conn, identity, 4)
    assert runtime.refresh(100)
    first = runtime.snapshot

    def pump(feed):
        if feed.cursor_tx == 5:
            return
        feed.accept_page({"records": [{"tx": 5, "graph": HOST["graph"], "sequence": 1, "op": "assert"}],
                          "next_tx": 5, "watermark_tx": 5, "source": identity}, 4, stream_id=5)

    reactor.change_stream = SimpleNamespace(pump=pump, received=1)
    store.nodes["urn:ReactionRule"].update({P + "definitionTx": "5", QUIPU + "schedule": "PT2M"})
    store.flags["partial"] = True
    reactor.tick(100)
    assert "UNKNOWN" in caplog.text and runtime.snapshot is first
    assert reactor.states["ReactionRule"].firing_tx == {"urn:first": 1}
    assert reactor.wait_timeout(100) == 60
    store.flags.clear()
    reactor.tick(160)
    assert reactor.rules[0].interval_s == 120
    assert reactor.wait_timeout(160) == 60
    store.select_focus = lambda query: {"urn:first", "urn:second"}
    reactor.tick(220)
    assert reactor.states["ReactionRule"].firing_tx == {"urn:first": 1, "urn:second": 5}


def test_graph_only_startup_and_file_warning(store, tmp_path, monkeypatch, caplog):
    import chaski

    del store.nodes["urn:Emitter"]
    store.select_focus = lambda query: set()
    monkeypatch.setattr(chaski, "Quipu", lambda url: store)
    args = ["--quipu", "https://example.org", "--state", str(tmp_path / "cursor"), "--once"]
    path = tmp_path / "config"
    path.write_text(json.dumps(HOST))
    assert chaski.main([*args, "--definitions", str(path)]) == 0
    assert "deprecated" not in caplog.text
    store.flags["truncated"] = True
    assert chaski.main([*args, "--definitions", str(path)]) == 2
    path.write_text("rules: []")
    assert chaski.main([*args, "--rules", str(path)]) == 0
    assert "deprecated" in caplog.text


def test_graph_delivery_checks_the_outbox_pin(store, monkeypatch):
    import chaski

    store.nodes["urn:Sink"].update({P + "kind": "graph", P + "reaction": "urn:ReactionRule"})
    host = {**HOST, "sinks": {"audit": {"graph": {}}}}
    [(source, config)] = load(store, host).emitters
    sink = chaski.make_sink(source, config, "https://example.org")
    event = {"event_id": "item1", "item": "one", "observed_at": 11, "definition_tx": 4}
    assert "<urn:profile:definitionTx> 4 ;" in sink.firing_turtle(event)
    queries = []
    monkeypatch.setattr(sink, "_post", lambda path, body: queries.append(body) or {"rows": [{"e": "item1"}]})
    assert sink._received(event)
    assert "<urn:profile:definitionTx> 4 ;" in queries[0]["query"]


def test_policy_replacement_is_atomic_with_adapter_probe(store, tmp_path, monkeypatch):
    from types import SimpleNamespace

    import chaski
    import incremental

    store.base = "https://example.org"
    args = SimpleNamespace(emitter_write_interval=10, adapter_drain_interval=60)
    reactor = chaski.Reactor(store, [], tmp_path / "cursor", 60)
    conn = emitter.connect(":memory:")
    runtime = chaski.GraphDefinitions(reactor, HOST, conn, args)
    monkeypatch.setattr(incremental, "call", lambda source: {"attributes": ["status"], "graphs": ["urn:events"]})
    assert runtime.refresh(100)
    old = reactor.runners[0]
    store.nodes["urn:RoutingPolicy"].update({P + "definitionTx": "6", P + "requiredCheck": "lint"})
    store.nodes["urn:ReactionRule"].update({P + "definitionTx": "6", QUIPU + "schedule": "PT4M"})
    monkeypatch.setattr(incremental, "call", lambda source: {})
    assert not runtime.refresh(120)
    assert reactor.runners == reactor.change_feed.runners == [old]
    assert reactor.rules[0].definition_tx == 1
    monkeypatch.setattr(incremental, "call", lambda source: {"attributes": ["status"], "graphs": ["urn:events"]})
    assert runtime.refresh(180)
    assert reactor.runners == reactor.change_feed.runners
    assert reactor.runners[0].emitter.definition_tx == reactor.rules[0].definition_tx == 6
    assert '"lint"' in reactor.runners[0].emitter.command[-1]

    # A later replacement must leave both the live runner and durable
    # subscription alone until the previous sink has drained.
    digest = conn.execute("SELECT digest FROM adapter_subscription").fetchone()
    current = reactor.runners[0]
    emitter.observe(conn, current.emitter, [{"item": "one", "verdict": "READY", "event_id": "one"}], 200)
    store.nodes["urn:RoutingPolicy"].update({P + "definitionTx": "7", P + "requiredCheck": "docs"})
    assert not runtime.refresh(220)
    assert reactor.runners == [current]
    assert conn.execute("SELECT digest FROM adapter_subscription").fetchone() == digest
