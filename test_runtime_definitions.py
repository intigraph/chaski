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
