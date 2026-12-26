"""A failed --describe suspends that one emitter; the process and the rest keep running."""
import json
import sys

import pytest

import chaski
import incremental
from emitter import Emitter

GOOD = """
import json, os, sys
if sys.argv[1] == "--describe":
    print(json.dumps({"version": 1, "attributes": ["status"], "graphs": ["ROOT"]}))
else:
    req = json.load(sys.stdin)
    with open(os.environ["GOOD_ADAPTER_LOG"], "a") as log:
        log.write(json.dumps(req) + "\\n")
    if req.get("discover"):
        print(json.dumps({"version": 1, "items": []}))
    else:
        print(json.dumps({"version": 1, "scope": [], "records": [], "next_checks": {}}))
"""

BAD = {
    "exit": "import sys; sys.stderr.write('boom'); sys.exit(3)",
    "timeout": "import time; time.sleep(30)",
    "unparseable": "print('not json')",
}


class Sink:
    def __init__(self, name, events):
        self.name, self.events = name, events

    def deliver(self, event):
        pass

    def close(self):
        self.events.append(self.name)


def _args(tmp_path):
    (tmp_path / "rules.yml").write_text("rules: []\n")
    return type("Args", (), dict(
        quipu="http://unused.invalid", rules=tmp_path / "rules.yml", state=tmp_path / "cursor.json",
        event_poll=60, emitters=tmp_path / "emitters.yml", emitter_db=tmp_path / "emitter.sqlite",
        emitter_write_interval=0, adapter_drain_interval=0, request_budget_rate=0.0,
        reconcile=False, once=True, changes_stream=False, metrics_port=0))()


@pytest.mark.parametrize("reason", sorted(BAD))
def test_failed_describe_suspends_only_that_emitter(tmp_path, monkeypatch, reason):
    good_script = tmp_path / "good.py"
    good_script.write_text(GOOD)
    calls = tmp_path / "good-calls.jsonl"
    bad_script = tmp_path / "bad.py"
    bad_script.write_text(BAD[reason])
    bad = Emitter("unit-completed", [sys.executable, str(bad_script)], 60, "operator",
                  change_driven=True, timeout_s=1)
    good = Emitter("good", [sys.executable, str(good_script)], 60, "operator",
                   change_driven=True, drain_interval_s=0)
    monkeypatch.setenv("GOOD_ADAPTER_LOG", str(calls))
    events = []
    monkeypatch.setattr(chaski, "load_rules", lambda _: [])
    monkeypatch.setattr(chaski, "load_emitters", lambda _: [(bad, {}), (good, {})])
    monkeypatch.setattr(chaski, "make_sink", lambda e, *_: Sink(e.label, events))
    served = {}

    def serve(args, reactor, rules):
        served["reactor"] = reactor
        served["metrics"] = reactor.metrics()
        runner, = reactor.runners
        runner.tick(1000.0)  # the healthy emitter still runs
        return 0

    monkeypatch.setattr(chaski, "_serve_consumer", serve)

    assert chaski.run_consumer(_args(tmp_path)) == 0

    reactor = served["reactor"]
    assert [r.emitter.label for r in reactor.runners] == ["good"]
    assert reactor.change_feed is not None and reactor.change_feed.runners == reactor.runners
    assert reactor.suspended_emitters == {"unit-completed": reason}
    assert (f'chaski_emitter_describe_suspended{{emitter="unit-completed",reason="{reason}"}} 1'
            in served["metrics"].splitlines())
    assert 'emitter="good"' not in "".join(
        line for line in served["metrics"].splitlines() if "describe_suspended" in line)
    assert [json.loads(line).get("discover") for line in calls.read_text().splitlines()] == [True]
    assert events == ["good", "unit-completed"]  # both sinks still closed at shutdown


def test_other_startup_errors_still_stop_the_process(tmp_path, monkeypatch):
    """Only a describe failure is suspended; configuration errors stay fatal."""
    def refused(*_a, **_k):
        raise incremental.ProtocolError("invalid persisted adapter call cost")

    monkeypatch.setattr(chaski, "load_rules", lambda _: [])
    monkeypatch.setattr(chaski, "load_emitters", lambda _: [
        (Emitter("x", ["unused"], 60, "operator", change_driven=True), {})])
    monkeypatch.setattr(chaski, "make_sink", lambda e, *_: Sink(e.label, []))
    monkeypatch.setattr(incremental, "ChangeRunner", refused)
    with pytest.raises(incremental.ProtocolError, match="call cost"):
        chaski.run_consumer(_args(tmp_path))


def test_describe_classifies_failures(monkeypatch):
    e = Emitter("e", ["unused"], 60, "operator", change_driven=True)

    def bad_shape(*_):
        return {"version": 1, "attributes": "status", "graphs": ["ROOT"]}

    monkeypatch.setattr(incremental, "call", bad_shape)
    with pytest.raises(incremental.DescribeFailed) as info:
        incremental.describe(e)
    assert (info.value.label, info.value.reason) == ("e", "unparseable")

    def missing(*_):
        raise FileNotFoundError("no such adapter")

    monkeypatch.setattr(incremental, "call", missing)
    with pytest.raises(incremental.DescribeFailed) as info:
        incremental.describe(e)
    assert info.value.reason == "unavailable"
