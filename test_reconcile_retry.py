"""Bounded recovery from deterministic multi-item reconciliation refusals."""
import pytest

import incremental as inc
import reconcile as rc
from test_admission import due, runner_with


def test_retry_uses_attempted_prefix_and_survives_live_work(tmp_path, monkeypatch):
    conn, budget, runner, adapter = runner_with(tmp_path, monkeypatch)
    due(conn, *(f"rec{i}" for i in range(50)), priority=2)
    runner.batch, runner.cost_per_item = 50, 8
    calls = []

    def evaluate(emitter, request):
        items = request["items"]
        cap = request["budget"]["max_requests"]
        calls.append((items, cap))
        if len(calls) == 1:
            raise inc.RequestCapRefused("refused", cap, cap + 1)
        adapter.cost = 1 if items == ["live"] else 15 * len(items)
        return adapter(emitter, request)

    monkeypatch.setattr(inc, "call", evaluate)
    budget.tokens = 40
    runner.tick(0)
    assert len(calls[0][0]) == 4
    assert budget.tokens == 0
    assert conn.execute("SELECT count(*) FROM adapter_deadlines").fetchone() == (50,)
    runner.tick(59)
    assert len(calls) == 1
    due(conn, "live")
    runner.tick(60)
    assert calls[1][0] == ["live"]
    assert runner.next_wakeup(60) == 61
    runner.tick(62)
    assert calls[2] == (calls[0][0][:2], 40)
    assert runner.cost_per_item == 15
    assert conn.execute("SELECT count(*) FROM adapter_deadlines").fetchone() == (48,)
    assert budget.adapter_accounting_unknown_total == 1
    assert budget.reserved_total[rc.RECONCILE] == 80
    assert budget.tokens == 10


@pytest.mark.parametrize("costs,minimum_drain", [
    ((2,), 60), ((3,), 43), ((4,), 30), ((6,), 20),
    ((2, 3, 4), 43), ((1, 3, 5), 43), ((1, 2, 6), 43),
])
def test_hour_envelope(tmp_path, monkeypatch, costs, minimum_drain):
    """Sensitivity model, not a production trace. Hold all other charges fixed.

    Seven cap-exhausted reconcile reservations left 172 tokens for this work.
    Spread competing charges evenly and carry refunds forward within the hour.
    Assume cheap live history (one read/item) followed by more expensive debt.
    """
    conn, budget, runner, adapter = runner_with(tmp_path, monkeypatch, rate=0.25)
    conn.execute("PRAGMA synchronous=OFF")  # temporary simulation database
    due(conn, *(f"rec{i:03}" for i in range(200)), priority=2)
    runner.batch, runner.cost_per_item = 32, 1
    runner._kind_cost["evaluate"] = 19
    refused = []

    def evaluate(emitter, request):
        cap = request["budget"]["max_requests"]
        adapter.cost = sum(costs[int(item[3:]) % len(costs)] for item in request["items"])
        if adapter.cost > cap:
            refused.append(cap)
            raise inc.RequestCapRefused("refused", cap, cap + 1)
        return adapter(emitter, request)

    monkeypatch.setattr(inc, "call", evaluate)
    # 21 carried + 900 refilled minus 749 other charges = 172.
    budget.tokens, budget.updated = 21, 0
    budget._peak_prev = 25
    for step in range(1, 901):
        now = 4 * step
        if step * 749 // 900 > (step - 1) * 749 // 900:
            assert budget.try_reserve(rc.LIVE, 1, now)
        runner.tick(now)
    done = 200 - conn.execute("SELECT count(*) FROM adapter_deadlines").fetchone()[0]
    print(f"reads/item={costs} refusals={len(refused)} wasted={sum(refused)} drained={done}")
    assert len(refused) < 7 and sum(refused) < 172
    assert done >= minimum_drain
    assert budget.adapter_requests_total == sum(costs[i % len(costs)] for i in range(done))
    assert budget.adapter_requests_total + sum(refused) <= 172


@pytest.mark.parametrize("failure", ["transport", "mismatched", "live"])
def test_only_matching_reconcile_refusal_starts_probe(tmp_path, monkeypatch, failure):
    conn, budget, runner, adapter = runner_with(tmp_path, monkeypatch)
    due(conn, *(f"item{i}" for i in range(12)), priority=0 if failure == "live" else 2)
    runner.batch = 10
    budget.tokens = 40

    def fail(emitter, request):
        if failure == "transport":
            raise RuntimeError("timeout")
        cap = request["budget"]["max_requests"] - int(failure == "mismatched")
        raise inc.RequestCapRefused("refused", cap, cap + 1)

    monkeypatch.setattr(inc, "call", fail)
    runner.tick(0)
    assert runner.runs["unknown"] == 1
    assert runner._reconcile_retry_limit is None
    assert runner.batch == 5
    assert budget.tokens == 0
