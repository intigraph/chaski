"""uvym: restarts retain cost admission; deterministic cap refusals cannot drain tokens."""
import pytest

import incremental as inc
import reconcile as rc
from adapter_stderr import RequestCapRefused, adapter_failure
from emitter import Emitter, connect
from test_admission import due
from test_min_call_cost import CostlyAdapters
from test_reconcile import Sink


def reopen(path, monkeypatch, adapter, cap=13, rate=0.25, burst=40):
    conn = connect(path)
    monkeypatch.setattr(inc, 'call', adapter)
    budget = rc.RequestBudget(conn, rate, burst, max_window_rate=0.3)
    runner = inc.ChangeRunner(Emitter('a', ['unused'], 86400, 'owner', change_driven=True),
                             conn, Sink(), request_budget=budget, call_requests=cap)
    return conn, budget, runner


def test_restart_preserves_measured_floor_and_kind_isolation(tmp_path, monkeypatch):
    path = tmp_path / 'emitter.db'
    adapter = CostlyAdapters(lambda _: 14)
    conn, budget, runner = reopen(path, monkeypatch, adapter, cap=20)
    due(conn, 'x')
    budget.tokens, budget.updated = 40, 0
    runner.tick(0)
    assert runner._measured_cost['evaluate'] == 14
    conn.close()
    conn, budget, runner = reopen(path, monkeypatch, adapter)
    try:
        assert runner._reservation('evaluate', 1, 0) >= 14
        assert runner._measured_cost['evaluate'] == 14
        assert 'route' not in runner._min_cost
        # A restart cannot refill the shared request bucket or reset its spend.
        assert budget.tokens == 26
        due(conn, 'y')
        runner.tick(1)
        assert runner.runs['ok'] == 1
        assert adapter.failed == []
    finally:
        conn.close()


class DeterministicAdapter(CostlyAdapters):
    def __call__(self, emitter, request=None):
        if request is not None and request.get('items'):
            need = len(request['items']) * self.item_cost('x')
            cap = request['budget']['max_requests']
            if need > cap:
                self.calls.append((emitter.label, request))
                self.failed.append((cap, need))
                raise adapter_failure(3, 'camayoc adapter: request budget exhausted: '
                                      f'/query: request {cap + 1} refused, cap is {cap}')
        return super().__call__(emitter, request)


def test_one_item_14_above_cap_13_survives_restart_without_same_cap_retry(tmp_path, monkeypatch):
    path = tmp_path / 'emitter.db'
    adapter = DeterministicAdapter(lambda _: 14)
    conn, budget, runner = reopen(path, monkeypatch, adapter)
    due(conn, 'x')
    budget.tokens, budget.updated = 40, 0
    runner.tick(0)  # one unavoidable discovery of the unknown lower bound
    assert adapter.failed == [(13, 14)]
    conn.close()
    conn, budget, runner = reopen(path, monkeypatch, adapter)
    try:
        assert runner._reservation('evaluate', 1, 0) == 14
        runner.tick(1)
        assert runner.runs['ok'] == 1
        assert adapter.failed == [(13, 14)]
        assert runner._measured_cost['evaluate'] == 14
        assert len([r for _, r in adapter.calls if r.get('items')]) == 2
    finally:
        conn.close()


def test_deterministic_over_burst_stops_spending_even_after_restart(tmp_path, monkeypatch):
    path = tmp_path / 'emitter.db'
    adapter = DeterministicAdapter(lambda _: 41)
    conn, budget, runner = reopen(path, monkeypatch, adapter, cap=40)
    due(conn, 'x')
    budget.tokens, budget.updated = 40, 0
    runner.tick(0)
    conn.close()
    conn, budget, runner = reopen(path, monkeypatch, adapter, cap=40)
    try:
        for now in range(1, 1801):
            runner.tick(now)
        assert adapter.failed == [(40, 41)]
        assert budget.reserved_total[rc.LIVE] == 0
        assert conn.execute('SELECT COUNT(*) FROM adapter_deadlines').fetchone()[0] == 1
        assert runner.next_wakeup(1800) >= 1860
    finally:
        conn.close()


def test_rate_bound_with_restart_and_cap_failure(tmp_path, monkeypatch):
    path = tmp_path / 'emitter.db'
    adapter = DeterministicAdapter(lambda _: 14)
    conn, budget, runner = reopen(path, monkeypatch, adapter)
    charges = []
    prior = 0
    for now in range(3601):
        if now == 1500:
            conn.close()
            conn, budget, runner = reopen(path, monkeypatch, adapter)
            prior = 0
        due(conn, 'x' + str(now))
        runner.tick(now)
        # Count conservative reservations, including failed calls; refunds only
        # make this stronger than counting successful reported requests alone.
        total = budget.reserved_total[rc.LIVE] - budget.refunded_total
        if total > prior:
            charges.append((now, total - prior))
        prior = total
    conn.close()
    assert charges
    for end in range(900, 3601):
        assert sum(n for t, n in charges if end - 900 < t <= end) <= 0.3 * 900


@pytest.mark.parametrize("code,diagnostic", [
    (1, "camayoc adapter: request budget exhausted: /query: request 14 refused, cap is 13"),
    (3, "quipu 502: request 14 refused, cap is 13"),
    (3, "camayoc adapter: request budget exhausted: /query: request 99 refused, cap is 13"),
    (3, "camayoc adapter: request budget exhausted: /query: request 1 refused, cap is 0"),
])
def test_untyped_errors_are_not_proof_of_a_deterministic_cap(code, diagnostic):
    assert not isinstance(adapter_failure(code, diagnostic), RequestCapRefused)


def test_real_subprocess_reports_the_narrow_cap_type(tmp_path):
    import sys
    source = tmp_path / 'adapter.py'
    source.write_text("import sys\nsys.stderr.write('camayoc adapter: request budget exhausted: "
                      "/query: request 14 refused, cap is 13\\n')\nsys.exit(3)\n")
    emitter = Emitter('a', [sys.executable, str(source)], 60, 'owner')
    with pytest.raises(RequestCapRefused) as caught:
        inc.call(emitter, {'items': ['x']})
    assert caught.value.cap == 13 and caught.value.required == 14


def test_costs_are_isolated_by_emitter_and_route_kind(tmp_path, monkeypatch):
    path = tmp_path / 'emitter.db'
    adapter = CostlyAdapters(lambda _: 14)
    conn, budget, runner = reopen(path, monkeypatch, adapter, cap=20)
    budget.tokens, budget.updated = 40, 0
    runner._call(rc.LIVE, {'route': [{'entity': 'x'}]}, 0, kind='route')
    runner._call(rc.LIVE, {'items': ['x']}, 0)
    conn.close()
    conn, budget, runner = reopen(path, monkeypatch, adapter)
    try:
        assert runner._min_cost == {'route': 5, 'evaluate': 14}
        other = inc.ChangeRunner(Emitter('b', ['unused'], 60, 'owner', change_driven=True),
                                 conn, Sink(), request_budget=budget, call_requests=13)
        assert other._min_cost == {} and other._measured_cost == {}
    finally:
        conn.close()


def test_restart_preserves_inferred_floor_without_claiming_measurement(tmp_path, monkeypatch):
    path = tmp_path / 'emitter.db'
    adapter = CostlyAdapters(lambda _: 14, transient=1)
    conn, budget, runner = reopen(path, monkeypatch, adapter)
    due(conn, 'x')
    budget.tokens, budget.updated = 40, 0
    runner.tick(0)
    conn.close()
    conn, budget, runner = reopen(path, monkeypatch, adapter)
    try:
        assert runner._min_cost['evaluate'] == 14
        assert 'evaluate' not in runner._measured_cost
        runner.tick(1)
        assert runner.runs['ok'] == 1
    finally:
        conn.close()
