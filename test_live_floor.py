"""Change emitters keep an admission floor while reconcile drains.

Observed: after a restart into DRAINING, every emitter refusal was "priority",
none was "tokens", and no emitter succeeded for hours. Mechanism, reproduced
below with the real budget, runners and reconciler: FEED reads (1 token each)
arrive about as fast as the bucket refills. Whenever the bucket dips below one
token FEED is refused, re-stamps its demand, and holds every lower class. The
per-emitter starvation guard skips that wait, but starved emitters queue FIFO
behind each other's turns while FEED keeps taking every refill, so each turn
waits far longer than its own reservation needs. Five emitters each got one
grant per ~50 minutes, refused "priority" almost every time.

The floor: a starved change emitter's turn also defers FEED/SINK until its one
minimal call is reserved, within a bounded share of the unchanged rate.
"""
import pytest

import incremental as inc
import reconcile as rc
from emitter import Emitter, connect
from test_reconcile import Adapters, Sink, run_until

RATE, BURST = 0.25, 40
LABELS = ("a", "b", "c", "d", "e")
FLOOR_S = 900.0   # every live emitter is granted within any 15-minute stretch


class Recording(rc.RequestBudget):
    """Records every grant so the window bound is checked on what was granted."""

    def __init__(self, *a, **kw):
        super().__init__(*a, **kw)
        self.grants = []

    def reserve(self, cls, k, now, starved=False, **kw):
        reason = super().reserve(cls, k, now, starved, **kw)
        if reason is None:
            self.grants.append((now, k, cls))
        return reason


def draining(tmp_path, monkeypatch):
    conn = connect(tmp_path / "emitter.db")
    conn.execute("PRAGMA synchronous=OFF")   # simulated time, disposable commits
    adapters = Adapters({label: {f"{label}{i}" for i in range(60)} for label in LABELS}, page=60)
    monkeypatch.setattr(inc, "call", adapters)
    budget = Recording(conn, RATE, BURST, max_window_rate=0.3)
    runners = [inc.ChangeRunner(Emitter(label, ["unused"], 86400, "owner", change_driven=True), conn,
                                Sink(), request_budget=budget, call_requests=40) for label in LABELS]
    conn.execute("INSERT OR REPLACE INTO change_cursor VALUES (1,100)")
    conn.commit()
    feed = type("Feed", (), {"lag": -1, "cursor_tx": -1})()
    recon = rc.Reconciler(conn, feed, runners, budget, page_requests=40, head=lambda: 10_000)
    budget.tokens = float(BURST)
    now = run_until(recon, 0.0, "draining", step=5.0)
    assert recon.state == "draining" and recon.remaining() == len(LABELS) * 60
    budget.grants.clear()
    return conn, budget, runners, recon, adapters, now


def drive(conn, budget, runners, recon, start, seconds, feed_every, *, scheduled=False):
    """FEED reads every `feed_every` s (1 token each), runners every 5 s, reconciler every 60 s."""
    ok_at = {r.emitter.label: [start] for r in runners}
    wakeups = {r.emitter.label: start for r in runners}
    feed_granted = 0
    for t in range(int(start), int(start + seconds)):
        if t % feed_every == 0:
            feed_granted += budget.try_reserve(rc.FEED, 1, float(t))
        if t % 60 == 0:
            recon.step(float(t))
            if scheduled:
                wakeups.update(dict.fromkeys(recon.take_dirty(), t))
        for r in runners:
            due = t >= wakeups[r.emitter.label] if scheduled else t % 5 == 0
            if due:
                before = r.runs["ok"]
                r.tick(float(t))
                if scheduled:
                    wakeups[r.emitter.label] = r.next_wakeup(float(t))
                if r.runs["ok"] > before:
                    ok_at[r.emitter.label].append(t)
    for label in ok_at:
        ok_at[label].append(start + seconds)
    return ok_at, feed_granted


@pytest.mark.parametrize("feed_every", [4, 3])   # FEED at, and above, the refill rate
def test_every_change_emitter_is_granted_within_15_minutes_while_draining(tmp_path, monkeypatch, feed_every):
    conn, budget, runners, recon, adapters, start = draining(tmp_path, monkeypatch)
    calls = len(adapters.calls)
    seconds = 7200
    ok_at, feed_granted = drive(conn, budget, runners, recon, start, seconds, feed_every)
    # The livelock's signature is present: lower classes are refused for priority.
    assert sum(r.not_admitted.get("priority", 0) for r in runners) > 0
    for label, times in ok_at.items():
        gaps = [b - a for a, b in zip(times, times[1:])]
        assert len(times) > 2 and max(gaps) <= FLOOR_S, (label, gaps)
    # Same budget: the worst 15-minute window of actual requests (FEED reads plus
    # each adapter call's reported cost; unused reservations are refunded) stays
    # within rate*900 + burst ...
    grants = budget.grants
    requests = [(t, k) for t, k, cls in grants if cls == rc.FEED]
    requests += [(req["now"], adapters.cost) for _, req in adapters.calls[calls:]]
    worst = max(sum(k for t, k in requests if s <= t < s + rc.WINDOW_S)
                for s in range(int(start), int(start + seconds - rc.WINDOW_S), 5))
    assert worst <= RATE * rc.WINDOW_S + BURST
    # ... and FEED still gets most of what it asks for: the floor is a bounded share.
    asked = seconds // feed_every
    floor_tokens = sum(k for _, k, cls in grants if cls != rc.FEED)
    assert floor_tokens <= rc.FLOOR_SHARE * RATE * seconds + BURST
    assert feed_granted >= 0.4 * min(asked, RATE * seconds)


def test_floor_turn_defers_feed_but_spare_capacity_still_flows(tmp_path):
    budget = rc.RequestBudget(connect(tmp_path / "e.db"), 1, 10)
    holder = ("a", "evaluate")
    assert budget.reserve(rc.LIVE, 7, 0, starved=True, caller=holder, floor=True) == "tokens"
    assert budget.reserve(rc.FEED, 1, 5) == "priority"        # 5 tokens: the floor turn needs 7
    assert budget.reserve(rc.FEED, 1, 8) is None               # 8 >= 7 + 1: spare capacity flows
    assert budget.reserve(rc.LIVE, 7, 15, starved=True, caller=holder, floor=True) is None
    assert budget.reserve(rc.FEED, 1, 16) is None              # turn granted: FEED is first again
    assert budget.floor_grants_total == 1


def test_floor_turn_expires_when_its_holder_stops_asking(tmp_path):
    budget = rc.RequestBudget(connect(tmp_path / "e.db"), 1, 10)
    assert budget.reserve(rc.LIVE, 7, 0, starved=True, caller=("a", "evaluate"), floor=True) == "tokens"
    assert budget.reserve(rc.FEED, 1, 1) == "priority"
    assert budget.reserve(rc.FEED, 1, budget.demand_ttl) is None


def test_floor_share_is_bounded_then_feed_keeps_strict_priority(tmp_path):
    budget = rc.RequestBudget(connect(tmp_path / "e.db"), 1, 10)
    share = rc.FLOOR_SHARE * budget.rate * rc.WINDOW_S
    budget._floor_window.append((0.0, int(share)))            # the share is already spent
    assert budget.reserve(rc.LIVE, 7, 0, starved=True, caller=("a", "evaluate"), floor=True) == "tokens"
    assert budget.reserve(rc.FEED, 1, 1) is None               # FEED is no longer deferred
    assert budget.reserve(rc.FEED, 1, rc.WINDOW_S + 1) is None
    budget.tokens = 0.0
    assert budget.reserve(rc.LIVE, 7, rc.WINDOW_S + 2, starved=True, caller=("a", "evaluate"),
                          floor=True) == "tokens"
    assert budget.reserve(rc.FEED, 1, rc.WINDOW_S + 3) == "priority"   # the window moved on


def test_reconciler_discover_turn_does_not_defer_feed(tmp_path):
    budget = rc.RequestBudget(connect(tmp_path / "e.db"), 1, 10)
    assert budget.reserve(rc.RECONCILE, 7, 0, starved=True, caller=("", "discover")) == "tokens"
    assert budget.reserve(rc.FEED, 1, 1) is None


def test_floor_metrics_are_exported(tmp_path):
    budget = rc.RequestBudget(connect(tmp_path / "e.db"), 1, 10)
    assert budget.reserve(rc.LIVE, 7, 0, starved=True, caller=("a", "evaluate"), floor=True) == "tokens"
    assert budget.reserve(rc.FEED, 1, 1) == "priority"
    text = "\n".join(budget.metrics(lambda s: s))
    assert "chaski_budget_floor_grants_total 0" in text
    assert "chaski_budget_floor_deferred_total 1" in text


def test_floor_turn_behind_a_discover_turn_does_not_defer_feed(tmp_path):
    # A starved discover turn (not a floor turn) is the oldest; an emitter's floor
    # turn queues behind it and cannot be granted first, so FEED must not be held.
    budget = rc.RequestBudget(connect(tmp_path / "e.db"), 1, 40)
    assert budget.reserve(rc.RECONCILE, 30, 0, starved=True, caller=("", "discover")) == "tokens"
    # The floor turn queues behind the discover turn.
    assert budget.reserve(rc.LIVE, 1, 0, starved=True, caller=("a", "evaluate"), floor=True) == "priority"
    assert budget.reserve(rc.FEED, 20, 20) is None
    assert budget.floor_deferred_total == 0


def test_floor_turn_defers_feed_once_it_is_the_oldest_turn(tmp_path):
    budget = rc.RequestBudget(connect(tmp_path / "e.db"), 1, 40)
    assert budget.reserve(rc.RECONCILE, 30, 0, starved=True, caller=("", "discover")) == "tokens"
    assert budget.reserve(rc.LIVE, 7, 0, starved=True, caller=("a", "evaluate"), floor=True) == "priority"
    assert budget.reserve(rc.RECONCILE, 30, 30, starved=True, caller=("", "discover")) is None
    assert budget.reserve(rc.FEED, 1, 31) == "priority"        # 1 token: the floor turn needs 7
    assert budget.floor_deferred_total == 1
    assert budget.reserve(rc.LIVE, 7, 37, starved=True, caller=("a", "evaluate"), floor=True) is None
    assert list(budget._floor_window) == [(37, 7)]             # the deferral-backed grant is counted


def test_floor_share_counts_the_pending_reservation(tmp_path):
    budget = rc.RequestBudget(connect(tmp_path / "e.db"), 1, 10)
    share = int(rc.FLOOR_SHARE * budget.rate * rc.WINDOW_S)
    budget._floor_window.append((0.0, share - 3))             # 3 tokens of share left
    assert budget.reserve(rc.LIVE, 7, 0, starved=True, caller=("a", "evaluate"), floor=True) == "tokens"
    assert budget.reserve(rc.FEED, 1, 1) is None               # 7 would overshoot: no deferral
    budget._floor_window[0] = (0.0, share - 7)                 # exactly 7 left: still deferred
    assert budget.reserve(rc.FEED, 1, 2) == "priority"


def test_resumed_drain_with_pending_discovery_and_live_work(tmp_path, monkeypatch):
    conn, _, runners, recon, adapters, start = draining(tmp_path, monkeypatch)
    # One emitter needs a fresh page while the other four have live deadlines.
    conn.execute("DELETE FROM adapter_deadlines WHERE emitter='e'")
    conn.execute("UPDATE reconcile_cycle SET phase='discovering' WHERE emitter='e'")
    conn.execute("UPDATE adapter_deadlines SET priority=0 WHERE item=emitter || '0'")
    conn.commit()
    budget = Recording(conn, RATE, BURST, max_window_rate=0.3)
    for runner in runners:
        runner.request_budget = budget
    recon = rc.Reconciler(conn, recon.feed, runners, budget, page_requests=40)
    start = 60 * (int(start // 60) + 1)
    assert 'chaski_reconcile_cycle_phase{emitter="a",phase="draining"} 1' in recon.metrics(str)
    assert 'chaski_reconcile_cycle_phase{emitter="e",phase="discovering"} 1' in recon.metrics(str)
    budget.demand[rc.FEED] = start
    times, feed = drive(conn, budget, runners, recon, start, 3600, 3, scheduled=True)
    for label in LABELS:
        gaps = [b - a for a, b in zip(times[label], times[label][1:])]
        assert max(gaps) <= rc.STARVATION_S, (label, gaps)
    assert recon.discover_last_success["e"] <= start + rc.STARVATION_S
    # Four live promotions leave 296 reconcile deadlines including the new page.
    assert 296 - recon.remaining() >= 43
    assert feed > 0
    assert budget.tokens >= 0


def test_eta_tracks_observed_net_drain(tmp_path, monkeypatch):
    conn, _, _, recon, _, start = draining(tmp_path, monkeypatch)
    recon.step(start)
    assert "chaski_reconcile_eta_seconds NaN" in recon.metrics(str, 40)
    conn.execute("DELETE FROM adapter_deadlines WHERE emitter='a'")
    conn.commit()
    recon.step(start + 600)
    assert "chaski_reconcile_eta_seconds 2400" in recon.metrics(str, 40)
    recon.step(start + 1800)
    assert "chaski_reconcile_eta_seconds +Inf" in recon.metrics(str, 40)
