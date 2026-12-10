"""Pinned lateness policy prevents fresh stale rows; Shuttle still admits work."""
from dataclasses import asdict, replace
import json

import pytest

from async_scheduled_sink import AsyncScheduledSink, DeliveryPending
from emitter import BASE_BACKOFF_S, Emitter, connect, deliver_pending, observe
from scheduled_event_sink import ScheduledEventSink
from scheduled_projection import MAX_TIME
from scheduled_receiver import run_id
from slot_receiver import SlotLedger
from test_async_scheduled_sink import binding, drain_worker
from test_scheduled_catalogue_adapter import setup as adapter_fixture
from test_scheduled_projection import catalogue as fixed_catalogue, projection as fixed_fixture
from test_single_occurrence_projection import catalogue as single_catalogue, projection as single
from test_weekly_projection import catalogue as weekly_catalogue, ts, weekly as weekly_fixture


def cases():
    fixed = fixed_fixture.__wrapped__()
    weekly = weekly_fixture.__wrapped__()
    return [(fixed, fixed_catalogue, 1800, 2400),
            (weekly, weekly_catalogue, weekly.anchor_s, ts('2026-11-02T14:17:00+00:00')),
            (single(), single_catalogue, 600, None)]


@pytest.mark.parametrize('p,catalogue,slot,following', cases())
def test_inclusive_cutoff_preserves_next_deadline_and_original_identity(p, catalogue, slot, following):
    bounded = replace(p, max_lateness_s=90)
    for now in (slot, slot + 90):
        out = bounded.evaluate(catalogue(p), now)
        assert out['records'][0]['event_id'] == run_id(p.scope, slot)
    for now in (slot + 90.001, slot + 100):
        out = bounded.evaluate(catalogue(p), now)
        assert out['records'] == [dict(item=p.scope.job, owner=p.owner, verdict='BLOCKED')]
        assert out['next_checks'] == {p.scope.job: following}
    assert p.evaluate(catalogue(p), slot + 100)['records'][0]['event_id'] == run_id(p.scope, slot)
    zero = replace(p, max_lateness_s=0)
    assert zero.evaluate(catalogue(p), slot)['records'][0]['verdict'] == 'UNBLOCKED'
    assert zero.evaluate(catalogue(p), slot + .001)['records'][0]['verdict'] == 'BLOCKED'
    # The graph never chooses local lateness policy; missing or changed data
    # remains UNKNOWN even when the local cutoff would suppress this slot.
    for mutate in (lambda d: d.update(jobs=[]),
                   lambda d: d['jobs'][0].update(max_lateness_s=90),
                   lambda d: d['jobs'][0].update(revision='foreign')):
        data = catalogue(p)
        mutate(data)
        with pytest.raises(ValueError):
            bounded.evaluate(data, slot + 100)


@pytest.mark.parametrize('p,catalogue,slot,following', cases())
@pytest.mark.parametrize('value', [True, -1, 1.5, '90', float('nan'), float('inf'), MAX_TIME + 1])
def test_lateness_pin_requires_bounded_nonnegative_integer(p, catalogue, slot, following, value):
    with pytest.raises(ValueError, match='max_lateness_s'):
        replace(p, max_lateness_s=value)


@pytest.mark.parametrize('version', [1, 2, 3])
@pytest.mark.parametrize('pin', [None, 90])
def test_actual_adapter_accepts_optional_policy_in_every_schedule_version(tmp_path, version, pin):
    original, config, _, report, _, _, run = adapter_fixture.__wrapped__(tmp_path)
    p, catalogue, slot, following = cases()[version - 1]
    # Reader fixture has an exact graph/job argv; keep those pinned identities.
    p = replace(p, scope=original.scope, graph=original.graph)
    projection = asdict(p)
    projection.pop('max_lateness_s')
    if pin is not None:
        projection['max_lateness_s'] = pin
    config.update(version=version, projection=projection)
    report.write_text(json.dumps(catalogue(p)))
    result = run(dict(now=slot + 100, items=[p.scope.job], changes=[]))
    assert result.returncode == 0, result.stderr
    out = json.loads(result.stdout)
    assert out['records'][0]['verdict'] == ('UNBLOCKED' if pin is None else 'BLOCKED')
    assert out['next_checks'] == {p.scope.job: following}


@pytest.mark.parametrize('limit,stale_rows', [(None, 2), (90, 0)])
def test_restart_pipeline_does_not_starve_next_on_time_slot_with_pin(tmp_path, limit, stale_rows):
    p = replace(fixed_fixture.__wrapped__(), anchor_s=0, interval_s=3600,
                effective_at=0, max_lateness_s=limit)
    conn = connect(tmp_path / 'outbox.sqlite')
    clock, calls = [36389], []

    class Port:
        def admit(self, scope, slot):
            if clock[0] - slot > 90:
                raise ConnectionError('fixture Shuttle lateness refusal')

        def started(self, run, scope):
            pass

        def finished(self, run, scope, outcome):
            pass

        def publish(self, run, scope, outcome):
            pass

    def execute(slot):
        calls.append(slot)
        return {'outcome': 'succeeded', 'exit_code': 0}

    receiver = AsyncScheduledSink(SlotLedger(tmp_path / 'slots.sqlite'), p.scope,
                                  lambda slot: Port(), execute, workers=1, capacity=2,
                                  delivery_ttl_s=7200, clock=lambda: clock[0])
    sink = ScheduledEventSink(receiver, 'schedule', p.owner, delivery_ttl_s=7200)
    emitter = Emitter('schedule', ['unused'], 60, p.owner, event='scheduled', baseline_emits=True)

    def observe_at(now):
        out = p.evaluate(fixed_catalogue(p), now)
        observe(conn, emitter, out['records'], now, scope=set(out['scope']))
        return out

    try:
        # Fresh rows created on restart evade creation-time TTL despite their
        # signed slots already exceeding the receiver's 90-second admission.
        assert observe_at(34106)['next_checks'][p.scope.job] == 36000
        assert observe_at(36389)['next_checks'][p.scope.job] == 39600
        assert conn.execute('SELECT COUNT(*) FROM outbox').fetchone()[0] == stale_rows
        assert deliver_pending(conn, sink, clock[0], 'schedule') == (0, stale_rows)
        drain_worker(receiver)
        assert len(receiver._pending) == stale_rows
        clock[0] = 39600
        if limit is None:
            with pytest.raises(DeliveryPending, match='capacity'):
                receiver.deliver(binding(p.scope, 39600))
            assert calls == []
        else:
            observe_at(clock[0])
            assert deliver_pending(conn, sink, clock[0], 'schedule') == (0, 1)
            drain_worker(receiver)
            clock[0] += BASE_BACKOFF_S
            assert deliver_pending(conn, sink, clock[0], 'schedule') == (1, 0)
            assert calls == [39600]
            assert conn.execute('SELECT delivered_at FROM outbox').fetchall() == [(clock[0],)]
    finally:
        sink.close()
        conn.close()
