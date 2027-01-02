import io
import json
import queue
import sqlite3
import threading
import time
from types import SimpleNamespace

import pytest

from change_stream import ChangeStream, FRAME_BYTES, frames
from emitter import ProtocolError


def frame(cursor=11, page=None):
    page = page or {'records': [], 'next_tx': cursor, 'watermark_tx': cursor}
    return f'event: quipu.changes\nid: {cursor}\ndata: {json.dumps(page)}\n\n'.encode()


def test_heartbeats_and_transaction_ids():
    expected = [(11, {'records': [], 'next_tx': 11, 'watermark_tx': 11})]
    assert list(frames(io.BytesIO(b': keepalive\n\n'+frame()))) == expected


@pytest.mark.parametrize('raw', [frame()[:-1], frame().replace(b'id: 11',b'id: -1'),
    frame().replace(b'id: 11',b'id: 9223372036854775808'),
    frame().replace(b'quipu.changes',b'quipu.error'),
    frame().replace(b'id: 11',b'id: 11\nid: 12'), b'data: '+b'x'*FRAME_BYTES+b'\n\n'])
def test_invalid_or_partial_frame_refuses(raw):
    with pytest.raises((ProtocolError, ValueError)):
        list(frames(io.BytesIO(raw)))


def test_delivery_failure_reconnects_from_applied_cursor_only():
    stream = object.__new__(ChangeStream)
    stream.cursor = 10
    stream.received = 0
    stream.logged_first_commit = False
    stream.wakeup = threading.Event()
    stream.pending = queue.Queue(maxsize=1)
    done = threading.Event()
    stream.pending.put((11, {'next_tx': 11}, done))
    def refuse(*args, **kwargs):
        raise RuntimeError('commit refused')
    feed = SimpleNamespace(accept_page=refuse, errors=0)
    stream.pump(feed)
    assert stream.cursor == 10 and done.is_set() and feed.errors == 1
    assert stream.received == 1
    done = threading.Event()
    stream.pending.put((11, {'next_tx': 11}, done))
    applied = []
    feed.accept_page = lambda page, since, stream_id: applied.append((since,stream_id))
    stream.pump(feed)
    assert applied == [(10,11)] and stream.cursor == 11 and done.is_set()
    assert stream.received == 2


def test_stream_reactor_idle_never_polls_change_feed(tmp_path):
    from chaski import Reactor
    q = SimpleNamespace()
    reactor = Reactor(q, [], tmp_path / 'cursor.json', 60)
    def forbidden():
        raise AssertionError('idle stream must not poll graph metadata')
    reactor.change_feed = SimpleNamespace(poll=forbidden, ready=True, take_dirty=lambda: set())
    pumped = []
    reactor.change_stream = SimpleNamespace(pump=lambda feed: pumped.append(feed))
    for now in range(60, 7201, 60):
        reactor.tick(now)
    assert len(pumped) == 120


@pytest.mark.parametrize('cursor', [0, 629277])
def test_stream_start_resumes_existing_custody_without_poll(tmp_path, monkeypatch, cursor):
    import chaski
    import change_stream
    conn = sqlite3.connect(':memory:')
    conn.execute('CREATE TABLE change_cursor(id INTEGER PRIMARY KEY, tx INTEGER)')
    conn.execute('INSERT INTO change_cursor VALUES(1,?)', (cursor,))
    conn.commit()
    from incremental import bind_stream_source
    bind_stream_source(conn, {'store_id': 'fixture', 'log_epoch': 'one'}, cursor)
    feed = SimpleNamespace(conn=conn, cursor_tx=-1, ready=False,
                           poll=lambda: pytest.fail('startup must not GET /changes'))
    opened = []
    monkeypatch.setattr(change_stream, 'ChangeStream',
                        lambda quipu, tx: opened.append(tx) or object())
    monkeypatch.setattr(chaski, 'serve_metrics', lambda *args: None)
    def stop(now):
        raise KeyboardInterrupt
    reactor = SimpleNamespace(change_feed=feed, quipu=object(), event_poll_s=60, tick=stop)
    with pytest.raises(KeyboardInterrupt):
        chaski._serve_consumer(SimpleNamespace(once=False, changes_stream=True, metrics_port=0), reactor, [])
    assert opened == [cursor] and feed.ready and feed.cursor_tx == cursor
    assert conn.execute('SELECT tx FROM change_cursor').fetchall() == [(cursor,)]
    conn.close()


def test_stream_start_without_custody_refuses_without_tail_reset(monkeypatch):
    import chaski
    conn = sqlite3.connect(':memory:')
    conn.execute('CREATE TABLE change_cursor(id INTEGER PRIMARY KEY, tx INTEGER)')
    feed = SimpleNamespace(conn=conn, poll=lambda: pytest.fail('no implicit tail bootstrap'))
    reactor = SimpleNamespace(change_feed=feed, quipu=object(), event_poll_s=60)
    with pytest.raises(RuntimeError, match='explicitly bootstrapped durable cursor'):
        chaski._serve_consumer(SimpleNamespace(once=False, changes_stream=True), reactor, [])
    assert conn.execute('SELECT tx FROM change_cursor').fetchall() == []
    conn.close()


@pytest.mark.parametrize('flag, expected', [(None, True), ('--changes-stream', True),
                                         ('--no-changes-stream', False)])
def test_cli_stream_default_and_explicit_poll_rollback(tmp_path, monkeypatch, flag, expected):
    import chaski
    seen = []
    monkeypatch.setattr(chaski, 'run_consumer', lambda args: seen.append(args.changes_stream) or 0)
    args = ['--quipu', 'http://example.invalid', '--rules', str(tmp_path / 'rules.yaml'),
            '--state', str(tmp_path / 'cursor.json')]
    if flag:
        args.append(flag)
    assert chaski.main(args) == 0
    assert seen == [expected]


def queued_stream(count):
    stream = object.__new__(ChangeStream)
    stream.cursor = 0
    stream.received = 0
    stream.logged_first_commit = False
    stream.pending = queue.Queue(maxsize=1)
    stream.wakeup = threading.Event()
    halt = threading.Event()
    def produce():
        for cursor in range(1, count + 1):
            if halt.is_set():
                return
            done = threading.Event()
            stream.pending.put((cursor, {'next_tx': cursor}, done))
            stream.wakeup.set()
            while not done.wait(.01):
                if halt.is_set():
                    return
    thread = threading.Thread(target=produce)
    thread.start()
    assert stream.wakeup.wait(1)
    def close():
        halt.set()
        try:
            stream.pending.get_nowait()[2].set()
        except queue.Empty:
            pass
        thread.join(1)
        assert not thread.is_alive()
    return stream, close


def test_burst_page_budget_yields_and_wait_wakes_for_remainder():
    stream, close = queued_stream(13)
    applied = []
    feed = SimpleNamespace(accept_page=lambda page, since, stream_id: applied.append(stream_id), errors=0)
    try:
        assert stream.pump(feed, max_pages=3, budget_s=1) == 3
        assert stream.cursor == 3 and applied == [1, 2, 3]
        assert stream.wait(1)
        assert stream.pump(feed, max_pages=10, budget_s=1) == 10
        assert stream.cursor == 13 and applied == list(range(1, 14))
        assert stream.pending.maxsize == 1
    finally:
        close()


def test_burst_time_budget_yields_between_commits(monkeypatch):
    import change_stream
    stream, close = queued_stream(13)
    clock = iter([0.0, 0.0, 0.06])
    monkeypatch.setattr(change_stream.time, 'monotonic', lambda: next(clock))
    feed = SimpleNamespace(accept_page=lambda *a, **kw: None, errors=0)
    try:
        assert stream.pump(feed, max_pages=64, budget_s=.05) == 1
        assert stream.cursor == 1
    finally:
        close()


def test_delivery_ready_wakes_without_a_five_second_wait():
    stream = object.__new__(ChangeStream)
    stream.wakeup = threading.Event()
    stream.pending = queue.Queue(maxsize=1)
    stream.pending.put((11, {}, threading.Event()))
    stream.wakeup.set()
    assert stream.wait(5)


def refusal(tx):
    return f'event: quipu.changes.tx_too_large\ndata: {json.dumps({"source_tx": tx, "reason": "x"})}\n\n'.encode()


@pytest.mark.parametrize('tx', [0, -1, True, '12', None])
def test_a_malformed_refusal_is_an_ordinary_protocol_error(tx):
    with pytest.raises(ProtocolError):
        list(frames(io.BytesIO(refusal(tx))))


class Response(io.BytesIO):
    headers = SimpleNamespace(get_content_type=lambda: 'text/event-stream')


def reader(monkeypatch, cursor, answers):
    """A real reader thread over canned answers; the last answer repeats."""
    import change_stream
    opened = []
    def urlopen(req, timeout):
        opened.append(req.full_url)
        return Response(answers[min(len(opened), len(answers)) - 1])
    monkeypatch.setattr(change_stream.urllib.request, 'urlopen', urlopen)
    return ChangeStream(SimpleNamespace(base='http://example.invalid'), cursor), opened


def test_an_oversized_record_stops_the_stream_once_and_keeps_the_cursor(monkeypatch, caplog):
    stream, opened = reader(monkeypatch, 10, [frame(11) + refusal(12)])
    applied = []
    feed = SimpleNamespace(accept_page=lambda page, since, stream_id: applied.append(stream_id), errors=0)
    assert stream.wait(5)
    stream.pump(feed, budget_s=2)
    stream.thread.join(5)
    assert not stream.thread.is_alive()            # ended by itself: no reconnect loop
    assert len(opened) == 1 and stream.errors == 1
    assert applied == [11] and stream.cursor == 11  # the good transaction landed, 12 did not
    assert stream.refused_tx == 12
    said = [r.getMessage() for r in caplog.records if 'STOPPED' in r.getMessage()]
    assert len(said) == 1 and 'tx=12' in said[0] and '--no-changes-stream' in said[0]


def test_a_refusal_behind_the_cursor_is_retried_not_final(monkeypatch):
    stream, opened = reader(monkeypatch, 10, [refusal(10), refusal(12)])
    stream.thread.join(10)
    assert not stream.thread.is_alive()
    assert len(opened) == 2 and stream.refused_tx == 12


@pytest.mark.parametrize('refused,known', [(None, 1), (12, 0)])
def test_a_stopped_stream_never_reports_its_last_lag(tmp_path, refused, known):
    from chaski import Reactor
    from incremental import ChangeFeed
    reactor = Reactor(SimpleNamespace(), [], tmp_path / 'cursor.json', 60)
    feed = ChangeFeed(None, [], conn=sqlite3.connect(':memory:'))
    feed.lag, feed.cursor_tx = 0, 11
    feed.note_head(11, time.time())
    reactor.change_feed = feed
    reactor.change_stream = SimpleNamespace(errors=0, received=1, refused_tx=refused)
    text = reactor.metrics()
    assert f'chaski_changes_lag_known {known}' in text
    assert ('\nchaski_changes_lag_transactions 0' in text) is bool(known)
    assert f'\nchaski_events_lag {0 if known else -1}\n' in text
    assert f'\nchaski_changes_stream_refused_transaction {refused or 0}\n' in text


def test_the_documented_recovery_passes_the_record_by_polling():
    from incremental import ChangeFeed
    conn = sqlite3.connect(':memory:')
    conn.executescript('CREATE TABLE change_cursor(id INTEGER PRIMARY KEY, tx INTEGER);'
                       'INSERT INTO change_cursor VALUES(1,11);'
                       'CREATE TABLE change_inbox(emitter,tx,seq,payload,PRIMARY KEY(emitter,tx,seq));')
    big = {'tx': 12, 'sequence': 0, 'op': 'assert', 'graph': 'g', 'entity': 'e', 'attribute': 'a',
           'value': 'x' * (FRAME_BYTES + 1)}
    quipu = SimpleNamespace(_request=lambda method, path: {'records': [big], 'next_tx': 12, 'watermark_tx': 12})
    runner = SimpleNamespace(accepts=lambda r: True, emitter=SimpleNamespace(label='x'))
    feed = ChangeFeed(quipu, [runner], conn=conn)
    feed.poll()
    assert feed.errors == 0 and feed.cursor_tx == 12
    assert len(conn.execute('SELECT payload FROM change_inbox').fetchone()[0]) > FRAME_BYTES
