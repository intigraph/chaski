"""Delivery telemetry never substitutes for a durable cursor or reads on scrape."""
import queue
import sqlite3
import threading
import time
from types import SimpleNamespace

import pytest

import reconcile
from change_stream import ChangeStream
from chaski import GraphDefinitions, Reactor
from incremental import ChangeFeed, SCHEMA, bind_stream_source


def feed_at(cursor=10):
    conn = sqlite3.connect(':memory:', isolation_level=None)
    conn.executescript(SCHEMA)
    conn.execute('INSERT INTO change_cursor VALUES (1,?)', (cursor,))
    bind_stream_source(conn, {'store_id': 'fixture', 'log_epoch': 'one'}, cursor)
    runner = SimpleNamespace(conn=conn, accepts=lambda record: False)
    return ChangeFeed(SimpleNamespace(), [runner])


def page(cursor=11):
    return {'records': [{'tx': cursor, 'sequence': 0, 'op': 'assert'}],
            'next_tx': cursor, 'watermark_tx': cursor,
            'source': {'store_id': 'fixture', 'log_epoch': 'one'}}


def stream_at(cursor=10):
    stream = object.__new__(ChangeStream)
    stream.cursor = cursor
    stream.errors = 0
    stream.received = 0
    stream.logged_first_commit = False
    stream.pending = queue.Queue(maxsize=1)
    stream.wakeup = threading.Event()
    return stream


def test_receipt_is_not_commit_and_first_path_log_is_bounded(caplog):
    feed, stream = feed_at(), stream_at()
    try:
        with caplog.at_level('INFO', logger='chaski.changes.stream'):
            for cursor in (11, 12):
                stream.pending.put((cursor, page(cursor), threading.Event()))
                assert stream.pump(feed) == 1
        assert stream.received == 2 and feed.cursor_tx == stream.cursor == 12
        assert feed.conn.execute('SELECT tx FROM change_cursor').fetchone() == (12,)
        assert feed.poll_events_received == 0
        assert [r.message for r in caplog.records] == ['stream path committed tx=11']
        # Replayed delivery counts as received, but never advances the DB cursor.
        stream.pending.put((12, page(12), threading.Event()))
        assert stream.pump(feed) == 0
        assert stream.received == 3 and feed.cursor_tx == stream.cursor == 12
        assert feed.errors == 1
    finally:
        feed.conn.close()


def test_transaction_failure_does_not_publish_new_cursor():
    feed = feed_at()
    try:
        feed.accept_page(page(), 10, stream_id=11)
        feed.conn.execute("CREATE TRIGGER refuse_cursor BEFORE INSERT ON change_cursor "
                          "BEGIN SELECT RAISE(ABORT,'fixture refusal'); END")
        with pytest.raises(sqlite3.IntegrityError):
            feed.accept_page(page(12), 11, stream_id=12)
        assert feed.cursor_tx == 11
        assert feed.conn.execute('SELECT tx FROM change_cursor').fetchone() == (11,)
    finally:
        feed.conn.close()


def test_poll_and_stream_counters_are_independent(tmp_path):
    feed = feed_at()
    try:
        feed.quipu._request = lambda *args: page()
        feed.poll()
        assert feed.cursor_tx == 11 and feed.poll_events_received == 1
        reactor = Reactor(SimpleNamespace(), [], tmp_path / 'state', 60)
        reactor.change_feed = feed
        stream = stream_at(11)
        reactor.change_stream = stream
        stream.pending.put((12, page(12), threading.Event()))
        stream.pump(feed)
        # Scrapes read scalar snapshots, even if SQLite is unavailable.
        feed.conn.close()
        before = (feed.cursor_tx, feed.poll_events_received, stream.received)
        for _ in range(3):
            metrics = reactor.metrics()
            assert 'chaski_changes_cursor_offset 12\n' in metrics
            assert 'chaski_changes_poll_fallback_events_total 1\n' in metrics
            assert 'chaski_changes_stream_events_received_total 1\n' in metrics
        assert before == (feed.cursor_tx, feed.poll_events_received, stream.received)
    finally:
        feed.conn.close()


def test_cursor_unknown_before_first_commit_and_no_stream_series(tmp_path):
    feed = feed_at()
    try:
        reactor = Reactor(SimpleNamespace(), [], tmp_path / 'state', 60)
        reactor.change_feed = feed
        metrics = reactor.metrics()
        assert 'chaski_changes_cursor_offset -1\n' in metrics
        assert 'chaski_changes_stream_events_received_total' not in metrics
    finally:
        feed.conn.close()


def test_change_lag_is_never_the_minus_one_sentinel(tmp_path, monkeypatch):
    monkeypatch.setattr(time, 'time', lambda: 1_795_616_820.0)
    # aegis-ssvr B: a paused consumer reported lag -1 while 113k transactions behind.
    feed = feed_at()
    try:
        reactor = Reactor(SimpleNamespace(), [], tmp_path / 'state', 60)
        reactor.change_feed = feed
        metrics = reactor.metrics()
        assert 'chaski_changes_lag_transactions -1' not in metrics
        assert '\nchaski_changes_lag_transactions ' not in metrics
        assert 'chaski_changes_lag_known 0\n' in metrics
        feed.cursor_tx = 1_333_398
        feed.note_head(1_447_035, 1_795_616_815.0)
        metrics = reactor.metrics()
        assert 'chaski_changes_lag_transactions 113637\n' in metrics
        assert 'chaski_changes_lag_known 1\n' in metrics
        assert 'chaski_changes_head_observed_timestamp_seconds 1795616815\n' in metrics
    finally:
        feed.conn.close()


# A stream that delivers nothing carries no watermark. These drive the real feed and
# the real tick, waking only when wait_timeout says so, as the serve loop does.
HEAD, CURSOR = 1_447_035, 1_333_398
SOURCE = {'store_id': 'fixture', 'log_epoch': 'one'}
START = 1_795_616_000.0


class HeadQuipu:
    """Answers the tail request only. `head` may be an exception; `source` a stranger."""

    def __init__(self, clock, head=HEAD):
        self.clock, self.head, self.source, self.reads = clock, head, SOURCE, []

    def _request(self, method, path, body=None):
        assert (method, path.split('&')[0]) == ('GET', '/changes?since=9223372036854775807')
        self.reads.append(self.clock[0])
        if isinstance(self.head, Exception):
            raise self.head
        return {'records': [], 'next_tx': 9223372036854775807, 'watermark_tx': self.head,
                'source': self.source}


class Idle:
    def __init__(self, tmp_path, monkeypatch, definitions, cursor=CURSOR):
        self.clock = [START]
        monkeypatch.setattr(time, 'time', lambda: self.clock[0])
        self.quipu = HeadQuipu(self.clock)
        self.reactor = Reactor(self.quipu, [], tmp_path / 'state', 60)
        self.feed = feed_at(cursor)
        self.feed.quipu = self.quipu
        if definitions:
            args = SimpleNamespace(emitter_write_interval=10, adapter_drain_interval=60)
            GraphDefinitions(self.reactor, {'graph': 'urn:definitions'}, self.feed.conn, args)
            self.feed = self.reactor.change_feed
        else:
            self.reactor.change_feed = self.feed
        self.feed.cursor_tx, self.feed.ready = cursor, True   # as _serve_consumer resumes
        self.stream = self.reactor.change_stream = stream_at(cursor)
        self.stream.budgeted = False

    def deliver(self, cursor, watermark=None):
        self.stream.pending.put((cursor, {**page(cursor), 'watermark_tx': watermark or cursor},
                                 threading.Event()))

    def run(self, seconds):
        """The serve loop with no delivery: tick, then sleep until the next deadline."""
        end = self.clock[0] + seconds
        while True:
            self.reactor.tick(self.clock[0])
            timeout = self.reactor.wait_timeout(self.clock[0])
            assert timeout is not None, 'an idle stream would block with no reason to wake'
            assert timeout >= 1, 'busy loop'
            if self.clock[0] + timeout > end:
                self.clock[0] = end
                return
            self.clock[0] += timeout

    def gauges(self):
        reads = len(self.quipu.reads)
        values = dict(line.split() for line in self.reactor.metrics().splitlines()
                      if line.startswith(('chaski_changes_', 'chaski_events_lag')))
        assert len(self.quipu.reads) == reads, 'a scrape read Quipu'
        return tuple(values.get(name) for name in
                     ('chaski_changes_lag_transactions', 'chaski_changes_lag_known', 'chaski_events_lag'))

    def durable_cursor(self):
        return self.feed.conn.execute('SELECT tx FROM change_cursor').fetchone()[0]


UNKNOWN = (None, '0', '-1')
BEHIND = ('113637', '1', '113637')
CAUGHT_UP = ('0', '1', '0')


@pytest.fixture(params=[False, True], ids=['definitions-off', 'definitions-on'])
def idle(request, tmp_path, monkeypatch):
    made = Idle(tmp_path, monkeypatch, request.param)
    yield made
    made.feed.conn.close()


def test_a_stream_with_no_pages_reports_its_real_lag(idle):
    assert idle.gauges() == UNKNOWN
    idle.run(600)
    assert idle.gauges() == BEHIND
    assert idle.quipu.reads == [START + 60 * n for n in range(11)]
    assert idle.durable_cursor() == idle.feed.cursor_tx == idle.stream.cursor == CURSOR
    assert idle.feed.lag == -1             # reconcile entry still sees only delivered pages


def test_a_stall_after_one_page_stops_reporting_zero(idle):
    idle.feed.conn.execute('UPDATE change_cursor SET tx=?', (CURSOR - 1,))
    idle.stream.cursor = idle.feed.cursor_tx = CURSOR - 1
    idle.deliver(CURSOR)
    idle.reactor.tick(START)
    assert idle.gauges() == CAUGHT_UP and idle.quipu.reads == []   # the page was the observation
    idle.run(61)
    assert idle.gauges() == BEHIND
    assert idle.quipu.reads == [START + 60]
    assert idle.durable_cursor() == CURSOR


def test_a_stall_with_an_unreadable_head_becomes_unknown_not_zero(idle):
    idle.feed.conn.execute('UPDATE change_cursor SET tx=?', (CURSOR - 1,))
    idle.stream.cursor = idle.feed.cursor_tx = CURSOR - 1
    idle.deliver(CURSOR)
    idle.quipu.head = RuntimeError('quipu 503')
    idle.run(301)
    assert idle.gauges() == UNKNOWN
    assert idle.quipu.reads == [START + 60 * n for n in range(1, 6)]   # failures keep the pace
    assert idle.feed.head_unknown == 5
    assert 'chaski_changes_head_unknown_total 5\n' in idle.reactor.metrics()
    # Known again at the next answer, and at zero again once the stream delivers.
    idle.quipu.head = HEAD
    idle.run(60)
    assert idle.gauges() == BEHIND
    idle.deliver(HEAD)
    idle.reactor.tick(idle.clock[0])
    assert idle.gauges() == CAUGHT_UP
    assert idle.durable_cursor() == idle.stream.cursor == HEAD


def test_an_event_poll_at_the_tail_does_not_hide_an_unknown_change_feed(idle):
    idle.reactor.event_lag = 0
    assert idle.gauges() == UNKNOWN
    idle.reactor.event_lag = 7             # measured, and already a reason to look
    assert idle.gauges() == (None, '0', '7')


@pytest.mark.parametrize('fault', ['other-store', 'behind-cursor', 'no-watermark'])
def test_a_head_that_cannot_be_compared_is_unknown(idle, fault):
    if fault == 'other-store':
        idle.quipu.source = {'store_id': 'restored', 'log_epoch': 'two'}
    else:
        idle.quipu.head = CURSOR - 1 if fault == 'behind-cursor' else None
    idle.run(120)
    assert idle.gauges() == UNKNOWN
    assert idle.feed.head_unknown == 3 and idle.durable_cursor() == CURSOR


def test_extra_wakes_do_not_buy_extra_head_reads(idle):
    idle.quipu.head = RuntimeError('quipu 408')
    for second in range(0, 300, 5):
        idle.clock[0] = START + second
        idle.reactor.tick(idle.clock[0])
    assert idle.quipu.reads == [START + 60 * n for n in range(5)]


def test_a_stream_stopped_at_a_refused_record_is_unknown_and_not_sampled(idle):
    idle.run(1)
    assert idle.gauges() == BEHIND
    idle.stream.refused_tx = CURSOR + 1
    idle.clock[0] += 60
    idle.reactor.tick(idle.clock[0])
    assert idle.gauges() == UNKNOWN
    assert idle.reactor.wait_timeout(idle.clock[0]) is None and len(idle.quipu.reads) == 1


def test_head_samples_spend_the_feed_budget_after_a_reconnect(tmp_path, monkeypatch):
    idle = Idle(tmp_path, monkeypatch, definitions=False)
    try:
        budget = reconcile.RequestBudget(idle.feed.conn, 0.1, 1)   # one token every 10 s, starts empty
        idle.reactor.request_budget = idle.feed.request_budget = budget
        idle.stream.budgeted = True
        idle.stream.want_connect, idle.stream.permit = threading.Event(), threading.Event()
        idle.stream.want_connect.set()
        idle.run(9)
        assert idle.quipu.reads == [] and idle.gauges() == UNKNOWN
        idle.clock[0] = START + 10
        idle.reactor.tick(idle.clock[0])
        assert idle.stream.permit.is_set() and idle.quipu.reads == []   # the reconnect came first
        idle.run(120)
        assert idle.gauges() == BEHIND
        assert idle.quipu.reads == [START + 20, START + 80]
        assert budget.reserved_total[reconcile.FEED] == 3
    finally:
        idle.feed.conn.close()
