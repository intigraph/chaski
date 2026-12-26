"""Init-only creation of an absent change-driven inbox at the observed Quipu head."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import threading

import pytest

import chaski
import emitter
import incremental as inc
from consumer_lease import ConsumerLease

ROOT = Path(__file__).resolve().parent
IDENTITY = {'store_id': 'fixture-store', 'log_epoch': 'fixture-epoch'}
HEAD = 4242


@pytest.fixture
def quipu():
    """A local Quipu double that answers only the tail-head request."""
    state = {'requests': [], 'page': {
        'records': [{'tx': HEAD, 'sequence': 0, 'op': 'assert', 'entity': 'urn:x',
                     'graph': 'urn:g', 'attribute': 'urn:a'}],
        'watermark_tx': HEAD, 'next_tx': HEAD}}

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            state['requests'].append(('GET', self.path))
            body = json.dumps(state['page']).encode()
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):
            state['requests'].append(('POST', self.path))
            self.send_response(500)
            self.end_headers()

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    state['url'] = f'http://127.0.0.1:{server.server_address[1]}'
    try:
        yield state
    finally:
        server.shutdown()
        server.server_close()


@pytest.fixture
def paths(tmp_path):
    identity = tmp_path / 'identity.json'
    identity.write_text(json.dumps(IDENTITY))
    return tmp_path / 'emitter.db', identity, tmp_path / 'events.json'


@pytest.fixture
def no_consumer(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail('initialization must not read rules, evaluate or deliver')
    for owner, name in ((chaski, 'run_consumer'), (chaski, 'load_rules'),
                        (chaski.Reactor, 'evaluate'), (chaski.Reactor, 'tick'),
                        (emitter, 'deliver_pending'), (emitter, 'observe'),
                        (inc.ChangeFeed, 'accept_page')):
        monkeypatch.setattr(owner, name, forbidden)


def init(url, db, state, capsys, *extra):
    code = chaski.main(['--quipu', url, '--rules', str(state.parent / 'never-read-rules'),
                        '--state', str(state), '--emitter-db', str(db),
                        '--init-change-inbox', *extra])
    return code, json.loads(capsys.readouterr().out)


def tables(db):
    with sqlite3.connect(db) as conn:
        return {name for (name,) in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}


def check(db, identity, state):
    result = subprocess.run(
        [sys.executable, str(ROOT / 'chaski.py'), '--quipu', 'http://127.0.0.1:1',
         '--rules', str(state.parent / 'never-read-rules'), '--state', str(state),
         '--emitter-db', str(db), '--check-change-source', str(identity)],
        capture_output=True, text=True, timeout=10)
    return result.returncode, json.loads(result.stdout)


def test_init_sets_cursor_to_head_without_delivery_or_rules(quipu, paths, capsys, no_consumer):
    db, _, state = paths
    code, receipt = init(quipu['url'], db, state, capsys)
    assert (code, receipt) == (0, {'status': 'INITIALIZED', 'cursor': HEAD})
    # One tail read at the maximal cursor: the head, never history.
    assert quipu['requests'] == [
        ('GET', '/changes?since=9223372036854775807&capture=old_and_new_values&limit=1')]
    with sqlite3.connect(db) as conn:
        assert conn.execute('SELECT id,tx FROM change_cursor').fetchall() == [(1, HEAD)]
        for table in ('change_inbox', 'outbox', 'recovery_outbox', 'verdicts',
                      'adapter_deadlines', 'outbox_dispositions'):
            assert conn.execute(f'SELECT COUNT(*) FROM {table}').fetchone() == (0,), table
    assert 'change_source' not in tables(db)
    assert not (state.parent / 'never-read-rules').exists()


def test_init_schema_matches_normal_startup(quipu, paths, capsys, tmp_path):
    db, _, state = paths
    assert init(quipu['url'], db, state, capsys)[0] == 0
    normal = sqlite3.connect(tmp_path / 'normal.db', isolation_level=None)
    normal.executescript(emitter.SCHEMA + inc.SCHEMA)
    emitter.upgrade_columns(normal)
    inc.prepare_inbox_projection(normal)
    with sqlite3.connect(db) as conn:
        def schema(c):
            return sorted(c.execute('SELECT type,name,tbl_name,sql FROM sqlite_master'))
        assert schema(conn) == schema(normal)
    normal.close()
    # The normal connection path accepts the created inbox unchanged.
    emitter.connect(db).close()


def test_existing_inbox_is_refused_without_reset(quipu, paths, capsys):
    db, _, state = paths
    assert init(quipu['url'], db, state, capsys)[0] == 0
    with sqlite3.connect(db) as conn:
        before = list(conn.iterdump())
    quipu['page']['watermark_tx'] = HEAD + 10
    code, receipt = init(quipu['url'], db, state, capsys)
    assert (code, receipt) == (2, {'status': 'REFUSED', 'reason': 'inbox_exists'})
    with sqlite3.connect(db) as conn:
        assert list(conn.iterdump()) == before
    assert len(quipu['requests']) == 1


def test_any_existing_state_is_refused(quipu, paths, capsys):
    db, _, state = paths
    with sqlite3.connect(db) as conn:
        conn.execute('CREATE TABLE unrelated(x)')
    code, receipt = init(quipu['url'], db, state, capsys)
    assert (code, receipt) == (2, {'status': 'REFUSED', 'reason': 'inbox_exists'})
    assert tables(db) == {'unrelated'}
    assert quipu['requests'] == []


def test_init_bind_check_is_ready(quipu, paths, capsys):
    db, identity, state = paths
    code, receipt = init(quipu['url'], db, state, capsys)
    assert code == 0
    assert chaski.main(['--quipu', quipu['url'], '--rules', 'never-read', '--state', str(state),
                        '--emitter-db', str(db), '--bind-change-source', str(identity),
                        '--expected-change-cursor', str(receipt['cursor'])]) == 0
    assert json.loads(capsys.readouterr().out) == {'status': 'BOUND', 'cursor': HEAD}
    assert check(db, identity, state) == (
        0, {'status': 'READY', 'cursor': HEAD, 'binding_matches': True})


def test_init_with_change_source_binds_in_same_transaction(quipu, paths, capsys):
    db, identity, state = paths
    code, receipt = init(quipu['url'], db, state, capsys, '--change-source', str(identity))
    assert (code, receipt) == (0, {'status': 'INITIALIZED', 'cursor': HEAD})
    with sqlite3.connect(db) as conn:
        assert inc.require_stream_source(conn) == tuple(IDENTITY.values())
    assert check(db, identity, state) == (
        0, {'status': 'READY', 'cursor': HEAD, 'binding_matches': True})


def test_lease_contention_refuses(quipu, paths, capsys):
    db, _, state = paths
    with ConsumerLease(state, db):
        code, receipt = init(quipu['url'], db, state, capsys)
    assert (code, receipt) == (2, {'status': 'REFUSED', 'reason': 'lease_unavailable'})
    assert tables(db) == set()
    assert quipu['requests'] == []


def test_unavailable_head_leaves_inbox_absent_and_retryable(quipu, paths, capsys):
    db, _, state = paths
    code, receipt = init('http://127.0.0.1:1', db, state, capsys)
    assert (code, receipt) == (2, {'status': 'REFUSED', 'reason': 'head_unavailable'})
    assert tables(db) == set()
    assert init(quipu['url'], db, state, capsys) == (
        0, {'status': 'INITIALIZED', 'cursor': HEAD})


@pytest.mark.parametrize('page', [
    {'records': []},
    {'records': [], 'watermark_tx': -1},
    {'records': [], 'watermark_tx': '7'},
    {'records': [], 'watermark_tx': 7, 'source': {'store_id': 'other', 'log_epoch': 'e'}},
])
def test_invalid_head_refuses_without_state(quipu, paths, capsys, page):
    db, identity, state = paths
    quipu['page'] = page
    code, receipt = init(quipu['url'], db, state, capsys, '--change-source', str(identity))
    assert (code, receipt) == (2, {'status': 'REFUSED', 'reason': 'head_invalid'})
    assert tables(db) == set()


def test_invalid_identity_refuses_before_network(quipu, paths, capsys):
    db, identity, state = paths
    identity.write_text(json.dumps({'store_id': 'only'}))
    code, receipt = init(quipu['url'], db, state, capsys, '--change-source', str(identity))
    assert (code, receipt) == (2, {'status': 'REFUSED', 'reason': 'identity_invalid'})
    assert not db.exists()
    assert quipu['requests'] == []


@pytest.mark.parametrize('extra', [
    ['--once'],
    ['--expected-change-cursor', '1'],
    ['--bind-change-source', 'identity.json'],
    ['--check-change-source', 'identity.json'],
])
def test_init_is_exclusive_with_other_modes(paths, extra):
    db, _, state = paths
    with pytest.raises(SystemExit):
        chaski.main(['--quipu', 'http://127.0.0.1:1', '--rules', 'never-read', '--state', str(state),
                     '--emitter-db', str(db), '--init-change-inbox', *extra])
    assert not db.exists()


def test_change_source_requires_init(paths):
    db, identity, state = paths
    with pytest.raises(SystemExit):
        chaski.main(['--quipu', 'http://127.0.0.1:1', '--rules', 'never-read', '--state', str(state),
                     '--emitter-db', str(db), '--change-source', str(identity)])
    assert not db.exists()
