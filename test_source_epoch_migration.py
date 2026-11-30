"""Exercise the real offline CLI, custody lease and atomic retained-state guard."""
import hashlib
import json
from pathlib import Path
import sqlite3
import subprocess
import sys

import pytest

from consumer_lease import ConsumerLease, ConsumerLeaseError
from incremental import bind_stream_source, require_stream_source
import source_epoch_migration as migration
from source_epoch_proof import canonical, identity_hash
from test_source_epoch_proof import snapshots as snapshots

ROOT = Path(__file__).resolve().parent
OLD = {'store_id': 'fixture-lineage', 'log_epoch': 'old'}
NEW = {'store_id': 'fixture-lineage', 'log_epoch': 'new'}


@pytest.fixture
def consumer(tmp_path):
    db, state = tmp_path / 'inbox.db', tmp_path / 'cursor.json'
    with sqlite3.connect(db, isolation_level=None) as conn:
        conn.executescript((ROOT / 'fixtures/change-source-6e.sql').read_text())
        conn.execute('INSERT INTO change_cursor VALUES(1,10)')
        conn.execute('INSERT INTO change_inbox VALUES(?,?,?,?)',
                     ('fixture', 10, 0, '{"entity":"urn:fixture:item"}'))
        conn.execute('INSERT INTO adapter_deadlines VALUES(?,?,?,?)',
                     ('fixture', 'urn:fixture:item', 42, 1))
        conn.execute('CREATE TABLE retained_outbox(id TEXT PRIMARY KEY,payload TEXT)')
        conn.execute('INSERT INTO retained_outbox VALUES(?,?)', ('old-effect', 'do not replay'))
        bind_stream_source(conn, OLD, 10)
    db.chmod(0o600)
    state.write_text('{"cursor":10}')
    return db, state


def dump(db):
    with sqlite3.connect(db) as conn:
        return list(conn.iterdump())


def retained(db):
    # Independent row comparison rather than calling the production digest.
    with sqlite3.connect(db) as conn:
        tables = conn.execute("SELECT name FROM sqlite_schema WHERE type='table' "
                              "AND name NOT IN ('change_source','source_epoch_migration') ORDER BY name")
        return {name: conn.execute('SELECT * FROM "' + name.replace('"', '""') + '"').fetchall()
                for (name,) in tables.fetchall()}


def plan_for(consumer, snapshots):
    db, _ = consumer
    return migration.prepare(db, *snapshots, expected_cursor=10, operation='fixture-adoption')


def execute(consumer, snapshots, plan):
    return migration.apply(*consumer, plan, *snapshots, expected_sha256=identity_hash(plan))


def test_real_cli_migrates_once_and_keeps_all_prior_custody(consumer, snapshots, tmp_path):
    db, state = consumer
    unchanged, legacy = retained(db), state.read_bytes()
    plan = tmp_path / 'plan.json'
    args = [sys.executable, str(ROOT / 'source_epoch_migration.py')]
    common = ['--db', str(db), '--before', str(snapshots[0]), '--after', str(snapshots[1]),
              '--plan', str(plan)]
    before = dump(db)
    prepared = subprocess.run(args + ['plan', *common, '--expected-cursor', '10',
                                      '--operation', 'fixture-adoption'],
                              capture_output=True, text=True, timeout=10)
    assert prepared.returncode == 0, prepared.stderr
    assert dump(db) == before
    digest = json.loads(prepared.stdout)['plan_sha256']
    command = args + ['apply', *common, '--state', str(state), '--expected-plan-sha256', digest]
    changed = subprocess.run(command, capture_output=True, text=True, timeout=10)
    assert changed.returncode == 0, changed.stderr
    assert json.loads(changed.stdout) == {'status': 'MIGRATED', 'cursor': 10, 'plan_sha256': digest}
    assert retained(db) == unchanged
    assert state.read_bytes() == legacy
    with sqlite3.connect(db) as conn:
        assert require_stream_source(conn, NEW) == ('fixture-lineage', 'new')
        with pytest.raises(ValueError):
            require_stream_source(conn, OLD)
    after = dump(db)
    repeat = subprocess.run(command, capture_output=True, text=True, timeout=10)
    assert repeat.returncode == 0, repeat.stderr
    assert json.loads(repeat.stdout)['status'] == 'ALREADY_APPLIED'
    assert dump(db) == after


@pytest.mark.parametrize('sql', [
    'UPDATE change_cursor SET tx=11',
    "UPDATE change_source SET log_epoch='another'",
    "UPDATE retained_outbox SET payload='changed'",
    "INSERT INTO retained_outbox VALUES('new-effect','retain too')",
    'DELETE FROM change_inbox',
    'UPDATE adapter_deadlines SET due=43',
    'CREATE TABLE unexpected_work(id INTEGER)',
])
def test_any_changed_consumer_population_refuses_atomically(consumer, snapshots, sql):
    plan = plan_for(consumer, snapshots)
    with sqlite3.connect(consumer[0]) as conn:
        conn.execute(sql)
    before = dump(consumer[0])
    with pytest.raises(ValueError, match='changed after review'):
        execute(consumer, snapshots, plan)
    assert dump(consumer[0]) == before


def test_active_consumer_custody_cannot_be_taken(consumer, snapshots):
    plan = plan_for(consumer, snapshots)
    db, state = consumer
    before = dump(db)
    with ConsumerLease(state, db):
        with pytest.raises(ConsumerLeaseError):
            execute(consumer, snapshots, plan)
    assert dump(db) == before


def test_source_divergence_after_plan_cannot_rebind_consumer(consumer, snapshots):
    plan = plan_for(consumer, snapshots)
    with sqlite3.connect(snapshots[1]) as conn:
        conn.execute("UPDATE facts SET object='diverged'")
    before = dump(consumer[0])
    with pytest.raises(ValueError, match='history changed'):
        execute(consumer, snapshots, plan)
    assert dump(consumer[0]) == before


def test_source_trigger_cannot_modify_other_custody_during_migration(consumer, snapshots):
    db, _ = consumer
    with sqlite3.connect(db) as conn:
        conn.execute('CREATE TRIGGER surprising AFTER UPDATE ON change_source '
                     'BEGIN DELETE FROM retained_outbox; END')
    plan = plan_for(consumer, snapshots)
    before = dump(db)
    with pytest.raises(ValueError, match='retained custody invariant'):
        execute(consumer, snapshots, plan)
    assert dump(db) == before


def test_unrelated_binding_still_refuses_through_normal_bind(consumer):
    db, _ = consumer
    before = dump(db)
    with sqlite3.connect(db, isolation_level=None) as conn:
        with pytest.raises(ValueError):
            bind_stream_source(conn, NEW, 10)
    assert dump(db) == before


def test_changed_receipt_and_replaced_inbox_are_not_idempotent(consumer, snapshots):
    plan = plan_for(consumer, snapshots)
    execute(consumer, snapshots, plan)
    db, _ = consumer
    with sqlite3.connect(db) as conn:
        conn.execute("UPDATE source_epoch_migration SET proof_sha256='different'")
    before = dump(db)
    with pytest.raises(ValueError, match='conflicting migration receipt'):
        execute(consumer, snapshots, plan)
    assert dump(db) == before
    other = db.with_name('replacement.db')
    with sqlite3.connect(db) as a, sqlite3.connect(other) as b:
        a.backup(b)
    other.chmod(0o600)
    other.replace(db)
    with pytest.raises(ValueError, match='placement differs'):
        execute(consumer, snapshots, plan)


@pytest.mark.parametrize('kind', ['digest', 'duplicate', 'oversize', 'public', 'symlink'])
def test_unreviewed_plan_cannot_enter_apply(consumer, snapshots, tmp_path, kind):
    plan = plan_for(consumer, snapshots)
    path = tmp_path / 'reviewed.json'
    path.write_bytes(canonical(plan))
    path.chmod(0o600)
    digest = identity_hash(plan)
    if kind == 'digest':
        digest = '0' * 64
    elif kind == 'duplicate':
        path.write_bytes(canonical(plan)[:-1] + b',"schema":"duplicate"}')
    elif kind == 'oversize':
        path.write_bytes(canonical(plan) + b' ' * migration.MAX_PLAN_BYTES)
    elif kind == 'public':
        path.chmod(0o644)
    else:
        target = path
        path = tmp_path / 'alias.json'
        path.symlink_to(target)
    with pytest.raises(ValueError):
        migration.read_plan(path, digest)


@pytest.mark.parametrize('change', [
    {'cursor': True}, {'cursor': -1}, {'cursor': 18}, {'operation': ''},
    {'operation': 'ambiguous operation'}, {'inode': [True, 1]}, {'db': 'relative.db'},
    {'schema': 'unknown'},
])
def test_even_a_rehashed_malformed_plan_cannot_enter_apply(consumer, snapshots, change):
    plan = {**plan_for(consumer, snapshots), **change}
    before = dump(consumer[0])
    with pytest.raises(ValueError, match='invalid reviewed'):
        execute(consumer, snapshots, plan)
    assert dump(consumer[0]) == before


def test_help_and_version_do_not_need_databases():
    for flag, expected in [('--help', '--expected-plan-sha256'),
                           ('--version', 'chaski-source-epoch-migrate')]:
        result = subprocess.run([sys.executable, str(ROOT / 'source_epoch_migration.py'), flag],
                                capture_output=True, text=True, timeout=4)
        assert result.returncode == 0, result.stderr
        assert expected in result.stdout


def staged_result(consumer, snapshots, tmp_path):
    original, _ = consumer
    staged = tmp_path / 'staged-result.db'
    a = sqlite3.connect(original)
    b = sqlite3.connect(staged)
    try:
        a.backup(b)
    finally:
        a.close()
        b.close()
    staged.chmod(0o600)
    info = original.stat()
    plan = migration.prepare(staged, *snapshots, expected_cursor=10, operation='staged-adoption',
                             origin={'db': str(original), 'inode': [info.st_dev, info.st_ino]})
    migration.apply(staged, tmp_path / 'stage-cursor.json', plan, *snapshots,
                    expected_sha256=identity_hash(plan))
    return staged, plan, hashlib.sha256(staged.read_bytes()).hexdigest()


def promote(consumer, staged, plan, digest):
    return migration.promote(*consumer, staged, plan, expected_sha256=identity_hash(plan),
                             expected_staged_sha256=digest)


def test_staging_handoff_keeps_original_inode_cursor_and_effects(consumer, snapshots, tmp_path):
    db, state = consumer
    info = db.stat()
    baseline, legacy = retained(db), state.read_bytes()
    staged, plan, digest = staged_result(consumer, snapshots, tmp_path)
    with sqlite3.connect(db) as conn:
        assert require_stream_source(conn, OLD)
    result = promote(consumer, staged, plan, digest)
    assert result['status'] == 'MIGRATED'
    assert (db.stat().st_dev, db.stat().st_ino) == (info.st_dev, info.st_ino)
    assert retained(db) == baseline and state.read_bytes() == legacy
    with sqlite3.connect(db) as conn:
        assert require_stream_source(conn, NEW)
        # Normal new-epoch progress must never be reset by a repeated handoff.
        conn.execute('UPDATE change_cursor SET tx=11')
        conn.execute("INSERT INTO retained_outbox VALUES('later','keep this too')")
    before = dump(db)
    assert promote(consumer, staged, plan, digest)['status'] == 'ALREADY_APPLIED'
    assert dump(db) == before


@pytest.mark.parametrize('fault', ['hash', 'staged-work', 'staged-receipt', 'origin-work',
                                  'origin-inode', 'active-origin'])
def test_unproved_staging_handoff_cannot_touch_original(consumer, snapshots, tmp_path, fault):
    db, state = consumer
    staged, plan, digest = staged_result(consumer, snapshots, tmp_path)
    if fault == 'hash':
        digest = '0' * 64
    elif fault in ('staged-work', 'staged-receipt'):
        with sqlite3.connect(staged) as conn:
            if fault == 'staged-work':
                conn.execute("UPDATE retained_outbox SET payload='altered after staging'")
            else:
                conn.execute("UPDATE source_epoch_migration SET proof_sha256='forged'")
        # Even an honestly rehashed artifact cannot discard the plan's custody.
        digest = hashlib.sha256(staged.read_bytes()).hexdigest()
    elif fault == 'origin-work':
        with sqlite3.connect(db) as conn:
            conn.execute("INSERT INTO retained_outbox VALUES('late-work','never overwrite')")
    elif fault == 'origin-inode':
        replacement = db.with_name('replacement.db')
        replacement.write_bytes(db.read_bytes())
        replacement.chmod(0o600)
        replacement.replace(db)
    before = dump(db)
    if fault == 'active-origin':
        with ConsumerLease(state, db):
            with pytest.raises(ConsumerLeaseError):
                promote(consumer, staged, plan, digest)
    else:
        with pytest.raises(ValueError):
            promote(consumer, staged, plan, digest)
    assert dump(db) == before


def test_incomplete_staging_cannot_authorize_promotion(consumer, snapshots, tmp_path):
    plan = plan_for(consumer, snapshots)
    staged = tmp_path / 'unfinished.db'
    staged.write_bytes(consumer[0].read_bytes())
    staged.chmod(0o600)
    before = dump(consumer[0])
    with pytest.raises(ValueError, match='not complete'):
        promote(consumer, staged, plan, hashlib.sha256(staged.read_bytes()).hexdigest())
    assert dump(consumer[0]) == before


def test_real_promote_cli_does_not_need_large_source_images(consumer, snapshots, tmp_path):
    staged, plan, digest = staged_result(consumer, snapshots, tmp_path)
    path = tmp_path / 'reviewed.json'
    path.write_bytes(canonical(plan))
    path.chmod(0o600)
    # Keep the actual verified staging artifact, but remove both disposable
    # source fixtures. The origin phase must not read or guess source images.
    for image in snapshots:
        image.unlink()
    result = subprocess.run([sys.executable, str(ROOT / 'source_epoch_migration.py'), 'promote',
                             '--db', str(consumer[0]), '--state', str(consumer[1]),
                             '--plan', str(path), '--expected-plan-sha256', identity_hash(plan),
                             '--staged', str(staged), '--expected-staged-sha256', digest],
                            capture_output=True, text=True, timeout=10)
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout)['status'] == 'MIGRATED'


@pytest.mark.parametrize('action,extra', [
    ('plan', ['--state', 'unused-cursor']),
    ('plan', ['--origin-db', '/observed/inbox']),
    ('apply', ['--origin-db', '/observed/inbox', '--origin-inode', '1:2']),
    ('apply', ['--staged', 'unexpected-result']),
    ('promote', ['--before', 'unexpected-source-image']),
])
def test_cli_refuses_mixed_phase_intent(consumer, snapshots, tmp_path, action, extra):
    before = dump(consumer[0])
    args = [sys.executable, str(ROOT / 'source_epoch_migration.py'), action,
            '--db', str(consumer[0]), '--plan', str(tmp_path / 'absent-plan')]
    if action != 'promote':
        args += ['--before', str(snapshots[0]), '--after', str(snapshots[1])]
    result = subprocess.run(args + extra, capture_output=True, text=True, timeout=4)
    assert result.returncode == 2 and 'error:' in result.stderr
    assert dump(consumer[0]) == before
