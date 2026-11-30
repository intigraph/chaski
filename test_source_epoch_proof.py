"""A new epoch alone never proves continuity of an old consumer cursor."""
import os
from pathlib import Path
import sqlite3

import pytest

import source_epoch_proof as proof


@pytest.fixture
def snapshots(tmp_path):
    before, after = tmp_path / 'before.db', tmp_path / 'after.db'
    with sqlite3.connect(before) as conn:
        conn.executescript("""
        CREATE TABLE store_identity(id INTEGER PRIMARY KEY CHECK(id=1),store_id TEXT NOT NULL);
        INSERT INTO store_identity VALUES(1,'fixture-lineage');
        CREATE TABLE log_epoch(id INTEGER PRIMARY KEY CHECK(id=1),epoch TEXT NOT NULL,
                               minted_at TEXT NOT NULL,reason TEXT NOT NULL);
        INSERT INTO log_epoch VALUES(1,'old','2026-01-01T00:00:00Z','initial creation');
        CREATE TABLE transactions(id INTEGER PRIMARY KEY,source TEXT);
        INSERT INTO transactions VALUES(17,'fixture');
        CREATE TABLE facts(id INTEGER PRIMARY KEY,object);
        INSERT INTO facts VALUES(1,'retain every fact');
        CREATE TABLE nonce_storage(id TEXT PRIMARY KEY,nonce BLOB);
        INSERT INTO nonce_storage VALUES('retain',X'0123');
        """)
    with sqlite3.connect(before) as source, sqlite3.connect(after) as target:
        source.backup(target)
    with sqlite3.connect(after) as conn:
        conn.execute(proof.OWNERSHIP_SCHEMA)
        conn.execute("INSERT INTO ownership_enforcement VALUES(1,1,'ready','new')")
        conn.execute("UPDATE log_epoch SET epoch='new',minted_at='2026-01-02T00:00:00Z',"
                     "reason='explicit store adopt'")
    before.chmod(0o600)
    after.chmod(0o600)
    return before, after


def fingerprint(path):
    info = path.stat()
    return path.read_bytes(), info.st_mode, info.st_mtime_ns


def test_exact_initial_adoption_is_read_only(snapshots):
    before, after = snapshots
    images = [fingerprint(p) for p in snapshots]
    evidence = proof.prove_initial_adoption(before, after)
    assert evidence['before'] == {'store_id': 'fixture-lineage', 'log_epoch': 'old'}
    assert evidence['after'] == {'store_id': 'fixture-lineage', 'log_epoch': 'new'}
    assert evidence['cut'] == 17
    assert len(evidence['history']['sha256']) == 64
    assert [fingerprint(p) for p in snapshots] == images


@pytest.mark.parametrize('sql', [
    "UPDATE store_identity SET store_id='other'",
    "UPDATE log_epoch SET epoch='old'",
    "UPDATE log_epoch SET reason='restored somewhere else'",
    "UPDATE ownership_enforcement SET phase='pending'",
    "UPDATE ownership_enforcement SET adopted_epoch='different'",
    "UPDATE transactions SET source='different'",
    "INSERT INTO transactions VALUES(18,'new work')",
    "DELETE FROM transactions",
    "UPDATE facts SET object='different'",
    "INSERT INTO facts VALUES(2,'otherwise plausible addition')",
    "UPDATE nonce_storage SET nonce=X'4567'",
    "DELETE FROM nonce_storage",
    "CREATE TABLE unexpected_state(id INTEGER)",
    "CREATE TRIGGER unsafe_marker AFTER UPDATE ON ownership_enforcement BEGIN DELETE FROM facts; END",
    "CREATE INDEX unexpected_epoch_index ON log_epoch(epoch)",
])
def test_any_other_source_or_history_change_refuses_without_mutation(snapshots, sql):
    before, after = snapshots
    with sqlite3.connect(after) as conn:
        conn.execute(sql)
    images = [fingerprint(p) for p in snapshots]
    with pytest.raises((ValueError, sqlite3.Error)):
        proof.prove_initial_adoption(before, after)
    assert [fingerprint(p) for p in snapshots] == images


def test_an_enforced_predecessor_is_not_initial_adoption(snapshots):
    before, after = snapshots
    with sqlite3.connect(before) as conn:
        conn.execute(proof.OWNERSHIP_SCHEMA)
        conn.execute("INSERT INTO ownership_enforcement VALUES(1,1,'ready','old')")
    with pytest.raises(ValueError, match='only initial'):
        proof.prove_initial_adoption(before, after)


@pytest.mark.parametrize('alias', ['symlink', 'hardlink', 'journal', 'public'])
def test_unprotected_or_live_images_cannot_supply_evidence(snapshots, alias):
    before, after = snapshots
    if alias == 'symlink':
        other = before.with_name('alias.db')
        other.symlink_to(before)
        before = other
    elif alias == 'hardlink':
        os.link(before, before.with_name('alias.db'))
    elif alias == 'journal':
        Path(str(before) + '-wal').write_bytes(b'retained journal')
    else:
        before.chmod(0o644)
    with pytest.raises(ValueError):
        proof.prove_initial_adoption(before, after)


def test_history_budget_exhaustion_is_not_continuity(snapshots, monkeypatch):
    monkeypatch.setattr(proof, 'MAX_SECONDS', -1)
    with pytest.raises((ValueError, sqlite3.Error)):
        proof.prove_initial_adoption(*snapshots)


def test_snapshot_change_during_read_refuses_at_context_exit(snapshots):
    before, _ = snapshots
    with pytest.raises(ValueError, match='changed during'):
        with proof.protected_snapshot(before) as conn:
            conn.execute('SELECT * FROM facts').fetchall()
            with sqlite3.connect(before) as writer:
                writer.execute("UPDATE facts SET object='changed during evidence read'")


def test_file_and_query_budget_exhaustion_refuse(snapshots, monkeypatch):
    before, after = snapshots
    monkeypatch.setattr(proof, 'MAX_FILE_BYTES', 1)
    with pytest.raises(ValueError):
        proof.prove_initial_adoption(before, after)
    monkeypatch.setattr(proof, 'MAX_FILE_BYTES', 64 * 1024**3)
    monkeypatch.setattr(proof, 'MAX_SECONDS', -1)
    # Force enough VM work to hit the progress callback even on this tiny DB.
    with sqlite3.connect(before) as conn:
        conn.execute('CREATE TABLE many(value)')
        conn.executemany('INSERT INTO many VALUES(?)', ((n,) for n in range(20000)))
    with pytest.raises(sqlite3.OperationalError, match='interrupted'):
        with proof.protected_snapshot(before) as conn:
            proof.logical_state(conn)


def test_logical_digest_preserves_types_and_ignores_insert_order(tmp_path):
    # Exhaust typed values, duplicates and numeric/text collation ties. An
    # independent reversed insertion order must yield the same logical cut.
    values = [None, 0, 1, 1.0, -1.25, '', '1', 'a', 'A', b'', b'1', 'é', 'a']
    digests = []
    for index in range(2):
        path = tmp_path / f'order-{index}.db'
        with sqlite3.connect(path) as conn:
            conn.execute('CREATE TABLE sample(id INTEGER PRIMARY KEY,value COLLATE NOCASE)')
            numbered = list(enumerate(values))
            if index:
                numbered.reverse()
            conn.executemany('INSERT INTO sample VALUES(?,?)', numbered)
            digests.append(proof.logical_state(conn))
    assert digests[0] == digests[1]
    assert len({proof.identity_hash(proof.cell(v)) for v in values}) == len(values) - 1


def test_hidden_rowid_renumbering_is_a_history_difference(tmp_path):
    digests = []
    for index, values in enumerate((['first', 'second'], ['second', 'first'])):
        with sqlite3.connect(tmp_path / f'rowid-{index}.db') as conn:
            conn.execute('CREATE TABLE sample(value)')
            conn.executemany('INSERT INTO sample VALUES(?)', [(v,) for v in values])
            digests.append(proof.logical_state(conn))
    assert digests[0] != digests[1]
