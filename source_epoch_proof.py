"""Offline evidence for an initial, same-history native ownership adoption.

This is not a replica bootstrap or a general source replacement. Both protected
SQLite backups must contain exactly the same logical history and state. Only
the first native ownership marker and the explicitly adopted epoch may differ.
No connection opened here can write a database or contact a service.
"""
from __future__ import annotations

import contextlib
import hashlib
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import stat
import time

MAX_ROWS = 128_000_000
MAX_BYTES = 128 * 1024**3
MAX_ROW_BYTES = 128 * 1024**2
MAX_FILE_BYTES = 64 * 1024**3
MAX_SECONDS = 1800
OWNERSHIP_SCHEMA = """CREATE TABLE ownership_enforcement (
 id INTEGER PRIMARY KEY CHECK(id=1), version INTEGER NOT NULL CHECK(version=1),
 phase TEXT NOT NULL CHECK(phase IN ('pending','ready')), adopted_epoch TEXT NOT NULL)"""


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'),
                      ensure_ascii=True, allow_nan=False).encode()


def identity_hash(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def quote(name):
    return '"' + name.replace('"', '""') + '"'


def cell(value):
    # Preserve SQLite types: a blob is not an equal-looking text or integer.
    if value is None:
        return ['null']
    if isinstance(value, bytes):
        return ['blob', value.hex()]
    if type(value) is int:
        return ['integer', str(value)]
    if type(value) is float and math.isfinite(value):
        return ['real', value.hex()]
    if isinstance(value, str):
        return ['text', value]
    raise ValueError('unsupported SQLite value')


def logical_state(conn, *, exclude=()):
    """Bounded, deterministic digest of schema and every logical table row.

    Physical page layout may differ, but observable rowids must not change.
    SQLite performs any external sort; Python streams the result.
    Names come only from sqlite_schema and are quoted, never executable SQL.
    """
    deadline = time.monotonic() + MAX_SECONDS
    conn.set_progress_handler(lambda: int(time.monotonic() > deadline), 10000)
    schema = conn.execute("SELECT type,name,tbl_name,sql FROM sqlite_schema "
                          "WHERE sql IS NOT NULL ORDER BY type,name LIMIT 4097").fetchall()
    if len(schema) > 4096:
        raise ValueError('schema exceeds evidence budget')
    schema = [row for row in schema if row[2] not in exclude]
    h = hashlib.sha256(b'chaski/logical-sqlite/v1\0')
    h.update(canonical(schema))
    count, size = 0, 0
    for kind, name, _, _ in schema:
        if kind != 'table':
            continue
        columns = [c for c in conn.execute('PRAGMA table_xinfo(' + quote(name) + ')') if c[6] != 1]
        if not columns or len(columns) > 1024:
            raise ValueError('unsupported table shape')
        names = [quote(c[1]) for c in columns]
        table = conn.execute('PRAGMA table_list(' + quote(name) + ')').fetchall()
        if len(table) != 1:
            raise ValueError('table placement ambiguous')
        if not table[0][4]:
            occupied = {c[1].lower() for c in columns}
            available = [n for n in ('rowid', '_rowid_', 'oid') if n not in occupied]
            if not available:
                raise ValueError('hidden rowid cannot be proved')
            names.insert(0, quote(available[0]))
        order = ','.join(n + ' COLLATE BINARY,typeof(' + n + ')' for n in names)
        names = ','.join(names)
        h.update(canonical(['table', name]))
        for row in conn.execute('SELECT ' + names + ' FROM ' + quote(name) + ' ORDER BY ' + order):
            raw = canonical([cell(v) for v in row])
            count += 1
            size += len(raw)
            if count > MAX_ROWS or size > MAX_BYTES or len(raw) > MAX_ROW_BYTES:
                raise ValueError('logical history exceeds evidence budget')
            h.update(len(raw).to_bytes(8, 'big'))
            h.update(raw)
    return {'sha256': h.hexdigest(), 'rows': count, 'bytes': size}


@contextlib.contextmanager
def protected_snapshot(path):
    """Read an owner-private, single-file backup, never a live WAL database."""
    path = Path(path).absolute()
    if any(p.is_symlink() for p in (path, *path.parents)):
        raise ValueError('snapshot aliases refused')
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        info = os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                or info.st_uid != os.geteuid()
                or stat.S_IMODE(info.st_mode) not in (0o400, 0o600)
                or info.st_size > MAX_FILE_BYTES):
            raise ValueError('snapshot must be private, owned and unaliased')
        if any(Path(str(path) + suffix).exists() for suffix in ('-wal', '-journal', '-shm')):
            raise ValueError('standalone snapshot required; journal present')
        # immutable is appropriate only after rejecting companion journals.
        conn = sqlite3.connect(path.as_uri() + '?mode=ro&immutable=1', uri=True)
        try:
            deadline = time.monotonic() + MAX_SECONDS
            conn.set_progress_handler(lambda: int(time.monotonic() > deadline), 10000)
            conn.execute('PRAGMA query_only=ON')
            conn.execute('PRAGMA trusted_schema=OFF')
            conn.execute('BEGIN')
            yield conn
            after = path.lstat()
            if (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns,
                    after.st_ctime_ns) != (info.st_dev, info.st_ino, info.st_size,
                                          info.st_mtime_ns, info.st_ctime_ns):
                raise ValueError('snapshot changed during verification')
        finally:
            conn.close()
    finally:
        os.close(fd)


def source_identity(conn):
    stores = conn.execute('SELECT id,store_id FROM store_identity LIMIT 2').fetchall()
    epochs = conn.execute('SELECT id,epoch,minted_at,reason FROM log_epoch LIMIT 2').fetchall()
    if (len(stores) != 1 or stores[0][0] != 1 or len(epochs) != 1 or epochs[0][0] != 1
            or any(not isinstance(v, str) or not v for v in (stores[0][1], *epochs[0][1:]))):
        raise ValueError('source identity ambiguous')
    return {'store_id': stores[0][1], 'log_epoch': epochs[0][1]}, epochs[0][3]


def prove_initial_adoption(before, after):
    """Refuse any state/history difference beyond the exact initial adoption."""
    with protected_snapshot(before) as old, protected_snapshot(after) as new:
        previous, _ = source_identity(old)
        successor, reason = source_identity(new)
        if (previous['store_id'] != successor['store_id']
                or previous['log_epoch'] == successor['log_epoch']
                or reason != 'explicit store adopt'):
            raise ValueError('not a fresh same-store explicit adoption')
        if old.execute("SELECT 1 FROM sqlite_schema WHERE name='ownership_enforcement'").fetchone():
            raise ValueError('only initial inactive ownership adoption is supported')
        columns = new.execute('PRAGMA table_info(ownership_enforcement)').fetchall()
        if [r[1] for r in columns] != ['id', 'version', 'phase', 'adopted_epoch']:
            raise ValueError('ownership marker schema unproved')
        if new.execute('SELECT * FROM ownership_enforcement LIMIT 2').fetchall() != [
                (1, 1, 'ready', successor['log_epoch'])]:
            raise ValueError('ownership adoption is not ready')
        marker = new.execute("SELECT type,name,sql FROM sqlite_schema "
                             "WHERE tbl_name='ownership_enforcement'").fetchall()
        def normalized(sql):
            return re.sub(r'\s+', '', sql).rstrip(';').lower()
        if (len(marker) != 1 or marker[0][:2] != ('table', 'ownership_enforcement')
                or normalized(marker[0][2]) != normalized(OWNERSHIP_SCHEMA)):
            raise ValueError('ownership schema differs from native adoption')
        old_cut = old.execute('SELECT COALESCE(MAX(id),0) FROM transactions').fetchone()[0]
        new_cut = new.execute('SELECT COALESCE(MAX(id),0) FROM transactions').fetchone()[0]
        if type(old_cut) is not int or old_cut < 0 or old_cut != new_cut:
            raise ValueError('source transaction cut changed')
        prior = logical_state(old, exclude=('log_epoch', 'ownership_enforcement'))
        following = logical_state(new, exclude=('log_epoch', 'ownership_enforcement'))
        if prior != following:
            raise ValueError('source state or history changed')
        # Excluded epoch schema still has to be identical; only its values differ.
        query = "SELECT type,name,sql FROM sqlite_schema WHERE tbl_name='log_epoch' ORDER BY type,name"
        if old.execute(query).fetchall() != new.execute(query).fetchall():
            raise ValueError('epoch schema changed')
        return {'schema': 'chaski-initial-adoption-proof/v1', 'before': previous,
                'after': successor, 'cut': old_cut, 'history': prior}
