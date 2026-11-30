"""Explicit offline migration after a proved initial same-history adoption.

Ordinary binding and runtime source checks remain strict. This command is for
a stopped workload consumer, not a replica: its complete inbox/effect state
and numeric cursor remain unchanged and an immutable transition receipt keeps
the predecessor identity. It never contacts the graph or starts a consumer.

# arming: agent-invoked — exact reviewed plan, source backups, consumer held.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import sqlite3
import stat

from consumer_lease import ConsumerLease
from chaski_version import add_version_argument
from source_epoch_proof import canonical, identity_hash, logical_state, prove_initial_adoption

SCHEMA = 'chaski-initial-adoption-migration/v1'
RECEIPTS = 'source_epoch_migration'
MAX_PLAN_BYTES = 65536
RECEIPT_SCHEMA = '''CREATE TABLE source_epoch_migration(
 operation TEXT PRIMARY KEY,plan_sha256 TEXT NOT NULL,proof_sha256 TEXT NOT NULL,
 before_store TEXT NOT NULL,before_epoch TEXT NOT NULL,
 after_store TEXT NOT NULL,after_epoch TEXT NOT NULL,cursor INTEGER NOT NULL)'''


def valid_operation(value):
    return (isinstance(value, str) and 1 <= len(value) <= 128
            and all(c.isascii() and (c.isalnum() or c in '-_.') for c in value))


def validate_plan(plan):
    keys = {'schema', 'operation', 'db', 'inode', 'cursor', 'proof', 'consumer'}
    if (not isinstance(plan, dict) or set(plan) != keys or plan['schema'] != SCHEMA
            or not valid_operation(plan['operation']) or not isinstance(plan['db'], str)
            or not Path(plan['db']).is_absolute()
            or not isinstance(plan['inode'], list) or len(plan['inode']) != 2
            or any(type(n) is not int or n < 0 for n in plan['inode'])
            or type(plan['cursor']) is not int or plan['cursor'] < 0
            or not isinstance(plan['proof'], dict) or type(plan['proof'].get('cut')) is not int
            or not plan['cursor'] <= plan['proof']['cut'] <= 9223372036854775807
            or not isinstance(plan['consumer'], dict)):
        raise ValueError('invalid reviewed migration plan')


def consumer_file(path):
    path = Path(path).absolute()
    if any(p.is_symlink() for p in (path, *path.parents)):
        raise ValueError('consumer aliases refused')
    info = path.lstat()
    if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
            or info.st_uid != os.geteuid() or info.st_mode & 0o022):
        raise ValueError('existing owned consumer custody required')
    return path, (info.st_dev, info.st_ino)


def source(conn):
    rows = conn.execute('SELECT store_id,log_epoch FROM change_source').fetchall()
    if (len(rows) != 1 or any(not isinstance(v, str) or not v for v in rows[0])):
        raise ValueError('consumer source ambiguous')
    return dict(zip(('store_id', 'log_epoch'), rows[0]))


def cursor(conn):
    rows = conn.execute('SELECT id,tx FROM change_cursor').fetchall()
    if (len(rows) != 1 or rows[0][0] != 1 or type(rows[0][1]) is not int
            or not 0 <= rows[0][1] <= 9223372036854775807):
        raise ValueError('consumer cursor ambiguous')
    return rows[0][1]


def prepare(db, before, after, *, expected_cursor, operation):
    evidence = prove_initial_adoption(before, after)
    if (type(expected_cursor) is not int or not 0 <= expected_cursor <= evidence['cut']
            or not valid_operation(operation)):
        raise ValueError('explicit operation and existing source cut required')
    path, inode = consumer_file(db)
    conn = sqlite3.connect(path.as_uri() + '?mode=ro', uri=True, isolation_level=None)
    try:
        conn.execute('PRAGMA query_only=ON')
        conn.execute('BEGIN')
        if conn.execute('SELECT 1 FROM sqlite_schema WHERE name=?', (RECEIPTS,)).fetchone():
            raise ValueError('an earlier adoption migration must not be replaced')
        if source(conn) != evidence['before'] or cursor(conn) != expected_cursor:
            raise ValueError('consumer does not match exact predecessor and cursor')
        baseline = logical_state(conn)
        if consumer_file(path)[1] != inode:
            raise ValueError('consumer file changed')
        return {'schema': SCHEMA, 'operation': operation, 'db': str(path),
                'inode': list(inode), 'cursor': expected_cursor,
                'proof': evidence, 'consumer': baseline}
    finally:
        conn.close()


def read_plan(path, expected_sha256):
    path = Path(path).absolute()
    if any(p.is_symlink() for p in (path, *path.parents)):
        raise ValueError('plan aliases refused')
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, 'rb') as stream:
        info = os.fstat(stream.fileno())
        if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                or info.st_uid != os.geteuid()
                or stat.S_IMODE(info.st_mode) not in (0o400, 0o600)):
            raise ValueError('plan must be private, owned and unaliased')
        raw = stream.read(MAX_PLAN_BYTES + 1)
    if len(raw) > MAX_PLAN_BYTES:
        raise ValueError('plan exceeds budget')
    def unique(pairs):
        out = {}
        for key, value in pairs:
            if key in out:
                raise ValueError('duplicate plan field')
            out[key] = value
        return out
    plan = json.loads(raw, object_pairs_hook=unique)
    validate_plan(plan)
    if identity_hash(plan) != expected_sha256:
        raise ValueError('reviewed plan digest or schema differs')
    return plan


def apply(db, state, plan, before, after, *, expected_sha256):
    # Re-prove the protected snapshots at execution, rather than trusting a
    # caller's JSON claim that two histories happen to be equal.
    validate_plan(plan)
    if identity_hash(plan) != expected_sha256:
        raise ValueError('reviewed plan digest or schema differs')
    if prove_initial_adoption(before, after) != plan['proof']:
        raise ValueError('source evidence differs from reviewed plan')
    path, inode = consumer_file(db)
    if str(path) != plan['db'] or list(inode) != plan['inode']:
        raise ValueError('consumer placement differs from reviewed plan')
    with ConsumerLease(Path(state), path):
        if consumer_file(path)[1] != inode:
            raise ValueError('consumer file changed before custody')
        conn = sqlite3.connect(path.as_uri() + '?mode=rw', uri=True, isolation_level=None)
        try:
            conn.execute('BEGIN IMMEDIATE')
            row = (plan['operation'], expected_sha256, identity_hash(plan['proof']),
                   plan['proof']['before']['store_id'], plan['proof']['before']['log_epoch'],
                   plan['proof']['after']['store_id'], plan['proof']['after']['log_epoch'],
                   plan['cursor'])
            if conn.execute('SELECT 1 FROM sqlite_schema WHERE name=?', (RECEIPTS,)).fetchone():
                schema = conn.execute('SELECT type,name,sql FROM sqlite_schema WHERE tbl_name=?',
                                      (RECEIPTS,)).fetchall()
                def normalized(sql):
                    return re.sub(r'\s+', '', sql or '').rstrip(';').lower()
                # The primary-key autoindex has no SQL; no extra trigger or
                # index may masquerade as this tool's immutable receipt.
                defined = [r for r in schema if r[2] is not None]
                if (len(defined) != 1 or defined[0][:2] != ('table', RECEIPTS)
                        or normalized(defined[0][2]) != normalized(RECEIPT_SCHEMA)):
                    raise ValueError('migration receipt schema changed')
                if (conn.execute('SELECT * FROM source_epoch_migration').fetchall() != [row]
                        or source(conn) != plan['proof']['after']):
                    raise ValueError('conflicting migration receipt or binding')
                conn.rollback()
                return {'status': 'ALREADY_APPLIED', 'plan_sha256': expected_sha256}
            if (source(conn) != plan['proof']['before'] or cursor(conn) != plan['cursor']
                    or logical_state(conn) != plan['consumer']):
                raise ValueError('consumer state changed after review')
            retained = logical_state(conn, exclude=('change_source',))
            conn.execute(RECEIPT_SCHEMA)
            conn.execute('INSERT INTO source_epoch_migration VALUES(?,?,?,?,?,?,?,?)', row)
            conn.execute('UPDATE change_source SET store_id=?,log_epoch=?',
                         (plan['proof']['after']['store_id'], plan['proof']['after']['log_epoch']))
            if (source(conn) != plan['proof']['after'] or cursor(conn) != plan['cursor']
                    or logical_state(conn, exclude=('change_source', RECEIPTS)) != retained
                    or consumer_file(path)[1] != inode):
                raise ValueError('retained custody invariant failed')
            conn.commit()
            return {'status': 'MIGRATED', 'cursor': plan['cursor'], 'plan_sha256': expected_sha256}
        except BaseException:
            if conn.in_transaction:
                conn.rollback()
            raise
        finally:
            conn.close()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    add_version_argument(parser, 'chaski-source-epoch-migrate')
    parser.add_argument('action', choices=('plan', 'apply'))
    parser.add_argument('--db', type=Path, required=True)
    parser.add_argument('--before', type=Path, required=True, help='protected pre-adoption source backup')
    parser.add_argument('--after', type=Path, required=True, help='protected post-adoption source backup')
    parser.add_argument('--plan', type=Path, required=True)
    parser.add_argument('--operation')
    parser.add_argument('--expected-cursor', type=int)
    parser.add_argument('--state', type=Path, help='the normal consumer legacy cursor path')
    parser.add_argument('--expected-plan-sha256')
    args = parser.parse_args(argv)
    if args.action == 'plan':
        if args.operation is None or args.expected_cursor is None:
            parser.error('plan requires operation and exact existing cursor')
        plan = prepare(args.db, args.before, args.after,
                       expected_cursor=args.expected_cursor, operation=args.operation)
        # O_EXCL preserves any prior plan. No secret or row payload is printed.
        fd = os.open(args.plan, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, 'wb') as stream:
            stream.write(canonical(plan) + b'\n')
            stream.flush()
            os.fsync(stream.fileno())
        print(json.dumps({'status': 'PLANNED', 'plan_sha256': identity_hash(plan)}))
    else:
        if args.state is None or args.expected_plan_sha256 is None:
            parser.error('apply requires normal consumer state path and reviewed plan digest')
        plan = read_plan(args.plan, args.expected_plan_sha256)
        print(json.dumps(apply(args.db, args.state, plan, args.before, args.after,
                               expected_sha256=args.expected_plan_sha256)))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
