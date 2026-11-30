"""Bounded byte continuity for native initial adoption, never a general restore.

Application pages and their positions must be identical. Only validated schema,
epoch/ownership metadata and corresponding freelist allocation may differ.
Compaction, auto-vacuum and external virtual-table storage are not supported.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import re
import struct
import time

MAX_AUX_PAGES = 65_536
MAX_SCHEMA_BYTES = 16 * 1024**2
METADATA = frozenset(('sqlite_schema', 'log_epoch', 'ownership_enforcement'))
PROOF_SCHEMA = 'chaski-initial-adoption-proof/v2'


def application_ranges(page_count, excluded):
    """Compact complement; do not allocate a set proportional to store size."""
    if type(page_count) is not int or not 1 <= page_count <= 0xfffffffe:
        raise ValueError('invalid SQLite page count')
    if (len(excluded) > 2 * MAX_AUX_PAGES
            or any(type(p) is not int or not 1 <= p <= page_count for p in excluded)):
        raise ValueError('invalid excluded page coverage')
    result, start = [], 1
    for page in sorted(excluded):
        if start < page:
            result.append((start, page - 1))
        start = page + 1
    if start <= page_count:
        result.append((start, page_count))
    return tuple(result)


def freelist_pages(read_page, page_size, page_count, first, count):
    """Validate every trunk/leaf, including cycles, aliases and count mismatch."""
    if (type(count) is not int or not 0 <= count <= MAX_AUX_PAGES
            or type(first) is not int or not 0 <= first <= page_count
            or bool(first) != bool(count)):
        raise ValueError('freelist exceeds bounded profile')
    seen, trunk = set(), first
    while trunk:
        if not 2 <= trunk <= page_count or trunk in seen or len(seen) >= count:
            raise ValueError('invalid freelist trunk')
        seen.add(trunk)
        data = read_page(trunk)
        if len(data) != page_size:
            raise ValueError('short freelist page')
        following, leaves = struct.unpack_from('>II', data)
        if leaves > (page_size - 8) // 4 or len(seen) + leaves > count:
            raise ValueError('invalid freelist leaf count')
        for offset in range(8, 8 + 4 * leaves, 4):
            leaf = struct.unpack_from('>I', data, offset)[0]
            if not 2 <= leaf <= page_count or leaf in seen:
                raise ValueError('invalid or aliased freelist leaf')
            seen.add(leaf)
        trunk = following
    if len(seen) != count:
        raise ValueError('freelist coverage incomplete')
    return frozenset(seen)


def _canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'),
                      ensure_ascii=True, allow_nan=False).encode()


def _schema(conn):
    rows, size = [], 0
    virtual = set()
    for index, table in enumerate(conn.execute('PRAGMA table_list')):
        if index >= 4098:
            raise ValueError('schema exceeds page-proof budget')
        if table[2] == 'virtual':
            virtual.add(table[1])
    for row in conn.execute('SELECT rowid,type,name,tbl_name,rootpage,sql '
                            'FROM sqlite_schema ORDER BY rowid LIMIT 4097'):
        rows.append(row)
        size += len(_canonical(row))
        if len(rows) > 4096 or size > MAX_SCHEMA_BYTES:
            raise ValueError('schema exceeds page-proof budget')
        sql = row[5] or ''
        if row[2] in virtual:
            # Match the complete declaration prefix, including a quoted table
            # name. A USING phrase inside a name/comment is not a module token.
            identifier = r'(?:[A-Za-z_][A-Za-z0-9_$]*|"(?:[^"]|"")*"|`(?:[^`]|``)*`|\[[^\]]*\])'
            module = re.match(r'\s*CREATE\s+VIRTUAL\s+TABLE\s+'
                              r'(?:IF\s+NOT\s+EXISTS\s+)?' + identifier
                              + r'\s+USING\s+([A-Za-z][A-Za-z0-9_]*)\s*(?:\(|$)', sql, re.I)
            if not module or module[1].lower() not in ('fts3', 'fts4', 'fts5', 'fts5vocab',
                                                      'rtree', 'rtree_i32'):
                raise ValueError('external or unknown virtual-table storage')
    return rows


def _image(conn, path, max_file_bytes, deadline):
    path = Path(path)
    with path.open('rb') as stream:
        header = stream.read(100)
        if len(header) != 100 or header[:16] != b'SQLite format 3\0':
            raise ValueError('invalid SQLite file header')
        page_size = struct.unpack_from('>H', header, 16)[0]
        page_size = 65536 if page_size == 1 else page_size
        count = struct.unpack_from('>I', header, 28)[0]
        if (page_size not in (512, 1024, 2048, 4096, 8192, 16384, 32768, 65536)
                or not 1 <= count <= 0xfffffffe or count * page_size != path.stat().st_size
                or count * page_size > max_file_bytes
                or header[18:20] != b'\1\1' or header[20] != 0
                or struct.unpack_from('>I', header, 52)[0] != 0
                or struct.unpack_from('>I', header, 64)[0] != 0
                or header[72:92] != bytes(20)
                or header[24:28] != header[92:96]
                or conn.execute('PRAGMA auto_vacuum').fetchone()[0] != 0
                or conn.execute('PRAGMA page_count').fetchone()[0] != count
                or conn.execute('PRAGMA page_size').fetchone()[0] != page_size):
            raise ValueError('unsupported standalone SQLite page profile')

        def read_page(number):
            if time.monotonic() > deadline:
                raise ValueError('page proof deadline exceeded')
            stream.seek((number - 1) * page_size)
            return stream.read(page_size)

        first, free_count = struct.unpack_from('>II', header, 32)
        free = freelist_pages(read_page, page_size, count, first, free_count)
    schema = _schema(conn)
    meta = set()
    for name, number, kind in conn.execute("SELECT name,pageno,pagetype FROM dbstat WHERE name IN "
                                     "('sqlite_schema','log_epoch','ownership_enforcement') "
                                     'LIMIT 65537'):
        if (name not in METADATA or kind not in ('internal', 'leaf', 'overflow')
                or type(number) is not int or not 1 <= number <= count
                or number in meta or len(meta) >= MAX_AUX_PAGES):
            raise ValueError('metadata page coverage invalid')
        meta.add(number)
    roots = {row[2]: row[4] for row in schema if row[1] == 'table' and row[2] in METADATA}
    if (1 not in meta or roots.get('log_epoch') not in meta
            or ('ownership_enforcement' in roots and roots['ownership_enforcement'] not in meta)
            or meta & free):
        raise ValueError('metadata/freelist coverage incomplete')
    # Only file counters, schema cookie, freelist/page counts and writer-version
    # bookkeeping may differ. Application id, encoding and user version may not.
    stable_header = header[:24] + header[44:92]
    return dict(page_size=page_size, count=count, free=free, meta=frozenset(meta),
                schema=schema, stable_header=stable_header)


def _validate_allocated_coverage(conn, image, deadline):
    # A corrupt predecessor must not disguise an application page as metadata
    # or free. A bitmap detects aliases without an object per database page.
    seen = bytearray((image['count'] + 8) // 8)
    count = 0
    for number, kind in conn.execute('SELECT pageno,pagetype FROM dbstat'):
        if time.monotonic() > deadline:
            raise ValueError('page proof deadline exceeded')
        if (type(number) is not int or not 1 <= number <= image['count']
                or kind not in ('internal', 'leaf', 'overflow') or number in image['free']):
            raise ValueError('invalid allocated page coverage')
        offset, bit = divmod(number, 8)
        mask = 1 << bit
        if seen[offset] & mask:
            raise ValueError('aliased allocated page')
        seen[offset] |= mask
        count += 1
    pending_byte_page = (0x40000000 // image['page_size']) + 1
    reserved = int(pending_byte_page <= image['count'])
    if reserved and (seen[pending_byte_page // 8] & (1 << (pending_byte_page % 8))
                     or pending_byte_page in image['free']):
        raise ValueError('reserved locking page is allocated')
    if count + len(image['free']) + reserved != image['count']:
        raise ValueError('allocated page coverage incomplete')


def _digest(path, ranges, page_size, schema, deadline):
    h = hashlib.sha256(b'chaski/sqlite-application-pages/v1\0')
    h.update(_canonical([page_size, schema]))
    pages = 0
    with Path(path).open('rb') as stream:
        for first, last in ranges:
            h.update(struct.pack('>QQ', first, last))
            stream.seek((first - 1) * page_size)
            remaining = (last - first + 1) * page_size
            pages += last - first + 1
            while remaining:
                if time.monotonic() > deadline:
                    raise ValueError('page proof deadline exceeded')
                raw = stream.read(min(8 * 1024**2, remaining))
                if not raw:
                    raise ValueError('short application page range')
                h.update(raw)
                remaining -= len(raw)
    return dict(sha256=h.hexdigest(), pages=pages, bytes=pages * page_size,
                page_size=page_size)


def unchanged_page_history(old, new, before, after, *, max_file_bytes, max_seconds):
    """Conservative continuity: no application page may move or change a byte."""
    deadline = time.monotonic() + max_seconds
    for conn in (old, new):
        conn.set_progress_handler(lambda: int(time.monotonic() > deadline), 10000)
    a = _image(old, before, max_file_bytes, deadline)
    b = _image(new, after, max_file_bytes, deadline)
    _validate_allocated_coverage(old, a, deadline)
    app_a = [row for row in a['schema'] if row[3] not in ('log_epoch', 'ownership_enforcement')]
    app_b = [row for row in b['schema'] if row[3] not in ('log_epoch', 'ownership_enforcement')]
    if a['page_size'] != b['page_size'] or a['stable_header'] != b['stable_header'] or app_a != app_b:
        raise ValueError('application schema or page format changed')
    ranges_a = application_ranges(a['count'], a['meta'] | a['free'])
    ranges_b = application_ranges(b['count'], b['meta'] | b['free'])
    if ranges_a != ranges_b:
        raise ValueError('application page allocation changed')
    # Equal complements alone is insufficient: an application page cannot be
    # relabelled metadata or free. Check both transitions explicitly.
    new_meta = (b['meta'] - a['meta']) - a['free']
    old_meta = (a['meta'] - b['meta']) - b['free']
    if ((a['free'] - b['free']) - b['meta'] or (b['free'] - a['free']) - a['meta']
            or any(not a['count'] < p <= b['count'] for p in new_meta)
            or any(not b['count'] < p <= a['count'] for p in old_meta)):
        raise ValueError('unrelated metadata/freelist allocation changed')
    prior = _digest(before, ranges_a, a['page_size'], app_a, deadline)
    following = _digest(after, ranges_b, b['page_size'], app_b, deadline)
    if prior != following or not prior['pages']:
        raise ValueError('source state or history changed: application pages differ')
    return prior


def validate_history(digest, max_file_bytes):
    """Strict wire contract; pages must never be interpreted as logical rows."""
    if (not isinstance(digest, dict)
            or set(digest) != {'sha256', 'pages', 'bytes', 'page_size'}
            or not isinstance(digest['sha256'], str)
            or not re.fullmatch('[a-f0-9]{64}', digest['sha256'])
            or type(digest['page_size']) is not int
            or digest['page_size'] not in (512, 1024, 2048, 4096, 8192, 16384, 32768, 65536)
            or type(digest['pages']) is not int or digest['pages'] <= 0
            or type(digest['bytes']) is not int
            or not 0 < digest['bytes'] <= max_file_bytes
            or digest['pages'] * digest['page_size'] != digest['bytes']):
        raise ValueError('invalid bounded page history digest')
