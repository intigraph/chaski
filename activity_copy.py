"""A local copy of the GitHub activity facts, kept by the one change follower.

It lives in the same SQLite file as the change cursor and is written in the same
transaction, so a complete copy is exactly the graph at that cursor. It holds
facts, never conclusions: one that arrives late can change what a run proves.

No command creates it yet. Without its tables the follower does nothing here.

`filling`     facts up to `target_tx` are being read from history; the follower
              puts what comes after into the waiting table
`complete`    the follower applies each transaction as it commits its cursor
`incomplete`  something was missed. Nothing repairs this: `begin` starts again,
              and only someone who decides to calls it

Only `current` says whether the copy may be read. Everything else is UNKNOWN.
"""
from __future__ import annotations

import json
import logging
import os
import shutil

from emitter import ProtocolError

LOG = logging.getLogger("chaski.activity_copy")
AEGIS = "http://aegis.gastown.local/ontology/"
TYPE = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type"
# Everything the workflow run rule reads. Facts are kept by predicate and never
# by the type of their subject: the type can arrive in a later transaction.
PREDICATES = frozenset({TYPE} | {AEGIS + name for name in (
    "inGitHubRepository", "githubFullName", "githubEventKind", "aboutGitHubEntity", "occurredAt",
    "commitSha", "githubBaseRef", "githubStatus", "githubConclusion", "githubRunAttempt",
    "githubRunStartedAt", "githubRunPullRequests", "githubCreatedAt", "githubName", "githubUrl",
    "githubAppId", "githubWorkflowId", "githubRunEvent")})
MAX_BYTES = 1 << 30          # text in the copy and its waiting table together
DISK_FLOOR_BYTES = 2 << 30   # free space the copy leaves to the inbox and the cursor
SCHEMA = (
    "CREATE TABLE activity_copy_state (id INTEGER PRIMARY KEY CHECK(id=1), graph TEXT NOT NULL,"
    " predicates TEXT NOT NULL, store_id TEXT NOT NULL, log_epoch TEXT NOT NULL,"
    " status TEXT NOT NULL CHECK(status IN ('filling','complete','incomplete')), reason TEXT,"
    " applied_tx INTEGER NOT NULL, target_tx INTEGER NOT NULL, fill_tx INTEGER NOT NULL,"
    " bytes INTEGER NOT NULL)",
    "CREATE TABLE activity_copy_fact (entity TEXT NOT NULL, attribute TEXT NOT NULL, value TEXT NOT NULL,"
    " PRIMARY KEY (entity,attribute,value)) WITHOUT ROWID",
    "CREATE INDEX activity_copy_fact_value ON activity_copy_fact(attribute,value)",
    "CREATE TABLE activity_copy_wait (tx INTEGER NOT NULL, seq INTEGER NOT NULL, op TEXT NOT NULL,"
    " entity TEXT NOT NULL, attribute TEXT NOT NULL, value TEXT NOT NULL, PRIMARY KEY (tx,seq)) WITHOUT ROWID",
)
FIELDS = ("graph", "predicates", "store_id", "log_epoch", "status", "reason", "applied_tx", "target_tx",
          "fill_tx", "bytes")


class CopyUnknown(RuntimeError):
    """The copy cannot be trusted, or this step would make it wrong."""


def _definition():
    return json.dumps(sorted(PREDICATES))


def load(conn):
    """The state row, or None when there is no copy."""
    if not conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='activity_copy_state'").fetchone():
        return None
    row = conn.execute(f"SELECT {','.join(FIELDS)} FROM activity_copy_state WHERE id=1").fetchone()
    return dict(zip(FIELDS, row)) if row else None


def current(conn):
    """The transaction the copy stands for, or CopyUnknown with the reason.

    Call it in the read transaction that then reads the facts."""
    state = load(conn)
    if state is None:
        raise CopyUnknown("there is no activity copy")
    if state["status"] != "complete":
        raise CopyUnknown(f"the activity copy is {state['status']}: {state['reason'] or 'the first fill is not done'}")
    if state["predicates"] != _definition():
        raise CopyUnknown("the activity copy holds another set of predicates")
    cursor = conn.execute("SELECT tx FROM change_cursor WHERE id=1").fetchone()
    if cursor is None or cursor[0] != state["applied_tx"]:
        raise CopyUnknown(f"the activity copy stands at tx {state['applied_tx']}, the cursor at "
                          f"{cursor[0] if cursor else 'none'}")
    return state["applied_tx"]


def _source(source):
    pair = tuple(source.get(k) for k in ("store_id", "log_epoch")) if isinstance(source, dict) else (None, None)
    if not all(isinstance(v, str) and v for v in pair):
        raise CopyUnknown("the change page does not name its source")
    return pair


def _facts(state, records):
    """(tx, seq, op, entity, attribute, value) for each record the copy keeps."""
    for r in records:
        if r.get("graph") != state["graph"] or r.get("attribute") not in PREDICATES:
            continue
        op, key = r["op"], "old_value" if r["op"] == "retract" else "value"
        # Neither appears in this graph today. Both would need rules of their own.
        if op not in ("assert", "retract") or op == "assert" and r.get("valid_to") is not None:
            raise CopyUnknown(f"tx {r['tx']} holds a {'time-limited fact' if op == 'assert' else op}")
        if key not in r or not isinstance(r.get("entity"), str):
            raise CopyUnknown(f"tx {r['tx']} does not say which value it changes")
        yield (r["tx"], r["sequence"], op, r["entity"], r["attribute"],
               json.dumps(r[key], sort_keys=True, separators=(",", ":")))


def _size(entity, attribute, value):
    return len(entity) + len(attribute) + len(value)


def _bounded(grown, room):
    if room is not None and grown > room:
        raise CopyUnknown("the activity copy would pass its size limit")


def _apply(conn, facts, room=None):
    """Apply facts in order; the change in stored text. At most `room` is added."""
    grown = 0
    for _, _, op, *fact in facts:
        if op == "assert":
            done = conn.execute("INSERT OR IGNORE INTO activity_copy_fact VALUES (?,?,?)", fact)
            grown += _size(*fact) * done.rowcount
        else:  # a fact the copy does not hold needs no retraction
            done = conn.execute("DELETE FROM activity_copy_fact WHERE entity=? AND attribute=? AND value=?", fact)
            grown -= _size(*fact) * done.rowcount
        _bounded(grown, room)
    return grown


def _check_disk(conn, floor):
    path = next((r[2] for r in conn.execute("PRAGMA database_list") if r[1] == "main"), "")
    if path and shutil.disk_usage(os.path.dirname(path) or ".").free < floor:
        raise CopyUnknown(f"less than {floor} bytes are free on the disk of the activity copy")


def follow(conn, records, since, cursor, source, *, max_bytes=MAX_BYTES, floor=DISK_FLOOR_BYTES):
    """Take one page in the follower's open transaction, before it commits.

    A failure here must not stop the follower, which every other rule needs: only
    this part is rolled back, and the copy is marked. If the mark cannot be
    written either, the error leaves here and the whole page rolls back."""
    if not conn.in_transaction:
        raise ProtocolError("the activity copy needs the follower's transaction")
    state = load(conn)
    if state is None or state["status"] == "incomplete":
        return
    conn.execute("SAVEPOINT activity_copy")
    try:
        if state["predicates"] != _definition():
            raise CopyUnknown("the set of predicates has changed")
        if _source(source) != (state["store_id"], state["log_epoch"]):
            raise CopyUnknown("the store or its log epoch has changed")
        if state["applied_tx"] != since:
            raise CopyUnknown(f"the cursor went from tx {state['applied_tx']} to {since} without the copy")
        _check_disk(conn, floor)
        facts, grown, room = _facts(state, records), 0, max_bytes - state["bytes"]
        if state["status"] == "complete":
            grown = _apply(conn, facts, room)
        else:
            for fact in facts:
                conn.execute("INSERT INTO activity_copy_wait VALUES (?,?,?,?,?,?)", fact)
                grown += _size(*fact[3:])
                _bounded(grown, room)
        conn.execute("UPDATE activity_copy_state SET applied_tx=?,bytes=bytes+? WHERE id=1", (cursor, grown))
        conn.execute("RELEASE activity_copy")
    except Exception as exc:  # noqa: BLE001 — any failure ends the copy, not the follower
        conn.execute("ROLLBACK TO activity_copy")
        conn.execute("RELEASE activity_copy")
        reason = str(exc) if isinstance(exc, CopyUnknown) else f"{type(exc).__name__}: {exc}"
        conn.execute("UPDATE activity_copy_state SET status='incomplete',reason=? WHERE id=1", (reason[:300],))
        LOG.error("activity copy UNKNOWN from tx %s: %s. It needs a new fill", since, reason)


class _Step:
    """One short write transaction of the fill."""
    def __init__(self, conn):
        self.conn = conn

    def __enter__(self):
        self.conn.execute("BEGIN IMMEDIATE")
        return self.conn

    def __exit__(self, kind, exc, trace):
        if self.conn.in_transaction:
            self.conn.execute("COMMIT" if kind is None else "ROLLBACK")


def begin(conn, graph, source):
    """Start an empty copy at the follower's cursor; the transaction to fill up to.

    It replaces a copy that exists. The follower sees it with its next page."""
    store_id, log_epoch = _source(source)
    with _Step(conn):
        cursor = conn.execute("SELECT tx FROM change_cursor WHERE id=1").fetchone()
        if cursor is None:
            raise CopyUnknown("the follower has no cursor")
        for table in ("state", "fact", "wait"):
            conn.execute(f"DROP TABLE IF EXISTS activity_copy_{table}")
        for statement in SCHEMA:
            conn.execute(statement)
        conn.execute("INSERT INTO activity_copy_state VALUES (1,?,?,?,?,'filling',NULL,?,?,0,0)",
                     (graph, _definition(), store_id, log_epoch, cursor[0], cursor[0]))
    return cursor[0]


def _filling(conn):
    state = load(conn)
    if state is None or state["status"] != "filling" or state["predicates"] != _definition():
        raise CopyUnknown(f"the activity copy is not being filled ({state and (state['reason'] or state['status'])})")
    return state


def fill(conn, records, since, through, source, *, max_bytes=MAX_BYTES, floor=DISK_FLOOR_BYTES):
    """Apply history after `since` up to and including `through`; the new position.

    `through` is what the page proves it covers, not its last record. History
    after the target is dropped: the follower has it."""
    with _Step(conn):
        state = _filling(conn)
        if _source(source) != (state["store_id"], state["log_epoch"]):
            raise CopyUnknown("the store or its log epoch has changed")
        if since != state["fill_tx"] or type(through) is not int or through < since:
            raise CopyUnknown(f"the fill stands at tx {state['fill_tx']}, the page covers {since} to {through}")
        _check_disk(conn, floor)

        def history():
            last = (since, float("inf"))
            for fact in _facts(state, records):
                if not last < fact[:2] or fact[0] > through:
                    raise CopyUnknown(f"tx {fact[0]} is out of order or outside the page")
                last = fact[:2]
                if fact[0] <= state["target_tx"]:
                    yield fact
        grown = _apply(conn, history(), max_bytes - state["bytes"])
        position = min(through, state["target_tx"])
        conn.execute("UPDATE activity_copy_state SET fill_tx=?,bytes=bytes+? WHERE id=1", (position, grown))
    return position


def drain(conn, limit=2000):
    """Apply up to `limit` waiting facts; True once the copy is complete.

    The follower may add more between two steps. Only the step that leaves the
    waiting table empty marks the copy complete."""
    if type(limit) is not int or limit < 1:
        raise ValueError("limit must be a positive integer")
    with _Step(conn):
        state = _filling(conn)
        if state["fill_tx"] != state["target_tx"]:
            raise CopyUnknown(f"the fill stands at tx {state['fill_tx']} of {state['target_tx']}")
        facts = conn.execute("SELECT * FROM activity_copy_wait ORDER BY tx,seq LIMIT ?", (limit,)).fetchall()
        grown = _apply(conn, facts)
        conn.executemany("DELETE FROM activity_copy_wait WHERE tx=? AND seq=?", [f[:2] for f in facts])
        grown -= sum(_size(*f[3:]) for f in facts)
        done = not conn.execute("SELECT 1 FROM activity_copy_wait LIMIT 1").fetchone()
        conn.execute("UPDATE activity_copy_state SET bytes=bytes+?,status=? WHERE id=1",
                     (grown, "complete" if done else "filling"))
    return done
