"""A local copy of the GitHub activity facts, kept by the one change follower.

It lives in the same SQLite file as the change cursor and is written in the same
transaction, so a complete copy is exactly the graph at that cursor. It holds
facts, never conclusions: one that arrives late can change what a run proves.

No command creates it yet. Without its tables the follower does nothing here.

`filling`     facts up to `target_tx` are being read from history; the follower
              puts what comes after into the waiting table
`complete`    the follower applies each transaction as it commits its cursor
`incomplete`  something was missed. Nothing repairs this: `clear` removes the copy
              and `begin` starts another, and only someone who decides to calls them

The follower waits a few seconds for the write lock and then gives up, so every
write here is short: `clear`, `fill` and `drain` work in steps limited by time.

Only `current` says whether the copy may be read. Everything else is UNKNOWN.
"""
from __future__ import annotations

import json
import logging
import os
import shutil
import sqlite3
import time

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
FILE_FACTOR = 3              # the file grows by about 2.5 times the text (measured); the rest is for the WAL
STEP_SECONDS = 0.5           # aim for the whole write lock, COMMIT included; the follower waits up to 5
PAUSE_SECONDS = 0.15         # between steps: a waiting SQLite writer looks at least every 0.1 seconds
BATCH = 500                  # rows in one statement, at most
STEP_ROWS = (20, 200, 50_000)  # rows in one step: least, first, most
CHECKPOINT_BYTES = 4 << 20   # copy the WAL into the file above this, as SQLite does by itself
WAL_BYTES = 64 << 20         # and make it short again above this, which needs the write lock
CACHE_KIB = 64 << 10         # with SQLite's 2 MiB the same pages go to the WAL many times in one step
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


def _has_table(conn, name):
    return conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)).fetchone() is not None


def load(conn):
    """The state row, or None when there is no copy."""
    if not _has_table(conn, "activity_copy_state"):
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
    if not _has_table(conn, "change_source") or conn.execute(
            "SELECT store_id,log_epoch FROM change_source").fetchall() != [(state["store_id"], state["log_epoch"])]:
        raise CopyUnknown("the follower reads another store or log epoch than the activity copy")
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


def _path(conn):
    return next((r[2] for r in conn.execute("PRAGMA database_list") if r[1] == "main"), "")


def _check_disk(conn, needed):
    path = _path(conn)
    if path and shutil.disk_usage(os.path.dirname(path) or ".").free < needed:
        raise CopyUnknown(f"less than {needed} bytes are free on the disk of the activity copy")


def follow(conn, records, since, cursor, source, *, max_bytes=MAX_BYTES, floor=DISK_FLOOR_BYTES):
    """Take one page in the follower's open transaction, before it commits.

    A failure here must not stop the follower, which every other rule needs: only
    this part is rolled back, and the copy is marked. If the mark cannot be
    written either, the error leaves here and the whole page rolls back.

    A full disk is such a case: SQLite ends the whole transaction itself. Nothing
    is lost, but the follower stands still until there is space again. `floor` is
    there to end the copy before that."""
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
        if not conn.in_transaction:
            raise
        conn.execute("ROLLBACK TO activity_copy")
        conn.execute("RELEASE activity_copy")
        reason = str(exc) if isinstance(exc, CopyUnknown) else f"{type(exc).__name__}: {exc}"
        conn.execute("UPDATE activity_copy_state SET status='incomplete',reason=? WHERE id=1", (reason[:300],))
        LOG.error("activity copy UNKNOWN from tx %s: %s. It needs a new fill", since, reason)


class _Step:
    """One short write transaction, then a pause that lets the follower write.

    A look at the clock between two batches is not enough. At 1.4 million facts
    on a busy disk most of the lock time was the COMMIT, 4 to 11 seconds for 300
    scattered facts. So a step also has a number of rows, and the time the last
    one held the lock, with its COMMIT, sets the number for the next.

    SQLite's automatic checkpoint would run inside the COMMIT call, after the
    lock is free. It is off for the step, so that the clock shows only the lock."""
    rows = STEP_ROWS[1]  # learned; shared by all steps of this process
    # The longest time of each kind; a fill run resets them. "lock" is from BEGIN to
    # the end of COMMIT. "lock_unknown" is around a lock whose own time is not known.
    longest = dict.fromkeys(("wait", "lock", "commit", "passive", "truncate", "lock_unknown"), 0.0)

    def __init__(self, conn):
        self.conn = conn

    @staticmethod
    def note(kind, start):
        seconds = time.monotonic() - start
        _Step.longest[kind] = max(_Step.longest[kind], seconds)
        return seconds

    def __enter__(self):
        self.conn.execute(f"PRAGMA cache_size=-{CACHE_KIB}")
        self.automatic = self.conn.execute("PRAGMA wal_autocheckpoint").fetchone()[0]
        self.conn.execute("PRAGMA wal_autocheckpoint=0")
        asked = time.monotonic()
        try:
            self.conn.execute("BEGIN IMMEDIATE")
        except BaseException:  # another writer has the lock; __exit__ will not run
            self.conn.execute(f"PRAGMA wal_autocheckpoint={self.automatic}")
            raise
        finally:
            self.note("wait", asked)
        self.start = time.monotonic()
        self.left = _Step.rows
        return self

    def batch(self):
        """Rows the next statement may take."""
        return min(BATCH, self.left)

    def more(self, rows):
        """Count `rows` as done; is there room for another batch?"""
        self.left -= rows
        return self.left > 0 and time.monotonic() - self.start < STEP_SECONDS

    def __exit__(self, kind, exc, trace):
        ending = time.monotonic()
        try:
            if self.conn.in_transaction:
                self.conn.execute("COMMIT" if kind is None else "ROLLBACK")
            held = self.note("lock", self.start)
        except BaseException:  # SQLite does not say when, or if, the lock was free
            self.note("lock_unknown", self.start)
            raise
        finally:
            self.note("commit", ending)
            self.conn.execute(f"PRAGMA wal_autocheckpoint={self.automatic}")
        if held > STEP_SECONDS:
            _Step.rows = max(STEP_ROWS[0], int(_Step.rows * STEP_SECONDS / held))
        elif self.left <= 0 and held < STEP_SECONDS / 2:
            _Step.rows = min(STEP_ROWS[2], _Step.rows * 2)
        self._checkpoint()
        time.sleep(PAUSE_SECONDS)

    def _wal(self):
        path = _path(self.conn)
        return os.path.getsize(f"{path}-wal") if path and os.path.exists(f"{path}-wal") else 0

    def _checkpoint(self):
        """Copy the WAL into the file, and make it short again when it is large.

        The first call blocks nobody. Beside a second writer it never reaches the
        end, and the WAL grew to 20 times the text. The second call does, but holds
        the write lock, so its time is logged; a reader can make it give up, and
        then a later step does it."""
        if self._wal() <= CHECKPOINT_BYTES:
            return
        start = time.monotonic()
        self.conn.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()
        self.note("passive", start)
        if self._wal() <= WAL_BYTES:
            return
        wait = self.conn.execute("PRAGMA busy_timeout").fetchone()[0]
        self.conn.execute("PRAGMA busy_timeout=500")
        start = time.monotonic()
        try:
            busy = self.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0]
            LOG.info("the WAL was %s in %.2f s, with the write lock", "still in use" if busy else "made short",
                     time.monotonic() - start)
        except sqlite3.OperationalError as exc:
            LOG.warning("the WAL stays as it is after this step (%.2f s): %s", time.monotonic() - start, exc)
        finally:
            self.note("truncate", start)
            self.note("lock_unknown", start)  # a part of it was waiting for the lock and for readers
            self.conn.execute(f"PRAGMA busy_timeout={wait}")


def clear(conn):
    """Remove one part of an old copy; True once nothing is left of it.

    The first step already makes the copy unreadable, so it can stop anywhere."""
    with _Step(conn) as step:
        if load(conn) is None:
            return True
        conn.execute("UPDATE activity_copy_state SET status='incomplete',reason='it is being removed' WHERE id=1")
        for table, key in (("fact", "entity,attribute,value"), ("wait", "tx,seq")):
            while gone := conn.execute(f"DELETE FROM activity_copy_{table} WHERE ({key}) IN"
                                       f" (SELECT {key} FROM activity_copy_{table} LIMIT {step.batch()})").rowcount:
                if not step.more(gone):
                    return False
        for table in ("state", "fact", "wait"):
            conn.execute(f"DROP TABLE activity_copy_{table}")
    return True


def begin(conn, graph, source, *, max_bytes=MAX_BYTES, floor=DISK_FLOOR_BYTES):
    """Start an empty copy at the follower's cursor; the transaction to fill up to.

    The follower sees it with its next page. An old copy must be cleared first."""
    store_id, log_epoch = _source(source)
    with _Step(conn):
        if load(conn) is not None:
            raise CopyUnknown("there is an activity copy already; clear it first")
        reusable = conn.execute("PRAGMA freelist_count").fetchone()[0] * conn.execute("PRAGMA page_size").fetchone()[0]
        _check_disk(conn, floor + max(0, FILE_FACTOR * max_bytes - reusable))
        cursor = conn.execute("SELECT tx FROM change_cursor WHERE id=1").fetchone()
        if cursor is None:
            raise CopyUnknown("the follower has no cursor")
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


def fill(conn, records, since, through, source, *, max_bytes=MAX_BYTES, floor=DISK_FLOOR_BYTES, between=None):
    """Apply history after `since` up to and including `through`; the new position.

    `through` is what the page proves it covers, not its last record. History
    after the target is dropped: the follower has it.

    The page is checked whole before anything is written. A large one takes
    several steps, and only the last moves the position. After a stop the same
    history is applied again from there, in order, which gives the same facts.

    `between` is called between two steps, without the lock; its error stops here."""
    state = _filling(conn)
    if type(through) is not int or through < since:
        raise CopyUnknown(f"the page covers {since} to {through}")
    facts, last = [], (since, float("inf"))
    for fact in _facts(state, records):
        if not last < fact[:2] or fact[0] > through:
            raise CopyUnknown(f"tx {fact[0]} is out of order or outside the page")
        last = fact[:2]
        if fact[0] <= state["target_tx"]:
            facts.append(fact)
    position, at = min(through, state["target_tx"]), 0
    while True:
        with _Step(conn) as step:
            state = _filling(conn)
            if _source(source) != (state["store_id"], state["log_epoch"]):
                raise CopyUnknown("the store or its log epoch has changed")
            if since != state["fill_tx"]:
                raise CopyUnknown(f"the fill stands at tx {state['fill_tx']}, the page starts at {since}")
            _check_disk(conn, floor)
            grown, room = 0, max_bytes - state["bytes"]
            while at < len(facts):
                batch = facts[at:at + step.batch()]
                grown += _apply(conn, batch, room - grown)
                at += len(batch)
                if not step.more(len(batch)):
                    break
            done = at >= len(facts)
            conn.execute("UPDATE activity_copy_state SET fill_tx=?,bytes=bytes+? WHERE id=1",
                         (position if done else since, grown))
        if done:
            return position
        if between is not None:
            between()


def drain(conn, limit=1_000_000):
    """Apply waiting facts in one step, at most `limit`; True once the copy is complete.

    The follower may add more between two steps. Only the step that leaves the
    waiting table empty marks the copy complete."""
    if type(limit) is not int or limit < 1:
        raise ValueError("limit must be a positive integer")
    with _Step(conn) as step:
        state, grown = _filling(conn), 0
        if state["fill_tx"] != state["target_tx"]:
            raise CopyUnknown(f"the fill stands at tx {state['fill_tx']} of {state['target_tx']}")
        while limit > 0:
            facts = conn.execute("SELECT * FROM activity_copy_wait ORDER BY tx,seq LIMIT ?",
                                 (min(limit, step.batch()),)).fetchall()
            grown += _apply(conn, facts) - sum(_size(*f[3:]) for f in facts)
            conn.executemany("DELETE FROM activity_copy_wait WHERE tx=? AND seq=?", [f[:2] for f in facts])
            limit -= len(facts)
            if not facts or not step.more(len(facts)):
                break
        done = not conn.execute("SELECT 1 FROM activity_copy_wait LIMIT 1").fetchone()
        conn.execute("UPDATE activity_copy_state SET bytes=bytes+?,status=? WHERE id=1",
                     (grown, "complete" if done else "filling"))
    return done
