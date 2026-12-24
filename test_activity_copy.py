import json
import random
import sqlite3
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

import activity_copy as ac
from incremental import ChangeFeed

G = "https://example.org/github"
SOURCE = {"store_id": "s1", "log_epoch": "e1"}
STATUS, NAME = ac.AEGIS + "githubStatus", ac.AEGIS + "githubName"


@pytest.fixture(autouse=True)
def room(monkeypatch):
    monkeypatch.setattr(ac.shutil, "disk_usage", lambda path: SimpleNamespace(free=1 << 40))
    monkeypatch.setattr(ac, "PAUSE_SECONDS", 0)


@pytest.fixture(autouse=True)
def steps_of_known_size(monkeypatch):
    """A step learns its size from the clock. Here it is large, and 500 rows once the time is up."""
    monkeypatch.setattr(ac, "STEP_ROWS", (500, 50_000, 50_000))
    monkeypatch.setattr(ac._Step, "rows", 50_000)


def rec(tx, seq, value, op="assert", entity="run1", attribute=STATUS, graph=G, **more):
    key = "old_value" if op == "retract" else "value"
    return {"tx": tx, "sequence": seq, "op": op, "graph": graph, "entity": entity, "attribute": attribute,
            key: value, "valid_to": None, **more}


def page(records, cursor, source=SOURCE):
    return {"records": records, "next_tx": cursor, "watermark_tx": cursor, "source": source}


def connect(path):
    conn = sqlite3.connect(path, isolation_level=None, timeout=5)
    conn.execute("PRAGMA synchronous=OFF")   # hundreds of small commits; no test here cuts the power
    return conn


class Follower:
    """The real ChangeFeed over a file, with one ordinary emitter beside the copy."""
    def __init__(self, path, cursor=0):
        self.path = path
        self.conn = connect(path)
        self.conn.executescript(
            "CREATE TABLE IF NOT EXISTS change_cursor(id INTEGER PRIMARY KEY CHECK(id=1), tx INTEGER NOT NULL);"
            f"INSERT OR IGNORE INTO change_cursor VALUES(1,{cursor});"
            "CREATE TABLE IF NOT EXISTS change_inbox(emitter,tx,seq,payload,PRIMARY KEY(emitter,tx,seq));"
            "CREATE TABLE IF NOT EXISTS change_source(store_id TEXT NOT NULL,log_epoch TEXT NOT NULL);"
            "INSERT INTO change_source SELECT 's1','e1' WHERE NOT EXISTS (SELECT 1 FROM change_source);")
        runner = SimpleNamespace(accepts=lambda r: True, emitter=SimpleNamespace(label="other"))
        self.feed = ChangeFeed(None, [runner], conn=self.conn)

    @property
    def cursor(self):
        return self.conn.execute("SELECT tx FROM change_cursor").fetchone()[0]

    def take(self, records, cursor, source=SOURCE):
        self.feed.accept_page(page(records, cursor, source), self.cursor, stream_id=cursor)

    def inbox(self):
        return self.conn.execute("SELECT COUNT(*) FROM change_inbox").fetchone()[0]


def facts(conn):
    return {(e, a, json.dumps(json.loads(v))) for e, a, v in conn.execute("SELECT * FROM activity_copy_fact")}


def replay(records):
    live = set()
    for r in records:
        if r["graph"] == G and r["attribute"] in ac.PREDICATES:
            fact = (r["entity"], r["attribute"], json.dumps(r.get("value", r.get("old_value"))))
            live.add(fact) if r["op"] == "assert" else live.discard(fact)
    return live


def complete(tmp_path, cursor=0):
    f = Follower(tmp_path / "emitter.db", cursor)
    ac.begin(f.conn, G, SOURCE)
    if cursor:
        ac.fill(f.conn, [], 0, cursor, SOURCE)
    assert ac.drain(f.conn) is True
    return f


def test_without_a_copy_the_follower_writes_nothing_new(tmp_path):
    f = Follower(tmp_path / "emitter.db")
    f.take([rec(1, 0, "completed")], 1)
    tables = {r[0] for r in f.conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert tables == {"change_cursor", "change_inbox", "change_source"}
    assert (f.cursor, f.inbox()) == (1, 1)
    with pytest.raises(ac.CopyUnknown, match="no activity copy"):
        ac.current(f.conn)


def test_a_retraction_ends_only_its_own_value(tmp_path):
    f = complete(tmp_path)
    f.take([rec(1, 0, "queued"), rec(1, 1, "completed"), rec(1, 2, 7), rec(1, 3, "7")], 1)
    f.take([rec(2, 0, "queued", "retract"), rec(2, 1, 7, "retract")], 2)
    assert facts(f.conn) == {("run1", STATUS, '"completed"'), ("run1", STATUS, '"7"')}
    assert ac.current(f.conn) == 2


def test_facts_are_kept_whatever_the_subject_is(tmp_path):
    """The type may come later, so nothing is left out for lack of one."""
    f = complete(tmp_path)
    f.take([rec(1, 0, "CI", attribute=NAME), rec(1, 1, "x", attribute="urn:other"), rec(1, 2, "x", graph="ROOT")], 1)
    f.take([rec(2, 0, {"ref": ac.AEGIS + "GitHubWorkflowRun"}, attribute=ac.TYPE)], 2)
    assert {a for _, a, _ in facts(f.conn)} == {NAME, ac.TYPE}


def test_a_transaction_without_github_facts_still_moves_the_copy(tmp_path):
    f = complete(tmp_path)
    f.take([rec(5, 0, "x", graph="ROOT")], 5)
    assert ac.current(f.conn) == 5


@pytest.mark.parametrize("bad,why", [
    (lambda f: f.take([rec(2, 0, "x", "tombstone")], 2), "tombstone"),
    (lambda f: f.take([rec(2, 0, "x", valid_to="2030-01-01")], 2), "time-limited"),
    (lambda f: f.take([{k: v for k, v in rec(2, 0, "x", "retract").items() if k != "old_value"}], 2), "which value"),
])
def test_what_the_copy_cannot_hold_ends_the_copy_and_not_the_follower(tmp_path, caplog, bad, why):
    f = complete(tmp_path)
    f.take([rec(1, 0, "queued")], 1)
    before = facts(f.conn)
    bad(f)
    assert (f.cursor, f.inbox()) == (2, 2)       # the other rules go on
    assert facts(f.conn) == before               # nothing of the page stayed
    with pytest.raises(ac.CopyUnknown, match=why):
        ac.current(f.conn)
    f.take([rec(3, 0, "completed")], 3)          # it stays UNKNOWN and is said once
    assert facts(f.conn) == before and f.cursor == 3
    assert sum("activity copy UNKNOWN" in r.getMessage() for r in caplog.records) == 1


def test_a_failure_in_the_middle_of_a_page_leaves_no_part_of_it(tmp_path):
    f = complete(tmp_path)
    f.take([rec(1, 0, "queued"), rec(1, 1, "x", "tombstone")], 1)
    assert facts(f.conn) == set() and f.cursor == 1


def test_a_cursor_that_moved_without_the_copy_is_noticed(tmp_path):
    """An older Chaski, a cursor jump, a restored file: all look like this."""
    f = complete(tmp_path)
    f.conn.execute("UPDATE change_cursor SET tx=9")
    with pytest.raises(ac.CopyUnknown, match="the cursor at 9"):
        ac.current(f.conn)
    f.take([rec(10, 0, "queued")], 10)
    with pytest.raises(ac.CopyUnknown, match="without the copy"):
        ac.current(f.conn)


def test_an_installation_without_the_module_still_follows(tmp_path):
    f = complete(tmp_path)
    code = ("import sys\nsys.modules['activity_copy'] = None\n"
            "class Gone:\n    def find_spec(self, name, path=None, target=None):\n"
            "        if name == 'activity_copy': raise ModuleNotFoundError(name=name)\n"
            "del sys.modules['activity_copy']; sys.meta_path.insert(0, Gone())\n"
            "import sqlite3, incremental\nassert incremental.activity_copy is None\n"
            "from types import SimpleNamespace as N\n"
            "c = sqlite3.connect(sys.argv[1], isolation_level=None)\n"
            "feed = incremental.ChangeFeed(None, [N(accepts=lambda r: True, emitter=N(label='x'))], conn=c)\n"
            "feed.accept_page({'records': [], 'next_tx': 4, 'watermark_tx': 4, "
            "'source': {'store_id': 's1', 'log_epoch': 'e1'}}, 0, stream_id=4)\n")
    subprocess.run([sys.executable, "-c", code, str(f.path)], check=True, cwd=Path(ac.__file__).parent)
    assert f.cursor == 4
    with pytest.raises(ac.CopyUnknown, match="stands at tx 0, the cursor at 4"):
        ac.current(f.conn)


@pytest.mark.parametrize("source", [None, {}, {"store_id": "s1"}, {"store_id": "s1", "log_epoch": "e2"}])
def test_another_or_unnamed_store_ends_the_copy(tmp_path, source):
    f = complete(tmp_path)
    f.feed.accept_page(page([rec(1, 0, "queued")], 1, source), 0)   # the polling path checks no source itself
    assert f.cursor == 1
    with pytest.raises(ac.CopyUnknown):
        ac.current(f.conn)


def test_a_new_set_of_predicates_needs_a_new_fill(tmp_path, monkeypatch):
    f = complete(tmp_path)
    monkeypatch.setattr(ac, "PREDICATES", ac.PREDICATES | {"urn:new"})
    with pytest.raises(ac.CopyUnknown, match="another set"):
        ac.current(f.conn)
    f.take([rec(1, 0, "queued")], 1)
    assert ac.load(f.conn)["status"] == "incomplete"


@pytest.mark.parametrize("limits", [{"max_bytes": 200}, {"floor": 1 << 50}])
@pytest.mark.parametrize("filling", [False, True])
def test_the_limits_stop_the_copy_and_not_the_follower(tmp_path, monkeypatch, limits, filling):
    f = complete(tmp_path)
    if filling:
        assert ac.clear(f.conn)
        ac.begin(f.conn, G, SOURCE)
    real = ac.follow
    monkeypatch.setattr(ac, "follow", lambda *a: real(*a, **limits))
    f.take([rec(1, i, "x" * 50 + str(i)) for i in range(9)], 1)
    state = ac.load(f.conn)
    assert state["status"] == "incomplete" and ("limit" in state["reason"] or "free" in state["reason"])
    assert (f.cursor, f.inbox(), facts(f.conn)) == (1, 9, set())


def test_if_the_mark_cannot_be_written_the_whole_page_rolls_back(tmp_path):
    f = complete(tmp_path)
    f.conn.execute("CREATE TRIGGER full BEFORE UPDATE ON activity_copy_state"
                   " BEGIN SELECT RAISE(ABORT,'disk full'); END")
    with pytest.raises(sqlite3.Error):
        f.take([rec(1, 0, "queued")], 1)
    assert (f.cursor, f.inbox(), facts(f.conn)) == (0, 0, set())
    f.conn.execute("DROP TRIGGER full")
    f.take([rec(1, 0, "queued")], 1)             # the same page again, now whole
    assert ac.current(f.conn) == 1 and len(facts(f.conn)) == 1


def test_a_lost_transaction_is_never_repaired_by_a_savepoint(tmp_path):
    """SQLite itself ends the transaction on some errors. Then nothing may commit."""
    f = complete(tmp_path)
    f.conn.execute("CREATE TRIGGER gone BEFORE INSERT ON activity_copy_fact BEGIN SELECT RAISE(ROLLBACK,'gone'); END")
    with pytest.raises(sqlite3.Error, match="gone"):     # the cause, not a failed rollback
        f.take([rec(1, 0, "queued")], 1)
    assert (f.cursor, f.inbox()) == (0, 0) and not f.conn.in_transaction


def test_the_fill_refuses_gaps_and_wrong_pages(tmp_path):
    f = Follower(tmp_path / "emitter.db", 10)
    assert ac.begin(f.conn, G, SOURCE) == 10
    with pytest.raises(ac.CopyUnknown, match="filling"):
        ac.current(f.conn)
    for args in (([], 1, 5, SOURCE), ([], 0, 5, {"store_id": "s2", "log_epoch": "e1"}),
                 ([], 0, 5, None), ([rec(6, 0, "x")], 0, 5, SOURCE), ([rec(3, 0, "x"), rec(2, 0, "y")], 0, 5, SOURCE)):
        with pytest.raises(ac.CopyUnknown):
            ac.fill(f.conn, *args)
        assert facts(f.conn) == set() and ac.load(f.conn)["fill_tx"] == 0
    with pytest.raises(ac.CopyUnknown, match="stands at tx 0 of 10"):
        ac.drain(f.conn)
    # A page that goes past the target: the follower already has the rest.
    assert ac.fill(f.conn, [rec(4, 0, "old"), rec(12, 0, "new")], 0, 12, SOURCE) == 10
    assert ac.drain(f.conn) is True and facts(f.conn) == {("run1", STATUS, '"old"')}


def test_the_target_may_hold_no_github_fact(tmp_path):
    f = Follower(tmp_path / "emitter.db", 10)
    ac.begin(f.conn, G, SOURCE)
    assert ac.fill(f.conn, [rec(3, 0, "x")], 0, 3, SOURCE) == 3
    assert ac.fill(f.conn, [], 3, 25, SOURCE) == 10   # an empty page read at watermark 25
    assert ac.drain(f.conn) is True and ac.current(f.conn) == 10


def history(rng, count):
    """Transactions with repeats, retractions of present and of absent values."""
    out, live = [], []
    for tx in range(1, count + 1):
        records = []
        for seq in range(rng.randrange(0, 6)):
            if live and rng.random() < .4:
                fact, op = rng.choice(live), "retract"
                if rng.random() < .8:
                    live.remove(fact)
            else:
                fact = (f"run{rng.randrange(6)}", rng.choice([STATUS, NAME, "urn:other"]), rng.randrange(4))
                op = "assert"
                live.append(fact)
            records.append(rec(tx, seq, fact[2], op, fact[0], fact[1], G if rng.random() < .9 else "ROOT"))
        out.append(records)
    return out


@pytest.mark.parametrize("seed", range(40))
def test_any_interleaving_of_fill_follow_and_restart_equals_a_replay(tmp_path, seed):
    rng = random.Random(seed)
    txs = history(rng, 60)
    start = rng.randrange(0, 40)
    f = Follower(tmp_path / "emitter.db", start)
    filler = connect(f.path)
    target, at, done = ac.begin(filler, G, SOURCE), 0, False
    while not done or f.cursor < len(txs):
        assert (ac.load(f.conn)["status"] == "complete") is done
        if rng.random() < .1:                    # both processes can stop at any point
            f.conn.close(), filler.close()
            f, filler = Follower(f.path), connect(f.path)
        if f.cursor < len(txs) and rng.random() < .5:
            f.take(txs[f.cursor], f.cursor + 1)
        elif at < target:
            through = min(len(txs), at + rng.randrange(1, 9))
            at = ac.fill(filler, [r for t in txs[at:through] for r in t], at, through, SOURCE)
        elif not done:
            done = ac.drain(filler, rng.randrange(1, 5))
        if done:
            assert ac.current(f.conn) == f.cursor
            assert facts(f.conn) == replay([r for t in txs[:f.cursor] for r in t])
    state = ac.load(f.conn)
    assert state["bytes"] == sum(len(e) + len(a) + len(v) for e, a, v in
                                 f.conn.execute("SELECT * FROM activity_copy_fact"))


def many(tx, count, op="assert", start=0):
    return [rec(tx, i, f"v{i:05}", op) for i in range(start, count)]


class Clock:
    """Every look at the time is `by` seconds later, so the steps are exact."""
    def __init__(self, monkeypatch, by):
        self.now, self.by = 0, by
        monkeypatch.setattr(ac.time, "monotonic", self)

    def __call__(self):
        self.now += self.by
        return self.now


def test_an_old_copy_is_removed_in_short_steps(tmp_path, monkeypatch):
    f = complete(tmp_path)
    f.take(many(1, 1700), 1)
    ac.current(f.conn)
    with pytest.raises(ac.CopyUnknown, match="clear it first"):
        ac.begin(f.conn, G, SOURCE)
    assert ac.current(f.conn) == 1               # the refusal changed nothing
    Clock(monkeypatch, 2)                        # each step has time for one batch
    left = []
    while not ac.clear(f.conn):
        left.append(len(facts(f.conn)))
        with pytest.raises(ac.CopyUnknown, match="being removed"):
            ac.current(f.conn)
        f.take([rec(f.cursor + 1, 0, "new")], f.cursor + 1)      # the follower writes in between
    assert left == [1200, 700, 200, 0]
    assert ac.load(f.conn) is None and ac.clear(f.conn) is True
    assert not f.conn.execute("SELECT 1 FROM sqlite_master WHERE name LIKE 'activity_copy%'").fetchall()
    assert ac.begin(f.conn, G, SOURCE) == f.cursor == 5


def test_a_large_transaction_is_filled_in_steps_and_counts_only_when_whole(tmp_path, monkeypatch):
    f = Follower(tmp_path / "emitter.db", 3)
    ac.begin(f.conn, G, SOURCE)
    ac.fill(f.conn, many(1, 1200), 0, 1, SOURCE)
    page2 = many(2, 700, "retract") + many(2, 1700, start=1200)
    Clock(monkeypatch, 2)
    seen, real = [], ac._filling

    def stop_at_third(conn):
        seen.append((ac.load(conn)["fill_tx"], len(facts(conn))))
        if len(seen) == 4:                       # one look before the first step
            raise KeyboardInterrupt
        return real(conn)
    monkeypatch.setattr(ac, "_filling", stop_at_third)
    with pytest.raises(KeyboardInterrupt):
        ac.fill(f.conn, page2, 1, 2, SOURCE)
    assert seen == [(1, 1200), (1, 1200), (1, 700), (1, 800)]    # facts moved, the position did not
    monkeypatch.setattr(ac, "_filling", real)
    with pytest.raises(ac.CopyUnknown, match="stands at tx 1 of 3"):
        ac.drain(f.conn)
    assert ac.fill(f.conn, page2, 1, 2, SOURCE) == 2             # the same history once more
    ac.fill(f.conn, [], 2, 3, SOURCE)
    assert ac.drain(f.conn) is True
    assert facts(f.conn) == replay(many(1, 1200) + page2)
    assert ac.load(f.conn)["bytes"] == sum(len(e) + len(a) + len(v) for e, a, v in
                                           f.conn.execute("SELECT * FROM activity_copy_fact"))


def test_the_size_limit_counts_all_batches_of_a_step(tmp_path):
    f = Follower(tmp_path / "emitter.db", 1)
    ac.begin(f.conn, G, SOURCE)
    records = many(1, 1200)
    size = sum(len(e) + len(a) + len(v) for e, a, v in replay(records))
    with pytest.raises(ac.CopyUnknown, match="size limit"):
        ac.fill(f.conn, records, 0, 1, SOURCE, max_bytes=size - 1)
    assert facts(f.conn) == set() and ac.load(f.conn)["bytes"] == 0
    assert ac.fill(f.conn, records, 0, 1, SOURCE, max_bytes=size) == 1


def test_the_waiting_table_is_drained_in_steps(tmp_path, monkeypatch):
    f = Follower(tmp_path / "emitter.db")
    ac.begin(f.conn, G, SOURCE)
    f.take(many(1, 1200), 1)
    Clock(monkeypatch, 2)
    assert [ac.drain(f.conn) for _ in range(3)] == [False, False, True]
    assert facts(f.conn) == replay(many(1, 1200)) and ac.current(f.conn) == 1


def test_a_page_with_a_late_error_writes_nothing(tmp_path, monkeypatch):
    f = Follower(tmp_path / "emitter.db", 3)
    ac.begin(f.conn, G, SOURCE)
    Clock(monkeypatch, 2)
    with pytest.raises(ac.CopyUnknown, match="out of order"):
        ac.fill(f.conn, many(1, 1200) + [rec(1, 5, "x")], 0, 1, SOURCE)
    assert facts(f.conn) == set() and ac.load(f.conn)["fill_tx"] == 0


def test_the_follower_can_write_between_the_steps(tmp_path, monkeypatch):
    """The real lock and the real pause: the follower waits for a step, not for the fill."""
    f = Follower(tmp_path / "emitter.db", 1)
    ac.begin(f.conn, G, SOURCE)
    monkeypatch.setattr(ac, "STEP_SECONDS", 0)
    monkeypatch.setattr(ac, "PAUSE_SECONDS", 0.15)
    f.conn.execute("PRAGMA busy_timeout=0")
    positions = []

    def write_in_the_pause(seconds):
        assert seconds == 0.15
        f.take([rec(f.cursor + 1, 0, f"live{f.cursor}")], f.cursor + 1)
        positions.append(ac.load(f.conn)["fill_tx"])
    monkeypatch.setattr(ac.time, "sleep", write_in_the_pause)
    ac.fill(connect(f.path), many(1, 1700), 0, 1, SOURCE)
    assert positions == [0, 0, 0, 1]


def test_a_large_wal_is_given_back_after_a_step(tmp_path, monkeypatch):
    f = Follower(tmp_path / "emitter.db", 1)
    f.conn.execute("PRAGMA journal_mode=WAL")
    filler, wal = connect(f.path), Path(f"{f.path}-wal")
    ac.begin(filler, G, SOURCE)
    assert wal.stat().st_size > 0                # a small one stays
    monkeypatch.setattr(ac, "CHECKPOINT_BYTES", 0)
    monkeypatch.setattr(ac, "WAL_BYTES", 0)
    ac.fill(filler, many(1, 3000), 0, 1, SOURCE)
    assert wal.stat().st_size == 0
    f.conn.execute("BEGIN")
    f.conn.execute("SELECT COUNT(*) FROM activity_copy_fact").fetchone()
    assert ac.drain(filler) is True              # a reader on the old state does not stop the step
    assert wal.stat().st_size > 0
    f.conn.execute("COMMIT")
    assert filler.execute("PRAGMA busy_timeout").fetchone()[0] == 5000
    assert ac.current(f.conn) == 1


def test_begin_needs_room_for_the_whole_copy(tmp_path, monkeypatch):
    f = Follower(tmp_path / "emitter.db")
    need = ac.DISK_FLOOR_BYTES + 3 * ac.MAX_BYTES
    monkeypatch.setattr(ac.shutil, "disk_usage", lambda path: SimpleNamespace(free=need - 1))
    with pytest.raises(ac.CopyUnknown, match="free on the disk"):
        ac.begin(f.conn, G, SOURCE)
    assert ac.load(f.conn) is None
    f.conn.execute("CREATE TABLE junk(x)")       # pages a removed copy left in the file count as room
    f.conn.execute("INSERT INTO junk VALUES (zeroblob(100000))")
    f.conn.execute("DROP TABLE junk")
    assert ac.begin(f.conn, G, SOURCE) == 0


def test_a_full_database_file_says_so_and_loses_nothing(tmp_path):
    f = complete(tmp_path)
    pages = f.conn.execute("PRAGMA page_count").fetchone()[0]
    f.conn.execute(f"PRAGMA max_page_count={pages + 20}")
    with pytest.raises(sqlite3.OperationalError, match="full"):
        f.take(many(1, 3000), 1)
    assert (f.cursor, f.inbox(), facts(f.conn)) == (0, 0, set()) and not f.conn.in_transaction
    f.conn.execute("PRAGMA max_page_count=1000000")
    f.take(many(1, 3000), 1)
    assert ac.current(f.conn) == 1 and len(facts(f.conn)) == 3000


@pytest.mark.parametrize("change", ["UPDATE change_source SET log_epoch='e2'", "DELETE FROM change_source",
                                    "DROP TABLE change_source"])
def test_another_bound_source_is_noticed_before_the_next_page(tmp_path, change):
    f = complete(tmp_path)
    f.conn.execute(change)
    with pytest.raises(ac.CopyUnknown, match="another store"):
        ac.current(f.conn)


@pytest.mark.parametrize("before,held,done,after", [
    (1000, 2.0, 1000, 250),      # four times too long: a quarter
    (1000, 2.0, 100, 250),       # too long counts also when the step was not full
    (1000, 0.1, 1000, 2000),     # full and fast: twice as many
    (1000, 0.1, 999, 1000),      # fast, but not full: this proves nothing
    (1000, 0.3, 1000, 1000),     # near the aim: no change
    (40, 60.0, 40, 20),          # never less than the least
    (40_000, 0.1, 40_000, 50_000),  # never more than the most
])
def test_the_time_of_the_lock_with_its_commit_sets_the_next_step(monkeypatch, before, held, done, after):
    now = [100.0]

    class Slow:
        """Only the COMMIT takes time: a look at the clock between batches misses it."""
        in_transaction = True

        def execute(self, statement):
            if statement == "COMMIT":
                now[0] += held
            return self

        def __iter__(self):
            return iter(())  # no file, so there is no WAL

        def fetchone(self):
            return [1000]
    monkeypatch.setattr(ac.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(ac.time, "sleep", lambda seconds: None)
    monkeypatch.setattr(ac, "STEP_SECONDS", 0.5)
    monkeypatch.setattr(ac, "STEP_ROWS", (20, 200, 50_000))
    monkeypatch.setattr(ac._Step, "rows", before)
    with ac._Step(Slow()) as step:
        step.more(done)
    assert ac._Step.rows == after


def test_a_step_takes_no_more_rows_than_its_size(tmp_path, monkeypatch):
    f = Follower(tmp_path / "emitter.db", 1)
    ac.begin(f.conn, G, SOURCE)
    monkeypatch.setattr(ac, "STEP_SECONDS", 1e9)
    monkeypatch.setattr(ac, "STEP_ROWS", (20, 20, 20))
    monkeypatch.setattr(ac._Step, "rows", 20)
    counts = []
    monkeypatch.setattr(ac.time, "sleep", lambda seconds: counts.append(
        f.conn.execute("SELECT count(*) FROM activity_copy_fact").fetchone()[0]))
    ac.fill(f.conn, many(1, 50), 0, 1, SOURCE)
    assert counts == [20, 40, 50]
    while not ac.drain(f.conn):
        pass
    pauses = []
    monkeypatch.setattr(ac.time, "sleep", pauses.append)
    while not ac.clear(f.conn):
        pass
    assert len(pauses) == 3


@pytest.mark.parametrize("fails", [False, True])
def test_the_automatic_checkpoint_is_off_only_during_a_step(tmp_path, fails):
    conn = connect(tmp_path / "x.db")
    value = lambda: conn.execute("PRAGMA wal_autocheckpoint").fetchone()[0]  # noqa: E731
    conn.execute("PRAGMA wal_autocheckpoint=77")
    seen = []
    try:
        with ac._Step(conn):
            seen.append(value())
            if fails:
                raise KeyError
    except KeyError:
        pass
    assert (seen, value()) == ([0], 77)


def test_the_wal_is_copied_without_the_lock_before_it_is_made_short(tmp_path, monkeypatch, caplog):
    f = Follower(tmp_path / "emitter.db", 1)
    f.conn.execute("PRAGMA journal_mode=WAL")
    filler, path = connect(f.path), Path(f.path)
    ac.begin(filler, G, SOURCE)
    statements = []
    filler.set_trace_callback(statements.append)
    before = path.stat().st_size
    ac.fill(filler, many(1, 3000), 0, 1, SOURCE)
    assert path.stat().st_size == before and not [s for s in statements if "checkpoint(" in s]
    monkeypatch.setattr(ac, "CHECKPOINT_BYTES", 0)
    ac.drain(filler)
    assert path.stat().st_size > before          # copied, but the WAL file keeps its size
    assert Path(f"{f.path}-wal").stat().st_size > 0
    monkeypatch.setattr(ac, "WAL_BYTES", 0)
    caplog.set_level("INFO", "chaski.activity_copy")
    statements.clear()
    ac.clear(filler)
    order = [s for s in statements if s == "COMMIT" or "checkpoint(" in s]
    assert order[:3] == ["COMMIT", "PRAGMA wal_checkpoint(PASSIVE)", "PRAGMA wal_checkpoint(TRUNCATE)"]
    assert "with the write lock" in caplog.text


def test_the_time_that_makes_the_wal_short_is_a_lock_of_unknown_length(tmp_path, monkeypatch):
    """TRUNCATE holds the write lock too, but it says nothing about the size of the next step."""
    f = Follower(tmp_path / "emitter.db", 1)
    f.conn.execute("PRAGMA journal_mode=WAL")
    monkeypatch.setattr(ac, "CHECKPOINT_BYTES", 0)
    monkeypatch.setattr(ac, "WAL_BYTES", 0)
    now = [0.0]
    monkeypatch.setattr(ac.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(ac._Step, "longest", dict.fromkeys(ac._Step.longest, 0.0))
    f.conn.set_trace_callback(lambda s: now.__setitem__(0, now[0] + 3) if "TRUNCATE" in s else None)
    ac.begin(f.conn, G, SOURCE)
    assert ac._Step.longest == {"wait": 0, "lock": 0, "commit": 0, "passive": 0, "truncate": 3, "lock_unknown": 3}
    assert ac._Step.rows == 50_000


def test_a_step_that_does_not_get_the_lock_leaves_the_connection_as_it_was(tmp_path):
    conn, other = connect(tmp_path / "x.db"), connect(tmp_path / "x.db")
    conn.execute("PRAGMA busy_timeout=20")
    other.execute("BEGIN IMMEDIATE")
    with pytest.raises(sqlite3.OperationalError, match="locked"):
        with ac._Step(conn):
            pass
    assert conn.execute("PRAGMA wal_autocheckpoint").fetchone()[0] == 1000


@pytest.mark.parametrize("statement,times", [
    ("BEGIN IMMEDIATE", {"wait": 5}),                      # waiting for another writer is no lock of ours
    ("CREATE TABLE activity_copy_state", {"lock": 5}),
    ("COMMIT", {"lock": 5, "commit": 5}),
    ("PRAGMA wal_checkpoint(PASSIVE)", {"passive": 5}),
])
def test_each_time_of_a_step_has_its_own_name(tmp_path, monkeypatch, statement, times):
    f = Follower(tmp_path / "emitter.db", 1)
    f.conn.execute("PRAGMA journal_mode=WAL")
    monkeypatch.setattr(ac, "CHECKPOINT_BYTES", 0)
    monkeypatch.setattr(ac._Step, "longest", dict.fromkeys(ac._Step.longest, 0.0))
    now = [0.0]
    monkeypatch.setattr(ac.time, "monotonic", lambda: now[0])
    f.conn.set_trace_callback(lambda s: now.__setitem__(0, now[0] + 5) if s.startswith(statement) else None)
    ac.begin(f.conn, G, SOURCE)
    assert {k: v for k, v in ac._Step.longest.items() if v} == times


def test_a_commit_that_fails_leaves_the_time_of_the_lock_unknown(monkeypatch):
    class Broken:
        in_transaction = True

        def execute(self, sql):
            if sql == "COMMIT":
                now[0] = 7.0
                raise sqlite3.OperationalError("disk I/O error")
            return self

        def fetchone(self):
            return [1000]
    now = [0.0]
    monkeypatch.setattr(ac.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(ac._Step, "longest", dict.fromkeys(ac._Step.longest, 0.0))
    with pytest.raises(sqlite3.OperationalError, match="disk"):
        with ac._Step(Broken()):
            pass
    assert (ac._Step.longest["lock"], ac._Step.longest["lock_unknown"]) == (0, 7)
