"""The fill client against a scripted server on this machine, with the real copy and the real follower."""
import hashlib
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

import pytest

import activity_copy as ac
import activity_fill as af
from test_activity_copy import G, SOURCE, Follower, connect, facts, rec, room, steps_of_known_size  # noqa: F401

HEARTBEAT = b":\n\n"
STREAM, GET = "/changes/stream", "/changes"


def event(name, data, tx=None):
    head = f"event: {name}\n" + (f"id: {tx}\n" if tx is not None else "")
    return f"{head}data: {data if isinstance(data, str) else json.dumps(data)}\n\n".encode()


def single(since, tx, records, watermark=100, source=SOURCE):
    return event("quipu.changes", {"since": since, "next_tx": tx, "watermark_tx": watermark, "source": source,
                                   "records": records}, tx)


def split(since, tx, records, watermark=100, beat=b""):
    """One transaction in parts of two records; `beat` comes between them."""
    digest, parts = hashlib.sha256(), []
    for index, at in enumerate(range(0, len(records), 2)):
        data = json.dumps({"source_tx": tx, "index": index, "digest_before": digest.hexdigest(),
                           "records": records[at:at + 2]})
        digest.update(data.encode())
        parts.append(data)
    total = {"source_tx": tx, "parts": len(parts), "records": len(records), "digest": digest.hexdigest(),
             "source": SOURCE, "since": since}
    return (event("quipu.changes.begin", {**total, "bytes": sum(map(len, parts))})
            + beat.join(event("quipu.changes.part", p) for p in parts)
            + event("quipu.changes.commit", {**total, "next_tx": tx, "watermark_tx": watermark}, tx))


def answer(since, tx, records, watermark=100, source=SOURCE):
    return json.dumps({"since": since, "next_tx": tx, "watermark_tx": watermark, "source": source,
                       "records": records}).encode()


class Server:
    """Answers each request with the next script; it notes how many were open at once."""
    def __init__(self):
        self.scripts, self.seen, self.open, self.most, self.lock = [], [], 0, 0, threading.Lock()
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_GET(self):
                # A client that has closed is gone for this server only when its thread has seen it.
                end = time.monotonic() + 3
                while outer.open and time.monotonic() < end:
                    time.sleep(0.005)
                with outer.lock:
                    outer.open += 1
                    outer.most = max(outer.most, outer.open)
                    status, kind, body, hold = outer.scripts.pop(0)
                    url = urlsplit(self.path)
                    outer.seen.append((url.path, {k: v[0] for k, v in parse_qs(url.query).items()},
                                       self.headers["X-Quipu-Client"], self.client_address[1]))
                try:
                    self.send_response(status)
                    self.send_header("Content-Type", kind)
                    self.end_headers()
                    for piece in body if isinstance(body, list) else [body]:
                        if callable(piece):
                            piece()
                        else:
                            self.wfile.write(piece)
                            self.wfile.flush()
                    if hold:  # as a stream does: until the client leaves
                        self.connection.settimeout(10)
                        self.connection.recv(1)
                except OSError:
                    pass
                finally:
                    with outer.lock:
                        outer.open -= 1
        self.http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.http.daemon_threads = True
        self.base = f"http://127.0.0.1:{self.http.server_port}"
        threading.Thread(target=self.http.serve_forever, args=(0.02,), daemon=True).start()

    def stream(self, *body, hold=True, status=200, kind="text/event-stream"):
        self.scripts.append((status, kind, list(body), hold))

    def get(self, body, status=200):
        self.scripts.append((status, "application/json", body, False))


@pytest.fixture
def server():
    s = Server()
    yield s
    s.http.shutdown()
    s.http.server_close()


@pytest.fixture(autouse=True)
def quick(monkeypatch):
    monkeypatch.setattr(af, "PAGE_PAUSE_SECONDS", 0)
    monkeypatch.setattr(ac._Step, "longest", dict.fromkeys(ac._Step.longest, 99.0))   # what an earlier run left


def start(tmp_path, target=10):
    f = Follower(tmp_path / "emitter.db", target)
    f.conn.execute("PRAGMA journal_mode=WAL")
    ac.begin(f.conn, G, SOURCE)
    return f


def go(f, server, check=lambda: None, conn=None, seconds=60, **more):
    lines = []
    more.setdefault("follower_connected", True)
    line = af.run(conn or connect(f.path), server.base, "cp-fill-1-0000", check, max_seconds=seconds,
                  emit=lines.append, **more)
    assert lines[-1] == line and [x["event"] for x in lines] == ["change_page"] * line["pages"] + ["change_fill"]
    return line, lines[:-1]


def two(tx, a, b):
    return [rec(tx, 0, a, entity=f"run{tx}"), rec(tx, 1, b, entity=f"run{tx}b")]


def test_history_up_to_the_target_and_the_follower_after_it_give_one_copy(tmp_path, server):
    """The handover: live transactions arrive before, during and after the fill, none missing and none double."""
    f = start(tmp_path)
    f.take([rec(11, 0, "live", entity="run4"), rec(11, 1, "b", op="retract", entity="run4b")], 11)
    big = [rec(7, i, f"v{i}", entity=f"big{i}") for i in range(5)]

    def meanwhile():
        f2 = Follower(f.path)
        f2.take([rec(12, 0, "v0", op="retract", entity="big0")], 12)
    server.stream(single(0, 4, two(4, "a", "b")), meanwhile, split(4, 7, big, beat=HEARTBEAT),
                  single(7, 11, [rec(11, 0, "live", entity="run4")]))
    line, pages = go(f, server)
    assert (line["outcome"], line["position"], line["target_tx"]) == ("complete", 10, 10)
    f.take([rec(13, 0, "last", entity="new")], 13)
    assert ac.current(f.conn) == 13
    left = [("run4", "a"), ("run4", "live"), ("new", "last"), *((f"big{i}", f"v{i}") for i in range(1, 5))]
    assert facts(f.conn) == {(e, ac.AEGIS + "githubStatus", json.dumps(v)) for e, v in left}
    assert [(p["form"], p["since"], p["next_tx"], p["parts"], p["records"], p["position"]) for p in pages] == [
        ("single", 0, 4, None, 2, 4), ("split", 4, 7, 3, 5, 7), ("single", 7, 11, None, 1, 10)]


def test_the_lines_say_what_was_read_and_nothing_about_the_memory_of_quipu(tmp_path, server):
    f, first = start(tmp_path), single(0, 10, two(10, "a", "b"))
    server.stream(first)
    line, (page,) = go(f, server, labels={"case": "first-fill", "run": 1})
    assert page["bytes_received"] == line["bytes_received"] == len(first)
    assert page["answer_complete"] is True and page["watermark_tx"] == 100
    assert 0 <= page["first_byte_seconds"] <= page["complete_seconds"] and page["write_seconds"] > 0
    path, query, client, port = server.seen[0]
    assert (path, query, client) == (STREAM, {"since": "0", "graph": G}, "cp-fill-1-0000")
    assert line["requests"] == [{"path": STREAM, "local_port": port, "status": 200}]
    assert (line["case"], line["run"], line["store_id"], line["log_epoch"]) == ("first-fill", 1, "s1", "e1")
    assert line["records"] == 2 and line["client_peak_rss_bytes"] > 1 << 20
    assert line["ended_at"] >= line["started_at"] and line["seconds"] >= 0
    assert line["server_memory"] == "UNKNOWN: two requests at once"


def test_each_page_counts_its_own_bytes_and_leaves_no_file(tmp_path, server, monkeypatch):
    f, staged, fill = start(tmp_path), [], ac.fill
    monkeypatch.setattr(ac, "fill", lambda conn, r, *a, **k: staged.append(r) or fill(conn, r, *a, **k))
    bodies = [single(0, 4, two(4, "a", "b")), split(4, 7, two(7, "a", "b") + [rec(7, 2, "c")]),
              split(7, 10, two(10, "a", "b"))]
    server.stream(*bodies)
    line, pages = go(f, server)
    assert [p["bytes_received"] for p in pages] == [len(b) for b in bodies]
    assert line["bytes_received"] == sum(map(len, bodies)) and line["outcome"] == "complete"
    assert staged[1].file.closed and staged[2].file.closed


def test_the_stream_is_closed_before_the_waiting_facts_are_applied(tmp_path, server, monkeypatch):
    f, drain, still_open = start(tmp_path), ac.drain, []

    def look(conn):
        end = time.monotonic() + 3
        while server.open and time.monotonic() < end:
            time.sleep(0.01)
        still_open.append(server.open)
        return drain(conn)
    monkeypatch.setattr(ac, "drain", look)
    server.stream(single(0, 10, two(10, "a", "b")))
    assert go(f, server)[0]["outcome"] == "complete" and still_open == [0]


def test_a_quiet_stream_is_closed_and_an_empty_page_proves_the_end(tmp_path, server):
    f = start(tmp_path)
    server.stream(single(0, 4, two(4, "a", "b")), HEARTBEAT)
    server.get(answer(4, 4, [], watermark=10))
    line, pages = go(f, server, follower_connected=False)
    assert (line["outcome"], line["position"]) == ("complete", 10) and ac.current(f.conn) == 10
    assert [x[0] for x in server.seen] == [STREAM, GET]
    assert server.seen[1][1] == {"since": "4", "graph": G, "limit": "1", "capture": "old_and_new_values"}
    assert server.most == 1                      # one request at a time, or its memory is UNKNOWN
    assert (pages[1]["form"], pages[1]["records"]) == ("get", 0)
    assert "UNKNOWN" not in line["server_memory"]


@pytest.mark.parametrize("body,detail", [
    (answer(4, 9, two(9, "x", "y")), "history goes on"),   # the server was slow, not at the end
    (answer(4, 4, [], watermark=9), "ends at tx 9"),       # another store, or one that went back
])
def test_a_quiet_stream_alone_is_no_end(tmp_path, server, body, detail):
    f = start(tmp_path)
    server.stream(single(0, 4, two(4, "a", "b")), HEARTBEAT)
    server.get(body)
    line, _ = go(f, server)
    assert (line["outcome"], line["position"]) == ("stalled", 4) and detail in line["detail"]
    assert ac.load(f.conn)["status"] == "filling"


OTHER = {"store_id": "s2", "log_epoch": "e1"}
ENDS = [
    ("tx_too_large", 9, [event("quipu.changes.tx_too_large", {"source_tx": 9, "reason": "x"})], {}),
    ("server_closed", None, [], {"hold": False}),
    ("protocol_error", None, [event("quipu.error", "feed read refused")], {}),
    ("protocol_error", None, [split(4, 9, two(9, "x", "y"))[:-40]], {"hold": False}),   # cut in the last frame
    ("protocol_error", "does not follow it", [single(5, 9, two(9, "x", "y"))], {}),      # a gap
    ("protocol_error", "does not follow it", [single(4, 9, two(9, "x", "y"), watermark=8)], {}),
    ("protocol_error", "does not follow it", [single(4, 9, two(9, "x", "y")).replace(b'"since": 4, ', b"")], {}),
    ("copy_unknown", "store or its log epoch", [single(4, 9, two(9, "x", "y"), source=OTHER)], {}),
    ("copy_unknown", "tombstone", [single(4, 9, [rec(9, 0, "x", op="tombstone")])], {}),
]


@pytest.mark.parametrize("outcome,detail,body,how", ENDS)
def test_every_end_keeps_the_position_and_is_not_retried(tmp_path, server, outcome, detail, body, how):
    f = start(tmp_path)
    server.stream(single(0, 4, two(4, "a", "b")), *body, **how)
    line, _ = go(f, server)
    assert (line["outcome"], line["position"], len(server.seen)) == (outcome, 4, 1)
    assert detail is None or (line["detail"] == detail if type(detail) is int else detail in line["detail"])
    assert ac.load(f.conn)["fill_tx"] == 4 and ac.load(f.conn)["status"] == "filling"
    server.stream(single(4, 10, two(10, "x", "y")))        # someone starts the next run: it goes on there
    line, _ = go(f, server)
    assert (line["outcome"], line["since"], server.seen[1][1]["since"]) == ("complete", 4, "4")


@pytest.mark.parametrize("status", [408, 503, 403, 302])
def test_a_refusal_ends_the_run_with_its_status(tmp_path, server, status):
    f = start(tmp_path)
    server.stream(b"", status=status, hold=False)
    line, _ = go(f, server)
    assert (line["outcome"], line["detail"], line["requests"][0]["status"]) == ("http_error", status, status)
    assert len(server.seen) == 1


def test_a_silent_or_absent_server_ends_the_run(tmp_path, server, monkeypatch):
    f = start(tmp_path)
    monkeypatch.setattr(af, "READ_SECONDS", 0.2)
    server.stream()                                        # headers, then nothing, not even a heartbeat
    assert go(f, server)[0]["outcome"] == "timeout"
    server.http.shutdown()
    server.http.server_close()
    assert go(f, server)[0]["outcome"] == "connection_error"
    assert ac.load(f.conn)["fill_tx"] == 0


def test_a_busy_writer_ends_the_run_and_the_position_is_safe(tmp_path, server, monkeypatch):
    """Another writer takes the lock after the first step of a page of three."""
    f = start(tmp_path)
    many = [rec(10, i, f"v{i}", entity=f"run{i}") for i in range(1200)]
    monkeypatch.setattr(ac, "STEP_SECONDS", 0)
    other, sleeps = connect(f.path), []

    def take_the_lock(seconds):
        sleeps.append(seconds)
        if len(sleeps) == 1:
            other.execute("BEGIN IMMEDIATE")
    monkeypatch.setattr(ac.time, "sleep", take_the_lock)
    filler = connect(f.path)
    filler.execute("PRAGMA busy_timeout=50")
    server.stream(single(0, 10, many))
    line, (page,) = go(f, server, conn=filler)
    other.execute("ROLLBACK")
    assert (line["outcome"], line["position"], page["position"]) == ("writer_busy", 0, 0)
    assert len(facts(f.conn)) == 500 and ac.load(f.conn)["fill_tx"] == 0   # stored, and not yet counted
    server.stream(single(0, 10, many))
    line, _ = go(f, server)
    assert line["outcome"] == "complete" and len(facts(f.conn)) == 1200
    assert ac.load(f.conn)["bytes"] == sum(len(e) + len(a) + len(v) for e, a, v in
                                           f.conn.execute("SELECT * FROM activity_copy_fact"))


def test_a_follower_that_cannot_write_takes_the_same_transaction_later_once(tmp_path):
    f, filler = start(tmp_path), None
    filler = connect(f.path)
    f.conn.execute("PRAGMA busy_timeout=50")
    filler.execute("BEGIN IMMEDIATE")
    with pytest.raises(ac.sqlite3.OperationalError, match="locked"):
        f.take([rec(11, 0, "live")], 11)
    filler.execute("ROLLBACK")
    assert (f.cursor, f.inbox(), ac.load(f.conn)["applied_tx"]) == (10, 0, 10)
    f.take([rec(11, 0, "live")], 11)
    assert (f.cursor, f.inbox(), ac.load(f.conn)["applied_tx"]) == (11, 1, 11)


def test_the_check_is_asked_before_the_first_request_and_before_each_page(tmp_path, server):
    f = start(tmp_path)
    line, _ = go(f, server, check=lambda: "backup window")
    assert (line["outcome"], line["detail"], server.seen) == ("stopped", "backup window", [])
    answers = [None, "p95 over 1 s"]
    server.stream(single(0, 4, two(4, "a", "b")), single(4, 10, two(10, "x", "y")))
    line, _ = go(f, server, check=lambda: answers.pop(0))
    assert (line["outcome"], line["detail"], line["position"], line["pages"]) == ("stopped", "p95 over 1 s", 4, 1)


def test_a_check_that_fails_is_not_a_yes(tmp_path, server):
    line, _ = go(start(tmp_path), server, check=lambda: 1 / 0)
    assert (line["outcome"], line["detail"], server.seen) == (
        "evidence_unknown", "the check failed: ZeroDivisionError", [])


def test_a_large_page_can_stop_between_its_steps(tmp_path, server, monkeypatch):
    f, answers = start(tmp_path), [None, None, "stop now"]
    monkeypatch.setattr(ac, "STEP_SECONDS", 0)
    server.stream(single(0, 10, [rec(10, i, f"v{i}") for i in range(2000)]))
    line, _ = go(f, server, check=lambda: answers.pop(0))
    assert (line["outcome"], line["position"], len(facts(f.conn))) == ("stopped", 0, 1000)


def test_time_and_a_long_lock_end_the_run(tmp_path, server, monkeypatch):
    f = start(tmp_path)
    assert go(f, server, seconds=0)[0]["outcome"] == "time_limit" and server.seen == []
    apply = ac._apply
    monkeypatch.setattr(ac, "_apply", lambda *a: time.sleep(0.03) or apply(*a))
    monkeypatch.setattr(af, "LOCK_SECONDS", 0.02)
    server.stream(single(0, 4, two(4, "a", "b")), single(4, 10, two(10, "x", "y")))
    line, _ = go(f, server)
    assert (line["outcome"], line["position"]) == ("lock_too_long", 4) and line["longest_lock_seconds"] >= 0.03
    assert line["detail"] >= 0.03
    monkeypatch.setattr(ac, "_apply", apply)
    monkeypatch.setattr(af, "LOCK_SECONDS", 60)
    ac._Step.longest["lock"] = 61                                  # the next run starts with a new count
    server.stream(single(4, 10, two(10, "x", "y")))
    line, _ = go(f, server)
    assert (line["outcome"], line["since"], line["position"]) == ("complete", 4, 10)
    assert len(facts(f.conn)) == 4


@pytest.mark.parametrize("kind,outcome", [("lock", "lock_too_long"), ("lock_unknown", "lock_unknown")])
@pytest.mark.parametrize("by_get", [False, True])
@pytest.mark.parametrize("seconds,ends", [(4.0, False), (4.001, True)])
def test_a_long_lock_on_the_last_page_stops_before_the_waiting_facts(
        tmp_path, server, monkeypatch, kind, outcome, by_get, seconds, ends):
    f, fill = start(tmp_path), ac.fill
    f.take([rec(11, 0, "live")], 11)

    def slow(*a, **k):
        at = fill(*a, **k)
        ac._Step.longest[kind] = seconds
        return at
    monkeypatch.setattr(ac, "fill", slow)
    if by_get:
        server.stream(HEARTBEAT)
        server.get(answer(0, 0, [], watermark=10))
    else:
        server.stream(single(0, 10, two(10, "a", "b")))
    line, _ = go(f, server)
    assert (line["outcome"], line["position"]) == (outcome if ends else "complete", 10)
    assert line[f"longest_{kind}_seconds"] == seconds
    assert ac.load(f.conn)["status"] == ("filling" if ends else "complete")


def test_other_long_times_do_not_stop_and_have_their_own_fields(tmp_path, server):
    f = start(tmp_path)
    server.stream(single(0, 10, two(10, "a", "b")))
    line, _ = go(f, server, check=lambda: ac._Step.longest.update(wait=9, commit=2, passive=8, truncate=1))
    assert line["outcome"] == "complete"
    assert [line[f"longest_{k}_seconds"] for k in ("wait", "commit", "passive", "truncate")] == [9, 2, 8, 1]
    assert line["follower_wait"].startswith("UNKNOWN")


@pytest.mark.parametrize("body", [answer(4, 7, [], watermark=10), answer(None, 4, [], watermark=10)])
def test_only_an_empty_page_at_the_position_proves_the_end(tmp_path, server, body):
    f = start(tmp_path)
    server.stream(single(0, 4, two(4, "a", "b")), HEARTBEAT)
    server.get(body)
    line, _ = go(f, server)
    assert (line["outcome"], line["position"]) == ("protocol_error", 4)


def test_only_the_waiting_facts_are_left(tmp_path, server):
    f = start(tmp_path)
    ac.fill(f.conn, two(4, "a", "b"), 0, 10, SOURCE)
    f.take([rec(11, 0, "live")], 11)
    line, _ = go(f, server)
    assert (line["outcome"], server.seen) == ("complete", []) and ac.current(f.conn) == 11


def test_without_a_copy_to_fill_nothing_is_read(tmp_path, server):
    f = Follower(tmp_path / "emitter.db", 10)
    for _ in range(2):
        with pytest.raises(ac.CopyUnknown, match="no activity copy to fill"):
            go(f, server)
        if ac.load(f.conn) is None:
            ac.begin(f.conn, G, SOURCE)
            f.conn.execute("UPDATE activity_copy_state SET status='incomplete',reason='x'")
    assert server.seen == []


def test_a_name_is_never_used_twice_and_never_changed_by_quipu(tmp_path, server):
    assert len({af.client_name("fill", 1) for _ in range(50)}) > 45
    for case in ("Fill", "a b", "x" * 40):
        with pytest.raises(ValueError):
            af.client_name(case, 1)
    with pytest.raises(ValueError):
        af.run(None, server.base, "Chaski", None, follower_connected=False, max_seconds=1)


def one(server, form, since=4, **more):
    lines = []
    line = af.measure(server.base, G, since, "cp-one-1-0000", form, emit=lines.append, **more)
    assert lines == [line]
    return line


def test_one_read_for_the_measurement(server):
    big = split(4, 9, [rec(9, i, i) for i in range(5)])
    server.stream(big)
    line = one(server, "stream", labels={"case": "follower", "server": "fresh"})
    assert (line["outcome"], line["answer_complete"], line["form"], line["parts"], line["records"]) == (
        "complete", True, "split", 3, 5)
    assert line["bytes_received"] == len(big) and line["server"] == "fresh"
    body = answer(4, 4, [])
    server.get(body)
    line = one(server, "get", limit=100)
    assert (line["answer_complete"], line["form"], line["records"], line["next_tx"]) == (True, "get", 0, 4)
    assert line["bytes_received"] == len(body) and server.seen[1][1]["limit"] == "100"


@pytest.mark.parametrize("form,body,outcome", [
    ("stream", HEARTBEAT, "quiet"),
    ("stream", split(4, 9, two(9, "x", "y"))[:-3], "protocol_error"),
    ("get", b'{"records": [', "protocol_error"),
    ("get", b'{"records": []}', "protocol_error"),
])
def test_a_read_that_is_not_whole_does_not_count(server, form, body, outcome):
    server.stream(body, hold=False, kind="text/event-stream" if form == "stream" else "application/json")
    line = one(server, form)
    assert (line["outcome"], line["answer_complete"]) == (outcome, False)


def test_a_follower_beside_the_fill_has_its_own_line_and_no_memory_result(server):
    server.stream(lambda: time.sleep(0.05), single(4, 9, two(9, "x", "y")))
    line = one(server, "stream", follower_connected=True)
    assert line["complete_seconds"] >= 0.04 and line["server_memory"].startswith("UNKNOWN")
