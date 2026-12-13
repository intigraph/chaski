"""Offline merge activity and delivery policy tests."""
import json
import socket
import sqlite3
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from threading import Event, Thread, Timer
from unittest.mock import Mock

import pytest
import yaml

import github_merge_notice as mn
import github_routes as gr

NOW = datetime.fromisoformat("2026-01-01T17:00:00Z").timestamp()
EXAMPLE = Path(__file__).with_name("github-merge-notice.example.yaml")


def episode(key=1, at=NOW, repo="example/project", **props):
    activity = f"activity{key}"
    return {"nodes": [
        {"name": "repo", "type": "GitHubRepository", "properties": {"githubFullName": repo}},
        {"name": "pr", "type": "GitHubPullRequest", "properties": {"githubNumber": key}},
        {"name": activity, "type": "GitHubActivity",
         "properties": {"githubEventKind": "pull_request.closed", "occurredAt": gr.iso(at),
                        "githubActorLogin": "automation[bot]", "githubMerged": True,
                        "githubMergeCommitSha": f"{key:040x}", **props}}],
        "edges": [{"source": activity, "relation": "aboutGitHubEntity", "target": "pr"},
                  {"source": activity, "relation": "inGitHubRepository", "target": "repo"}]}


@pytest.fixture(autouse=True)
def no_external_connections(monkeypatch):
    """Tests may reach loopback servers only; any other connection is a test bug."""
    create = socket.create_connection

    def guarded(address, *args, **kwargs):
        if address[0] not in ("127.0.0.1", "localhost", "::1"):
            raise AssertionError(f"external connection attempted to {address}")
        return create(address, *args, **kwargs)

    monkeypatch.setattr(socket, "create_connection", guarded)


@pytest.fixture
def config(tmp_path):
    doc = yaml.safe_load(EXAMPLE.read_text())
    assert doc["enabled"] is False
    doc.update(enabled=True, ledger=str(tmp_path / "db"), sentinel=str(tmp_path / "off"))
    path = tmp_path / "config.yaml"

    def write(**over):
        doc.update(over)
        path.write_text(yaml.safe_dump(doc))
        return path

    return write


def test_changes(config, capsys):
    cfg = mn.load_config(config())
    facts = gr.FixtureFacts([episode(), episode(2, githubMerged=False), episode(3, githubMergeCommitSha=None),
                             episode(4, githubEventKind="pull_request.opened"), episode(5, at=NOW - cfg.age - 1),
                             episode(6, githubMergeCommitSha=f"{1:040x}", githubActorLogin="maintainer")])
    adapter = mn.Adapter(cfg, facts)
    assert adapter.describe()["version"] == 1
    items = adapter.handle({"discover": True, "now": NOW})["items"]
    assert "merge_sha" in capsys.readouterr().err
    assert items == [f"github-merge-notice:example/project:{1:040x}"]
    assert adapter.handle({"route": [{"entity": gr.AEGIS + "activity1"}], "now": NOW})["items"] == items
    record, = adapter.handle({"items": items, "now": NOW})["records"]
    assert record["verdict"] == gr.READY
    assert record["event_id"] == event_id_for(cfg, episode())
    assert not mn.Adapter(cfg, gr.FixtureFacts([episode(repo="other/project")])).discover(NOW)
    query = gr.activity_query(cfg.graph, cfg.repos[0], gr.iso(NOW))
    assert "OPTIONAL { ?a <" + gr.AEGIS + "githubMergeCommitSha> ?merge_sha" in query


def event_id_for(cfg, body):
    adapter = mn.Adapter(cfg, gr.FixtureFacts([body]))
    return adapter.evaluate(adapter.discover(NOW), NOW)["records"][0]["event_id"]


@pytest.fixture
def delivery(config, monkeypatch):
    path = config()
    now = [NOW]
    monkeypatch.setattr(mn.time, "time", lambda: now[0])

    def deliver(key, offset=0, age=0):
        now[0] = NOW + offset
        ts = now[0] - age
        adapter = mn.Adapter(mn.load_config(path), gr.FixtureFacts([episode(key, ts)]))
        event, = adapter.evaluate(adapter.discover(ts), ts)["records"]
        return mn.deliver(event, path)

    return deliver, now


@pytest.fixture
def sink(delivery, monkeypatch):
    send = Mock()
    monkeypatch.setattr(mn, "publish", send)
    return delivery[0], send


def test_window_and_duplicates(sink):
    deliver, send = sink
    for key, offset in [(1, 0), (1, 1), (2, 2), (2, 3), (3, 599), (4, 600), (5, 1200)]:
        assert deliver(key, offset) == 0
    assert [c.args[1] for c in send.call_args_list] == [
        "merged: example/project #1", "merged: example/project #4 and 2 more", "merged: example/project #5"]


def test_quiet_drops_folds_and_delayed_merges(config, sink):
    config(max_age_minutes=1440)
    deliver, send = sink
    night, morning = 10 * 3600, 20 * 3600
    deliver(1, night - 60)
    deliver(2, night - 1)
    deliver(3, night)
    deliver(4, morning, age=1)
    deliver(5, morning)
    assert [c.args[1] for c in send.call_args_list] == ["merged: example/project #1", "merged: example/project #5"]


def test_switches_and_device(config, sink):
    deliver, send = sink
    config(enabled=False)
    deliver(1)
    sentinel = mn.load_config(config(enabled=True)).sentinel
    sentinel.touch()
    deliver(2)
    sentinel.unlink()
    device = mn.load_config(config()).device
    config(device={**device, "denylist": [device["name"].upper()]})
    deliver(3)
    send.assert_not_called()
    config(device=device)
    deliver(1)
    deliver(2)
    deliver(3)
    deliver(4)
    assert send.call_count == 1 and send.call_args.args[1].endswith("#4")


def test_uncertain_delivery(sink):
    deliver, send = sink
    send.side_effect = mn.Ambiguous("timeout")
    assert deliver(1) == deliver(1, 601, age=601) == 0
    send.assert_called_once()


def test_refusal_and_expiry(sink):
    deliver, send = sink
    send.side_effect = ConnectionRefusedError()
    assert deliver(1) == deliver(1, 60, age=60) == 75
    assert deliver(1, 1801, age=1801) == 0
    assert send.call_count == 2


def test_fold_survives_refusal(sink):
    deliver, send = sink
    send.side_effect = [None, ConnectionRefusedError(), None]
    deliver(1)
    deliver(2, 10)
    assert deliver(3, 600) == 75
    assert deliver(3, 610, age=10) == 0
    assert send.call_args.args[1].endswith("and 1 more")


def test_title(config, sink):
    deliver, send = sink
    config(first_line={"argv": [sys.executable, "-c", "print('x'*80)"]})
    deliver(1)
    assert send.call_args.args[1] == "merged: example/project #1 " + "x" * 60


def test_post(config):
    received = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            received.append((self.path, self.headers["Content-Type"],
                             json.loads(self.rfile.read(int(self.headers["Content-Length"])))))
            self.send_response(200)
            self.end_headers()

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        server.timeout = 3
        host, port = server.server_address
        cfg = mn.load_config(config(device=dict(host=host, port=port, name="test", denylist=[])))
        thread = Thread(target=server.handle_request)
        thread.start()
        mn.publish(cfg, "hello")
        thread.join()
    assert received == [("/notify", "application/json", {**cfg.display, "message": "hello"})]
    assert set(cfg.display) == {"duration", "position", "title", "titleSize", "titleColor",
                                "messageColor", "messageSize", "backgroundColor"}
    with pytest.raises(ConnectionError):
        mn.publish(cfg, "hello")


@pytest.mark.parametrize("status", [500, 502, 503, 504])
def test_server_error_consumes_window(config, delivery, status):
    deliver, _ = delivery
    posts = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            posts.append(self.rfile.read(int(self.headers["Content-Length"])))
            self.send_response(status)
            self.end_headers()

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        host, port = server.server_address
        cfg = mn.load_config(config(device=dict(host=host, port=port, name="test", denylist=[])))
        thread = Thread(target=server.serve_forever, args=(0.01,))
        thread.start()
        try:
            assert deliver(1) == 0
            assert deliver(2, 1) == 0
            assert deliver(1, 601, age=601) == 0
        finally:
            server.shutdown()
            thread.join()
    assert len(posts) == 1
    with closing(sqlite3.connect(cfg.ledger)) as db:
        assert db.execute("SELECT state FROM merges ORDER BY at").fetchall() == [("ambiguous",), ("folded",)]


@pytest.mark.parametrize("change", ["quiet", "disable", "sentinel", "denylist"])
def test_gate_changes_while_waiting_for_lock(config, delivery, sink, monkeypatch, change):
    deliver, send = sink
    _, now = delivery
    cfg = mn.load_config(config())
    deliver(1)  # Create the ledger before taking the lock.
    send.reset_mock()
    waiting = Event()
    connect = sqlite3.connect

    def traced_connect(*args, **kwargs):
        db = connect(*args, **kwargs)
        db.set_trace_callback(lambda sql: waiting.set() if sql == "BEGIN IMMEDIATE" else None)
        return db

    monkeypatch.setattr(sqlite3, "connect", traced_connect)
    with ThreadPoolExecutor(1) as pool, closing(connect(cfg.ledger)) as lock:
        lock.execute("BEGIN IMMEDIATE")
        result = pool.submit(deliver, 2, 10 * 3600 - 1)
        assert waiting.wait(5)
        if change == "quiet":
            now[0] += 6
        elif change == "disable":
            config(enabled=False)
        elif change == "sentinel":
            cfg.sentinel.touch()
        else:
            config(device={**cfg.device, "denylist": [cfg.device["name"]]})
        lock.commit()
        assert result.result() == 0
        assert lock.execute("SELECT state FROM merges ORDER BY at DESC LIMIT 1").fetchone() == ("dropped",)
    send.assert_not_called()


@pytest.mark.parametrize("status", [400, 403, 404, 409, 429])
def test_explicit_refusal(config, monkeypatch, status):
    connection = Mock()
    connection.getresponse.return_value.status = status
    monkeypatch.setattr(mn.http.client, "HTTPConnection", Mock(return_value=connection))
    with pytest.raises(ConnectionError, match=f"HTTP {status}"):
        mn.publish(mn.load_config(config()), "hello")


@pytest.mark.parametrize("change", ["quiet", "disable", "sentinel", "denylist", "target"])
def test_gate_changes_during_connect(config, delivery, monkeypatch, change):
    deliver, now = delivery
    path = config()
    cfg = mn.load_config(path)
    connection = Mock()
    connection.getresponse.return_value.status = 200

    def slow_connect():
        if change == "quiet":
            now[0] += 6
        elif change == "disable":
            config(enabled=False)
        elif change == "sentinel":
            cfg.sentinel.touch()
        elif change == "denylist":
            config(device={**cfg.device, "denylist": [cfg.device["name"]]})
        else:
            config(device={**cfg.device, "port": cfg.device["port"] + 1})

    connection.connect.side_effect = slow_connect
    monkeypatch.setattr(mn.http.client, "HTTPConnection", Mock(return_value=connection))
    # One second before quiet hours begin, so a slow connect crosses the boundary.
    assert deliver(2, 10 * 3600 - 1) == 0
    connection.connect.assert_called_once()
    connection.request.assert_not_called()
    with closing(sqlite3.connect(cfg.ledger)) as db:
        assert db.execute("SELECT state FROM merges").fetchall() == [("dropped",)]


def test_gate_drops_folded_merges_with_a_suppressed_send(config, delivery, monkeypatch):
    deliver, now = delivery
    cfg = mn.load_config(config())
    send = Mock()
    monkeypatch.setattr(mn, "publish", send)
    deliver(1)                       # sent, opens the window
    deliver(3, 60)                   # folded into the next notice
    monkeypatch.undo()
    monkeypatch.setattr(mn.time, "time", lambda: now[0])
    connection = Mock()
    connection.connect.side_effect = lambda: cfg.sentinel.touch()
    monkeypatch.setattr(mn.http.client, "HTTPConnection", Mock(return_value=connection))
    assert deliver(2, cfg.window + 1) == 0
    connection.request.assert_not_called()
    with closing(sqlite3.connect(cfg.ledger)) as db:
        states = dict(db.execute("SELECT id, state FROM merges").fetchall())
    assert sorted(states.values()) == ["dropped", "dropped", "sent"]


def test_lock_wait_after_connect_crossing_quiet_hours(config, delivery, monkeypatch):
    deliver, now = delivery
    cfg = mn.load_config(config())
    config(enabled=False)
    deliver(9, -3600)  # Create the ledger, delivery off: no connection is attempted.
    config(enabled=True)
    connection = Mock()
    connection.getresponse.return_value.status = 200
    holder = {}

    def connect():
        lock = sqlite3.connect(cfg.ledger, check_same_thread=False)
        lock.execute("BEGIN EXCLUSIVE")
        holder["lock"] = lock

        def release():
            now[0] += 6  # 22:00:05 local by the time the lock is free.
            lock.commit()

        holder["timer"] = Timer(0.3, release)
        holder["timer"].start()

    connection.connect.side_effect = connect
    monkeypatch.setattr(mn.http.client, "HTTPConnection", Mock(return_value=connection))
    assert deliver(2, 10 * 3600 - 1) == 0
    holder["timer"].join()
    holder["lock"].close()
    connection.request.assert_not_called()


def test_window_is_measured_from_the_request(config, delivery, monkeypatch):
    deliver, now = delivery
    cfg = mn.load_config(config())
    requests = []
    connection = Mock()
    connection.getresponse.return_value.status = 200
    connection.request.side_effect = lambda *args: requests.append(now[0])
    slow = {"first": True}

    def connect():
        if slow.pop("first", False):
            now[0] += cfg.window - 10  # A slow connect: the request starts late.

    connection.connect.side_effect = connect
    monkeypatch.setattr(mn.http.client, "HTTPConnection", Mock(return_value=connection))
    assert deliver(1) == 0
    assert deliver(2, cfg.window + 1) == 0  # Window from the reservation would allow this.
    assert requests == [NOW + cfg.window - 10]
    with closing(sqlite3.connect(cfg.ledger)) as db:
        assert sorted(state for (state,) in db.execute("SELECT state FROM merges")) == ["folded", "sent"]


def test_expired_folded_merge_is_not_advertised(config, delivery, monkeypatch):
    deliver, now = delivery
    cfg = mn.load_config(config())
    send = Mock()
    monkeypatch.setattr(mn, "publish", send)
    deliver(1)                                   # Sent; opens the window.
    deliver(3, 60, age=cfg.age - cfg.window)     # Folded, and nearly at the age limit.
    monkeypatch.undo()
    monkeypatch.setattr(mn.time, "time", lambda: now[0])
    bodies = []
    connection = Mock()
    connection.getresponse.return_value.status = 200
    connection.request.side_effect = lambda method, url, body, headers: bodies.append(json.loads(body))

    def connect():
        now[0] += 120  # The folded merge expires while connecting.

    connection.connect.side_effect = connect
    monkeypatch.setattr(mn.http.client, "HTTPConnection", Mock(return_value=connection))
    assert deliver(2, cfg.window + 1) == 0
    assert len(bodies) == 1 and "more" not in bodies[0]["message"]
    with closing(sqlite3.connect(cfg.ledger)) as db:
        states = sorted(state for (state,) in db.execute("SELECT state FROM merges"))
    assert states == ["dropped", "sent", "sent"]


def test_reader_holding_the_ledger_across_quiet_hours(config, delivery, monkeypatch):
    deliver, now = delivery
    cfg = mn.load_config(config(enabled=False))
    deliver(9, -3600)  # Create the ledger, delivery off.
    config(enabled=True)
    connection = Mock()
    connection.getresponse.return_value.status = 200
    holder = {}

    def connect():
        reader = sqlite3.connect(cfg.ledger, check_same_thread=False, isolation_level=None)
        reader.execute("BEGIN")
        reader.execute("SELECT COUNT(*) FROM merges").fetchone()  # A shared lock, held.
        holder["reader"] = reader

        def release():
            now[0] += 6  # 22:00:05 local by the time the reader lets go.
            reader.execute("COMMIT")

        holder["timer"] = Timer(0.3, release)
        holder["timer"].start()

    connection.connect.side_effect = connect
    monkeypatch.setattr(mn.http.client, "HTTPConnection", Mock(return_value=connection))
    assert deliver(2, 10 * 3600 - 1) == 0
    holder["timer"].join()
    holder["reader"].close()
    connection.request.assert_not_called()


def test_title_is_never_sent_to_a_display_switched_during_the_read(config, delivery, monkeypatch):
    deliver, _ = delivery
    cfg = mn.load_config(config())

    def switch_display(*args, **kwargs):
        config(device={**cfg.device, "name": "second-display", "port": cfg.device["port"] + 1})
        return "private title"

    monkeypatch.setattr(mn, "first_line", switch_display)
    connection = Mock()
    monkeypatch.setattr(mn.http.client, "HTTPConnection", Mock(return_value=connection))
    assert deliver(1) == 0
    connection.request.assert_not_called()
    with closing(sqlite3.connect(cfg.ledger)) as db:
        assert db.execute("SELECT state FROM merges").fetchall() == [("dropped",)]


def test_title_is_omitted_when_its_reader_changes(config, delivery, monkeypatch):
    deliver, _ = delivery
    config()

    def change_reader(*args, **kwargs):
        config(first_line={"argv": ["another-reader"]})
        return "private title"

    monkeypatch.setattr(mn, "first_line", change_reader)
    bodies = []
    connection = Mock()
    connection.getresponse.return_value.status = 200
    connection.request.side_effect = lambda method, url, body, headers: bodies.append(json.loads(body))
    monkeypatch.setattr(mn.http.client, "HTTPConnection", Mock(return_value=connection))
    assert deliver(1) == 0
    assert len(bodies) == 1 and "private title" not in bodies[0]["message"]


def test_refusal_keeps_dropped_folded_merges_dropped(config, delivery, monkeypatch):
    deliver, now = delivery
    cfg = mn.load_config(config())
    send = Mock()
    monkeypatch.setattr(mn, "publish", send)
    deliver(1)                                   # Sent; opens the window.
    deliver(3, 60, age=cfg.age - cfg.window)     # Folded, nearly at the age limit.
    monkeypatch.undo()
    monkeypatch.setattr(mn.time, "time", lambda: now[0])
    bodies = []
    connection = Mock()
    connection.request.side_effect = lambda method, url, body, headers: bodies.append(json.loads(body))
    connection.getresponse.return_value.status = 429
    connection.connect.side_effect = lambda: now.__setitem__(0, now[0] + 120)  # Merge 3 expires.
    monkeypatch.setattr(mn.http.client, "HTTPConnection", Mock(return_value=connection))
    assert deliver(2, cfg.window + 1) == mn.EX_TEMPFAIL
    with closing(sqlite3.connect(cfg.ledger)) as db:
        states = dict(db.execute("SELECT id, state FROM merges").fetchall())
    assert sorted(states.values()) == ["dropped", "retry", "sent"]
    connection.getresponse.return_value.status = 200
    connection.connect.side_effect = None
    assert deliver(2, cfg.window + 1) == 0
    assert "more" not in bodies[-1]["message"]
    with closing(sqlite3.connect(cfg.ledger)) as db:
        assert sorted(s for (s,) in db.execute("SELECT state FROM merges")) == ["dropped", "sent", "sent"]


def test_quiet_hours_beginning_during_the_final_commit(config, delivery, monkeypatch):
    deliver, now = delivery
    cfg = mn.load_config(config(enabled=False))
    deliver(9, -3600)  # Create the ledger, delivery off.
    config(enabled=True)
    connection = Mock()
    connection.getresponse.return_value.status = 200
    connect = sqlite3.connect
    state = {"exclusive": False}

    def traced(sql):
        if sql == "BEGIN EXCLUSIVE":
            state["exclusive"] = True
        elif sql == "COMMIT" and state.pop("exclusive", False):
            now[0] += 2  # The final COMMIT finishes after 22:00 local.

    def traced_connect(*args, **kwargs):
        db = connect(*args, **kwargs)
        db.set_trace_callback(traced)
        return db

    monkeypatch.setattr(sqlite3, "connect", traced_connect)
    monkeypatch.setattr(mn.http.client, "HTTPConnection", Mock(return_value=connection))
    assert deliver(2, 10 * 3600 - 1) == 0
    connection.request.assert_not_called()
    with closing(connect(cfg.ledger)) as db:
        assert db.execute("SELECT state FROM merges WHERE state != 'dropped'").fetchall() == []


def test_quiet_hours_beginning_during_the_final_sentinel_lookup(config, delivery, monkeypatch):
    deliver, now = delivery
    cfg = mn.load_config(config(enabled=False))
    deliver(9, -3600)  # Create the ledger, delivery off.
    config(enabled=True)
    connection = Mock()
    connection.getresponse.return_value.status = 200
    monkeypatch.setattr(mn.http.client, "HTTPConnection", Mock(return_value=connection))
    state = {"exclusive": False, "committed": False}
    connect = sqlite3.connect

    def traced(sql):
        if sql == "BEGIN EXCLUSIVE":
            state["exclusive"] = True
        elif sql == "COMMIT" and state["exclusive"]:
            state["committed"] = True

    def traced_connect(*args, **kwargs):
        db = connect(*args, **kwargs)
        db.set_trace_callback(traced)
        return db

    lstat = Path.lstat

    def slow_lstat(path):
        if path == cfg.sentinel and state.pop("committed", False):
            now[0] += 6  # The final check's sentinel lookup stalls across 22:00 local.
        return lstat(path)

    monkeypatch.setattr(sqlite3, "connect", traced_connect)
    monkeypatch.setattr(Path, "lstat", slow_lstat)
    assert deliver(2, 10 * 3600 - 1) == 0
    connection.request.assert_not_called()
    with closing(connect(cfg.ledger)) as db:
        assert db.execute("SELECT state FROM merges WHERE state != 'dropped'").fetchall() == []
