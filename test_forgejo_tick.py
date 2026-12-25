"""Replay Forgejo backlogs against a slow synthetic forge and a fake clock."""
import datetime as dt
import json
import socketserver
import threading
import time
from types import SimpleNamespace

import pytest

import pr_lifecycle as pl
from test_pr_lifecycle import H1, H2, merge_reads, merge_row

LIMIT = 90  # what the caller of the adapter allows
REPOS = ("example/one", "example/two")
START = dt.datetime(2026, 1, 2, tzinfo=dt.timezone.utc)


class Forge:
    """Every request, tracker calls included, takes `latency` seconds of fake time."""

    def __init__(self, latency):
        self.now, self.latency = 1000.0, latency
        self.open = {repo: [] for repo in REPOS}
        self.merged = {repo: [] for repo in REPOS}
        self.broken = set()
        self.closed = []

    def monotonic(self):
        return self.now

    def wall(self):
        return START + dt.timedelta(seconds=self.now)

    def spend(self, timeout):
        self.now += min(self.latency, timeout)
        if self.latency > timeout:
            raise TimeoutError

    def merge(self, repo, number):
        self.merged[repo].append((number, self.wall().isoformat()))

    def pull(self, repo, number, at=None):
        name = {"full_name": repo}
        item = f"demo-{repo[-3:]}{number}"
        return {"number": number, "state": "closed" if at else "open", "merged": bool(at), "draft": False,
                "merged_at": at, "updated_at": at or "2026-01-01T00:00:00Z", "merge_commit_sha": H2 if at else None,
                "head": {"sha": H1, "ref": f"fix/{item}", "repo": name}, "base": {"repo": name},
                "title": "change", "body": "", "user": {"login": "dev"}, "labels": []}

    def fetch(self, cfg, path, timeout):
        self.spend(timeout)
        repo = "/".join(path.split("/")[1:3])
        rest = path.split("/", 3)[3]
        page = int(rest.rsplit("page=", 1)[1]) if "page=" in rest else 1
        if rest.startswith("pulls?state=open"):
            return [{"number": n} for n in self.open[repo]][(page - 1) * 50:page * 50]
        if rest.startswith("pulls?state=closed"):
            rows = sorted(self.merged[repo], key=lambda row: row[1], reverse=True)
            return [self.pull(repo, *row) for row in rows][(page - 1) * 50:page * 50]
        if rest.startswith("statuses/"):
            return [{"id": 1, "context": "ci", "status": "success"}] if page == 1 else []
        if rest.endswith("/comments") or "/reviews" in rest:
            return []
        number = int(rest.split("/")[1])
        if (repo, number) in self.broken:
            raise OSError("synthetic")
        return self.pull(repo, number, dict(self.merged[repo]).get(number))

    def tracker(self, cfg, op, *args):
        self.spend(cfg.timeout_s)
        if op == "close":
            self.closed.append(args[0])
            return None
        return merge_reads(merge_row(args[1] if op == "list" else args[0]))[op]


@pytest.fixture
def tick(tmp_path, monkeypatch, capsys):
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    config = tmp_path / "config.yaml"
    config.write_text(json.dumps(dict(
        forge="forgejo", forgejo_url="https://forge.example", repos=list(REPOS), trusted_logins=["dev"],
        item_prefixes=["demo"], merge_inbox=str(inbox), quipu_url="https://tracker.example", graph="demo")))
    monkeypatch.setenv("FORGEJO_TOKEN", "fixture")

    def start(latency):
        forge = Forge(latency)
        clock = SimpleNamespace(monotonic=forge.monotonic, time=lambda: forge.wall().timestamp())
        monkeypatch.setattr(pl, "time", clock)
        monkeypatch.setattr(pl, "_forgejo_fetch", forge.fetch)
        monkeypatch.setattr(pl, "tracker", forge.tracker)
        monkeypatch.setattr(pl, "review_modes", lambda cfg, repos, ask: dict.fromkeys(repos, "none"))
        monkeypatch.setattr(pl.dt, "datetime", type("Clock", (dt.datetime,), {
            "now": classmethod(lambda cls, tz=None: forge.wall())}))

        def run():
            begun = forge.now
            code = pl.main(["--config", str(config)])
            out, err = capsys.readouterr()
            took = forge.now - begun
            assert took < LIMIT
            forge.now += 120
            return SimpleNamespace(code=code, took=took, err=err, records=json.loads(out) if out else None)

        run.forge, run.inbox = forge, inbox
        return run

    return start


def offered(result):
    return [(r["action"]["repo"], r["action"]["pr"]) for r in result.records]


@pytest.mark.parametrize("latency", [0.1, 1.0, 2.5])
def test_backlog_is_accounted_for_once(tick, latency):
    run = tick(latency)
    forge = run.forge
    for repo in REPOS:
        forge.open[repo] = list(range(1, 41))
    run()  # enrolls both repositories, so merges count from here
    for repo in REPOS:
        for number in range(101, 146):  # more than one run may read in detail
            forge.merge(repo, number)
            forge.now += 1

    due = {f"demo-{repo[-3:]}{n}" for repo in REPOS for n in range(101, 146)}
    place = json.loads((run.inbox / ".open-pulls").read_bytes())["after"]
    seen = {repo: [] for repo in REPOS}
    sink = {}
    for ticks in range(1, 400):
        result = run()
        assert result.code == 0, result.err
        for repo, number in offered(result):
            seen[repo].append(number)
        for record in result.records:  # the caller keeps one line per event ID
            sink.setdefault(record["action"]["event_id"], record)
        if set(forge.closed) == due and all(len(numbers) >= 40 for numbers in seen.values()):
            break
    # Each run continues exactly where the last one stopped: no gap and no repeat within a round.
    for repo, numbers in seen.items():
        first = place.get(repo, 0)
        assert numbers == [(first + i) % 40 + 1 for i in range(len(numbers))]
    assert len(sink) == 80
    assert sorted(forge.closed) == sorted(due)  # each merge closed its item once
    assert not list(run.inbox.glob("*.json"))
    assert all("delivered" not in json.loads(p.read_bytes()) for p in run.inbox.glob(".*.cursor"))
    if latency > 1:
        assert ticks > 10  # the backlog did not fit in one run


def test_merge_backlog_above_the_detail_bound_advances(tick):
    run = tick(0.01)
    run()
    for number in range(1, 101):
        run.forge.merge(REPOS[0], number)
    cursor = [json.loads(p.read_bytes())["through"] for p in run.inbox.glob(".*.cursor")]
    counts = []
    for _ in range(4):
        run()
        counts.append(len(run.forge.closed))
    assert counts == [30, 60, 90, 100] and len(set(run.forge.closed)) == 100
    assert all(json.loads(p.read_bytes())["through"] > max(cursor) for p in run.inbox.glob(".*.cursor"))


def test_forge_that_never_answers_fails_inside_the_limit(tick):
    run = tick(1000)
    run.forge.open[REPOS[0]] = [1]
    first, second = run(), run()
    assert (first.code, second.code) == (1, 1) and first.records is second.records is None
    # The second run also scans merges, so its budget ends before the request timeout.
    assert "Forgejo read failed (TimeoutError)" in first.err
    assert "no open pull request could be read within the tick budget" in second.err
    run.forge.latency = 0.1
    assert offered(run()) == [(REPOS[0], 1)]


def test_failed_read_prints_nothing_and_is_stepped_over(tick):
    run = tick(0.1)
    run.forge.open[REPOS[0]] = list(range(1, 41))
    run.forge.broken = {(REPOS[0], 3)}
    assert run().code == 1
    second = run()
    assert [n for _, n in offered(second)] == list(range(4, 34))
    run.forge.broken = set()
    assert [n for _, n in offered(run())] == [*range(34, 41), *range(1, 24)]


def test_place_is_kept_when_the_output_was_not_printed(tick, monkeypatch):
    run = tick(0.1)
    run.forge.open[REPOS[0]] = list(range(1, 41))
    judged = pl.records
    monkeypatch.setattr(pl, "records", lambda *args, **kw: (_ for _ in ()).throw(ValueError("synthetic")))
    assert run().code == 1
    monkeypatch.setattr(pl, "records", judged)
    assert [n for _, n in offered(run())] == list(range(1, 31))


@pytest.mark.parametrize("content", [
    "", "[]", '{"turn": -1, "after": {}}', '{"turn": 0, "after": {"example/one": "5"}}',
])
def test_unreadable_place_starts_a_full_round(tick, content):
    run = tick(0.1)
    run.forge.open[REPOS[0]] = [1, 2]
    (run.inbox / ".open-pulls").write_text(content)
    result = run()
    assert offered(result) == [(REPOS[0], 1), (REPOS[0], 2)] and "starting over" in result.err


def test_one_answer_cannot_outlast_the_deadline(monkeypatch):
    """A real server that keeps sending resets a socket timeout with every byte."""
    done = threading.Event()

    class Trickle(socketserver.BaseRequestHandler):
        def handle(self):
            self.request.sendall(b"HTTP/1.0 200 OK\r\n\r\n")
            try:
                while not done.wait(0.05):
                    self.request.sendall(b" ")
            except OSError:
                pass

    with socketserver.ThreadingTCPServer(("127.0.0.1", 0), Trickle) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        begun = time.monotonic()
        cfg = pl.Config(REPOS, forge="forgejo", forgejo_url=f"http://127.0.0.1:{server.server_address[1]}",
                        read_deadline=begun + 0.5)
        try:
            with pytest.raises(pl.ReadDeadline):
                pl._forgejo_get(cfg, "version")
            assert time.monotonic() - begun < 5
        finally:
            done.set()
            server.shutdown()


def test_tracker_write_ends_with_the_run(monkeypatch):
    given = []
    monkeypatch.setattr(pl.subprocess, "run", lambda *args, timeout, **kw: given.append(timeout) or
                        pl.subprocess.CompletedProcess(args, 1, b"", b""))
    now = time.monotonic()
    for deadline in (None, now + 40, now - 5):
        with pytest.raises(RuntimeError):
            pl.tracker(pl.Config(REPOS, quipu_url="q", graph="g", tick_deadline=deadline), "close", "demo-aa")
    assert given[0] == 60 and 30 < given[1] <= 40 and given[2] == 1


BASE = "repos: [example/one]\nquipu_url: https://tracker.example\ngraph: demo\nmerge_inbox: /tmp/demo\n"
FORGEJO = BASE + "forge: forgejo\nforgejo_url: https://forge.example\n"


@pytest.mark.parametrize("text, expected", [
    (FORGEJO, 75), (FORGEJO + "tick_budget_s: 40\n", 40), (BASE, None),
    (FORGEJO.replace("merge_inbox: /tmp/demo\n", ""), None),
])
def test_tick_budget_default(tmp_path, text, expected):
    path = tmp_path / "config.yaml"
    path.write_text(text)
    assert pl.load_config(path).tick_budget_s == expected


@pytest.mark.parametrize("text", [
    BASE + "tick_budget_s: 40\n", FORGEJO.replace("merge_inbox: /tmp/demo\n", "tick_budget_s: 40\n"),
    *(FORGEJO + f"tick_budget_s: {value}\n" for value in ("9", "601", "true", "null", "'40'")),
])
def test_tick_budget_is_checked(tmp_path, text):
    path = tmp_path / "config.yaml"
    path.write_text(text)
    with pytest.raises(pl.ConfigError, match="tick_budget_s"):
        pl.load_config(path)
