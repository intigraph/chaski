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

    def __init__(self, latency, policy_latency):
        self.now, self.latency, self.policy_latency = 1000.0, latency, policy_latency
        self.open = {repo: [] for repo in REPOS}
        self.merged = {repo: [] for repo in REPOS}
        self.broken = set()
        self.changes = {}  # what the forge says differently about one PR
        self.closed = []

    def monotonic(self):
        return self.now

    def wall(self):
        return START + dt.timedelta(seconds=self.now)

    def spend(self, timeout, latency=None):
        latency = self.latency if latency is None else latency
        self.now += min(latency, timeout)
        if latency > timeout:
            raise TimeoutError

    def policy(self, cfg, name, params):
        """The review mode of a repository, which every PR here waits for."""
        self.spend(pl._time_left(cfg, 10), self.policy_latency)
        return [{"mode": "none"}]

    def merge(self, repo, number):
        self.merged[repo].append((number, self.wall().isoformat()))

    def pull(self, repo, number, at=None):
        name = {"full_name": repo}
        item = f"demo-{repo[-3:]}{number}"
        return {"number": number, "state": "closed" if at else "open", "merged": bool(at), "draft": False,
                "merged_at": at, "updated_at": at or "2026-01-01T00:00:00Z", "merge_commit_sha": H2 if at else None,
                "head": {"sha": H1, "ref": f"fix/{item}", "repo": name}, "base": {"repo": name},
                "title": "change", "body": "", "user": {"login": "dev"}, "labels": [],
                **self.changes.get((repo, number), {})}

    def fetch(self, cfg, path, timeout):
        self.spend(timeout)
        repo = "/".join(path.split("/")[1:3])
        rest = path.split("/", 3)[3]
        page = int(rest.rsplit("page=", 1)[1]) if "page=" in rest else 1
        if rest.startswith("pulls?state=open"):
            return [{"number": n} for n in self.open[repo]][(page - 1) * 50:page * 50]
        if rest.startswith("pulls?state=closed"):
            rows = [self.pull(repo, *row) for row in self.merged[repo]]
            rows.sort(key=lambda row: row["updated_at"] or "", reverse=True)
            return rows[(page - 1) * 50:page * 50]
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

    def start(latency, policy_latency=0):
        forge = Forge(latency, policy_latency)
        clock = SimpleNamespace(monotonic=forge.monotonic, time=lambda: forge.wall().timestamp())
        monkeypatch.setattr(pl, "time", clock)
        monkeypatch.setattr(pl, "_forgejo_fetch", forge.fetch)
        monkeypatch.setattr(pl.os, "fsync", lambda fd: None)  # thousands of runs, and no crash to survive
        monkeypatch.setattr(pl, "tracker", forge.tracker)
        review_modes = pl.review_modes
        monkeypatch.setattr(pl, "review_modes", lambda cfg, repos, ask=None: review_modes(cfg, repos, forge.policy))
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
    return [(r["action"]["repo"], r["action"]["pr"]) for r in result.records if "action" in r]


def waiting(result):
    """The PRs this run names as not settled, with the reason."""
    return {r["item"]: r["evidence"] for r in result.records if "action" not in r}


@pytest.mark.parametrize("latency, policy_latency", [
    (0.1, 0), (0.4, 0), (0.6, 0), (1.0, 0), (1.0, 0.5), (0.6, 8), (2.5, 0),
])
def test_backlog_is_accounted_for_once(tick, latency, policy_latency):
    run = tick(latency, policy_latency)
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


def cursor_of(run, repo=REPOS[0]):
    key = pl.hashlib.sha256(json.dumps(["forgejo", "https://forge.example", "demo", repo]).encode()).hexdigest()
    return json.loads((run.inbox / f".{key}.cursor").read_bytes())


@pytest.mark.parametrize("seconds", [1, 60])
def test_merge_shortly_after_its_last_update_is_normal(tick, seconds):
    run = tick(0.05)
    run()
    for number in range(1, 71):
        run.forge.merge(REPOS[0], number)
        run.forge.now += 5
    at = pl.timestamp(dict(run.forge.merged[REPOS[0]])[1])
    run.forge.changes[REPOS[0], 1] = {"updated_at": (at - dt.timedelta(seconds=seconds)).isoformat()}
    counts = []
    for _ in range(3):
        assert "unresolved merge " not in run().err
        counts.append(len(run.forge.closed))
    assert counts == [30, 60, 70] and "delivered" not in cursor_of(run)


def test_merge_beyond_the_bound_waits_for_the_next_change_of_the_pr(tick):
    run = tick(0.05)
    run()
    run.forge.merge(REPOS[0], 1)
    at = pl.timestamp(run.forge.merged[REPOS[0]][0][1])
    run.forge.changes[REPOS[0], 1] = {"updated_at": (at - dt.timedelta(seconds=61)).isoformat()}
    assert "merged 61s later than its last update, at most 60s is normal" in run().err
    run.forge.changes[REPOS[0], 1] = {"updated_at": run.forge.wall().isoformat()}  # such as a comment
    run()
    assert run.forge.closed == ["demo-one1"]


@pytest.mark.parametrize("change, reason", [
    ({"updated_at": "2026-01-01T00:00:00Z"}, "later than its last update"),
    ({"merged_at": "2099-01-01T00:00:00Z"}, "later than its last update"),
    ({"merged_at": "yesterday"}, "Invalid isoformat"),
    ({"updated_at": None}, "expected a timestamp"),
    ({"merge_commit_sha": "bad"}, "invalid merged PR identity"),
    ({"labels": None}, "inconsistent merge detail"),
    ({"head": None}, "TypeError"),
    ("broken", "Forgejo read failed (OSError)"),
])
def test_one_bad_row_is_named_and_stops_nothing_else(tick, change, reason):
    run = tick(0.05)
    run()
    before = cursor_of(run)["through"]
    for number in range(1, 71):
        run.forge.merge(REPOS[0], number)
        run.forge.now += 5
    bad = REPOS[0], 35
    if change == "broken":
        run.forge.broken = {bad}
    else:
        run.forge.changes[bad] = change
    results = [run() for _ in range(4)]
    assert len(set(run.forge.closed)) == 69 and cursor_of(run)["through"] > before
    run.forge.merge(REPOS[0], 71)
    results.append(run())
    assert "demo-one71" in run.forge.closed and "demo-one35" not in run.forge.closed
    for result in results[2:]:  # every run says so, long after the scan passed the row
        assert f"unresolved merge {REPOS[0]}#35: " in result.err and reason in result.err
        assert "1 unresolved merges" in result.err
    # Once the forge gives a sound answer, the merge is delivered like any other.
    run.forge.broken, run.forge.changes = set(), {}
    assert "unresolved" not in run().err
    assert sorted(run.forge.closed) == sorted(f"demo-one{n}" for n in range(1, 72))
    assert "unresolved" not in cursor_of(run)


def test_many_failed_details_do_not_use_up_the_run_or_block_later_merges(tick):
    run = tick(0.05)
    run()
    for number in range(1, 11):
        run.forge.merge(REPOS[0], number)
    run.forge.broken = {(REPOS[0], n) for n in range(1, 11)}
    first = run()
    assert first.err.count(f"unresolved merge {REPOS[0]}#") == 3 and "detail reads keep failing" in first.err
    for _ in range(5):
        run()
    assert len(cursor_of(run)["unresolved"]) == 10 and "delivered" not in cursor_of(run)
    run.forge.merge(REPOS[0], 11)
    run()
    assert run.forge.closed == ["demo-one11"]
    run.forge.broken = set()
    for _ in range(4):
        run()
    assert len(set(run.forge.closed)) == 11


def test_list_that_shifts_while_it_is_read_keeps_the_place(tick, monkeypatch):
    run = tick(0.05)
    run()
    for number in range(1, 61):
        run.forge.merge(REPOS[0], number)
    before = cursor_of(run)["through"]
    fetch, page_1 = run.forge.fetch, []

    def shifting(cfg, path, timeout):
        rows = fetch(cfg, path, timeout)
        if "state=closed" in path and REPOS[0] in path:
            if path.endswith("page=1"):
                page_1[:] = rows
            elif path.endswith("page=2"):
                return page_1[-1:] + rows[:-1]
        return rows

    monkeypatch.setattr(pl, "_forgejo_fetch", shifting)
    for _ in range(3):
        result = run()
    assert "closed PR list changed while it was read" in result.err
    assert len(run.forge.closed) == 59 and cursor_of(run)["through"] == before
    monkeypatch.setattr(pl, "_forgejo_fetch", fetch)
    run()
    assert len(set(run.forge.closed)) == 60 and cursor_of(run)["through"] > before


def test_row_without_a_number_does_not_stop_later_merges(tick):
    run = tick(0.05)
    run()
    before = cursor_of(run)["through"]
    for number in (1, 2, 3):
        run.forge.merge(REPOS[0], number)
    run.forge.changes[REPOS[0], 2] = {"number": None}
    assert "closed PR without a valid number" in run().err
    run.forge.merge(REPOS[0], 4)
    run()
    # It cannot be named, so the scan keeps its place and stays in the count.
    assert run.forge.closed == ["demo-one1", "demo-one3", "demo-one4"] and cursor_of(run)["through"] == before
    run.forge.changes = {}
    run()
    assert "demo-one2" in run.forge.closed and cursor_of(run)["through"] > before


def test_scan_that_stays_behind_is_counted(tick, monkeypatch):
    run = tick(0.05)
    run()
    fetch = run.forge.fetch
    monkeypatch.setattr(pl, "_forgejo_fetch", lambda cfg, path, timeout: {} if (
        "state=closed" in path and REPOS[0] in path) else fetch(cfg, path, timeout))
    run.forge.now += 7200
    err = run().err
    assert f"unresolved merge scan {REPOS[0]}: ValueError: invalid closed PR page" in err
    assert "1 unresolved merges, oldest 73" in err


def test_landings_without_a_second_read_come_first_in_the_next_run(tick, monkeypatch):
    run = tick(0.6)
    run.forge.open[REPOS[0]] = list(range(1, 41))
    fetch = run.forge.fetch

    def slower(cfg, path, timeout):
        # From here on the forge is too slow for the second reads of all these PRs.
        if cfg.read_deadline == cfg.tick_deadline:
            run.forge.latency = 3
        try:
            return fetch(cfg, path, timeout)
        finally:
            run.forge.latency = 0.6

    monkeypatch.setattr(pl, "_forgejo_fetch", slower)
    seen = []
    for _ in range(3):
        result = run()
        names = [n for _, n in offered(result)]
        assert result.code == 0 and names
        late = waiting(result)
        assert late and set(late.values()) == {"landing-postponed"}
        assert min(int(item.split("#")[1].split(":")[0]) for item in late) == names[-1] + 1
        assert "not confirmed in time" in result.err
        seen += names
    assert seen == list(range(1, len(seen) + 1))  # no gap, no repeat


def test_no_time_for_any_second_read_is_a_failed_run(tick, monkeypatch):
    run = tick(0.6)
    run.forge.open[REPOS[0]] = [1, 2, 3]
    fetch = run.forge.fetch

    def stuck(cfg, path, timeout):
        if cfg.read_deadline == cfg.tick_deadline and path.endswith("pulls/1"):
            run.forge.now = cfg.read_deadline
            raise TimeoutError
        return fetch(cfg, path, timeout)

    monkeypatch.setattr(pl, "_forgejo_fetch", stuck)
    first = run()
    assert first.code == 1 and first.records is None
    assert "no landing request could be confirmed within the tick budget" in first.err
    assert [n for _, n in offered(run())] == [2, 3]


def test_failed_second_read_is_named_and_does_not_hold_the_place(tick, monkeypatch):
    run = tick(0.1)
    run.forge.open[REPOS[0]] = list(range(1, 41))
    fetch = run.forge.fetch

    def failing(cfg, path, timeout):
        if cfg.read_deadline == cfg.tick_deadline and path.endswith("pulls/3"):
            raise OSError("synthetic")
        return fetch(cfg, path, timeout)

    monkeypatch.setattr(pl, "_forgejo_fetch", failing)
    result = run()
    assert [n for _, n in offered(result)] == [1, 2, *range(4, 31)]
    assert waiting(result) == {f"forgejo:{REPOS[0]}#3:read": "landing-unreadable"}
    assert [n for _, n in offered(run())][0] == 31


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


def test_one_pr_that_always_fails_does_not_stop_the_others(tick):
    run = tick(0.1)
    run.forge.open[REPOS[0]] = list(range(1, 13))
    run.forge.broken = {(REPOS[0], 3)}
    for _ in range(3):
        result = run()
        assert result.code == 0 and sorted(n for _, n in offered(result)) == [1, 2, *range(4, 13)]
        assert waiting(result) == {f"forgejo:{REPOS[0]}#3:read": "pull-unreadable"}
        assert f"{REPOS[0]}#3: unreadable" in result.err


def test_run_stops_after_three_failed_reads_and_fails_when_nothing_was_read(tick):
    run = tick(0.1)
    run.forge.open[REPOS[0]] = list(range(1, 41))
    run.forge.broken = {(REPOS[0], n) for n in (1, 2, 3, 8, 9, 10)}
    first = run()
    assert first.code == 1 and first.records is None and "Forgejo read failed (OSError)" in first.err
    second = run()
    assert [n for _, n in offered(second)] == [4, 5, 6, 7] and len(waiting(second)) == 3
    assert [n for _, n in offered(run())] == list(range(11, 41))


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
