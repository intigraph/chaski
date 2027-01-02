"""Repeat only reads refused for their proof budget, and only within one time limit."""
import json
import subprocess

import pytest

import pr_lifecycle as pl
import ready_work as rw
import stale_blocker as sb

GRAPH = "https://example.org/project/demo"
SECRET = "Bearer s3cretvalue private item text"
BUDGET = (f"sd: push read UNKNOWN [reason=proof_budget]: read exceeded proof budget "
          f"(bound 6026 ms, cap 5000 ms) {SECRET}\n").encode()
ROW = dict(id="demo-one.2", revision=3, status="open", labels=["repo:org/repo"])
PAGE = dict(issues=[], has_more=False, offset=0, total=0, limit=sb.LIMIT)
ENVELOPE = dict(schema="tracker-result/v1", ok=True, operation="blocked", graph=GRAPH, phase="READ",
                error=None, exit_code=0, mutation_outcome="NOT_APPLICABLE", data=PAGE)


class Runner:
    """Answer each call in turn. A reply is (seconds, exit code, stdout, stderr)."""

    def __init__(self, monkeypatch, *replies):
        self.replies, self.now, self.timeouts, self.commands = list(replies), 0.0, [], []
        monkeypatch.setattr(subprocess, "run", self.run)
        monkeypatch.setattr(rw.time, "monotonic", lambda: self.now)
        monkeypatch.setattr(rw.time, "sleep", self.sleep)

    def sleep(self, seconds):
        self.now += seconds

    def run(self, cmd, *, timeout, check, text=False, **kwargs):
        self.timeouts.append(timeout)
        self.commands.append(cmd)
        seconds, code, out, err = self.replies.pop(0)
        self.now += min(seconds, timeout)
        if seconds > timeout:
            raise subprocess.TimeoutExpired(cmd, timeout)
        if check and code:
            raise subprocess.CalledProcessError(code, cmd, out, err)
        return subprocess.CompletedProcess(cmd, code, out, err)


@pytest.fixture(params=["ready-work", "stale-blocker"])
def reader(request, tmp_path):
    path = tmp_path / "config.yaml"
    path.write_text(f"quipu: https://private.example\ngraph: {GRAPH}\nfocus_epics: [demo-one]\ntimeout_s: 30\n")
    module, good = {"ready-work": (rw, [ROW]), "stale-blocker": (sb, ENVELOPE)}[request.param]
    return request.param, lambda: module.main(["--config", str(path), "--emitter"]), json.dumps(good).encode()


REFUSED = (6, 5, b"", BUDGET)
# Ready work fails a run it cannot verify. A stale blocker run reports an empty partial scope.
UNVERIFIED = {"ready-work": (1, ""), "stale-blocker": (0, '{"records": [], "scope": []}\n')}


@pytest.mark.parametrize("refusals", [1, 2])
def test_refused_then_good(monkeypatch, capsys, reader, refusals):
    name, main, good = reader
    monkeypatch.setattr(rw, "report_verdicts", lambda cfg, rows: ["clear"] * len(rows))
    runner = Runner(monkeypatch, *[REFUSED] * refusals, (1, 0, good, b""))
    assert main() == 0
    out, err = capsys.readouterr()
    assert len(json.loads(out)) == (1 if name == "ready-work" else 0)
    operation = "ready" if name == "ready-work" else "blocked"
    assert err == f"board-read: {operation} succeeded after {refusals + 1} tries, reason=proof_budget\n"
    assert runner.timeouts == [30, 22, 14][:refusals + 1]
    assert all(command == runner.commands[0] for command in runner.commands)


def test_first_try_is_silent(monkeypatch, capsys, reader):
    monkeypatch.setattr(rw, "report_verdicts", lambda cfg, rows: ["clear"] * len(rows))
    Runner(monkeypatch, (1, 0, reader[2], b""))
    assert reader[1]() == 0
    assert capsys.readouterr().err == ""


def test_three_refusals_fail_with_the_reason(monkeypatch, capsys, reader):
    name, main, _ = reader
    runner = Runner(monkeypatch, *[REFUSED] * 3)
    assert main() == 1
    assert capsys.readouterr() == ("", f"{name}: tracker read failed: exit 5 reason=proof_budget, 3 tries\n")
    assert len(runner.timeouts) == 3 and runner.now <= 30


@pytest.mark.parametrize("code, stderr, reason", [
    (1, BUDGET, "proof_budget"),
    (5, BUDGET.replace(b"proof_budget", b"read_refused"), "read_refused"),
    (5, BUDGET.replace(b"proof_budget", b"s3cretvalue"), "other"),
    (5, BUDGET.replace(b"proof_budget", b"proof_budget_s3cretvalue"), "other"),
    (5, BUDGET + b"reason=binding_mismatch", "other"),
    (5, b"sd: operation failed; see result envelope", "other"),
    (5, None, "other"),
    (7, SECRET.encode(), "other"),
])
def test_other_failures_are_not_repeated(monkeypatch, capsys, reader, code, stderr, reason):
    name, main, good = reader
    runner = Runner(monkeypatch, (1, code, good, stderr))
    assert main() == 1
    hint = "; check graph and reader credentials" if reason == "other" else ""
    assert capsys.readouterr() == ("", f"{name}: tracker read failed: exit {code} reason={reason}, 1 try{hint}\n")
    assert len(runner.timeouts) == 1


def test_no_repeat_without_time_left(monkeypatch, capsys, reader):
    runner = Runner(monkeypatch, (28, 5, b"", BUDGET))
    assert reader[1]() == 1
    assert "exit 5 reason=proof_budget, 1 try\n" in capsys.readouterr().err
    assert runner.now == 28


def test_a_repeat_cannot_outlast_the_limit(monkeypatch, capsys, reader):
    runner = Runner(monkeypatch, (20, 5, b"", BUDGET), (60, 0, reader[2], b""))
    code = reader[1]()
    out, err = capsys.readouterr()
    assert (code, out) == UNVERIFIED[reader[0]] and runner.timeouts == [30, 8] and runner.now == 30
    assert "board-read: no answer in time on try 2, after reason=proof_budget\n" in err
    assert "private" not in err


def test_an_unverified_repeat_is_not_reported_as_a_success(monkeypatch, capsys, reader):
    Runner(monkeypatch, REFUSED, (1, 0, reader[2], b"partial"))
    code = reader[1]()
    out, err = capsys.readouterr()
    assert (code, out) == UNVERIFIED[reader[0]] and "succeeded" not in err


CFG = pl.Config(repos=("org/repo",), verdict_logins=frozenset(), timeout_s=30)
TLS = 'Post "https://api.github.com/graphql": net/http: TLS handshake timeout'
RESET = "read tcp 192.0.2.1:1->192.0.2.2:443: read: connection reset by peer"
DATA = (1, 0, '{"data": {"viewer": null}}', "")


@pytest.mark.parametrize("fault", [TLS, RESET])
def test_query_repeats_once_after_a_connection_fault(monkeypatch, capsys, fault):
    runner = Runner(monkeypatch, (10, 1, "", fault), DATA)
    assert pl._graphql(CFG, "query { viewer { login } }") == {"viewer": None}
    assert runner.timeouts == [30, 19]
    assert capsys.readouterr().err == "github-query: succeeded after 2 tries, connection fault\n"
    runner = Runner(monkeypatch, *[(10, 1, "", fault)] * 2)
    with pytest.raises(RuntimeError, match="github graphql failed"):
        pl._graphql(CFG, "query { viewer { login } }")
    assert len(runner.timeouts) == 2 and runner.now <= 30
    assert capsys.readouterr().err == ""


@pytest.mark.parametrize("query, reply", [
    ("mutation { addStar(input: {}) { clientMutationId } }", (1, 1, "", TLS)),
    (" mutation query { addStar(input: {}) { clientMutationId } }", (1, 1, "", RESET)),
    ("query { viewer { login } }", (1, 1, "", "gh: Bad credentials (HTTP 401)")),
    ("query { viewer { login } }", (1, 1, '{"errors": []}', RESET)),
    ("query { viewer { login } }", (29, 1, "", TLS)),
])
def test_mutations_and_other_failures_are_sent_once(monkeypatch, query, reply):
    runner = Runner(monkeypatch, reply)
    with pytest.raises(RuntimeError, match="github graphql failed"):
        pl._graphql(CFG, query)
    assert len(runner.timeouts) == 1


def test_a_query_timeout_is_not_repeated(monkeypatch):
    runner = Runner(monkeypatch, (31, 0, "", ""))
    with pytest.raises(subprocess.TimeoutExpired):
        pl._graphql(CFG, "query { viewer { login } }")
    assert len(runner.timeouts) == 1
