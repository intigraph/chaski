import datetime as dt
import hmac
import io
import json
from types import SimpleNamespace
import uuid

import pytest

import merge_webhook as hook
import pr_lifecycle as pl
from test_pr_lifecycle import merge_reads, merge_row

SECRET = b"test-only-key-for-offline-fixtures-123"
GRAPH = "https://tracker.example/project"


@pytest.fixture(params=["github", "forgejo"])
def route(request, tmp_path, monkeypatch):
    forge = request.param
    inbox = tmp_path / forge
    inbox.mkdir(mode=0o700)
    (inbox / ".merge-route").write_text(f"{forge}\n{GRAPH}\n")
    config = tmp_path / "config"
    config.write_text(f"""repos: [example/project]
forge: {forge}
forgejo_url: https://git.example
trusted_logins: [dev]
item_prefixes: [demo]
quipu_url: https://tracker.example
graph: {GRAPH}
merge_inbox: {inbox}
""")
    key = tmp_path / "secret"
    key.write_bytes(SECRET + b"\n")
    key.chmod(0o600)
    prefix = f"HTTP_X_{forge.upper()}_"
    monkeypatch.setenv(prefix + "EVENT", "pull_request")
    monkeypatch.setenv(prefix + "DELIVERY", str(uuid.uuid4()))
    repo = {"full_name": "example/project"}
    pr = {"state": "closed", "merged": True, "number": 12, "merge_commit_sha": "b" * 40,
          "merged_at": dt.datetime.now(dt.UTC).isoformat(), "base": {"repo": dict(repo)},
          "head": {"ref": "fix/demo-aa", "sha": "a" * 40, "repo": dict(repo)}, "labels": [], "user": {"login": "dev"},
          "title": "private title", "body": None}
    event = {"action": "closed", "repository": repo, "pull_request": pr}

    def send(data=None, signing_key=SECRET, suffix=b"", source=forge):
        raw = json.dumps(event, indent=2).encode() if data is None else data
        mac = hmac.digest(signing_key, raw, "sha256").hex()
        name, digest_prefix = {"github": ("HTTP_X_HUB_SIGNATURE_256", "sha256="),
                               "forgejo": ("HTTP_X_FORGEJO_SIGNATURE", "")}[forge]
        monkeypatch.setenv(name, digest_prefix + mac)
        monkeypatch.setattr(hook.sys, "stdin", SimpleNamespace(buffer=io.BytesIO(raw + suffix)))
        return hook.main(["--config", str(config), "--forge", source, "--secret-file", str(key)])

    return SimpleNamespace(forge=forge, inbox=inbox, key=key, config=config, prefix=prefix,
                           event=event, pr=pr, send=send)


def test_delivery_tick(route, monkeypatch):
    r = route
    calls = []
    row = merge_row("demo-aa")

    def fake_sd(cmd, **kwargs):
        assert cmd[:5] == ["sd", "--quipu", "https://tracker.example", "--graph", GRAPH]
        assert cmd[-1] == "--result-json"
        op, write = cmd[5], cmd[5] == "close"
        calls.append(cmd[5:-1])
        data = [dict(row, status="closed")] if write else merge_reads(row)[op]
        doc = dict(schema="tracker-result/v1", ok=True, graph=GRAPH, operation=op, data=data, error=None,
                   tasks=["demo-aa"] if op in ("show", "close") else [], exit_code=0,
                   phase="WRITE" if write else "READ",
                   mutation_outcome="COMMITTED" if write else "NOT_APPLICABLE")
        return pl.subprocess.CompletedProcess(cmd, 0, json.dumps(doc).encode(), b"")

    def receipts():
        return {p.name: p.read_bytes() for p in (r.inbox / "receipts").iterdir()}

    scans = []

    def scan(cfg, repo, since, until, known, scan):
        scans.append(repo)
        yield r.pr

    monkeypatch.setattr(pl.subprocess, "run", fake_sd)
    monkeypatch.setattr(pl, "_merged_rows", scan)
    monkeypatch.setattr(pl, "_merge_event", lambda cfg, repo, number, row: r.event)
    monkeypatch.setattr(pl, "list_open", lambda cfg: [])
    monkeypatch.setattr(pl, "forgejo_prs", lambda cfg: [])
    assert r.send() == 0
    path, = r.inbox.glob("*.json")
    assert path.read_bytes() == json.dumps(r.event, indent=2).encode()
    assert r.send() != 0
    assert pl.main(["--config", str(r.config)]) == 0
    assert not path.exists()
    assert [c[0] for c in calls] == ["show", "list", "search", "close"]
    assert calls[-1] == ["close", "demo-aa", "--reason",
                         f"{r.forge} example/project#12 head {'a' * 40} -> merged {'b' * 40}"]
    original = receipts()
    monkeypatch.setenv(r.prefix + "DELIVERY", str(uuid.uuid4()))
    assert r.send() != 0
    # The tick's own scan now delivers the same merge under another name.
    assert not scans
    assert pl.main(["--config", str(r.config)]) == 0
    assert scans == ["example/project"]
    assert not list(r.inbox.glob("*.json"))
    assert receipts() == original
    assert len(calls) == 4


def test_invalid(route, monkeypatch, capsys):
    r = route
    assert r.send(signing_key=b"wrong") != 0
    assert r.send(suffix=b" ") != 0
    assert r.send(data=b" " * hook.MAX_BODY + b"{}") != 0
    assert r.send(data=b'{"action": "closed", "action": "closed"}') != 0
    assert r.send(source={"github": "forgejo", "forgejo": "github"}[r.forge]) != 0
    for field, value in [("merged", 1), ("state", "open"), ("merged_at", "2020-01-01T00:00:00Z"),
                         ("merged_at", "2099-01-01T00:00:00Z"), ("user", {"login": "outsider"}),
                         ("merge_commit_sha", ""), ("base", {"repo": {"full_name": "x/y"}})]:
        with monkeypatch.context() as patch:
            patch.setitem(r.pr, field, value)
            assert r.send() != 0
    with monkeypatch.context() as patch:
        repo = {"full_name": "other/project"}
        patch.setitem(r.event, "repository", repo)
        patch.setitem(r.pr["base"], "repo", repo)
        assert r.send() != 0
    monkeypatch.setenv(r.prefix + "EVENT", "push")
    assert r.send() != 0
    monkeypatch.setenv(r.prefix + "EVENT", "pull_request")
    monkeypatch.setenv(r.prefix + "DELIVERY", "../bad")
    assert r.send() != 0
    assert list(r.inbox.iterdir()) == [r.inbox / ".merge-route"]
    logs = capsys.readouterr()
    assert not logs.out and set(logs.err.splitlines()) == {"merge webhook rejected"}


def test_forgejo_compatibility_headers_are_misrouted(route, monkeypatch):
    # Forgejo signs GitHub-style headers too, so only its own header tells them apart.
    if not pl.load_config(route.config).provider.webhook_foreign_headers:
        pytest.skip("this route has no compatibility headers")
    monkeypatch.setenv("HTTP_X_FORGEJO_SIGNATURE", "0" * 64)
    assert route.send() == 1
    monkeypatch.delenv("HTTP_X_FORGEJO_SIGNATURE")
    assert route.send() == 0


@pytest.mark.parametrize("change", [
    {"labels": None}, {"labels": [{"name": "hold"}]}, {"draft": True},
    {"head": {"ref": "fix/demo-aa", "sha": "a" * 40, "repo": {"full_name": "fork/project"}}},
])
def test_ineligible_merge_is_rejected(route, change):
    route.pr.update(change)
    assert route.send() == 1
    assert list(route.inbox.iterdir()) == [route.inbox / ".merge-route"]


def test_wrong_route_stops_before_observation(route, monkeypatch):
    (route.inbox / ".merge-route").write_text(f"{route.forge}\nwrong\n")
    monkeypatch.setattr(pl, "_merged_rows", pytest.fail)
    assert pl.main(["--config", str(route.config)]) == 1
    assert list(route.inbox.iterdir()) == [route.inbox / ".merge-route"]


def test_binding(route):
    r = route
    r.key.chmod(0o644)
    assert r.send() != 0
    r.key.chmod(0o600)
    r.inbox.chmod(0o755)
    assert r.send() != 0
    r.inbox.chmod(0o700)
    marker = r.inbox / ".merge-route"
    marker.write_text(f"{r.forge}\nwrong\n")
    assert r.send() != 0
    with pytest.raises(ValueError):
        pl.drain_merges(pl.load_config(r.config))
    marker.unlink()
    assert r.send() != 0
    assert not list(r.inbox.iterdir())


def test_failed_publication(route, monkeypatch):
    def fail_link(src, dest):
        assert not list(route.inbox.glob("*.json"))
        raise OSError

    with monkeypatch.context() as patch:
        patch.setattr(hook.os, "link", fail_link)
        assert route.send() == 2
    assert not list(route.inbox.glob("*.json"))
    assert not list(route.inbox.glob(".incoming-*"))
    assert route.send() == 2


def test_duplicate_id_does_not_reserve_another_pr(route, monkeypatch):
    assert route.send() == 0
    route.pr["number"] += 1
    assert route.send() == 2
    monkeypatch.setenv(route.prefix + "DELIVERY", str(uuid.uuid4()))
    assert route.send() == 0
    assert len(list(route.inbox.glob("*.json"))) == 2


def test_lost_binding_preserves_queued_event(route):
    assert route.send() == 0
    marker = route.inbox / ".merge-route"
    marker.unlink()
    with pytest.raises(FileNotFoundError):
        pl.drain_merges(pl.load_config(route.config))
    assert len(list(route.inbox.glob("*.json"))) == 1


def test_job_branch_without_an_item_is_admitted_without_forge_access(route, monkeypatch):
    monkeypatch.setattr(pl, "_merge_get", lambda *args: pytest.fail("unexpected forge access"))
    route.pr["head"]["ref"] = "fix/no-item"
    assert route.send() == 1
    route.pr["head"]["ref"] = "wt/eph-task-test-12"
    assert route.send() == 0
    assert len(list(route.inbox.glob("webhook-*.json"))) == 1
