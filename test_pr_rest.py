from collections.abc import Iterator
import json
from types import SimpleNamespace

import pytest

import pr_rest


ACTION = {"repo": "example/project", "pr": 1, "head": "a" * 40}
ENDPOINT = "repos/example/project/pulls/1"


def fake(monkeypatch, quota, *answers):
    calls = []
    replies = iter(answers)

    def run(args, **kwargs):
        assert args[:2] == ["gh", "api"] and len(args) == 3
        if args[2] == "rate_limit":
            remaining = next(quota) if isinstance(quota, Iterator) else quota
            data = {"resources": {"core": {"remaining": remaining}}}
        else:
            calls.append(args[2])
            data = next(replies)
        return SimpleNamespace(stdout=json.dumps(data))

    monkeypatch.setattr(pr_rest.subprocess, "run", run)
    return calls


@pytest.mark.parametrize("quota", [1000, 999, None, "1001", True])
def test_floor_or_unknown_never_starts_a_billable_read(monkeypatch, quota):
    calls = fake(monkeypatch, quota)
    tick = pr_rest.TickBudget(200, 1000)
    assert not tick.requires_review(ACTION)
    assert not calls and tick.drain_args() == ["--github-rest-budget", "0", "1000"]


def test_one_spare_call_never_spends_the_reserve(monkeypatch):
    calls = fake(monkeypatch, 1001, {"head": {"sha": ACTION["head"]}})
    tick = pr_rest.TickBudget(200, 1000)
    assert not tick.requires_review(ACTION)
    assert calls == [ENDPOINT] and tick.remaining == 0


@pytest.mark.parametrize("moved", [False, True])
def test_one_probe_per_tick_keeps_live_head_fence(monkeypatch, moved):
    before = {"head": {"sha": ACTION["head"]}}
    after = {"head": {"sha": "b" * 40}} if moved else before
    pages = [[{"filename": "src/a"}] * 100,
             [{"filename": "old", "previous_filename": ".github/workflows/test.yml"}]]
    calls = fake(monkeypatch, 5000, *([before, *pages, after] * 2))
    for _ in range(2):
        tick = pr_rest.TickBudget(200, 1000)
        for _ in range(3):
            assert tick.requires_review(ACTION) is not moved
        assert tick.drain_args() == ["--github-rest-budget", "196", "1000"]
    assert calls == [ENDPOINT, ENDPOINT + "/files?per_page=100&page=1",
                     ENDPOINT + "/files?per_page=100&page=2", ENDPOINT] * 2


def test_supplemental_limit_keeps_drain_share(monkeypatch):
    calls = fake(monkeypatch, 5000, {"head": {"sha": ACTION["head"]}})
    tick = pr_rest.TickBudget(2, 1000)
    assert not tick.requires_review(ACTION)
    assert not tick.requires_review(dict(ACTION, forge="forgejo"))
    assert calls == [ENDPOINT] and tick.remaining == 1


def test_shared_quota_reaches_floor_mid_probe_then_recovers_next_tick(monkeypatch):
    head = {"head": {"sha": ACTION["head"]}}
    files = [{"filename": ".github/workflows/test.yml"}]
    balances = iter([1200, 1000, 5000, 4999, 4998])
    calls = fake(monkeypatch, balances, head, head, files, head)

    tick = pr_rest.TickBudget(200, 1000)
    assert not tick.requires_review(ACTION)
    assert not tick.requires_review(dict(ACTION, pr=2))
    assert calls == [ENDPOINT]
    assert tick.drain_args() == ["--github-rest-budget", "0", "1000"]

    retry = pr_rest.TickBudget(200, 1000)
    assert retry.requires_review(ACTION)
    assert calls == [ENDPOINT, ENDPOINT, ENDPOINT + "/files?per_page=100&page=1", ENDPOINT]
