"""Read-only hold census."""
import argparse
import csv
import datetime as dt
import io
import json
from dataclasses import replace

import pytest

import pr_lifecycle as pl
import pr_state_backstop as bs
from test_pr_state_backstop import H1, H2, NOW, RED, GREEN, snapshot, pr

REPO = "example/widget"
CFG = pl.Config(repos=(REPO,), trusted_logins=frozenset({"writer", "reader"}))
START = NOW - dt.timedelta(days=2)
LABEL = "2026-12-16T06:00:00Z"
AT = "2026-12-16T07:00:00Z"
END = {"time": "2026-12-16T18:00Z"}


def comment(kind="window", until=END, **fields):
    doc = {"owner": "lead", "kind": kind, "reason": "Wait for the next release.", "until": until, **fields}
    return {"author": "reader", "at": AT, "body": "hold-v1 " + json.dumps(doc)}


def pull(**changes):
    base = pr(repo=REPO, body="", author="writer", labels=["hold"], hold_since=LABEL,
              updated_at=AT, comments=[comment()], reviews=[
                  {"author": "reader", "state": "APPROVED", "commit": H1, "at": AT}])
    return {**base, **changes}


def report(*pulls, cfg=CFG, jobs=None, ledger=None, execute=False, network=False, clock=None, **settings):
    args = argparse.Namespace(backlog=True, execute=execute, jobs=jobs, ledger=ledger)
    out = io.StringIO()
    options = bs.Settings(hold_end="list", hold_start=START, **settings)
    bs.run(options, [(cfg, p) for p in pulls], args, NOW, out, clock=clock, reread=pl.reread if network else None)
    reader = csv.DictReader(io.StringIO(out.getvalue()), delimiter="\t")
    assert reader.fieldnames == [*bs.CENSUS, *bs.pr_holds.COLUMNS, "reason"]
    return list(reader)


def test_replay_and_cutover():
    rows = report(*(pull(number=n, comments=[], reviews=pull()["reviews"] if n <= 7 else []) for n in range(1, 23)))
    assert len(rows) == 22
    assert {r["hold_state"] for r in rows} == {"no-comment"}
    assert [r["would"] for r in rows] == ["lift"] * 7 + ["notify"] * 15
    for stamp in (AT, START.isoformat()):
        assert report(pull(comments=[], hold_since=stamp))[0]["would"] == "notify"


@pytest.mark.parametrize("forge", ["github", "forgejo"])
def test_latest_trusted_after_label(forge):
    cfg = replace(CFG, forge=forge)
    forged = dict(comment("security"), author="stranger", at="2026-12-16T10:00:00Z")
    bad = dict(forged, author="writer", body="hold-v1 {")
    for comments, state, would in [
        ([forged, comment()], "overdue", "lift"), ([bad, comment()], "unknown", "notify"),
        ([dict(comment(), at=LABEL)], "overdue", "lift"),
        ([dict(comment(), at="2026-12-16T05:59:59Z")], "no-comment", "lift"),
    ]:
        row = report(pull(forge=forge, comments=comments), cfg=cfg)[0]
        assert (row["hold_state"], row["would"]) == (state, would)


@pytest.mark.parametrize("change", [
    dict(draft=True, comments=[]), dict(mergeable="UNKNOWN"), dict(comments_complete=False),
    dict(checks_complete=False), dict(labels=["hold", "desk"]), dict(reviews=[], review_mode="none"),
    dict(workflow_change=True, reviews=[dict(pull()["reviews"][0], commit=H2)]),
])
def test_no_lift(change):
    assert report(pull(**change))[0]["would"] == "notify"


def test_gate_and_exceptions():
    gate = [dict(RED[0], name="hold-gate")]
    assert report(pull(checks=GREEN + gate, workflow_change=True))[0]["would"] == "lift"
    assert report(pull(), freeze={REPO})[0]["would"] == "notify"
    assert report(pull(), held_prs={REPO + "#7": "operator"})[0]["would"] == "notify"
    for kind in ("security", "permissions", "credentials", "decision"):
        c = comment(kind, {"decision": True} if kind == "decision" else END)
        for checks in (GREEN, RED):
            row = report(pull(comments=[c], checks=checks))[0]
            assert (row["hold_kind"], row["would"]) == (kind, "notify")


def test_invalid_comment():
    duplicate = comment()["body"].replace("{", '{"owner":"lead",', 1)
    for c in (comment("deployment"), comment(owner="writer"), comment(extra=True), comment(reason="x"*201),
              comment(until={"decision": True}), comment(until={"time": "2026-12-17T07:01Z"}),
              dict(comment(), body=duplicate), comment(reason="Contact @reader.")):
        assert report(pull(comments=[c]))[0]["hold_state"] == "unknown"


def test_repairs(tmp_path):
    jobs = tmp_path / "jobs"
    jobs.write_text(snapshot({"state": "queued", "forge": "github", "repo": REPO, "pr": 1}))
    pulls = [pull(number=n, checks=RED, labels=[] if n == 2 else ["hold"]) for n in range(1, 6)]
    rows = report(*pulls, jobs=jobs)
    assert [r["would"] for r in rows] == ["nothing", "repair", "repair", "repair", "nothing"]
    assert report(pull(mergeable=False), jobs=jobs)[0]["would"] == "repair"
    for p in (pull(workflow_change=True, reviews=[]), pull(comments=[comment("workflow")], reviews=[])):
        assert report(dict(p, checks=RED), jobs=jobs)[0]["would"] == "notify"


@pytest.mark.parametrize("forge, count", [("github", 3), ("forgejo", 4)])
def test_bounded_reads_and_exact_target(monkeypatch, forge, count):
    calls = []

    def get(cfg, path):
        calls.append(path)
        assert cfg.timeout_s <= 20 and cfg.read_deadline
        if path.endswith("/pulls/7"):
            return {"number": 7, "head": {"sha": H1}, "state": "open", "draft": False,
                    "updated_at": AT, "labels": [{"name": "hold"}], "mergeable": True}
        if "/pulls/" in path:
            assert path.endswith("/pulls/12")
            return {"number": 12, "base": {"repo": {"full_name": REPO}}, "merged": True}
        assert "/issues/7/" in path
        if "page=2" in path:
            return []
        return [{"type": "label", "event": "labeled", "label": {"name": "hold"}, "id": 1, "created_at": LABEL}]

    monkeypatch.setenv(CFG.forgejo_token_env, "fixture")
    monkeypatch.setattr(pl, "_github_merge_get", get)
    monkeypatch.setattr(pl, "_forgejo_get", get)
    cfg = replace(CFG, forge=forge)
    p = pull(forge=forge, comments=[comment("order", {"pr": REPO + "#12"})])
    rows = report(p, pull(forge=forge, number=123, labels=[]), cfg=cfg, network=True)
    assert [r["would"] for r in rows] == ["lift", "nothing"]
    assert len(calls) == count
    monkeypatch.setattr(pl, "_merge_get", lambda *_: {"number": 123})
    assert report(p, cfg=cfg, network=True)[0]["hold_state"] == "unknown"


def test_read_only_and_budget(tmp_path):
    ledger = tmp_path / "ledger"
    with pytest.raises(bs.Unreadable):
        report(pull(), execute=True, ledger=ledger, enabled=True)
    assert not ledger.exists()
    rows = report(pull(), pull(number=8), cfg=replace(CFG, read_deadline=0), network=True)
    assert all(r["hold_state"] == "unknown" and "budget" in r["would_reason"] for r in rows)


def test_settings(tmp_path):
    path = tmp_path / "settings"
    path.write_text("hold_end: off\n")
    assert bs.load_settings(path) == bs.Settings()
    path.write_text(f"hold_end: list\nhold_start: {LABEL}\nfreeze: [{REPO}]\n")
    assert bs.load_settings(path).freeze == {"github:" + REPO}
    path.write_text("hold_gates: [custom]\n")
    assert bs.load_settings(path).hold_gates == {"custom"}
    path.write_text("hold_gates: custom\n")
    with pytest.raises(pl.ConfigError):
        bs.load_settings(path)
    path.write_text("hold_end: execute\n")
    with pytest.raises(pl.ConfigError):
        bs.load_settings(path)


def test_private_item_and_expiry():
    cfg = replace(CFG, item_prefixes=("example",))
    token = cfg.item_prefixes[0] + "-" + "ab"
    p = pull(comments=[comment("order", {"item": token})], hold_target_closed=True)
    assert report(p, cfg=cfg)[0]["hold_state"] == "unknown"
    assert report(p, cfg=cfg, private_repos={REPO})[0]["would"] == "lift"
    p["hold_target_closed"] = False
    assert report(p, cfg=cfg, private_repos={REPO})[0]["hold_state"] == "running"
    p["hold_since"] = "2026-12-15T17:00Z"
    p["comments"][0]["at"] = "2026-12-15T18:00Z"
    assert report(p, cfg=cfg, private_repos={REPO})[0]["would"] == "lift"


def test_prior_repairs_are_counted_without_writing(tmp_path):
    jobs, ledger = tmp_path / "jobs", tmp_path / "ledger"
    jobs.write_text(snapshot())
    original = "".join(json.dumps({"repo": REPO, "forge": "github", "pr": n, "action": "fix",
                                   "observed_at": AT, "event_id": str(n)}) + "\n" for n in range(3))
    ledger.write_text(original)
    row = report(pull(checks=RED), jobs=jobs, ledger=ledger)[0]
    assert row["would_reason"] == "daily repair cap"
    assert ledger.read_text() == original


def test_label_reset_and_head_movement(monkeypatch):
    def get(cfg, path):
        if "/pulls/" in path:
            return {"number": 7, "head": {"sha": H2}, "updated_at": AT}
        return [{"event": "labeled", "created_at": LABEL, "label": {"name": "hold"}}]

    monkeypatch.setattr(pl, "_github_merge_get", get)
    assert report(pull(), network=True)[0]["hold_state"] == "unknown"
    row = report(pull(hold_since="2026-12-16T08:00Z"))[0]
    assert (row["hold_state"], row["would"]) == ("no-comment", "notify")


@pytest.mark.parametrize("forge, context", [
    ("github", "{}"), ("forgejo", "workflow / {} (pull_request)"),
])
def test_draft_replay_and_gates(tmp_path, forge, context):
    cfg = replace(CFG, forge=forge)
    jobs = tmp_path / "jobs"
    jobs.write_text(snapshot())

    def failed(name):
        return dict(RED[0], name=context.format(name))

    checks = GREEN + [failed("hold-gate"), failed("hold-dequeue")]
    draft = pull(forge=forge, draft=True, hold_since=AT, checks=checks)
    rows = report(*(dict(draft, number=n, reviews=draft["reviews"] if n <= 7 else [])
                    for n in range(1, 23)), cfg=cfg, jobs=jobs)
    assert [r["would"] for r in rows] == ["lift"] * 7 + ["notify"] * 15
    assert all("also mark ready" in r["would_reason"] for r in rows[:7])

    def action(p, **options):
        return report(p, cfg=cfg, jobs=jobs, **options)[0]["would"]

    for name in ("hold", "hold-gate-extra", "pre-hold-dequeue"):
        assert action(dict(draft, checks=checks + [failed(name)])) == "repair"
    assert action(dict(draft, labels=[])) == "notify"
    assert action(dict(draft, draft=False, labels=[])) == "repair"
    assert action(dict(draft, mergeable=False)) == "repair"
    for comments in ([], [dict(comment(), author="stranger")], [dict(comment(), body="hold-v1 {")]):
        for suite in (GREEN, RED):
            assert action(dict(draft, comments=comments, checks=suite, hold_since=LABEL)) == "notify"
    assert action(draft, hold_gates=["custom"]) == "repair"
    assert action(dict(draft, checks=GREEN + [failed("custom")]), hold_gates=["custom"]) == "lift"


@pytest.mark.parametrize("fresh, reason", [
    ({"mergeable": True}, "end reached and approved"),
    ({"mergeable": False}, "conflict"),
    ({"mergeable": None}, "mergeability unknown"),
    ({}, "mergeability unknown"),
    ({"mergeable": 1}, "mergeability unknown"),
    ({"mergeable": True, "mergeable_state": "dirty"}, "conflict"),
    ({"mergeable": True, "mergeable_state": "behind"}, "checks pending or behind"),
])
def test_final_mergeability(monkeypatch, fresh, reason):
    mock_confirmation(monkeypatch, lambda: fresh)
    row = report(pull(), network=True)[0]
    assert row["would_reason"] == reason
    assert row["would"] == ("lift" if reason == "end reached and approved" else "notify")


def mock_confirmation(monkeypatch, fresh):
    def get(cfg, path):
        if "/pulls/" in path:
            return {"number": int(path.split("/")[-1]), "head": {"sha": H1}, "state": "open", "draft": False,
                    "updated_at": AT, "labels": [{"name": "hold"}], **fresh()}
        return [{"event": "labeled", "created_at": LABEL, "label": {"name": "hold"}}]

    monkeypatch.setattr(pl, "_github_merge_get", get)


@pytest.mark.parametrize("status, state, action", [
    ("in_review", "running", "repair"),
    ("closed", "overdue", "repair"),
    ("unrecognized", "unknown", "notify"),
])
def test_online_item_wait(monkeypatch, tmp_path, status, state, action):
    jobs = tmp_path / "jobs"
    jobs.write_text(snapshot())
    cfg = replace(CFG, graph="example", quipu_url="https://example.org", item_prefixes=("example",))
    token = cfg.item_prefixes[0] + "-" + "ab"
    monkeypatch.setattr(pl, "tracker", lambda cfg, cmd, item: [{"id": item, "status": status}])
    mock_confirmation(monkeypatch, lambda: {"mergeable": True})
    p = pull(comments=[comment("order", {"item": token})], checks=RED)
    row = report(p, cfg=cfg, private_repos={REPO}, network=True, jobs=jobs)[0]
    assert (row["hold_state"], row["would"]) == (state, action)


@pytest.mark.parametrize("labels", [["hold"], []])
def test_conflict_resolved_before_repair(monkeypatch, tmp_path, labels):
    jobs = tmp_path / "jobs"
    jobs.write_text(snapshot())
    answers = iter([True, False, False, False])
    mock_confirmation(monkeypatch, lambda: {"mergeable": next(answers), "labels": [{"name": x} for x in labels]})
    rows = report(*(pull(number=n, mergeable=False, labels=labels) for n in range(1, 5)), network=True, jobs=jobs)
    assert rows[0]["hold_state"] == "unknown"
    assert [r["would"] for r in rows] == ["notify", "repair", "repair", "repair"]


@pytest.mark.parametrize("seconds", [239, 240])
def test_jobs_expire_during_confirmation(monkeypatch, tmp_path, seconds):
    jobs = tmp_path / "jobs"
    jobs.write_text(snapshot())
    now = NOW

    def fresh():
        nonlocal now
        now += dt.timedelta(seconds=seconds)
        return {"mergeable": True}

    mock_confirmation(monkeypatch, fresh)
    row = report(pull(checks=RED), network=True, jobs=jobs, clock=lambda: now)[0]
    if seconds == 240:
        assert (row["hold_state"], row["would"], row["would_reason"]) == ("unknown", "notify", "jobs unknown")
    else:
        assert row["would"] == "repair"


def test_ambiguous_gate_context(tmp_path):
    jobs = tmp_path / "jobs"
    jobs.write_text(snapshot())
    cfg = replace(CFG, forge="forgejo")
    context = "Build / Linux / hold-gate (pull_request)"
    p = pull(forge=cfg.forge, checks=GREEN + [dict(RED[0], name=context)])
    rows = report(p, *(dict(p, number=n, labels=[]) for n in range(8, 11)), cfg=cfg, jobs=jobs)
    assert (rows[0]["hold_state"], rows[0]["would_reason"]) == ("unknown", "hold check name ambiguous")
    assert [r["would"] for r in rows] == ["notify", "repair", "repair", "repair"]
    green = dict(p, checks=GREEN + [dict(GREEN[0], name=context)])
    assert report(green, cfg=cfg, jobs=jobs)[0]["would_reason"] == "hold check name ambiguous"
    assert report(p, cfg=cfg, jobs=jobs, hold_gates=[context])[0]["would"] == "lift"
    assert report(p, cfg=cfg, jobs=jobs, hold_gates=["Linux / hold-gate"])[0]["would"] == "notify"
    assert report(p, cfg=cfg, jobs=jobs, hold_gates=["other"])[0]["would"] == "repair"
