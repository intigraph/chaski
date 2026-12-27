"""Code-change transition routes: a PR's signed Shuttle state recruits its next job."""
from __future__ import annotations

import datetime as dt
import json
import os
import subprocess
from pathlib import Path

import pytest

import code_change_routes as ccr
import pr_lifecycle as pl

H1, H2 = "a" * 40, "b" * 40
NOW = dt.datetime(2026, 12, 24, 8, 0, tzinfo=dt.timezone.utc)
CFG = pl.Config(repos=("intigraph/quipu", "intigraph/chaski"), verdict_logins=frozenset({"scbrown"}))
FJ = pl.Config(repos=("owner/infra",), forge="forgejo", forgejo_url="https://forge.example",
               trusted_logins=frozenset({"author", "reviewer"}))
RUN = "code-change-intigraph--quipu-pr1354"
# st's PR-event drain admits only these (shantytown pr_events.JOB_REASONS).
ADMITTED = {("review", "new-head-unreviewed"), ("task", "changes-requested"), ("task", "ci-red"),
            ("auto-merge", "review-satisfied"), ("merge", "ci-green"), ("merge", "green-and-approved")}


def pr(**kw):
    base = {"repo": "intigraph/quipu", "number": 1354, "draft": False, "author": "scbrown",
            "author_association": "OWNER", "author_is_bot": False, "head_ref": "wt/feature",
            "head_ref_oid": H1, "title": "feat: thing", "body": "", "head": H1,
            "checks": [{"name": "Build", "state": "SUCCESS", "required": True}],
            "checks_complete": True, "reviews": [], "reviews_complete": True,
            "comments": [], "comments_complete": True, "workflow_change": False,
            "review_mode": "non-author"}
    base.update(kw)
    return base


def verdict(word, head, at="2026-12-24T07:00:00Z", login="scbrown"):
    return {"author": login, "at": at, "body": f"{word} at head {head}\n\nbody"}


def run(state, last=None, name=RUN):
    return ccr.Run(name, state, last)


def route(p, r, cfg=CFG):
    return ccr.route(pl, cfg, p, r, pl.judge(cfg, p))


def actions(out):
    return [(r["action"]["job"], r["action"]["reason"]) for r in out if r["verdict"] == "READY"]


# --------------------------------------------------------------- run names

def test_run_name_is_the_one_st_signs():
    assert ccr.run_id("intigraph/quipu", 1354) == RUN
    assert ccr.run_id("stiwi/reel", 2, "forgejo") == "code-change-forgejo-stiwi--reel-pr2"


def test_run_is_matched_against_the_configured_repo_not_reverse_parsed():
    assert ccr.pr_of(RUN, "intigraph/quipu") == 1354
    assert ccr.pr_of("code-change-intigraph--quipu-x-pr3", "intigraph/quipu") is None
    assert ccr.pr_of("code-change-forgejo-stiwi--reel-pr2", "stiwi/reel", "forgejo") == 2
    # A GitHub owner literally named forgejo-stiwi is a different run.
    assert ccr.pr_of("code-change-forgejo-stiwi--reel-pr2", "stiwi/reel") is None
    assert ccr.pr_of(RUN + "x", "intigraph/quipu") is None


# --------------------------------------------------------------- status and ledger

def test_status_keeps_only_code_change_rows():
    text = (f"{RUN}\tst-code-change-v1\tenqueued\topen\n"
            "eph-task-abc123\tst-task-v1\tdone\tterminal\n\n")
    assert ccr.parse_status(text) == {RUN: "enqueued"}


@pytest.mark.parametrize("line", [f"{RUN}\tst-code-change-v1\tlimbo\topen",
                                  "not-a-run\tst-code-change-v1\tpr-open\topen"])
def test_a_malformed_code_change_row_makes_the_listing_unknown(line):
    with pytest.raises(ccr.StatusUnknown):
        ccr.parse_status(line)


def test_failed_status_read_is_unknown():
    settings = ccr.Settings(shuttle=("shuttle",))
    failing = lambda *a, **k: subprocess.CompletedProcess(a, 2, "", "boom")  # noqa: E731
    with pytest.raises(ccr.StatusUnknown):
        ccr.read_status(settings, run=failing)

    def missing(*a, **k):
        raise FileNotFoundError("shuttle")
    with pytest.raises(ccr.StatusUnknown):
        ccr.read_status(settings, run=missing)


def ledger(tmp_path, state, steps, name=RUN):
    d = tmp_path / "code-change"
    d.mkdir(exist_ok=True)
    rows = [{"step": s, "from": "x", "to": t, "job": "eph-review-1"} for s, t in steps]
    (d / f"{name}.json").write_text(json.dumps({"run": name, "state": state, "steps": rows}))
    return str(d)


def test_last_step_is_read_only_when_the_ledger_agrees_with_shuttle(tmp_path):
    d = ledger(tmp_path, "ci-green", [("open-pr", "pr-open"), ("ci-passed", "ci-green"),
                                      ("classify-risk", "risk-classified"), ("require-review", "review-required"),
                                      ("review", "reviewed"), ("modify", "ci-green")])
    assert ccr.last_step(d, RUN, "ci-green") == "modify"
    assert ccr.last_step(d, RUN, "enqueued") is None        # shuttle moved on: UNKNOWN
    assert ccr.last_step(d, "code-change-intigraph--quipu-pr9", "ci-green") is None
    assert ccr.last_step(None, RUN, "ci-green") is None


def test_a_last_step_that_cannot_enter_the_state_is_not_believed(tmp_path):
    d = ledger(tmp_path, "ci-green", [("approve", "ci-green")])
    assert ccr.last_step(d, RUN, "ci-green") is None


def test_a_symlinked_ledger_is_not_read(tmp_path):
    d = ledger(tmp_path, "ci-green", [("ci-passed", "ci-green")], name="real")
    os.symlink(Path(d) / "real.json", Path(d) / f"{RUN}.json")
    assert ccr.last_step(d, RUN, "ci-green") is None


# --------------------------------------------------------------- ci-green

def test_no_run_or_an_unrouted_state_keeps_the_state_based_judgement():
    assert route(pr(), None) is None
    assert route(pr(), run("pr-open", "open-pr")) is None


def test_ci_green_with_review_mode_none_enqueues():
    assert route(pr(review_mode="none"), run("ci-green", "ci-passed")) == [("auto-merge", "review-satisfied")]


def test_ci_green_with_review_mode_none_but_a_workflow_change_needs_review():
    p = pr(review_mode="none", workflow_change=True)
    assert route(p, run("ci-green", "ci-passed")) == [("review", "new-head-unreviewed")]


def test_ci_green_with_review_required_recruits_review_then_lands_once_approved():
    assert route(pr(), run("ci-green", "ci-passed")) == [("review", "new-head-unreviewed")]
    approved = pr(comments=[verdict("APPROVE", H1)])
    assert route(approved, run("ci-green", "ci-passed")) == [("auto-merge", "review-satisfied")]


def test_ci_green_with_an_unreadable_policy_recruits_nothing():
    assert route(pr(review_mode=None), run("ci-green", "ci-passed")) == []


def test_ci_green_with_an_unknown_last_step_recruits_nothing():
    assert route(pr(review_mode="none"), run("ci-green", None)) == []


# --------------------------------------------------------------- review verdicts

def test_modify_with_changes_on_the_head_recruits_a_fix():
    p = pr(comments=[verdict("REQUEST CHANGES", H1)])
    assert route(p, run("ci-green", "modify")) == [("task", "changes-requested")]


def test_modify_then_a_pushed_green_head_is_reviewed_again():
    p = pr(head=H2, head_ref_oid=H2, comments=[verdict("REQUEST CHANGES", H1)])
    assert route(p, run("ci-green", "modify")) == [("review", "new-head-unreviewed")]
    pending = dict(p, checks=[{"name": "Build", "state": "PENDING", "required": True}])
    assert route(pending, run("ci-green", "modify")) == []


def test_modify_never_lands_even_in_a_review_exempt_repo():
    p = pr(review_mode="none", head=H2, head_ref_oid=H2)
    assert route(p, run("ci-green", "modify")) == [("review", "new-head-unreviewed")]


def test_approve_or_enqueue_lands_at_the_head():
    for last in ("approve", "enqueue"):
        assert route(pr(), run("enqueued", last)) == [("auto-merge", "review-satisfied")]


def test_reject_is_terminal_and_spawns_nothing():
    assert route(pr(), run("rejected", "reject")) == []


@pytest.mark.parametrize("state", sorted(ccr.IN_FLIGHT))
def test_a_review_job_mid_sequence_holds_the_run(state):
    assert route(pr(), run(state)) == []


def test_repair_work_wins_over_a_transition():
    red = pr(checks=[{"name": "Build", "state": "FAILURE", "required": True}])
    assert route(red, run("enqueued", "approve")) == [("task", "ci-red")]
    vetoed = pr(comments=[verdict("REQUEST CHANGES", H1)])
    assert route(vetoed, run("enqueued", "approve")) == [("task", "changes-requested")]


def test_held_queued_or_moved_heads_recruit_no_landing():
    assert route(pr(labels=["hold"]), run("enqueued", "approve")) == []
    assert route(pr(merge_queue="QUEUED"), run("enqueued", "approve")) == []
    assert route(pr(head_ref_oid=H2), run("enqueued", "approve")) == []
    assert route(pr(reviews_complete=False), run("enqueued", "approve")) == []


def test_forgejo_lands_through_the_pr_risk_lane_only_on_green():
    p = pr(repo="owner/infra", number=7, author="author", review_mode="none")
    r = run("enqueued", "enqueue", "code-change-forgejo-owner--infra-pr7")
    assert route(p, r, FJ) == [("merge", "ci-green")]
    pending = dict(p, checks=[{"name": "Build", "state": "PENDING", "required": True}])
    assert route(pending, r, FJ) == []


# --------------------------------------------------------------- records

def test_every_routed_action_is_one_the_st_drain_admits():
    cases = [(pr(review_mode="none"), run("ci-green", "ci-passed")), (pr(), run("ci-green", "ci-passed")),
             (pr(comments=[verdict("REQUEST CHANGES", H1)]), run("ci-green", "modify")),
             (pr(), run("enqueued", "approve"))]
    for p, r in cases:
        out = pl.records(CFG, [p], NOW, runs={r.run: r})
        assert actions(out) and set(actions(out)) <= ADMITTED


def test_a_transition_event_is_the_same_event_as_the_judgement_for_that_head():
    approved = pr(comments=[verdict("APPROVE", H1)])
    judged = pl.records(CFG, [approved], NOW)
    routed = pl.records(CFG, [approved], NOW, runs={RUN: run("enqueued", "approve")})
    assert [r["event_id"] for r in routed if r["verdict"] == "READY"] == \
           [r["event_id"] for r in judged if r["verdict"] == "READY"]
    assert routed[0]["event_id"] == pl.event_id("intigraph/quipu", 1354, H1, "auto-merge")


def test_approved_replay_does_not_occupy_its_own_lane():
    from dataclasses import replace

    cfg = replace(CFG, repo_lanes={CFG.repos[0]: "tools"}, lane_leads={"tools": "maintainer"})
    comments = [dict(verdict("REQUEST CHANGES", H2), id=i) for i in range(1, 5)]
    p = pr(review_mode=None, comments=comments + [verdict("APPROVE", H1)],
           checks=[{"name": "Build", "state": "PENDING", "required": True}])
    expected = pl.records(cfg, [p], NOW)
    assert actions(expected) == [("auto-merge", "review-satisfied")]
    for transition in (run("ci-green", "ci-passed"), run("enqueued", "approve")):
        assert pl.records(cfg, [p, p], NOW, runs={RUN: transition}) == expected
        for change in (dict(merged=True), dict(state="CLOSED"), dict(head_ref_oid=H2)):
            assert route(dict(p, **change), transition, cfg) == []


def test_records_without_runs_are_unchanged():
    p = pr()
    assert pl.records(CFG, [p], NOW) == pl.records(CFG, [p], NOW, runs=None)


def test_a_review_job_mid_sequence_suppresses_the_judged_review():
    out = pl.records(CFG, [pr()], NOW, runs={RUN: run("review-required", "require-review")})
    assert actions(out) == []


def test_one_landing_per_repository_per_run_lowest_pr_first():
    a, b = pr(number=10), pr(number=11)
    c = pr(repo="intigraph/chaski", number=3)
    runs = {ccr.run_id(p["repo"], p["number"]): run("enqueued", "approve", ccr.run_id(p["repo"], p["number"]))
            for p in (a, b, c)}
    out = pl.records(CFG, [b, a, c], NOW, runs=runs)
    ready = sorted((r["action"]["repo"], r["action"]["pr"]) for r in out if r["verdict"] == "READY")
    assert ready == [("intigraph/chaski", 3), ("intigraph/quipu", 10)]
    waits = [r for r in out if r.get("evidence") == "lane-busy"]
    assert [w["item"] for w in waits] == ["intigraph/quipu#11:landing"]


def test_review_jobs_are_not_serialized_by_the_landing_lane():
    a, b = pr(number=10), pr(number=11)
    out = pl.records(CFG, [a, b], NOW, runs={})
    assert sorted(r["action"]["pr"] for r in out if r["verdict"] == "READY") == [10, 11]


def test_rejected_and_merged_runs_are_visible_waits():
    merged = "code-change-intigraph--quipu-pr99"
    foreign = "code-change-someone--else-pr1"
    out = pl.records(CFG, [pr()], NOW, runs={RUN: run("rejected", "reject"),
                                              merged: run("merged", "merge", merged),
                                              foreign: run("merged", "merge", foreign)})
    assert actions(out) == []
    waits = {(r["item"], r["work_kind"], r["evidence"]) for r in out if r["verdict"] == "WAIT"}
    assert ("intigraph/quipu#1354:code-change", "code-change", "rejected") in waits
    assert ("intigraph/quipu#99:code-change", "deploy-verify", "merged-awaiting-driver") in waits
    assert not any("someone" in w[0] for w in waits)


# --------------------------------------------------------------- config and main

def test_code_change_config_is_off_unless_enabled(tmp_path):
    base = {"repos": ["intigraph/quipu"]}
    for block, expected in [(None, None), ({"enabled": False}, None)]:
        doc = dict(base, **({} if block is None else {"code_change": block}))
        (tmp_path / "c.yaml").write_text(json.dumps(doc))
        assert pl.load_config(tmp_path / "c.yaml").code_change is expected
    doc = dict(base, code_change={"enabled": True, "ledger_dir": "/var/st/ephemeral/code-change"})
    (tmp_path / "c.yaml").write_text(json.dumps(doc))
    assert pl.load_config(tmp_path / "c.yaml").code_change == ccr.Settings(
        ledger_dir="/var/st/ephemeral/code-change")


@pytest.mark.parametrize("block", [{"enabled": "yes"}, {"enabled": True, "ledger_dir": "relative"},
                                   {"enabled": True, "timeout_s": 0}, {"enabled": True, "surprise": 1},
                                   {"enabled": True, "shuttle": []}])
def test_malformed_code_change_config_is_refused(tmp_path, block):
    (tmp_path / "c.yaml").write_text(json.dumps({"repos": ["intigraph/quipu"], "code_change": block}))
    with pytest.raises(pl.ConfigError):
        pl.load_config(tmp_path / "c.yaml")


def _main(tmp_path, capsys, status_script, prs):
    shuttle = tmp_path / "shuttle"
    shuttle.write_text(f"#!/bin/sh\n{status_script}\n")
    shuttle.chmod(0o755)
    d = ledger(tmp_path, "enqueued", [("approve", "enqueued")])
    (tmp_path / "c.yaml").write_text(json.dumps({"repos": ["intigraph/quipu"], "code_change": {
        "enabled": True, "shuttle": [str(shuttle)], "ledger_dir": d}}))
    (tmp_path / "prs.json").write_text(json.dumps(prs))
    assert pl.main(["--config", str(tmp_path / "c.yaml"), "--fixture", str(tmp_path / "prs.json")]) == 0
    captured = capsys.readouterr()
    return json.loads(captured.out), captured.err


def test_main_routes_by_the_shuttle_state(tmp_path, capsys):
    out, _ = _main(tmp_path, capsys, f"printf '{RUN}\\tst-code-change-v1\\tenqueued\\topen\\n'", [pr()])
    assert actions(out) == [("auto-merge", "review-satisfied")]


def test_main_falls_back_to_the_judgement_when_shuttle_is_unreadable(tmp_path, capsys):
    out, err = _main(tmp_path, capsys, "exit 3", [pr()])
    assert actions(out) == [("review", "new-head-unreviewed")]
    assert "code-change runs UNKNOWN" in err


@pytest.mark.parametrize("labels,landed", [([], [10]), (["hold"], [])])
def test_a_routed_landing_is_read_again_before_the_request(tmp_path, monkeypatch, capsys, labels, landed):
    # The hold arrives after the inventory read: the signed transition does not override it.
    (tmp_path / "c.yaml").write_text(json.dumps({"repos": ["intigraph/quipu"], "code_change": {"enabled": True}}))
    prs = [pr(number=n, labels=[], labels_complete=True) for n in (10, 11)]
    runs = {name: run("enqueued", "approve", name) for n in (10, 11) for name in [ccr.run_id("intigraph/quipu", n)]}
    now = {"state": "OPEN", "isDraft": False, "headRefOid": H1,
           "labels": {"nodes": [{"name": n} for n in labels], "pageInfo": {"hasNextPage": False}}}
    monkeypatch.setattr(pl, "list_open", lambda cfg: prs)
    monkeypatch.setattr(pl, "add_details", lambda cfg, listed: listed)
    monkeypatch.setattr(pl, "_graphql", lambda cfg, query: {"p0": {"pullRequest": now}})
    monkeypatch.setattr(ccr, "read_status", lambda settings: {})
    monkeypatch.setattr(ccr, "runs_for", lambda settings, statuses: runs)
    assert pl.main(["--config", str(tmp_path / "c.yaml")]) == 0
    out = json.loads(capsys.readouterr().out)
    assert [r["action"]["pr"] for r in out if r["verdict"] == "READY"] == landed
    assert [r["item"] for r in out if r.get("evidence") == "lane-busy"] == ["intigraph/quipu#11:landing"]
