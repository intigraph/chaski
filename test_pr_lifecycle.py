"""pr-lifecycle adapter (aegis-za4f.21): PR state -> review/task/merge events."""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import sys
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest

import chaski
import emitter as em
import pr_lifecycle as pl

H1, H2 = "a" * 40, "b" * 40
NOW = dt.datetime(2026, 11, 27, 8, 0, tzinfo=dt.timezone.utc)
CFG = pl.Config(repos=("intigraph/quipu",), verdict_logins=frozenset({"scbrown"}))


def pr(**kw):
    base = {"repo": "intigraph/quipu", "number": 1354, "draft": False, "author": "scbrown",
            "author_association": "OWNER", "author_is_bot": False,
            "head_ref": "design/aegis-m5s.3.2-identity", "head_ref_oid": H1,
            "title": "docs(design): identity (aegis-m5s.3.2)", "body": "", "head": H1,
            "checks": [{"name": "Build", "state": "SUCCESS", "required": True},
                       {"name": "Lint", "state": "PENDING", "required": False}],
            "checks_complete": True, "reviews": [], "reviews_complete": True,
            "comments": [], "comments_complete": True, "workflow_change": False}
    base.update(kw)
    return base


def verdict(word, head, at="2026-11-27T07:00:00Z", login="scbrown"):
    return {"author": login, "at": at, "body": f"{word} at head {head}\n\nbody"}


def jobs(p, cfg=CFG):
    return pl.judge(cfg, p)


def test_unreviewed_head_needs_review():
    assert jobs(pr()) == [("review", "new-head-unreviewed")]


def test_a_new_head_re_arms_review_after_a_verdict_on_the_old_head():
    p = pr(head=H2, head_ref_oid=H2, comments=[verdict("REQUEST CHANGES", H1)])
    assert jobs(p) == [("review", "new-head-unreviewed")]


def test_request_changes_on_the_head_needs_a_fix_task():
    assert jobs(pr(comments=[verdict("REQUEST CHANGES", H1)])) == [("task", "changes-requested")]


def test_red_required_check_needs_a_fix_task_not_a_review():
    p = pr(checks=[{"name": "Build", "state": "FAILURE", "required": True}])
    assert jobs(p) == [("task", "ci-red")]


def test_green_and_approved_on_the_head_needs_merge():
    p = pr(comments=[verdict("APPROVE", H1)])  # Lint is pending but not required
    assert jobs(p) == [("auto-merge", "review-satisfied")]


def test_approved_but_pending_or_stale_approval_waits():
    pending = pr(checks=[{"name": "Build", "state": "PENDING", "required": True}],
                 comments=[verdict("APPROVE", H1)])
    assert jobs(pending) == [("auto-merge", "review-satisfied")]
    stale = pr(comments=[verdict("APPROVE", H2)])  # approval for another head
    assert jobs(stale) == [("review", "new-head-unreviewed")]


def test_latest_verdict_on_the_head_decides():
    later_changes = [verdict("APPROVE", H1, "2026-11-27T07:00:00Z"),
                     verdict("REQUEST CHANGES", H1, "2026-11-27T07:30:00Z")]
    assert jobs(pr(comments=later_changes)) == [("task", "changes-requested")]
    later_approve = list(reversed([dict(c, at=t) for c, t in
                                   zip(later_changes, ["2026-11-27T07:30:00Z", "2026-11-27T07:00:00Z"])]))
    assert jobs(pr(comments=later_approve)) == [("auto-merge", "review-satisfied")]


def test_github_reviews_count_only_from_non_authors_on_the_head():
    own = pr(reviews=[{"author": "scbrown", "state": "APPROVED", "commit": H1, "at": "t"}])
    assert jobs(pr(**{k: own[k] for k in ("reviews",)}, comments=[])) == [("review", "new-head-unreviewed")]
    other = pr(reviews=[{"author": "reviewer", "association": "MEMBER", "state": "APPROVED",
                         "commit": H1, "at": "t"}])
    assert jobs(other) == [("auto-merge", "review-satisfied")]


def test_drive_by_reviews_recruit_nothing():
    for assoc in ("NONE", "CONTRIBUTOR", "FIRST_TIME_CONTRIBUTOR", None):
        changes = pr(reviews=[{"author": "drive-by", "association": assoc, "state": "CHANGES_REQUESTED",
                               "commit": H1, "at": "t"}])
        assert jobs(changes) == [("review", "new-head-unreviewed")]  # no fix task on attacker text
        approve = pr(reviews=[{"author": "drive-by", "association": assoc, "state": "APPROVED",
                               "commit": H1, "at": "t"}])
        assert jobs(approve) == [("review", "new-head-unreviewed")]  # independent review still runs
    allowed = pl.Config(repos=CFG.repos, verdict_logins=CFG.verdict_logins, trusted_logins=frozenset({"drive-by"}))
    changes = pr(reviews=[{"author": "drive-by", "association": "NONE", "state": "CHANGES_REQUESTED",
                           "commit": H1, "at": "t"}])
    assert jobs(changes, allowed) == [("task", "changes-requested")]


def test_outside_author_prs_are_not_judged():
    for assoc in ("NONE", "CONTRIBUTOR", "FIRST_TIME_CONTRIBUTOR", None):
        outside = pr(author="outsider", author_association=assoc)
        assert jobs(outside) == []
        assert jobs(pr(author="outsider", author_association=assoc,
                       checks=[{"name": "Build", "state": "FAILURE", "required": True}])) == []
    assert jobs(pr(author="teammate", author_association="COLLABORATOR")) == [("review", "new-head-unreviewed")]


def test_verdict_comments_from_untrusted_logins_are_ignored():
    p = pr(comments=[verdict("APPROVE", H1, login="drive-by")])
    assert jobs(p) == [("review", "new-head-unreviewed")]


def test_drafts_bots_and_release_prs_are_skipped():
    assert jobs(pr(draft=True)) == []
    assert jobs(pr(author="release-please[bot]")) == []
    assert jobs(pr(author_is_bot=True)) == []
    assert jobs(pr(head_ref="release-please--branches--main")) == []


def test_unknown_never_emits():
    assert jobs(pr(head=None)) == []
    assert jobs(pr(head=H2)) == []  # head moved between the two reads
    assert jobs(pr(reviews_complete=False)) == []  # truncated reviews: cannot say unreviewed
    no_checks = pr(checks=None, comments=[verdict("APPROVE", H1)])
    assert jobs(no_checks) == [("auto-merge", "review-satisfied")]
    truncated = pr(checks_complete=False, comments=[verdict("APPROVE", H1)])
    assert jobs(truncated) == [("auto-merge", "review-satisfied")]


@pytest.mark.parametrize("required_status", [True, False])
def test_same_name_status_and_check_run_are_independent(required_status):
    status = {"__typename": "StatusContext", "context": "build", "state": "ERROR",
              "isRequired": required_status, "createdAt": "2026-11-27T06:00:00Z"}
    run = {"__typename": "CheckRun", "name": "build", "status": "COMPLETED",
           "conclusion": "SUCCESS", "isRequired": True, "startedAt": "2026-11-27T06:05:00Z"}
    for nodes in ([status, run], [run, status]):
        checks = pl.latest_per_name([pl._context(c) for c in nodes])
        assert jobs(pr(checks=checks)) == ([("task", "ci-red")] if required_status
                                           else [("review", "new-head-unreviewed")])


def test_cancelled_superseded_runs_do_not_turn_a_green_head_red():
    contexts = pl.latest_per_name([
        {"name": "Release correctness", "state": "CANCELLED", "required": True, "at": "2026-11-27T06:00:00Z"},
        {"name": "Release correctness", "state": "SUCCESS", "required": False, "at": "2026-11-27T06:05:00Z"},
    ])
    assert contexts == [{"name": "Release correctness", "state": "SUCCESS", "required": True,
                         "at": "2026-11-27T06:05:00Z"}]
    assert pl.check_state(pr(checks=[{"name": "x", "state": "CANCELLED", "required": True}])) == "pending"


def test_record_carries_the_fixed_event_contract():
    [r] = pl.records(CFG, [pr()], NOW)
    eid = hashlib.sha256(f"intigraph/quipu|1354|{H1}|review".encode()).hexdigest()
    assert r["item"] == f"intigraph/quipu#1354@{H1}:review" and r["verdict"] == "READY"
    assert r["event_id"] == eid
    assert r["action"] == {"event_id": eid, "repo": "intigraph/quipu", "pr": 1354, "head": H1,
                           "job": "review", "item": "aegis-m5s.3.2", "reason": "new-head-unreviewed",
                           "observed_at": "2026-11-27T08:00:00Z"}


def test_seed_item_prefers_title_then_branch_then_body_and_may_be_null():
    assert pl.seed_item(CFG, pr(title="fix (aegis-za4f.21)")) == "aegis-za4f.21"
    assert pl.seed_item(CFG, pr(title="fix", head_ref="wt/aegis-cj5-x")) == "aegis-cj5"
    assert pl.seed_item(CFG, pr(title="fix", head_ref="wt/eph", body="Closes aegis-xxoa.5")) == "aegis-xxoa.5"
    assert pl.seed_item(CFG, pr(title="fix", head_ref="wt/eph", body="")) is None


def test_emitter_and_projecting_sink_write_one_contract_line_per_pair_ever(tmp_path):
    e = em.Emitter(label="pr-lifecycle", owner="sattler", interval_s=120, command=["true"],
                   event="pr_action", from_verdict="WAIT", to_verdict="READY", baseline_emits=True)
    conn = em.connect(tmp_path / "state.db")
    sink = em.JsonlSink(tmp_path / "actions.jsonl", project="action")
    first = pl.records(CFG, [pr()], NOW)
    assert len(em.observe(conn, e, first, 1.0)) == 1
    assert em.observe(conn, e, pl.records(CFG, [pr()], NOW), 2.0) == []  # same head: nothing new
    em.observe(conn, e, [], 3.0)  # PR vanished from a run
    em.observe(conn, e, pl.records(CFG, [pr()], NOW), 4.0)  # returns: same event id
    em.deliver_pending(conn, sink, now=5.0, emitter="pr-lifecycle")
    sink.deliver({"event_id": first[0]["event_id"], "action": first[0]["action"]})  # lost-ack resend
    lines = [json.loads(x) for x in (tmp_path / "actions.jsonl").read_text().splitlines()]
    assert lines == [first[0]["action"]]
    moved = pr(head=H2, head_ref_oid=H2)
    assert len(em.observe(conn, e, pl.records(CFG, [moved], NOW), 6.0)) == 1  # new head re-arms
    em.deliver_pending(conn, sink, now=7.0, emitter="pr-lifecycle")
    lines = [json.loads(x) for x in (tmp_path / "actions.jsonl").read_text().splitlines()]
    assert [x["head"] for x in lines] == [H1, H2]


def test_projecting_sink_refuses_an_event_without_its_line(tmp_path):
    with pytest.raises(ValueError):
        em.JsonlSink(tmp_path / "a.jsonl", project="action").deliver({"event_id": "x"})
    assert not (tmp_path / "a.jsonl").exists()


def test_emitter_refuses_an_action_whose_id_differs():
    e = em.Emitter(label="pr-lifecycle", owner="o", interval_s=1, command=["true"],
                   from_verdict="WAIT", to_verdict="READY", baseline_emits=True)
    bad = {"item": "i", "verdict": "READY", "event_id": "x", "action": {"event_id": "y"}}
    with pytest.raises(em.ProtocolError):
        em._validate(e, [bad])


EXAMPLE = Path(__file__).parent / "pr-lifecycle.example.yaml"


def test_rules_file_accepts_the_projecting_jsonl_sink(tmp_path):
    rules = tmp_path / "rules.yaml"
    rules.write_text(EXAMPLE.read_text().split("# --- emitter ---\n", 1)[1])
    [(e, sink), (red, red_sink), (ready, ready_sink), (stale, stale_sink)] = chaski.load_emitters(rules)
    assert (e.label, e.interval_s, e.baseline_emits) == ("pr-lifecycle", 120, True)
    made = chaski.make_sink(e, sink, "http://unused")
    assert isinstance(made, em.JsonlSink) and made.project == "action"
    # main red -> triage (aegis-dja): its own file, no baseline backlog.
    assert (red.label, red.interval_s, red.baseline_emits) == ("main-red", 120, False)
    made = chaski.make_sink(red, red_sink, "http://unused")
    assert isinstance(made, em.JsonlSink) and made.project == "action" and str(made.path).endswith("main-red.jsonl")
    assert ready.label == "ready-work" and ready.baseline_emits
    made = chaski.make_sink(ready, ready_sink, "http://unused")
    assert isinstance(made, em.JsonlSink) and made.project == "action"
    assert (stale.label, stale.interval_s, stale.baseline_emits) == ("stale-blocker", 1800, True)
    made = chaski.make_sink(stale, stale_sink, "http://unused")
    assert isinstance(made, em.JsonlSink) and made.project == "action"
    assert str(made.path).endswith("stale-blocker.jsonl")
    rules.write_text("emitters:\n- {label: x, schedule: PT2M, owner: o, command: [true],"
                     " sink: {jsonl: {path: /x, extra: 1}}}\n")
    with pytest.raises(chaski.RuleError):
        chaski.load_emitters(rules)


def test_config_validation(tmp_path):
    c = tmp_path / "c.yaml"
    c.write_text(EXAMPLE.read_text().split("# --- emitter ---\n", 1)[0])
    cfg = pl.load_config(c)
    assert "intigraph/quipu" in cfg.repos and "scbrown" in cfg.verdict_logins
    assert cfg.trusted_associations == {"OWNER", "MEMBER", "COLLABORATOR"}
    assert cfg.carry_verdicts_over_base_merges is True
    c.write_text("repos: [intigraph/quipu]\ncarry_verdicts_over_base_merges: \"yes\"\n")
    with pytest.raises(pl.ConfigError):
        pl.load_config(c)
    c.write_text("repos: [not a repo]\n")
    with pytest.raises(pl.ConfigError):
        pl.load_config(c)
    c.write_text("repos: [intigraph/quipu]\ntrusted_associations: [EVERYONE]\n")
    with pytest.raises(pl.ConfigError):
        pl.load_config(c)


def test_cli_runs_offline_against_a_fixture(tmp_path, capsys):
    c = tmp_path / "c.yaml"
    c.write_text("repos: [intigraph/quipu]\nverdict_logins: [scbrown]\n")
    f = tmp_path / "prs.json"
    f.write_text(json.dumps([pr(comments=[verdict("APPROVE", H1)]), pr(number=7, draft=True)]))
    assert pl.main(["--config", str(c), "--fixture", str(f)]) == 0
    [r] = json.loads(capsys.readouterr().out)
    assert r["action"]["job"] == "auto-merge"


def test_cli_failure_is_nonzero_so_the_run_is_unknown(tmp_path):
    c = tmp_path / "c.yaml"
    c.write_text(f"repos: [intigraph/quipu]\ngh: [{sys.executable}, -c, 'import sys; sys.exit(1)']\n")
    assert pl.main(["--config", str(c)]) == 1


def test_version_exits_without_config(capsys):
    with pytest.raises(SystemExit) as exc:
        pl.main(["--version"])
    assert exc.value.code == 0
    out = capsys.readouterr()
    assert out.out.startswith("chaski-pr-lifecycle ") and out.err == ""


def test_list_open_reports_truncation(monkeypatch, capsys):
    data = {"r0": {"pullRequests": {"pageInfo": {"hasNextPage": True}, "nodes": [
        {"number": 1, "isDraft": False, "headRefOid": H1, "headRefName": "x", "title": "t", "body": "",
         "authorAssociation": "OWNER", "author": {"login": "scbrown", "__typename": "User"}}]}}}
    monkeypatch.setattr(pl, "_graphql", lambda cfg, q: data)
    [p] = pl.list_open(CFG)
    assert p["number"] == 1 and p["author_association"] == "OWNER"
    assert "intigraph/quipu: more than 30 open PRs" in capsys.readouterr().err


@pytest.mark.parametrize("mode,job,reason", [
    ("non-author", "review", "new-head-unreviewed"),
    ("none", "auto-merge", "review-satisfied"),
    (None, "review", "new-head-unreviewed"),
])
def test_pixelsrc_cross_owner_recruitment_follows_its_own_policy(monkeypatch, tmp_path,
                                                               mode, job, reason):
    # Exercise discovery through the contract sink: an org alias must not
    # hide a personal repo or lend it another repo's review exemption.
    cfg = pl.Config(repos=("intigraph/quipu", "scbrown/pixelsrc"),
                    quipu_url="https://graph.example", verdict_logins=frozenset({"scbrown"}))
    calls = []

    def graphql(c, query):
        calls.append(query)
        if "pullRequests(states: OPEN" in query:
            assert 'r1: repository(owner: "scbrown", name: "pixelsrc")' in query
            return {
                "r0": {"pullRequests": {"pageInfo": {"hasNextPage": False}, "nodes": []}},
                "r1": {"pullRequests": {"pageInfo": {"hasNextPage": False}, "nodes": [{
                    "number": 127, "isDraft": False, "headRefOid": H1, "headRefName": "fix/transforms",
                    "title": "fix(transforms): parse colors", "body": "", "authorAssociation": "OWNER",
                    "isInMergeQueue": False, "mergeQueueEntry": None,
                    "labels": {"nodes": [], "pageInfo": {"hasNextPage": False}},
                    "author": {"login": "scbrown", "__typename": "User"}}]}},
            }
        assert 'p0: repository(owner: "scbrown", name: "pixelsrc")' in query
        return {"p0": {"pullRequest": {
            "files": {"totalCount": 1, "pageInfo": {"hasNextPage": False},
                      "nodes": [{"path": "src/transforms.rs", "changeType": "MODIFIED"}]},
            "commits": {"nodes": [{"commit": {"oid": H1, "statusCheckRollup": {
                "contexts": {"pageInfo": {"hasNextPage": False}, "nodes": [{
                    "__typename": "CheckRun", "name": "test", "status": "COMPLETED",
                    "conclusion": "SUCCESS", "startedAt": "2026-11-27T07:00:00Z",
                    "isRequired": True}]}}}}]},
            "reviews": {"pageInfo": {"hasPreviousPage": False}, "nodes": []},
            "comments": {"pageInfo": {"hasPreviousPage": False}, "nodes": []},
        }}}

    asked = []

    def ask(c, name, params):
        asked.append((name, params))
        if mode is None:
            raise TimeoutError("policy unavailable")
        return [{"mode": mode}]

    monkeypatch.setattr(pl, "_graphql", graphql)
    prs = pl.add_review_modes(cfg, pl.add_details(cfg, pl.list_open(cfg)), ask=ask)
    assert len(calls) == 2
    assert asked == [("repo_review_mode", {"repo": "scbrown/pixelsrc"})]
    assert pl.check_state(prs[0]) == "green"
    [record, attention] = pl.records(cfg, prs, NOW)
    assert attention["evidence"] == "unbound-pr"
    sink = em.JsonlSink(tmp_path / "events.jsonl", project="action")
    sink.deliver(record)
    action = json.loads(sink.path.read_text())
    assert action == {"repo": "scbrown/pixelsrc", "pr": 127, "head": H1,
                      "event_id": pl.event_id("scbrown/pixelsrc", 127, H1, job),
                      "job": job, "reason": reason, "item": None,
                      "observed_at": "2026-11-27T08:00:00Z"}


def test_add_details_reads_review_association(monkeypatch):
    node = {"commits": {"nodes": [{"commit": {"oid": H1, "statusCheckRollup": None}}]},
            "reviews": {"pageInfo": {"hasPreviousPage": False}, "nodes": [
                {"state": "CHANGES_REQUESTED", "submittedAt": "t", "authorAssociation": "NONE",
                 "author": {"login": "drive-by"}, "commit": {"oid": H1}}]},
            "comments": {"pageInfo": {"hasPreviousPage": False}, "nodes": []}}
    monkeypatch.setattr(pl, "_graphql", lambda cfg, q: {"p0": {"pullRequest": node}})
    [out] = pl.add_details(CFG, [pr()])
    assert out["reviews"][0]["association"] == "NONE"
    assert pl.head_verdicts(CFG, out) == []


def test_add_details_reports_stalled_pr(monkeypatch, capsys):
    node = {"commits": {"nodes": [{"commit": {"oid": H1, "statusCheckRollup": None}}]},
            "reviews": {"pageInfo": {"hasPreviousPage": True}, "nodes": []},
            "comments": {"pageInfo": {"hasPreviousPage": False}, "nodes": []}}
    monkeypatch.setattr(pl, "_graphql", lambda cfg, q: {"p0": {"pullRequest": node}})
    out = pl.add_details(CFG, [pr()])
    assert out[0]["reviews_complete"] is False and jobs(out[0]) == []
    assert "intigraph/quipu#1354: more than 100 reviews or comments" in capsys.readouterr().err


# --- main moving does not re-arm review (Stiwi 2026-11-28) -----------------

C1, M1, M2, X1 = "c" * 40, "d" * 40, "e" * 40, "f" * 40
MAIN1, MAIN2 = "1" * 40, "2" * 40


def synced(head, commits, **kw):
    return pr(head=head, head_ref_oid=head, commits=commits, commits_complete=True, **kw)


def test_update_branch_merge_keeps_the_approval_and_merges():
    commits = [{"oid": C1, "parents": [MAIN1]}, {"oid": M1, "parents": [C1, MAIN2]}]
    p = synced(M1, commits, comments=[verdict("APPROVE", C1)], clean_merges={M1: True})
    assert pl.verdict_commits(CFG, p) == {M1, C1}
    assert jobs(p) == [("auto-merge", "review-satisfied")]


def test_an_approval_does_not_carry_across_an_unproved_or_evil_merge():
    commits = [{"oid": C1, "parents": [MAIN1]}, {"oid": M1, "parents": [C1, MAIN2]}]
    for proofs in ({}, {M1: False}):
        p = synced(M1, commits, comments=[verdict("APPROVE", C1)], clean_merges=proofs)
        assert pl.verdict_commits(CFG, p) == {M1}
        assert jobs(p) == [("review", "new-head-unreviewed")]
    # A REQUEST CHANGES still carries without a proof: carrying a block is safe.
    p = synced(M1, commits, comments=[verdict("REQUEST CHANGES", C1)])
    assert jobs(p) == [("task", "changes-requested")]


def test_repeated_base_merges_keep_request_changes_too():
    commits = [{"oid": C1, "parents": [MAIN1]}, {"oid": M1, "parents": [C1, MAIN1]},
               {"oid": M2, "parents": [M1, MAIN2]}]
    p = synced(M2, commits, comments=[verdict("REQUEST CHANGES", C1)])
    assert jobs(p) == [("task", "changes-requested")]


def test_a_real_commit_after_the_verdict_still_needs_review():
    commits = [{"oid": C1, "parents": [MAIN1]}, {"oid": M1, "parents": [C1, MAIN2]},
               {"oid": X1, "parents": [M1]}]
    p = synced(X1, commits, comments=[verdict("APPROVE", C1)])
    assert pl.verdict_commits(CFG, p) == {X1}
    assert jobs(p) == [("review", "new-head-unreviewed")]


def test_merging_another_pr_branch_is_new_code():
    # X1 is in the PR's own commit list, so M1 brings in non-base commits.
    commits = [{"oid": C1, "parents": [MAIN1]}, {"oid": X1, "parents": [MAIN1]},
               {"oid": M1, "parents": [C1, X1]}]
    p = synced(M1, commits, comments=[verdict("APPROVE", C1)])
    assert jobs(p) == [("review", "new-head-unreviewed")]


def test_no_carry_without_the_complete_commit_list_or_when_disabled():
    commits = [{"oid": C1, "parents": [MAIN1]}, {"oid": M1, "parents": [C1, MAIN2]}]
    truncated = synced(M1, commits, comments=[verdict("APPROVE", C1)])
    truncated["commits_complete"] = False
    assert jobs(truncated) == [("review", "new-head-unreviewed")]
    off = pl.Config(repos=CFG.repos, verdict_logins=CFG.verdict_logins,
                    carry_verdicts_over_base_merges=False)
    assert jobs(synced(M1, commits, comments=[verdict("APPROVE", C1)]), off) == [
        ("review", "new-head-unreviewed")]
    # A rebase replaces the reviewed commit: it is not in the list, no carry.
    rebased = synced(X1, [{"oid": X1, "parents": [MAIN2]}], comments=[verdict("APPROVE", C1)])
    assert jobs(rebased) == [("review", "new-head-unreviewed")]


def test_github_review_on_the_pre_merge_commit_carries():
    commits = [{"oid": C1, "parents": [MAIN1]}, {"oid": M1, "parents": [C1, MAIN2]}]
    review = {"state": "APPROVED", "at": "t", "author": "alice", "association": "MEMBER", "commit": C1}
    assert jobs(synced(M1, commits, reviews=[review], clean_merges={M1: True})) == [
        ("auto-merge", "review-satisfied")]


def test_add_details_reads_the_commit_chain(monkeypatch):
    def commit(oid, parents, total=None):
        return {"commit": {"oid": oid, "parents": {"totalCount": len(parents) if total is None else total,
                                                    "nodes": [{"oid": o} for o in parents]}}}
    node = {"commits": {"nodes": [{"commit": {"oid": M1, "statusCheckRollup": None}}]},
            "chain": {"pageInfo": {"hasPreviousPage": False},
                      "nodes": [commit(C1, [MAIN1]), commit(M1, [C1, MAIN2])]},
            "reviews": {"pageInfo": {"hasPreviousPage": False}, "nodes": []},
            "comments": {"pageInfo": {"hasPreviousPage": False}, "nodes": [
                {"createdAt": "t", "author": {"login": "scbrown"}, "body": f"APPROVE at head {C1}"}]}}
    monkeypatch.setattr(pl, "_graphql", lambda cfg, q: {"p0": {"pullRequest": node}})
    [out] = pl.add_details(CFG, [pr(head_ref_oid=M1)])
    assert out["commits_complete"] is True and pl.head_verdicts(CFG, out) == []
    [out] = pl.add_merge_proofs(CFG, [out], prove=lambda m, ps: True)
    assert out["clean_merges"] == {M1: True} and pl.head_verdicts(CFG, out) == ["approve"]
    node["chain"]["nodes"][1] = commit(M1, [C1, MAIN2], total=6)  # parent list cut off
    [out] = pl.add_details(CFG, [pr(head_ref_oid=M1)])
    assert out["commits_complete"] is False and pl.head_verdicts(CFG, out) == []
    [out] = pl.add_merge_proofs(CFG, [out], prove=lambda m, ps: True)
    assert "clean_merges" not in out and pl.head_verdicts(CFG, out) == []


def test_merge_proofs_run_only_when_an_approval_would_carry():
    calls = []

    def prove(m, ps):
        calls.append(m)
        return m != M2

    commits = [{"oid": C1, "parents": [MAIN1]}, {"oid": M1, "parents": [C1, MAIN1]},
               {"oid": M2, "parents": [M1, MAIN2]}]
    # No approval on an earlier commit: no git at all.
    [p] = pl.add_merge_proofs(CFG, [synced(M2, commits)], prove=prove)
    assert calls == [] and "clean_merges" not in p
    # The approval sits under two merges; the newest is evil, so the walk stops there.
    [p] = pl.add_merge_proofs(CFG, [synced(M2, commits, comments=[verdict("APPROVE", C1)])], prove=prove)
    assert calls == [M2] and p["clean_merges"] == {M2: False}
    assert jobs(p) == [("review", "new-head-unreviewed")]
    # A failing proof is unknown, never clean.
    [p] = pl.add_merge_proofs(CFG, [synced(M2, commits, comments=[verdict("APPROVE", C1)])],
                              prove=lambda m, ps: 1 / 0)
    assert p["clean_merges"] == {} and jobs(p) == [("review", "new-head-unreviewed")]
    # No git_cache and no prover: nothing is proved, the approval does not carry.
    [p] = pl.add_merge_proofs(CFG, [synced(M2, commits, comments=[verdict("APPROVE", C1)])])
    assert p["clean_merges"] == {}


# --- merge_is_clean against a real repository (sattler 2026-11-28 ruling) ----

def _git(d, *a, env=None):
    import subprocess
    e = {"GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@x", "GIT_COMMITTER_NAME": "t",
         "GIT_COMMITTER_EMAIL": "t@x", "GIT_AUTHOR_DATE": "2026-11-28T00:00:00Z",
         "GIT_COMMITTER_DATE": "2026-11-28T00:00:00Z", "HOME": str(d), "PATH": "/usr/bin:/bin"}
    return subprocess.run(["git", "-C", str(d), *a], check=True, capture_output=True, text=True,
                          env=e).stdout.strip()


@pytest.fixture
def repo(tmp_path):
    d = tmp_path / "r"
    d.mkdir()
    _git(d, "init", "-q", "-b", "main")
    (d / "a.txt").write_text("one\ntwo\nthree\n")
    (d / "b.txt").write_text("base\n")
    _git(d, "add", ".")
    _git(d, "commit", "-qm", "root")
    _git(d, "checkout", "-qb", "pr")
    (d / "a.txt").write_text("ONE\ntwo\nthree\n")
    _git(d, "commit", "-qam", "pr change")
    reviewed = _git(d, "rev-parse", "HEAD")
    _git(d, "checkout", "-q", "main")
    (d / "b.txt").write_text("base moved\n")
    _git(d, "commit", "-qam", "main moves")
    main = _git(d, "rev-parse", "HEAD")
    _git(d, "checkout", "-q", "pr")
    return d, reviewed, main


def _cfg_git(d):
    return pl.Config(repos=CFG.repos, git=("git",), timeout_s=30)


def test_a_clean_update_branch_merge_carries(repo):
    d, reviewed, main = repo
    _git(d, "merge", "-q", "--no-edit", main)
    merge = _git(d, "rev-parse", "HEAD")
    assert pl.merge_is_clean(_cfg_git(d), d / ".git", merge, [reviewed, main]) is True


def test_an_evil_merge_with_an_extra_edit_does_not_carry(repo):
    d, reviewed, main = repo
    _git(d, "merge", "-q", "--no-commit", main)
    (d / "c.txt").write_text("smuggled\n")
    _git(d, "add", "c.txt")
    _git(d, "commit", "-qm", "Merge branch main")
    merge = _git(d, "rev-parse", "HEAD")
    assert _git(d, "rev-list", "--parents", "-n", "1", merge).split()[1:] == [reviewed, main]
    assert pl.merge_is_clean(_cfg_git(d), d / ".git", merge, [reviewed, main]) is False


def test_a_conflict_resolution_merge_does_not_carry(repo):
    d, reviewed, _ = repo
    _git(d, "checkout", "-q", "main")
    (d / "a.txt").write_text("uno\ntwo\nthree\n")
    _git(d, "commit", "-qam", "main edits the same line")
    main = _git(d, "rev-parse", "HEAD")
    _git(d, "checkout", "-q", "pr")
    import subprocess
    with pytest.raises(subprocess.CalledProcessError):
        _git(d, "merge", "-q", "--no-edit", main)
    (d / "a.txt").write_text("ONE uno\ntwo\nthree\nplus an unreviewed line\n")
    _git(d, "commit", "-qam", "Merge branch main")
    merge = _git(d, "rev-parse", "HEAD")
    assert pl.merge_is_clean(_cfg_git(d), d / ".git", merge, [reviewed, main]) is False


def test_merge_is_clean_refuses_wrong_parents_and_unknown_commits(repo):
    d, reviewed, main = repo
    _git(d, "merge", "-q", "--no-edit", main)
    merge = _git(d, "rev-parse", "HEAD")
    cfg = _cfg_git(d)
    assert pl.merge_is_clean(cfg, d / ".git", merge, [main, reviewed]) is False
    assert pl.merge_is_clean(cfg, d / ".git", merge, [reviewed]) is False
    assert pl.merge_is_clean(cfg, d / ".git", "9" * 40, [reviewed, main]) is False


# --- review policy from Quipu (Stiwi 2026-11-28, sattler part 1) -------------

def test_none_mode_never_reviews_and_merges_green():
    assert jobs(pr(review_mode="none")) == [("auto-merge", "review-satisfied")]
    # A new head after a verdict on the old one: still no review.
    assert jobs(pr(head=H2, head_ref_oid=H2, comments=[verdict("APPROVE", H1)],
                   review_mode="none")) == [("auto-merge", "review-satisfied")]


def test_none_mode_red_or_changes_requested_needs_a_fix_and_pending_waits():
    red = [{"name": "Build", "state": "FAILURE", "required": True}]
    assert jobs(pr(review_mode="none", checks=red)) == [("task", "ci-red")]
    assert jobs(pr(review_mode="none", comments=[verdict("REQUEST CHANGES", H1)])) == [
        ("task", "changes-requested")]
    pending = [{"name": "Build", "state": "PENDING", "required": True}]
    assert jobs(pr(review_mode="none", checks=pending)) == [("auto-merge", "review-satisfied")]
    # Unknown verdicts may hide a standing REQUEST CHANGES: no merge.
    assert jobs(pr(review_mode="none", comments_complete=False)) == []
    assert jobs(pr(review_mode="none", draft=True)) == []


def test_required_or_unreadable_mode_keeps_review():
    for mode in ("non-author", None):
        assert jobs(pr(review_mode=mode)) == [("review", "new-head-unreviewed")]
    assert jobs(pr()) == [("review", "new-head-unreviewed")]


def test_review_mode_rows_fail_closed_like_st():
    assert pl.review_mode_from_rows([{"mode": "none", "node": "n"}]) == "none"
    assert pl.review_mode_from_rows([{"mode": {"value": "http://x/none"}}]) == "none"
    assert pl.review_mode_from_rows([]) == "non-author"
    assert pl.review_mode_from_rows([{"mode": "none"}, {"mode": "non-author"}]) == "non-author"
    assert pl.review_mode_from_rows([{"mode": "nnone"}]) == "non-author"
    assert pl.review_mode_from_rows(None) == "non-author"


def test_review_modes_read_once_per_repo_and_unreadable_is_none(capsys):
    cfg = pl.Config(repos=("intigraph/quipu", "intigraph/chaski"), quipu_url="http://quipu.svc")
    asked = []

    def ask(c, name, params):
        asked.append((name, params["repo"]))
        if params["repo"] == "intigraph/quipu":
            raise TimeoutError("slow")
        return [{"mode": "none"}]

    prs = [pr(repo="intigraph/chaski", number=1), pr(repo="intigraph/chaski", number=2),
           pr(repo="intigraph/quipu", number=3), pr(repo="intigraph/quipu", number=4, draft=True)]
    out = pl.add_review_modes(cfg, prs, ask=ask)
    assert sorted(asked) == [("repo_review_mode", "intigraph/chaski"), ("repo_review_mode", "intigraph/quipu")]
    assert [p.get("review_mode") for p in out] == ["none", "none", None, None]
    assert "review mode unreadable" in capsys.readouterr().err
    assert [pl.judge(cfg, p) for p in out] == [[("auto-merge", "review-satisfied")]] * 2 + [
        [("review", "new-head-unreviewed")], []]
    # No quipu_url configured: no read, review required.
    assert pl.review_modes(CFG, ["intigraph/quipu"], ask=ask) == {"intigraph/quipu": None}


def test_ask_rejects_incomplete_answers(monkeypatch):
    import io

    cfg = pl.Config(repos=CFG.repos, quipu_url="http://quipu.svc")

    def answer(doc):
        class R(io.BytesIO):
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False
        monkeypatch.setattr(pl.urllib.request, "urlopen", lambda req, timeout: R(json.dumps(doc).encode()))

    answer({"rows": [{"mode": "none"}], "count": 1, "truncated": False})
    assert pl._ask(cfg, "repo_review_mode", {"repo": "intigraph/quipu"}) == [{"mode": "none"}]
    for bad in ({"rows": [{"mode": "none"}], "count": 1, "truncated": True},
                {"rows": [{"mode": "none"}], "count": 2, "truncated": False},
                {"error": "no such query"}):
        answer(bad)
        with pytest.raises(ValueError):
            pl._ask(cfg, "repo_review_mode", {"repo": "intigraph/quipu"})


def test_config_reads_quipu_url_git_cache_and_git(tmp_path):
    f = tmp_path / "c.yaml"
    f.write_text("repos: [intigraph/quipu]\nquipu_url: http://quipu.svc\n"
                 "git_cache: /var/lib/chaski/git\ngit: [git, -c, core.x=1]\n")
    cfg = pl.load_config(f)
    assert (cfg.quipu_url, cfg.git_cache, cfg.git) == ("http://quipu.svc", "/var/lib/chaski/git",
                                                       ("git", "-c", "core.x=1"))
    assert pl.load_config(_write(tmp_path, "repos: [intigraph/quipu]\n")).quipu_url is None
    for bad in ("quipu_url: quipu.svc", "git_cache: relative/dir", "git: []"):
        with pytest.raises(pl.ConfigError):
            pl.load_config(_write(tmp_path, f"repos: [intigraph/quipu]\n{bad}\n"))


def _write(tmp_path, text):
    f = tmp_path / "x.yaml"
    f.write_text(text)
    return f


def test_approved_pending_ci_emits_controller_action_not_merge_agent():
    pending = pr(checks=[{"name": "Build", "state": "PENDING", "required": True}],
                 comments=[verdict("APPROVE", H1)])
    [record] = pl.records(CFG, [pending], NOW)
    assert record["action"]["job"] == "auto-merge"
    assert record["action"]["reason"] == "review-satisfied"
    assert record["action"]["head"] == H1
    assert "merge" not in pl.JOBS


def test_none_mode_draft_to_ready_at_same_head_emits_first_action():
    # Scheduled polling has no head-seen cache: a draft emits no event ID to dedupe.
    draft = pr(draft=True, review_mode="none")
    assert pl.records(CFG, [draft], NOW) == []
    ready = {**draft, "draft": False}
    events = pl.records(CFG, [ready], NOW + dt.timedelta(minutes=1))
    assert len(events) == 1
    assert events[0]["action"]["job"] == "auto-merge"
    assert events[0]["action"]["head"] == draft["head"]
    assert events[0]["event_id"] == pl.event_id(ready["repo"], ready["number"], ready["head"], "auto-merge")


# Forgejo REST fixtures use the fields documented by modules/structs/pull_review.go.
FJ = pl.Config(repos=("owner/infra", "owner/config"), forge="forgejo",
               forgejo_url="https://forge.example", trusted_logins=frozenset({"author", "reviewer"}),
               verdict_logins=frozenset({"crew"}))


def forgejo_api(*, reviews=(), comments=(), statuses=(), final=None, author="author", draft=False):
    import copy
    calls = []
    detail = {"number": 7, "state": "open", "merged": False, "draft": draft,
              "head": {"sha": H1, "ref": "feature"}, "title": "feature", "body": "",
              "user": {"login": author}, "labels": []}
    seen = {}

    def get(cfg, path):
        calls.append(path)
        if path.split("?", 1)[0].endswith("/comments"):
            return list(comments)
        if "page=" in path:
            base, query = path.split("?", 1)
            if "page=1" not in query:
                return []
            if base.endswith("/pulls"):
                return [copy.deepcopy(detail)]
            if base.endswith("/reviews"):
                return list(reviews)
            if "/statuses/" in base:
                return list(statuses)
        seen[path] = seen.get(path, 0) + 1
        return copy.deepcopy(final if final is not None and seen[path] > 1 else detail)
    return get, calls, detail


def test_forgejo_reads_unpaginated_issue_comments_once_per_pr():
    get, calls, _ = forgejo_api(comments=[{"user": {"login": "crew"}, "body": "note",
                                          "created_at": "2026-01-01T00:00:00Z"}])
    prs = pl.forgejo_prs(FJ, get)
    assert [path for path in calls if "/comments" in path] == [
        f"repos/{repo}/issues/7/comments" for repo in FJ.repos]
    assert [p["comments"][0]["body"] for p in prs] == ["note", "note"]


@pytest.mark.parametrize("invalid", [{}, [None]])
def test_forgejo_rejects_invalid_comment_response(invalid):
    get, _, _ = forgejo_api()
    with pytest.raises(ValueError, match="comments unreadable"):
        pl.forgejo_prs(FJ, lambda cfg, path: invalid if "/comments" in path else get(cfg, path))


def fj_jobs(**kw):
    get, _, _ = forgejo_api(**kw)
    return [pl.judge(FJ, p) for p in pl.forgejo_prs(FJ, get)]


def test_forgejo_reads_both_repos_and_emits_same_contract_with_forge():
    get, calls, _ = forgejo_api()
    prs = pl.forgejo_prs(FJ, get)
    assert [p["repo"] for p in prs] == list(FJ.repos)
    events = pl.records(FJ, prs, NOW)
    assert len(events) == 2
    a = events[0]["action"]
    assert a == {"event_id": pl.event_id("forgejo:owner/infra", 7, H1, "review"),
                 "forge": "forgejo", "repo": "owner/infra", "pr": 7, "head": H1,
                 "job": "review", "item": None, "reason": "new-head-unreviewed",
                 "observed_at": "2026-11-27T08:00:00Z"}
    assert events[0]["item"].startswith("forgejo:owner/infra#7@")
    assert a["event_id"] != pl.event_id("owner/infra", 7, H1, "review")
    assert any("page=2" in path for path in calls)


@pytest.mark.parametrize("state,expected", [
    ("APPROVED", [("merge", "ci-green")]), ("REQUEST_CHANGES", [("task", "changes-requested")])])
def test_forgejo_native_head_reviews(state, expected):
    review = {"user": {"login": "reviewer"}, "state": state, "commit_id": H1,
              "submitted_at": "2026-12-01T00:00:00Z", "dismissed": False}
    green = {"id": 1, "context": "ci", "status": "success"}
    assert all(j == expected for j in fj_jobs(reviews=[review], statuses=[green]))
    for altered in ({"commit_id": H2}, {"user": {"login": "outsider"}},
                    {"user": {"login": "author"}}, {"dismissed": True}):
        assert all(j == [("review", "new-head-unreviewed")]
                   for j in fj_jobs(reviews=[{**review, **altered}]))


def test_forgejo_comments_red_checks_and_reruns():
    comment = {"user": {"login": "crew"}, "body": f"REQUEST CHANGES at head {H1}",
               "created_at": "2026-12-01T00:00:00Z"}
    assert all(j == [("task", "changes-requested")] for j in fj_jobs(comments=[comment]))
    red = {"id": 1, "context": "ci", "status": "failure"}
    assert all(j == [("task", "ci-red")] for j in fj_jobs(statuses=[red]))
    green = {**red, "id": 2, "status": "success"}
    assert all(j == [("review", "new-head-unreviewed")]
               for j in fj_jobs(statuses=[green, red]))


def test_forgejo_skips_untrusted_draft_closed_and_moved_heads():
    assert fj_jobs(author="outsider") == []
    assert fj_jobs(draft=True) == []
    _, _, detail = forgejo_api()
    for change in ({"head": {"sha": H2}}, {"state": "closed"}, {"merged": True}, {"draft": True}):
        assert fj_jobs(final={**detail, **change}) == []


def test_forgejo_pagination_and_failed_details_never_emit():
    def paged(cfg, path):
        return [{"id": 1}] if "page=1" in path else []
    assert pl._forgejo_pages(FJ, "a", paged) == [{"id": 1}]
    with pytest.raises(RuntimeError, match="pagination bound"):
        pl._forgejo_pages(FJ, "a", lambda cfg, path: [{"id": 1}])
    with pytest.raises(ValueError):
        pl._forgejo_pages(FJ, "a", lambda cfg, path: {"message": "forbidden"})
    get, _, _ = forgejo_api()

    def failed(cfg, path):
        if "/reviews" in path:
            raise RuntimeError("unreadable")
        return get(cfg, path)
    with pytest.raises(RuntimeError, match="unreadable"):
        pl.forgejo_prs(FJ, failed)


def test_forgejo_configuration(tmp_path):
    text = "repos: [owner/infra]\nforge: forgejo\nforgejo_url: https://forge.example\n"
    cfg = pl.load_config(_write(tmp_path, text))
    assert (cfg.forge, cfg.forgejo_token_env) == ("forgejo", "FORGEJO_TOKEN")
    for bad in ("https://user:secret@forge.example", "file:///tmp/x", "https://forge.example/a",
                "https://forge.example?token=secret", ""):
        with pytest.raises(pl.ConfigError):
            pl.load_config(_write(tmp_path, text.replace("https://forge.example", bad)))
    with pytest.raises(pl.ConfigError):
        pl.load_config(_write(tmp_path, "repos: [owner/infra]\nforge: typo\n"))


def test_forgejo_http_auth_and_redirect_refusal(monkeypatch):
    import io
    captured = []

    class Opener:
        def open(self, req, timeout):
            captured.append(req)
            return io.BytesIO(b'[]')
    monkeypatch.setenv("FORGEJO_TOKEN", "test-secret")
    monkeypatch.setattr(pl.urllib.request, "build_opener", lambda handler: Opener())
    assert pl._forgejo_get(FJ, "repos/owner/infra/pulls") == []
    assert captured[0].get_header("Authorization") == "token test-secret"
    assert captured[0].get_method() == "GET"
    with pytest.raises(RuntimeError, match="redirect refused"):
        pl._NoRedirect().redirect_request(None, None, 302, "", {}, "https://elsewhere.example")


def test_forgejo_cli_selects_reader_and_failure_prints_no_records(tmp_path, monkeypatch, capsys):
    config = _write(tmp_path, "repos: [owner/infra]\nforge: forgejo\n"
                    "forgejo_url: https://forge.example\ntrusted_logins: [author]\n")
    get, _, _ = forgejo_api()
    reader = pl.forgejo_prs
    monkeypatch.setattr(pl, "forgejo_prs", lambda cfg: reader(cfg, get))
    assert pl.main(["--config", str(config)]) == 0
    [record] = json.loads(capsys.readouterr().out)
    assert record["action"]["forge"] == FJ.forge

    def failed(cfg):
        raise RuntimeError("incomplete read")
    monkeypatch.setattr(pl, "forgejo_prs", failed)
    assert pl.main(["--config", str(config)]) == 1
    captured = capsys.readouterr()
    assert captured.out == "" and "incomplete read" in captured.err


# Workflow landing requires review even when the repository waives it.
@pytest.mark.parametrize("workflow", [True, None])
def test_workflow_or_unknown_inventory_recruits_review_in_exempt_repo(workflow):
    p = pr(review_mode="none", workflow_change=workflow)
    assert jobs(p) == [("review", "new-head-unreviewed")]
    first = pl.records(CFG, [p], NOW)
    assert first[0]["action"]["event_id"] == pl.event_id(p["repo"], p["number"], H1, "review")
    assert pl.records(CFG, [p], NOW) == first  # tick deduplicates this head-bound ID
    p.update(head=H2, head_ref_oid=H2)
    assert pl.records(CFG, [p], NOW)[0]["event_id"] != first[0]["event_id"]
    p["comments"] = [verdict("APPROVE", H2)]
    assert jobs(p) == [("auto-merge", "review-satisfied")]


def test_workflow_change_retains_veto_unknown_and_red_gates():
    assert jobs(pr(review_mode="none", workflow_change=True, comments_complete=False)) == []
    assert jobs(pr(review_mode="none", workflow_change=True,
                   comments=[verdict("REQUEST CHANGES", H1)])) == [("task", "changes-requested")]
    assert jobs(pr(review_mode="none", workflow_change=True,
                   checks=[{"name": "Build", "state": "FAILURE", "required": True}])) == [("task", "ci-red")]


def test_workflow_approval_does_not_carry_over_base_merges_but_veto_does():
    commits = [{"oid": C1, "parents": [MAIN1]}, {"oid": M1, "parents": [C1, MAIN2]}]
    p = synced(M1, commits, review_mode="none", workflow_change=True,
               comments=[verdict("APPROVE", C1)], clean_merges={M1: True})
    assert jobs(p) == [("review", "new-head-unreviewed")]
    p["comments"] = [verdict("REQUEST CHANGES", C1)]
    assert jobs(p) == [("task", "changes-requested")]


def file_inventory(*nodes, complete=True, count=None):
    return {"nodes": list(nodes), "totalCount": len(nodes) if count is None else count,
            "pageInfo": {"hasNextPage": not complete}}


@pytest.mark.parametrize("path,status,expected", [
    (".github/workflows/ci.yml", "MODIFIED", True),
    (".github/CODEOWNERS", "DELETED", True),
    (".github/new.yml", "RENAMED", True),
    ("docs/old-workflow.yml", "RENAMED", None),
    ("docs/.github/example", "MODIFIED", False),
    ("src/lib.rs", "MODIFIED", False),
    ("../.github/ci.yml", "MODIFIED", None),
    ("/src/lib.rs", "MODIFIED", None),
    ("src/lib.rs", "BOGUS", None),
])
def test_workflow_inventory_classification(path, status, expected):
    assert pl.workflow_change(file_inventory({"path": path, "changeType": status})) is expected


@pytest.mark.parametrize("inventory", [None, {}, file_inventory(),
    file_inventory({"path": "src/lib.rs", "changeType": "MODIFIED"}, complete=False),
    file_inventory({"path": "src/lib.rs", "changeType": "MODIFIED"}, count=2),
    file_inventory({"path": "src/lib.rs"}),
    file_inventory({"path": "src/lib.rs", "changeType": "MODIFIED"}, count=True),
])
def test_incomplete_inventory_never_waives_workflow_review(inventory):
    assert pl.workflow_change(inventory) is None


def test_positive_workflow_path_survives_truncation():
    assert pl.workflow_change(file_inventory(
        {"path": ".github/workflows/ci.yml", "changeType": "MODIFIED"}, complete=False)) is True


def test_github_details_override_stale_fixture_workflow_classification(monkeypatch):
    node = {"commits": {"nodes": [{"commit": {"oid": H1, "statusCheckRollup": None}}]},
            "reviews": {"pageInfo": {"hasPreviousPage": False}, "nodes": []},
            "comments": {"pageInfo": {"hasPreviousPage": False}, "nodes": []},
            "files": file_inventory({"path": ".github/workflows/ci.yml", "changeType": "MODIFIED"})}
    def graphql(cfg, query):
        assert "files(first: 100)" in query and "changeType" in query
        return {"p0": {"pullRequest": node}}
    monkeypatch.setattr(pl, "_graphql", graphql)
    [p] = pl.add_details(CFG, [pr(review_mode="none")])
    assert p["workflow_change"] is True
    assert jobs(p) == [("review", "new-head-unreviewed")]


# ---------------------------------------------------------------- hold label (aegis-fh6.3)

RED = [{"name": "Build", "state": "FAILURE", "required": True}]


def test_held_red_head_recruits_no_fix_but_unheld_red_still_fires():
    assert jobs(pr(checks=RED, labels=["hold"], labels_complete=True)) == []
    assert jobs(pr(checks=RED, labels=["bug"], labels_complete=True)) == [("task", "ci-red")]
    # A source that does not read labels keeps today's behaviour.
    assert jobs(pr(checks=RED)) == [("task", "ci-red")]


def test_unreadable_labels_never_recruit_a_fix():
    assert jobs(pr(checks=RED, labels=[], labels_complete=False)) == []


def test_hold_only_gates_the_ci_red_fix():
    held = dict(labels=["hold"], labels_complete=True)
    assert jobs(pr(comments=[verdict("REQUEST CHANGES", H1)], **held)) == [("task", "changes-requested")]
    assert jobs(pr(**held)) == [("review", "new-head-unreviewed")]


def test_hold_keeps_the_one_landing_request_of_the_head():
    held = dict(labels=["hold"], labels_complete=True)
    for ready in (dict(review_mode="none"), dict(comments=[verdict("APPROVE", H1)])):
        assert jobs(pr(**ready, **held)) == []
        assert jobs(pr(**ready, labels=["bug"], labels_complete=True)) == [("auto-merge", "review-satisfied")]
        assert jobs(pr(**ready, labels=[], labels_complete=False)) == []


def live(oid=H1, labels=(), state="OPEN", draft=False, more=False):
    return {"state": state, "isDraft": draft, "headRefOid": oid,
            "labels": {"nodes": [{"name": n} for n in labels], "pageInfo": {"hasNextPage": more}}}


@pytest.fixture
def tick(tmp_path, monkeypatch):
    """One scheduled run and its contract sink: `seen` is the inventory read and
    `now` is the answer to the last read before the landing request."""
    config = _write(tmp_path, "repos: [intigraph/quipu]\nverdict_logins: [scbrown]\n")
    sink = em.JsonlSink(tmp_path / "events.jsonl", project="action")
    sink.path.touch()

    def run(seen, now):
        def graphql(cfg, query):
            assert "labels(first: 20)" in query and "headRefOid" in query
            if isinstance(now, Exception):
                raise now
            return {"p0": {"pullRequest": now}}

        monkeypatch.setattr(pl, "list_open", lambda cfg: [seen])
        monkeypatch.setattr(pl, "add_details", lambda cfg, listed: listed)
        monkeypatch.setattr(pl, "_graphql", graphql)
        out = []
        monkeypatch.setattr(pl.json, "dump", lambda rows, *a, **kw: out.extend(rows))
        assert pl.main(["--config", str(config)]) == 0
        monkeypatch.undo()
        for row in out:
            if "action" in row:
                sink.deliver(row)
        return [json.loads(line) for line in sink.path.read_text().splitlines()]
    return run


def ready(labels=(), **kw):
    return pr(comments=[verdict("APPROVE", kw.pop("approved", H1))], labels=list(labels),
              labels_complete=True, **kw)


def test_hold_added_then_removed_gives_exactly_one_landing_request(tick):
    assert tick(ready(["hold"]), live(labels=["hold"])) == []
    assert tick(ready(["hold"]), live(labels=["hold"])) == []  # still held
    [line] = tick(ready(), live())
    assert (line["job"], line["head"]) == ("auto-merge", H1)
    assert tick(ready(), live()) == [line]  # replay
    assert tick(ready(["hold"]), live(labels=["hold"])) == [line]
    assert tick(ready(), live()) == [line]  # one request for each head


@pytest.mark.parametrize("now", [
    live(labels=["hold"]), live(labels=["bug", "hold"]), live(more=True), live(oid=H2),
    live(draft=True), live(state="MERGED"), {**live(), "labels": None},
    {**live(), "labels": {"nodes": [None], "pageInfo": {"hasNextPage": False}}},
    {**live(), "labels": {"nodes": []}}, None, RuntimeError("read failed"),
])
def test_a_change_or_unknown_just_before_the_write_gives_no_request(tick, now, capsys):
    assert tick(ready(), now) == []
    assert "not sent" in capsys.readouterr().err
    assert len(tick(ready(), live())) == 1  # nothing was spent


def test_a_review_at_an_old_head_gives_no_landing_request(tick):
    [line] = tick(ready(approved=H2), live())
    assert line["job"] == "review"


def test_a_failed_landing_read_keeps_the_other_records(monkeypatch):
    prs = [ready(), pr(number=2)]
    rows = pl.records(CFG, prs, NOW)
    monkeypatch.setattr(pl, "_graphql", lambda *a: (_ for _ in ()).throw(RuntimeError()))
    assert [r["work_kind"] for r in pl.confirm_landings(CFG, prs, rows)] == ["review"]


@pytest.mark.parametrize("change,sent", [
    ({}, True), ({"labels": [{"name": "hold"}]}, False), ({"labels": None}, False),
    ({"head": {"sha": H2}}, False), ({"draft": True}, False), ({"state": "closed"}, False)])
def test_forgejo_landing_is_read_again_before_the_request(monkeypatch, change, sent):
    p = fj_modes("none", statuses=[FJ_GREEN])[0]
    rows = pl.records(FJ, [p], NOW)
    node = {"state": "open", "draft": False, "head": {"sha": H1}, "labels": [], **change}
    monkeypatch.setattr(pl, "_forgejo_get", lambda cfg, path: node)
    assert pl.confirm_landings(FJ, [p], rows) == (rows if sent else [])


def test_hold_labels_are_configurable(tmp_path):
    cfg = pl.load_config(_write(tmp_path, "repos: [intigraph/quipu]\nhold_labels: [parked]\n"))
    assert jobs(pr(checks=RED, labels=["parked"], labels_complete=True), cfg) == []
    assert jobs(pr(checks=RED, labels=["hold"], labels_complete=True), cfg) == [("task", "ci-red")]
    assert pl.load_config(_write(tmp_path, "repos: [intigraph/quipu]\n")).hold_labels == {"hold"}


def test_list_open_reads_labels_and_flags_truncation(monkeypatch):
    def node(n, labels):
        return {"number": n, "isDraft": False, "headRefOid": H1, "headRefName": "x", "title": "t",
                "body": "", "authorAssociation": "OWNER",
                "author": {"login": "scbrown", "__typename": "User"}, "labels": labels}
    data = {"r0": {"pullRequests": {"pageInfo": {"hasNextPage": False}, "nodes": [
        node(1, {"nodes": [{"name": "hold"}], "pageInfo": {"hasNextPage": False}}),
        node(2, {"nodes": [], "pageInfo": {"hasNextPage": True}}),
        node(3, None)]}}}
    monkeypatch.setattr(pl, "_graphql", lambda cfg, q: (q, data)[1])
    a, b, c = pl.list_open(CFG)
    assert (a["labels"], a["labels_complete"]) == (["hold"], True)
    assert b["labels_complete"] is False and c["labels_complete"] is False


def test_a_held_red_head_emits_once_and_unholding_it_does_not_re_emit(tmp_path):
    # Dedupe: the hold suppresses the event; releasing it emits the ci-red
    # for that head once, and a later tick on the same head adds nothing.
    sink = em.JsonlSink(tmp_path / "events.jsonl", project="action")
    held = pr(checks=RED, labels=["hold"], labels_complete=True)
    assert pl.records(CFG, [held], NOW) == []
    unheld = pr(checks=RED, labels=[], labels_complete=True)
    for _ in range(2):
        for r in pl.records(CFG, [unheld], NOW):
            sink.deliver(r)
    lines = sink.path.read_text().splitlines()
    assert len(lines) == 1 and json.loads(lines[0])["reason"] == "ci-red"


def test_forgejo_hold_label_gates_ci_red():
    red = {"id": 1, "context": "ci", "status": "failure"}
    get, _, detail = forgejo_api(statuses=[red])

    def labelled(cfg, path):
        out = get(cfg, path)
        if isinstance(out, dict) and "head" in out:
            out = {**out, "labels": [{"name": "hold"}]}
        return out
    assert [pl.judge(FJ, p) for p in pl.forgejo_prs(FJ, labelled)] == [[], []]


# fx7y: a fresh quipu head recruits exactly one review; an enqueued head none.
def test_a_fresh_quipu_head_yields_exactly_one_review_recruit():
    p = pr(merge_queue=None)
    first = pl.records(CFG, [p], NOW)
    assert [(r["work_kind"], r["evidence"]) for r in first] == [("review", "new-head-unreviewed")]
    assert pl.records(CFG, [p], NOW) == first  # one head-bound event id per head


@pytest.mark.parametrize("state", sorted(pl.QUEUED) + ["unknown"])
@pytest.mark.parametrize("case", ["review", "ci-red", "auto-merge"])
def test_an_enqueued_head_recruits_nothing_and_says_so(state, case, capsys):
    over = {"review": {}, "ci-red": {"checks": RED},
            "auto-merge": {"comments": [verdict("APPROVE", H1)]}}[case]
    assert jobs(pr(**over)) != []  # the same head outside the queue would recruit
    p = pr(merge_queue=state, **over)
    assert pl.records(CFG, [p], NOW) == []
    assert f"#1354@{H1[:8]}: skipped, in merge queue ({state})" in capsys.readouterr().err


def test_an_ejected_entry_is_ordinary_work_again():
    assert jobs(pr(merge_queue="UNMERGEABLE")) == [("review", "new-head-unreviewed")]


@pytest.mark.parametrize("flag,entry,want", [
    (False, None, None),
    (True, {"state": "AWAITING_CHECKS"}, "AWAITING_CHECKS"),
    (True, None, "unknown"),
    (None, None, "unknown"),
])
def test_list_open_reads_the_merge_queue_entry(monkeypatch, flag, entry, want):
    node = {"number": 1, "isDraft": False, "headRefOid": H1, "headRefName": "x", "title": "t",
            "body": "", "authorAssociation": "OWNER", "author": {"login": "scbrown", "__typename": "User"},
            "labels": {"nodes": [], "pageInfo": {"hasNextPage": False}},
            "isInMergeQueue": flag, "mergeQueueEntry": entry}
    if flag is None:
        del node["isInMergeQueue"]
    data = {"r0": {"pullRequests": {"pageInfo": {"hasNextPage": False}, "nodes": [node]}}}
    seen = []
    monkeypatch.setattr(pl, "_graphql", lambda cfg, q: seen.append(q) or data)
    [p] = pl.list_open(CFG)
    assert p["merge_queue"] == want
    assert "isInMergeQueue mergeQueueEntry { state }" in seen[0]


# Forgejo has no auto-merge: a completely green head recruits the pr-risk merge lane.
FJ_GREEN = {"id": 1, "context": "ci", "status": "success"}
FJ_APPROVE = {"user": {"login": "reviewer"}, "state": "APPROVED", "commit_id": H1,
              "submitted_at": "2026-12-01T00:00:00Z", "dismissed": False}


def fj_modes(mode, **kw):
    get, _, _ = forgejo_api(**kw)
    prs = pl.forgejo_prs(FJ, get)
    return [{**p, "review_mode": mode} for p in prs]


def test_forgejo_green_internal_head_emits_one_merge_event_per_head():
    prs = fj_modes("none", statuses=[FJ_GREEN, {**FJ_GREEN, "id": 2, "context": "lint"}])
    events = pl.records(FJ, prs, NOW)
    assert [(e["work_kind"], e["evidence"]) for e in events] == [("merge", "ci-green")] * 2
    a = events[0]["action"]
    assert a == {"event_id": pl.event_id("forgejo:owner/infra", 7, H1, "merge"),
                 "forge": "forgejo", "repo": "owner/infra", "pr": 7, "head": H1,
                 "job": "merge", "item": None, "reason": "ci-green",
                 "observed_at": "2026-11-27T08:00:00Z"}
    assert events[0]["item"] == f"forgejo:owner/infra#7@{H1}:merge"
    assert pl.records(FJ, prs, NOW) == events  # one head-bound event id per head
    moved = [{**p, "head": H2, "head_ref_oid": H2} for p in prs]
    assert pl.records(FJ, moved, NOW)[0]["event_id"] == pl.event_id("forgejo:owner/infra", 7, H2, "merge")
    assert all(job in pl.FORGEJO_JOBS for e in events for job in [e["work_kind"]])


def test_forgejo_red_head_recruits_the_fixer_not_a_merge():
    red = {**FJ_GREEN, "id": 2, "context": "lint", "status": "failure"}
    for mode in ("none", None):
        prs = fj_modes(mode, statuses=[FJ_GREEN, red], reviews=[FJ_APPROVE])
        assert [pl.judge(FJ, p) for p in prs] == [[("task", "ci-red")]] * 2


@pytest.mark.parametrize("statuses", [
    [], [{"id": 1, "context": "ci", "status": "pending"}],
    [FJ_GREEN, {"id": 2, "context": "lint", "status": "pending"}],
    [FJ_GREEN, {"id": 2, "context": "lint", "status": "warning"}],
    [{"id": 1, "context": "ci", "status": "success"}, {"id": 2, "context": "ci", "status": "pending"}],
])
def test_forgejo_pending_or_unknown_checks_emit_nothing(statuses):
    assert [pl.judge(FJ, p) for p in fj_modes("none", statuses=statuses)] == [[], []]
    assert [pl.judge(FJ, p) for p in fj_modes(None, statuses=statuses, reviews=[FJ_APPROVE])] == [[], []]


def test_forgejo_changes_requested_on_a_green_head_recruits_a_task_not_a_merge():
    changes = {**FJ_APPROVE, "state": "REQUEST_CHANGES"}
    later = {**FJ_APPROVE, "submitted_at": "2026-12-02T00:00:00Z"}
    prs = fj_modes("none", statuses=[FJ_GREEN], reviews=[changes])
    assert [pl.judge(FJ, p) for p in prs] == [[("task", "changes-requested")]] * 2
    crew = {"user": {"login": "crew"}, "body": f"REQUEST CHANGES at head {H1}",
            "created_at": "2026-12-01T00:00:00Z"}
    assert [pl.judge(FJ, p) for p in fj_modes("none", statuses=[FJ_GREEN], comments=[crew])] == [
        [("task", "changes-requested")]] * 2
    # A later approval on the same head supersedes the change request.
    assert [pl.judge(FJ, p) for p in fj_modes(None, statuses=[FJ_GREEN], reviews=[changes, later])] == [
        [("merge", "ci-green")]] * 2


def test_forgejo_held_unreadable_or_untrusted_green_heads_recruit_no_merge():
    prs = fj_modes("none", statuses=[FJ_GREEN])
    assert [pl.judge(FJ, {**p, "labels": ["hold"]}) for p in prs] == [[], []]
    assert [pl.judge(FJ, {**p, "labels_complete": False}) for p in prs] == [[], []]
    assert [pl.judge(FJ, {**p, "reviews_complete": False}) for p in prs] == [[], []]
    assert [pl.judge(FJ, {**p, "merge_queue": "QUEUED"}) for p in prs] == [[], []]
    assert fj_jobs(author="outsider", statuses=[FJ_GREEN]) == []


def test_forgejo_never_emits_auto_merge():
    for mode, reviews in (("none", []), (None, [FJ_APPROVE])):
        for statuses in ([], [{"id": 1, "context": "ci", "status": "pending"}], [FJ_GREEN]):
            for p in fj_modes(mode, statuses=statuses, reviews=reviews):
                assert all(job != "auto-merge" for job, _ in pl.judge(FJ, p))


def test_github_green_heads_are_unchanged_by_the_forgejo_merge_lane():
    green = [{"name": "Build", "state": "SUCCESS", "required": True}]
    assert jobs(pr(checks=green, comments=[verdict("APPROVE", H1)])) == [("auto-merge", "review-satisfied")]
    assert jobs(pr(checks=green, review_mode="none")) == [("auto-merge", "review-satisfied")]
    assert jobs(pr(checks=green)) == [("review", "new-head-unreviewed")]
    [record] = pl.records(CFG, [pr(checks=green, review_mode="none")], NOW)
    assert "forge" not in record["action"] and record["action"]["job"] == "auto-merge"


def draft_config(tmp_path, jobs=(), **overrides):
    snapshot = tmp_path / "jobs.json"
    snapshot.write_text(json.dumps({"complete": True, "observed_at": NOW.isoformat(), "jobs": jobs,
                                    "recruits_last_hour": 0, "offered": [], **overrides}))
    return pl.Config(repos=CFG.repos, stale_drafts=True, draft_jobs=str(snapshot))


def draft(hours=49, **kw):
    return pr(draft=True, last_commit_at=(NOW - dt.timedelta(hours=hours)).isoformat(), **kw)


ENDED = {"state": "author-ended", "repo": CFG.repos[0], "pr": 1354, "head": H1}


def test_draft_requires_ended_author_at_head_or_strict_commit_age(tmp_path):
    assert not pl.records(CFG, [draft()], NOW)
    cfg = draft_config(tmp_path)
    assert not pl.records(cfg, [draft(48), pr(draft=True, last_commit_at="bad")], NOW)
    [old] = pl.records(cfg, [draft()], NOW)
    cfg = draft_config(tmp_path, [ENDED])
    assert not pl.records(cfg, [draft(1, head=H2, head_ref_oid=H2)], NOW)
    [ended] = pl.records(cfg, [draft(1)], NOW)
    assert ended == old
    assert ended["action"]["job"] == "task"
    assert ended["action"]["reason"] == "stale-draft"
    assert "one-line reason" in ended["action"]["task"]
    assert ended["event_id"] != pl.event_id(CFG.repos[0], 1354, H1, "task")


@pytest.mark.parametrize("state", ["live", "queued"])
def test_busy_draft_never_recruits(tmp_path, state):
    for target in ({"item": pl.seed_item(CFG, pr())}, {"repo": CFG.repos[0], "pr": 1354}):
        cfg = draft_config(tmp_path, [ENDED, dict(target, state=state)])
        assert not pl.records(cfg, [draft()], NOW)


def test_draft_unknown_and_parked_do_not_affect_review(tmp_path):
    for overrides in ({"complete": False}, {"jobs": [{}]}, {"observed_at": "2000-01-01T00:00:00Z"}):
        cfg = draft_config(tmp_path, **overrides)
        assert pl.records(cfg, [draft(), pr()], NOW) == pl.records(CFG, [pr()], NOW)
    cfg = draft_config(tmp_path)
    assert not pl.records(cfg, [draft(labels=["hold"]), draft(head_ref_oid=H2),
                                draft(author_association="NONE"), draft(merge_queue="unknown")], NOW)


def test_draft_reoffers_without_duplicate_or_starvation(tmp_path):
    prs = [draft(), draft(number=2)] + [draft(number=n, head_ref="topic", title="work") for n in (3, 4)]
    def offers(cfg, now=NOW):
        rows = pl.records(cfg, prs, now)
        assert [r["item"] for r in rows if r["verdict"] == "WAIT"] == [
            f"{CFG.repos[0]}#{n}:unbound" for n in (3, 4)]
        return [r for r in rows if r["verdict"] == "READY"]

    first = offers(draft_config(tmp_path))
    assert [r["action"]["pr"] for r in first] == [1354, 3]
    assert len(offers(draft_config(tmp_path, recruits_last_hour=5))) == 1
    assert not offers(draft_config(tmp_path, recruits_last_hour=6))
    cfg = draft_config(tmp_path, offered=[r["event_id"] for r in first], recruits_last_hour=2)
    again = offers(cfg, NOW + dt.timedelta(minutes=1))
    assert [r["action"]["pr"] for r in again] == [1354, 3, 4]
    emitter = em.Emitter(label="lifecycle", owner="example", interval_s=120, command=["true"],
                         event="pr_action", from_verdict="WAIT", to_verdict="READY", baseline_emits=True)
    conn = em.connect(tmp_path / "state.db")
    assert len(em.observe(conn, emitter, first, 1.0)) == 2
    assert len(em.observe(conn, emitter, again, 2.0)) == 1
    assert not em.observe(conn, emitter, again, 3.0)


def test_draft_reader_rechecks_open_draft_and_uses_head_date(tmp_path, monkeypatch):
    snapshot = draft_config(tmp_path).draft_jobs
    cfg = pl.load_config(_write(tmp_path, f"repos: [{CFG.repos[0]}]\nstale_drafts: true\ndraft_jobs: {snapshot}\n"))
    node = {"state": "OPEN", "isDraft": True,
            "commits": {"nodes": [{"commit": {"oid": H1, "committedDate": draft()["last_commit_at"]}}]},
            "reviews": {"pageInfo": {"hasPreviousPage": False}, "nodes": []},
            "comments": {"pageInfo": {"hasPreviousPage": False}, "nodes": []}}

    def graphql(cfg, query):
        assert "committedDate" in query and "isDraft" in query
        return {"p0": {"pullRequest": node}}

    monkeypatch.setattr(pl, "_graphql", graphql)
    listed = [pr(draft=True)]
    assert pl.add_details(CFG, listed) == []
    assert len(pl.records(cfg, pl.add_details(cfg, listed), NOW)) == 1
    node["isDraft"] = False
    assert pl.add_details(cfg, listed) == []


ROUTED = replace(CFG, repo_lanes={CFG.repos[0]: "tools"}, lane_leads={"tools": "maintainer"},
                 churn_bot_logins=frozenset({"checks[bot]"}))


def change_thread(n):
    return [dict(verdict("REQUEST CHANGES", H2), id=i + 1) for i in range(n)]


@pytest.mark.parametrize("state, expected", [
    ("SUCCESS", ("auto-merge", "review-satisfied")),
    ("PENDING", ("auto-merge", "review-satisfied")),
    ("FAILURE", ("task", "ci-red")),
])
def test_superseding_approval_routes_once_despite_old_requests(tmp_path, state, expected):
    import pr_state_backstop as backstop

    thread = change_thread(4) + [verdict("APPROVE", H1)]
    p = pr(number=175, comments=thread, checks=[{"state": state, "required": True}])
    [row] = pl.records(ROUTED, [p, p], NOW)
    assert (row["work_kind"], row["evidence"]) == expected
    assert row["action"]["head"] == H1
    if state == "SUCCESS":
        assert backstop.classify(ROUTED, backstop.Settings(), p, NOW)["class"] == "unarmed"
    emitter = em.Emitter(label="pr-lifecycle", owner="example", interval_s=120, command=["true"],
                         event="pr_action", from_verdict="WAIT", to_verdict="READY", baseline_emits=True)
    conn = em.connect(tmp_path / "state.db")
    assert em.observe(conn, emitter, [row], 1) == [row["event_id"]]
    em.observe(conn, emitter, [], 2)
    assert not em.observe(conn, emitter, pl.records(ROUTED, [p], NOW + dt.timedelta(hours=1)), 3)


def test_churn_resolution_requires_readable_latest_approval_on_this_head():
    thread = change_thread(4) + [verdict("APPROVE", H1)]
    p = pr(comments=thread, review_mode="none")
    for fields in (dict(comments_complete=False), dict(reviews_complete=False),
                   dict(comments=thread + [verdict("REQUEST CHANGES", H1, "2026-12-01T00:00:00Z")]),
                   dict(head=H2, head_ref_oid=H2)):
        assert jobs(dict(p, **fields), ROUTED) == [("lead", "review-churn")]
    for fields in (dict(head_ref_oid=H2), dict(merge_queue="QUEUED"), dict(draft=True)):
        assert jobs(dict(p, **fields), ROUTED) == []


def test_held_approved_thread_1654_recruits_once_across_heads(tmp_path):
    thread = change_thread(5) + [dict(verdict("APPROVE", H1), id=6)]
    thread += [{"id": i, "author": "checks[bot]", "body": "title check"} for i in range(7, 10)]
    p = pr(number=1654, labels=["hold"], comments=thread)
    first = pl.records(ROUTED, [p], NOW)
    [record] = first
    assert pl.records(ROUTED, [p, p], NOW) == first
    a = record["action"]
    assert (a["job"], a["reason"], a["lane"], a["lead"]) == ("lead", "review-churn", "tools", "maintainer")
    assert (a["change_rounds"], a["trusted_comments"], a["held"], a["changes_requested"]) == (5, 9, True, False)
    assert a["head"] == H1 and "title check" not in json.dumps(a)
    assert pl.judge(CFG, p) == []
    assert pl.judge(CFG, dict(p, labels=[])) == [("auto-merge", "review-satisfied")]
    e = em.Emitter(label="pr-lifecycle", owner="example", interval_s=120, command=["true"],
                   event="pr_action", from_verdict="WAIT", to_verdict="READY", baseline_emits=True)
    conn = em.connect(tmp_path / "state.db")
    assert em.observe(conn, e, first, 1.0) == [a["event_id"]]
    assert not em.observe(conn, e, first, 2.0)
    em.observe(conn, e, [], 3.0)
    moved = pl.records(ROUTED, [dict(p, head=H2, head_ref_oid=H2, labels=[])], NOW)
    assert moved[0]["item"] == record["item"] and moved[0]["event_id"] == a["event_id"]
    assert moved[0]["action"]["changes_requested"]
    assert not em.observe(conn, e, moved, 4.0)
    assert pl.records(ROUTED, [dict(p, number=1)], NOW)[0]["event_id"] != a["event_id"]


def test_distinct_rounds_across_heads_and_trusted_comment_boundaries():
    reviews = [{"author": "reviewer", "association": "MEMBER", "commit": H1,
                "state": "CHANGES_REQUESTED", "id": 1}]
    old = change_thread(2)
    assert jobs(pr(comments=old * 3), ROUTED) == [("review", "new-head-unreviewed")]
    assert jobs(pr(reviews=reviews * 3), ROUTED) == [("task", "changes-requested")]
    assert jobs(pr(comments=old, reviews=reviews), ROUTED) == [("lead", "review-churn")]
    notes = [{"author": "checks[bot]", "id": i} for i in range(1, 6)]
    assert jobs(pr(comments=notes + [{"author": "other[bot]"}]), ROUTED) == [("review", "new-head-unreviewed")]
    assert jobs(pr(comments=notes + [{"author": "member", "association": "MEMBER"}]), ROUTED) == [
        ("lead", "review-churn")]
    assert jobs(pr(comments=change_thread(3)), ROUTED) == [("lead", "review-churn")]


@pytest.mark.parametrize("fields", [
    {"state": "CLOSED"}, {"merged": True}, {"draft": True}, {"merge_queue": "QUEUED"},
    {"head_ref_oid": H2}, {"author": "guest", "author_association": "NONE"},
])
def test_churn_respects_lifecycle_gates(fields):
    assert not pl.records(ROUTED, [pr(comments=change_thread(3), **fields)], NOW)


def test_missing_lead_never_uses_pr_input(tmp_path, capsys):
    path = tmp_path / "config.yaml"
    path.write_text(f"repos: [{CFG.repos[0]}]\nrepo_lanes: {{{CFG.repos[0]}: tools}}\nverdict_logins: [example]\n")
    p = pr(comments=[dict(c, author="example") for c in change_thread(3)], labels=["lane:other"], lead="guest")
    assert not pl.records(pl.load_config(path), [p], NOW)
    assert "no lead" in capsys.readouterr().err
    path.write_text(path.read_text() + "lane_leads: {tools: maintainer}\n")
    assert pl.records(pl.load_config(path), [p], NOW)[0]["action"]["lead"] == "maintainer"
    path.write_text(path.read_text() + "repo_lanes: {unknown: tools}\n")
    with pytest.raises(pl.ConfigError):
        pl.load_config(path)


def test_forgejo_churn_preempts_green_merge_and_backstop():
    import pr_state_backstop as backstop

    cfg = replace(FJ, repo_lanes={FJ.repos[0]: "tools"}, lane_leads={"tools": "maintainer"})
    reviews = [dict(FJ_APPROVE, id=i, state="REQUEST_CHANGES", commit_id=H2) for i in range(1, 4)]
    get, _, _ = forgejo_api(reviews=reviews, statuses=[FJ_GREEN])
    routed, ordinary = pl.forgejo_prs(cfg, get)
    [record] = pl.records(cfg, [routed], NOW)
    assert record["action"]["forge"] == FJ.forge and record["work_kind"] == "lead"
    assert jobs(ordinary, cfg) == [("review", "new-head-unreviewed")]
    row = backstop.classify(cfg, backstop.Settings(), routed, NOW)
    assert row["forge"] == cfg.forge
    assert row["class"] == "review-churn" and row["job"] is None
    get, _, _ = forgejo_api(reviews=reviews + [dict(FJ_APPROVE, id=4)], statuses=[FJ_GREEN])
    approved, _ = pl.forgejo_prs(cfg, get)
    assert jobs(approved, cfg) == [("merge", "ci-green")]
    assert backstop.classify(cfg, backstop.Settings(), approved, NOW)["class"] == "unarmed"
    assert not jobs(dict(approved, checks_complete=False), cfg)


def test_github_churn_rechecks_open_and_counts_distinct_member_comments(monkeypatch):
    note = {"authorAssociation": "MEMBER", "author": {"login": "member"}, "body": "note"}
    node = {"state": "OPEN", "isDraft": False,
            "commits": {"nodes": [{"commit": {"oid": H1, "statusCheckRollup": None}}]},
            "reviews": {"pageInfo": {"hasPreviousPage": False}, "nodes": []},
            "comments": {"pageInfo": {"hasPreviousPage": False},
                         "nodes": [dict(note, id=str(i)) for i in range(6)]}}

    def graphql(cfg, query):
        assert "id authorAssociation createdAt" in query
        return {"p0": {"pullRequest": node}}

    monkeypatch.setattr(pl, "_graphql", graphql)
    [out] = pl.add_details(ROUTED, [pr()])
    assert jobs(out, ROUTED) == [("lead", "review-churn")]
    node["state"] = "MERGED"
    assert not pl.add_details(ROUTED, [pr()])


@pytest.mark.parametrize("truncated, rounds, notes, triggered", [
    ("comments", 3, 0, True),
    ("comments", 2, 5, False),
    ("reviews", 0, 6, True),
    ("reviews", 2, 5, False),
])
def test_github_truncated_churn(monkeypatch, truncated, rounds, notes, triggered):
    import pr_state_backstop as backstop

    review = {"state": "CHANGES_REQUESTED", "authorAssociation": "MEMBER",
              "author": {"login": "reviewer"}, "commit": {"oid": H2}}
    reviews = [dict(review, id=str(i)) for i in range(rounds)]
    comments = [{"author": {"login": "checks[bot]"}, "id": str(i)} for i in range(notes)]
    contexts = {"pageInfo": {"hasNextPage": False},
                "nodes": [{"__typename": "CheckRun", "name": "Build", "status": "COMPLETED",
                           "conclusion": "FAILURE", "isRequired": True}]}
    node = {"state": "OPEN", "isDraft": False,
            "commits": {"nodes": [{"commit": {"oid": H1, "statusCheckRollup": {"contexts": contexts}}}]},
            "reviews": {"pageInfo": {"hasPreviousPage": False}, "nodes": reviews},
            "comments": {"pageInfo": {"hasPreviousPage": False}, "nodes": comments}}
    node[truncated]["pageInfo"]["hasPreviousPage"] = True
    rows = node[truncated]["nodes"]
    guest = review if truncated == "reviews" else {"author": {"login": "guest"}, "body": "note"}
    rows.extend(dict(guest, authorAssociation="NONE", id=str(i)) for i in range(len(rows), 100))
    monkeypatch.setattr(pl, "_graphql", lambda cfg, q: {"p0": {"pullRequest": node}})
    [out] = pl.add_details(ROUTED, [pr(review_mode="none")])
    assert pl.check_state(out) == "red"
    assert pl.head_verdicts(ROUTED, out) is None
    row = backstop.classify(ROUTED, backstop.Settings(), out, NOW)
    assert row["job"] is None
    records = pl.records(ROUTED, [out], NOW)
    if not triggered:
        assert row["class"] == "unknown" and records == []
        return
    assert row["class"] == "review-churn"
    [record] = records
    action = record["action"]
    assert (action["job"], action["change_rounds"], action["trusted_comments"]) == ("lead", rounds, notes)
    assert action["changes_requested"] is True
    held = dict(out, labels=["hold"], labels_complete=True)
    assert pl.records(ROUTED, [held], NOW)[0]["action"]["held"] is True
    assert backstop.classify(ROUTED, backstop.Settings(), held, NOW)["class"] == "held"


ROUTINE = {
    "unreviewed": ({}, "review"),
    "approved-green": ({"comments": [verdict("APPROVE", H1)]}, "auto-merge"),
    "changes-requested-once": ({"comments": [verdict("REQUEST CHANGES", H1)]}, "task"),
    "changes-requested-below-cap": ({"comments": [dict(verdict("REQUEST CHANGES", H1), id=1),
                                                  dict(verdict("REQUEST CHANGES", H1), id=2)]}, "task"),
    "ci-red": ({"checks": [{"name": "Build", "state": "FAILURE", "required": True}]}, "task"),
}


@pytest.mark.parametrize("cfg", [CFG, ROUTED], ids=["unrouted", "routed"])
@pytest.mark.parametrize("case", sorted(ROUTINE))
def test_routine_pr_events_reach_the_lifecycle_not_a_lead(tmp_path, cfg, case):
    fields, job = ROUTINE[case]
    out = pl.records(cfg, [pr(**fields)], NOW)
    assert [r["action"]["job"] for r in out] == [job]
    assert not {"lead", "lane"} & set(out[0]["action"])
    e = em.Emitter(label="pr-lifecycle", owner="example", interval_s=120, command=["true"],
                   event="pr_action", from_verdict="WAIT", to_verdict="READY", baseline_emits=True)
    conn = em.connect(tmp_path / "state.db")
    em.observe(conn, e, out, 1.0)
    [payload] = [json.loads(p) for (p,) in conn.execute("SELECT payload FROM outbox")]
    assert payload["recipient"] is None and payload["action"]["job"] == job


def test_only_change_request_cap_exhaustion_reaches_the_lead():
    below = pr(comments=change_thread(2))
    at_cap = pr(comments=change_thread(3))
    assert all(r["action"]["job"] != "lead" for r in pl.records(ROUTED, [below], NOW))
    [record] = pl.records(ROUTED, [at_cap], NOW)
    assert (record["action"]["job"], record["action"]["lead"]) == ("lead", "maintainer")


@pytest.mark.parametrize("login,branch,mode,expected", [
    ("app/github-actions", "release-please--branches--main--components--rikuy", "none", "auto-merge"),
    ("github-actions[bot]", "release-please--branches--main", "non-author", "review"),
    ("github-actions", "release-plz-2026-11-27", "none", "auto-merge"),
])
def test_actions_release_lifecycle(monkeypatch, login, branch, mode, expected):
    cfg = replace(CFG, repos=("intigraph/rikuy",), quipu_url="http://example.test")
    listed = {"number": 131, "title": "chore(main): release rikuy 0.13.0",
              "headRefName": branch, "headRefOid": H1, "isDraft": False, "isCrossRepository": False,
              "isInMergeQueue": False, "authorAssociation": "NONE",
              "labels": {"nodes": [], "pageInfo": {"hasNextPage": False}},
              "author": {"login": login, "__typename": "Bot"}}
    checks = [{"__typename": "CheckRun", "name": name, "status": "COMPLETED", "conclusion": "SUCCESS",
               "isRequired": True} for name in ("build", "lint", "test", "docs")]
    contexts = {"nodes": checks, "pageInfo": {"hasNextPage": False}}
    empty = {"nodes": [], "pageInfo": {"hasPreviousPage": False}}
    files = file_inventory(*({"path": path, "changeType": "MODIFIED"} for path in
                             (".release-please-manifest.json", "CHANGELOG.md", "Cargo.toml", "Cargo.lock")))
    detail = {**listed, "state": "OPEN", "files": files, "reviews": empty, "comments": empty,
              "commits": {"nodes": [{"commit": {"oid": H1, "statusCheckRollup": {"contexts": contexts}}}]}}

    def graphql(c, query):
        assert "isCrossRepository" in query and "headRefOid" in query and "headRefName" in query
        if "pullRequests(states: OPEN" in query:
            return {"r0": {"pullRequests": {"nodes": [listed]}}}
        return {"p0": {"pullRequest": detail}}

    monkeypatch.setattr(pl, "_graphql", graphql)
    prs = pl.list_open(cfg)
    assert pl.skipped(cfg, prs[0])
    enriched = pl.add_review_modes(cfg, pl.add_details(cfg, prs), ask=lambda *_: [{"mode": mode}])
    [record] = pl.records(cfg, enriched, NOW)
    assert pl.unbound_attention(replace(cfg, unbound_triage=True), enriched + prs, NOW) == []
    assert record["action"]["job"] == expected
    assert record["action"]["pr"] == 131
    assert record["action"]["head"] == H1

    for change in ({"headRefOid": H2}, {"isCrossRepository": True}, {"isDraft": True},
                   {"files": {**files, "pageInfo": {"hasNextPage": True}}},
                   {"files": file_inventory({"path": "Cargo.toml", "changeType": "RENAMED"})},
                   {"files": file_inventory(*files["nodes"], {"path": "src/lib.rs", "changeType": "MODIFIED"})}):
        original = detail
        detail = {**original, **change}
        assert pl.records(cfg, pl.add_details(cfg, prs), NOW) == []
        detail = original


@pytest.mark.parametrize("changes", [
    {"author": "visitor", "author_is_bot": False}, {"author": "other[bot]"},
    {"cross_repository": True}, {"cross_repository": None}, {"head_ref": "fix/ci"},
])
def test_release_lookalikes_cannot_recruit(changes):
    candidate = pr(author="github-actions[bot]", author_is_bot=True, author_association="NONE",
                   head_ref="release-please--branches--main", cross_repository=False, release_head=H1)
    candidate.update(changes)
    assert not pl.release_candidate(CFG, candidate)
    assert jobs(candidate) == []


def test_unbound_inventory_and_opt_in_triage(tmp_path):
    cfg = pl.load_config(_write(tmp_path, "repos: [example/repo]\nunbound_triage: true\nunbound_hours: 2\n"))
    p = pr(repo="example/repo", title="Fix", head_ref="topic", updated_at=NOW.isoformat(),
           cross_repository=False)
    [attention] = pl.records(cfg, [], NOW, inventory=[p])
    assert attention == {"item": "example/repo#1354:unbound", "work_kind": "attention",
                         "verdict": "WAIT", "evidence": "unbound-pr"}
    later = NOW + dt.timedelta(hours=2)
    task, due = pl.records(cfg, [p], later)
    assert due["evidence"] == "unbound-triage-due"
    assert task["action"]["reason"] == "unbound-triage"
    emitter = em.Emitter(label="pr-lifecycle", owner="owner", interval_s=120, command=["true"],
                         from_verdict="WAIT", to_verdict="READY", baseline_emits=True)
    conn = em.connect(tmp_path / "state.db")
    assert em.observe(conn, emitter, [attention], 1) == []
    assert em.observe(conn, emitter, [task, due], 2) == [task["event_id"]]
    assert em.observe(conn, emitter, [task, due], 3) == []
    for change in (dict(cross_repository=True), dict(author_association="NONE"), dict(merged=True)):
        assert not pl.unbound_attention(cfg, [dict(p, **change)], later)
    for change in (dict(updated_at=None), dict(labels=["hold"], labels_complete=True),
                   dict(draft=True), dict(head=H2), dict(comments_complete=False)):
        assert all(row.get("action", {}).get("reason") != "unbound-triage"
                   for row in pl.records(cfg, [dict(p, **change)], later))


def test_shared_login_change_request_preempts_unbound_triage_and_merge():
    cfg = replace(CFG, trusted_logins=CFG.verdict_logins, verdict_logins=frozenset(), unbound_triage=True)
    p = pr(title="Fix", head_ref="topic", updated_at=(NOW - dt.timedelta(days=3)).isoformat(),
           cross_repository=False, review_mode="none", comments=[verdict("REQUEST CHANGES", H1)])
    fix, due = pl.records(cfg, [p], NOW)
    assert due["work_kind"] == "triage"
    assert fix["action"]["job"] == "task" and fix["action"]["reason"] == "changes-requested"
    assert fix["action"]["item"] is None
    for comment in (verdict("APPROVE", H1), verdict("REQUEST CHANGES", H2),
                    verdict("REQUEST CHANGES", H1, login="outside")):
        assert pl.head_verdicts(cfg, dict(p, comments=[comment])) == []


def test_unbound_github_tick_rechecks_activity_and_reads_issue_comment(monkeypatch, tmp_path, capsys):
    config = _write(tmp_path, "repos: [example/repo]\ntrusted_logins: [author]\nunbound_triage: true\n")
    stamp = "2020-01-01T00:00:00Z"
    listed = {"number": 1, "headRefOid": H1, "headRefName": "topic", "updatedAt": stamp,
              "isCrossRepository": False, "isInMergeQueue": False, "author": {"login": "author"}, "isDraft": False}
    detail = {"state": "OPEN", "isDraft": False, "updatedAt": stamp,
              "commits": {"nodes": [{"commit": {"oid": H1}}]},
              "reviews": {"nodes": [], "pageInfo": {"hasPreviousPage": False}},
              "comments": {"nodes": [{"author": {"login": "author"}, "createdAt": stamp,
                                      "body": f"REQUEST CHANGES at head {H1}"}],
                           "pageInfo": {"hasPreviousPage": False}}}

    def graphql(cfg, query):
        assert "updatedAt" in query
        if "pullRequests(" in query:
            assert "isCrossRepository" in query
            return {"r0": {"pullRequests": {"nodes": [listed]}}}
        return {"p0": {"pullRequest": detail}}

    monkeypatch.setattr(pl, "_graphql", graphql)
    assert pl.main(["--config", str(config)]) == 0
    fix, attention = json.loads(capsys.readouterr().out)
    assert fix["action"]["reason"] == "changes-requested"
    assert attention["work_kind"] == "triage"
    detail["updatedAt"] = "2020-01-02T00:00:00Z"
    assert pl.main(["--config", str(config)]) == 0
    assert json.loads(capsys.readouterr().out) == [attention]


def merged_event():
    repo = {"full_name": "example/project"}
    return {"action": "closed", "repository": repo, "pull_request": {
        "state": "closed", "merged": True, "number": 12, "merge_commit_sha": H2, "merged_at": NOW.isoformat(),
        "base": {"repo": repo}, "head": {"ref": "fix/demo-aa.2", "sha": H1, "repo": repo},
        "labels": [],
        "user": {"login": "dev"}, "title": "Finish demo-dd", "body": "demo-aa.2 and demo-aa.2"}}


def merge_row(item, **changes):
    row = dict(id=item, status="open", issue_type="task", revision=1, labels=[], defer_until=None,
               updated_at="2020-01-01T00:00:00+00:00", title="Sample", design=None,
               description=None, notes=None, acceptance_criteria=None, dependencies=[], dependents=[],
               dependency_count=0, gates=dict(status="exact", gates=[]),
               external_blockers=dict(status="exact", blockers=[]), comments=[], comments_total=0)
    return {**row, **changes}


def merge_reads(row, children=()):
    return {
        "show": [row],
        "list": dict(issues=[dict(row, dependent_count=len(row["dependents"]))],
                     total=1, limit=1, offset=0, has_more=False),
        "search": dict(issues=list(children), total=len(children), limit=100, offset=0,
                       has_more=False, hidden_closed_count=0),
    }


def read_span(op):
    return (f"sd read-stream: phase_span side=client category={op} "
            "connect_ms=0 connect_to_reply_ms=1002 observed_ms=1003 failed=false\n").encode()


@pytest.mark.parametrize("stderr", [
    read_span("list"), read_span("show").replace(b"false", b"true"),
    read_span("show") + b"warning", read_span("show") * 2,
    read_span("show").replace(b"1002", b"unknown"),
])
def test_unverified_read_is_retried(tmp_path, monkeypatch, stderr):
    cfg = pl.Config(("example/project",), item_prefixes=("demo",), trusted_logins={"dev"}, merge_inbox=str(tmp_path))
    delivery = tmp_path / "event.json"
    delivery.write_text(json.dumps(merged_event()))
    calls = []

    def run(cmd, **kwargs):
        calls.append(cmd[5])
        doc = dict(schema="tracker-result/v1", ok=True, graph=cfg.graph, operation="show",
                   data=[merge_row("demo-aa.2")], tasks=["demo-aa.2"], exit_code=0,
                   error=None, phase="PREPARE", mutation_outcome="NOT_APPLICABLE")
        return pl.subprocess.CompletedProcess(cmd, 0, json.dumps(doc).encode(), stderr)

    monkeypatch.setattr(pl.subprocess, "run", run)
    pl.drain_merges(cfg)
    pl.drain_merges(cfg)
    assert calls == ["show", "show"]
    assert delivery.exists()
    assert not list((tmp_path / "receipts").iterdir())


@pytest.mark.parametrize("forge", ["github", "forgejo"])
@pytest.mark.parametrize("read_phase", ["PREPARE", "READ"])
@pytest.mark.parametrize("slow", [False, True])
@pytest.mark.parametrize("proof", [None, "After: verify rollout"])
def test_merge_tick(tmp_path, monkeypatch, forge, read_phase, proof, slow):
    config = tmp_path / "config.yaml"
    inbox = tmp_path / "events"
    inbox.mkdir()
    config.write_text(f"""repos: [example/project]
forge: {forge}
forgejo_url: https://git.example
trusted_logins: [dev]
item_prefixes: [demo]
quipu_url: https://tracker.example
graph: https://tracker.example/project
merge_inbox: {inbox}
""")
    monkeypatch.setattr(pl, "list_open", lambda cfg: [])
    monkeypatch.setattr(pl, "forgejo_prs", lambda cfg: [])
    monkeypatch.setattr(pl, "_merge_get", lambda *args: [])
    writes = []

    calls = []

    def run(cmd, **kwargs):
        assert cmd[:5] == ["sd", "--quipu", "https://tracker.example", "--graph", "https://tracker.example/project"]
        assert cmd[-1] == "--result-json"
        args = cmd[5:-1]
        op = args[0]
        calls.append(op)
        tasks = []
        write = op in ("comments", "close")
        if op == "show":
            tasks = [args[1]]
            data = [merge_row(args[1], description=proof)]
        elif op == "list":
            assert args == ["list", "--id", args[2], "--deferred", "--limit", "1"]
            data = merge_reads(merge_row(args[2]))["list"]
        elif op == "search":
            assert args == ["search", "demo-aa.2", "--full", "--deferred", "--limit", "100"]
            data = merge_reads(merge_row(args[1]))["search"]
        elif op == "close":
            tasks = [args[1]]
            writes.append(args)
            data = [merge_row(args[1], status="closed", tx=2)]
        else:
            assert args[:2] == ["comments", "add"]
            op = "comments add"
            tasks = [args[2]]
            writes.append(args)
            data = dict(issue_id=args[2], text=args[3], tx=2)
        doc = dict(schema="tracker-result/v1", ok=True, graph=cmd[4], data=data, operation=op, tasks=tasks,
                   operation_id="a" * 32, recovery=None, reconcile="No automatic retry or store/credential change",
                   exit_code=0, error=None, phase="WRITE" if write else read_phase,
                   mutation_outcome="COMMITTED" if write else "NOT_APPLICABLE")
        stderr = read_span(op) if slow and op in ("show", "list") else b""
        return pl.subprocess.CompletedProcess(cmd, 0, json.dumps(doc).encode(), stderr)

    monkeypatch.setattr(pl.subprocess, "run", run)
    delivery = inbox / "event.json"
    for _ in range(2):
        delivery.write_text(json.dumps(merged_event()))
        assert pl.main(["--config", str(config)]) == 0
        evidence = f"{forge} example/project#12 head {H1} -> merged {H2}"
        assert not delivery.exists()
        expected = (["comments", "add", "demo-aa.2", f"{evidence}. Awaiting post-merge acceptance."]
                    if proof else ["close", "demo-aa.2", "--reason", evidence])
        assert calls == ["show", "list", "search", expected[0]]
        assert writes == [expected]


@pytest.mark.parametrize("changes", [
    {"phase": "WRITE"}, {"phase": "INPUT"}, {"phase": None}, {"ok": False},
    {"mutation_outcome": "COMMITTED"}, {"graph": "https://other.example"},
    {"tasks": []}, {"operation": "search"}, {"exit_code": 1}, {"error": {}},
    {"partial": True}, {"truncated": True},
    {"phase": "PREPARE", "operation": "close", "mutation_outcome": "COMMITTED"},
    {"phase": "PREPARE", "operation": "comments add", "mutation_outcome": "COMMITTED"},
    {"phase": "WRITE", "operation": "close", "mutation_outcome": "UNKNOWN"},
])
def test_tracker_rejects_unverified_envelope(monkeypatch, changes):
    item = "demo-aa"
    cfg = replace(CFG, graph="https://tracker.example/project")
    args = ("show", item)
    data = [merge_row(item)]
    if changes.get("operation") == "close":
        args = ("close", item, "--reason", "merged")
        data = [merge_row(item, status="closed")]
    elif changes.get("operation") == "comments add":
        args = ("comments", "add", item, "merged")
        data = dict(issue_id=item, text="merged")
    doc = dict(schema="tracker-result/v1", ok=True, graph=cfg.graph, data=data, operation="show",
               tasks=[item], exit_code=0, error=None, phase="PREPARE", mutation_outcome="NOT_APPLICABLE")
    doc.update(changes)
    result = pl.subprocess.CompletedProcess([], 0, json.dumps(doc), "")
    monkeypatch.setattr(pl.subprocess, "run", lambda *a, **kw: result)
    with pytest.raises(RuntimeError, match="unverified tracker result"):
        pl.tracker(cfg, *args)


@pytest.mark.parametrize("rc, stderr, error", [
    (0, "", json.JSONDecodeError), (1, "", RuntimeError), (0, "diagnostic", RuntimeError),
])
def test_tracker_rejects_bad_output(monkeypatch, rc, stderr, error):
    result = pl.subprocess.CompletedProcess([], rc, "{", stderr)
    monkeypatch.setattr(pl.subprocess, "run", lambda *a, **kw: result)
    with pytest.raises(error):
        pl.tracker(CFG, "show", "demo-aa")


def extra_items(count):
    return " ".join(f"demo-{n:02d}" for n in range(count))


@pytest.mark.parametrize("body,reason,count", [(extra_items(5), "too many items", 6),
                                               ("x" * 20000, "text too long", 1)], ids=["six", "long"])
def test_settled_merge(merge_drain, capsys, body, reason, count):
    cfg, delivery, drain = merge_drain
    drain(lambda *args: pytest.fail("unexpected tracker access"), body, passes=3)
    assert not delivery.exists()
    assert metric(cfg, "unresolved") == metric(cfg, "oldest_unresolved_age_seconds") == 0
    receipt, = (delivery.parent / "receipts").glob("*.settled")
    row = json.loads(receipt.read_bytes())
    assert receipt.stat().st_mode & 0o777 == 0o600
    assert row == dict(repo=cfg.repos[0], number=12, head=H1, forge=cfg.forge, reason=reason,
                       count=count, time=row["time"], notice="logged")
    assert row["time"] > 0
    assert f'reason="{reason}"}} 1' in Path(cfg.merge_metrics).read_text()
    drain(lambda *args: pytest.fail("unexpected tracker access"), body)
    assert not delivery.exists()
    assert capsys.readouterr().err.count("close the finished items by hand") == 1



@pytest.mark.parametrize("count", [2, 5])
@pytest.mark.parametrize("failure", [None, "search", "close"])
def test_linked_merge_budget(tmp_path, monkeypatch, capsys, count, failure):
    cfg = pl.Config(("example/project",), item_prefixes=("demo",), trusted_logins={"dev"}, merge_inbox=str(tmp_path))
    items = ["demo-aa.2", "demo-bb", "demo-cc", "demo-dd", "demo-ee"][:count]
    event = merged_event()
    event["pull_request"]["body"] = " ".join(items + items)
    calls = []

    def track(cfg, cmd, *args):
        item = args[1] if cmd == "list" else args[0]
        calls.append((cmd, item))
        if item == items[-1] and cmd == failure:
            raise pl.subprocess.TimeoutExpired(cmd, 1)
        if cmd != "close":
            return merge_reads(merge_row(item))[cmd]

    monkeypatch.setattr(pl, "tracker", track)
    delivery = tmp_path / "event.json"
    for _ in range(2):
        delivery.write_text(json.dumps(event))
        pl.drain_merges(cfg)
        assert delivery.exists() == bool(failure)
    expected = [(cmd, item) for item in items for cmd in ("show", "list", "search", "close")]
    if failure == "search":
        # The other items are finished. Only the failed read runs again.
        expected = expected[:-1] + [(cmd, items[-1]) for cmd in ("show", "list", "search")]
    elif failure == "close":
        expected.append(("show", items[-1]))
    assert calls == expected
    receipts = tmp_path / "receipts"
    assert not (receipts / ".natural-close").exists()  # retained delivery, not freshly observed
    assert len(list(receipts.glob("*.pending"))) == int(failure == "close")
    finished = [(receipts / key).exists() for _, key, _ in pl.merge_targets(cfg, event)]
    assert finished == [True] * (count - 1) + [not failure]
    if failure:
        assert f"unresolved merge example/project#12 {items[-1]}: " in capsys.readouterr().err


@pytest.mark.parametrize("failure", ["full", "partial", "paging", "timeout", "exact"])
def test_merge_read_budget(tmp_path, monkeypatch, capsys, failure):
    cfg = pl.Config(("example/project",), item_prefixes=("demo",), trusted_logins={"dev"}, merge_inbox=str(tmp_path))
    calls = []
    row = merge_row("demo-aa.2")
    reads = merge_reads(row, [dict(id=f"other-{i}", status="open", parent=None) for i in range(100)]
                        if failure == "full" else [])
    reads["search"].update(partial=failure == "partial", has_more=failure == "paging")
    reads["list"]["has_more"] = failure == "exact"

    def read(cfg, cmd, *args):
        calls.append(cmd)
        if cmd == "search" and failure == "timeout":
            raise pl.subprocess.TimeoutExpired(cmd, 1)
        return reads[cmd]

    monkeypatch.setattr(pl, "tracker", read)
    (tmp_path / "event.json").write_text(json.dumps(merged_event()))
    pl.drain_merges(cfg)
    pl.drain_merges(cfg)
    assert calls == (["show", "list"] if failure == "exact" else ["show", "list", "search"]) * 2
    assert (tmp_path / "event.json").exists()
    assert not list((tmp_path / "receipts").glob("*.pending"))
    assert "unresolved merge" in capsys.readouterr().err


def test_merge_unknown_write_is_not_repeated(tmp_path, monkeypatch, capsys):
    cfg = pl.Config(("example/project",), item_prefixes=("demo",), trusted_logins={"dev"}, merge_inbox=str(tmp_path))
    calls = []

    def uncertain(cfg, *args):
        calls.append(args[0])
        if args[0] in ("show", "list", "search"):
            item = args[2] if args[0] == "list" else args[1]
            return merge_reads(merge_row(item, description="Acceptance: watch"))[args[0]]
        if args[2] == "demo-aa.2":
            raise RuntimeError("lost reply")

    monkeypatch.setattr(pl, "tracker", uncertain)
    (tmp_path / "event.json").write_text(json.dumps(merged_event()))
    pl.drain_merges(cfg)
    pl.drain_merges(cfg)
    assert calls == ["show", "list", "search", "comments", "show"]
    assert list((tmp_path / "receipts").glob("*.pending"))
    assert (tmp_path / "event.json").exists()
    assert "unresolved merge" in capsys.readouterr().err


def test_merge_requires_trusted_author_and_proven_merge():
    cfg = pl.Config(("example/project",), item_prefixes=("demo",))
    event = merged_event()
    assert not list(pl.merge_targets(cfg, event))
    event["pull_request"]["author_association"] = "MEMBER"
    assert len(list(pl.merge_targets(cfg, event))) == 1
    event["pull_request"]["merged"] = False
    assert not list(pl.merge_targets(cfg, event))


@pytest.mark.parametrize("forge, ref, current", [
    ("github", "https://github.com/example/project/pull/13", "example/project#13"),
    ("github", "https://github.com/other/project/pull/12", "other/project#12"),
    ("forgejo", "https://git.example/example/project/pulls/13", "example/project#13"),
    ("github", "https://git.example/example/project/pulls/12", "example/project#12"),
    ("github", "https://github.com/Example/project/pull/12/?view=1#discussion", None),
    ("forgejo", "https://git.example/example/project/pulls/12", None),
    ("github", "https://github.com/example/project/issues/13", None),
    ("github", "https://unknown.example/example/project/pull/13", None),
    ("github", None, None),
    ("github", {}, "unresolved"),
])
def test_merge_external_ref(tmp_path, monkeypatch, forge, ref, current):
    cfg = pl.Config(("example/project",), item_prefixes=("demo",), trusted_logins={"dev"},
                    forge=forge, forgejo_url="https://git.example", merge_inbox=str(tmp_path))
    item = merged_event()["pull_request"]["head"]["ref"].split("/")[-1]
    reads = merge_reads(merge_row(item, external_ref=ref))
    writes = []

    def tracker(cfg, op, *args):
        if op in reads:
            return reads[op]
        writes.append((op, *args))

    monkeypatch.setattr(pl, "tracker", tracker)
    delivery = tmp_path / "event.json"
    for _ in range(2):
        delivery.write_text(json.dumps(merged_event()))
        pl.drain_merges(cfg)
        if current == "unresolved":
            assert delivery.exists() and not writes
            continue
        assert not delivery.exists()
        action, = writes
        if current:
            assert action[:3] == ("comments", "add", item)
            assert f"{forge} example/project#12" in action[3]
            assert current in action[3].split("merged")[-1]
        else:
            assert action[:2] == ("close", item)


@pytest.mark.parametrize("proof", ["Acceptance: receipt", "AFTER: check", "Proof: deploy and watch", "natural receipt"])
def test_post_merge_proof_prevents_close(proof, monkeypatch):
    row = merge_row("demo-aa", description=proof)
    monkeypatch.setattr(pl, "tracker", lambda cfg, cmd, *args: merge_reads(row)[cmd])
    assert pl.merge_action(CFG, row["id"], H2, ("example/project", 12))[:3] == ("comments", "add", row["id"])


@pytest.mark.parametrize("forge", ["github", "forgejo"])
def test_observe_between_ticks(tmp_path, monkeypatch, forge):
    cfg = pl.Config(("example/project",), item_prefixes=("demo",), trusted_logins={"dev"},
                    forge=forge, merge_inbox=str(tmp_path))
    pr = merged_event()["pull_request"]
    pr.update(merged_at=(NOW + dt.timedelta(seconds=5)).isoformat(),
              updated_at=(NOW + dt.timedelta(seconds=6)).isoformat())
    paths = []
    partial = True

    def read(config, path):
        assert config.forge == forge
        paths.append(path)
        if path.endswith("/12"):
            return pr
        if path.endswith("page=1"):
            assert "state=closed" in path
            return [pr, dict(pr, number=11, merged_at=(NOW - dt.timedelta(days=1)).isoformat())]
        if partial:
            raise RuntimeError("partial")
        return []

    monkeypatch.setattr(pl, "_merge_get", read)
    pl.observe_merges(cfg, NOW)
    assert not paths
    cursor, = tmp_path.glob("*.cursor")
    baseline = cursor.read_bytes()
    pl.observe_merges(cfg, NOW + dt.timedelta(minutes=5))
    assert cursor.read_bytes() == baseline and not list(tmp_path.glob("*.json"))
    partial = False
    pl.observe_merges(cfg, NOW + dt.timedelta(hours=1))
    delivery, = tmp_path.glob("*.json")
    assert delivery.stat().st_mode & 0o777 == 0o600
    delivered = json.loads(delivery.read_bytes())["pull_request"]
    assert delivered["body"] == pr["body"] and "title" not in delivered
    assert cursor.read_bytes() != baseline
    assert paths.count("repos/example/project/pulls/12") == 2


@pytest.mark.parametrize("change", [
    {"labels": [{"name": "hold"}]}, {"labels": None}, {"user": {"login": "stranger"}},
    {"head": {"ref": "demo-aa", "sha": H1, "repo": {"full_name": "other/fork"}}},
    {"head": {"ref": "fix", "sha": H1, "repo": {"full_name": "example/project"}}, "body": ""},
])
def test_merge_binding(change):
    event = merged_event()
    event["pull_request"].update(change)
    cfg = pl.Config(("example/project",), item_prefixes=("demo",), trusted_logins={"dev"})
    assert not list(pl.merge_targets(cfg, event))


@pytest.mark.parametrize("child", [
    dict(id="demo-aa.1.2", parent=None, status="deferred"),
    dict(id="demo-zz", parent="demo-aa", status="blocked"),
])
def test_merge_open_child(monkeypatch, child):
    row = merge_row("demo-aa")
    monkeypatch.setattr(pl, "tracker", lambda cfg, cmd, *args: merge_reads(row, [child])[cmd])
    assert pl.merge_action(CFG, row["id"], H2, ("example/project", 12)) == (
        "comments", "add", "demo-aa", f"{H2}. Left open because child {child['id']} is open.")


@pytest.mark.parametrize("change, why", [
    (dict(labels=["hold"]), "it is on hold"),
    (dict(defer_until="tomorrow"), "it is deferred until tomorrow"),
    (dict(status="deferred"), "its status is deferred"),
    (dict(issue_type="epic"), "it is an epic"),
    (dict(issue_type="decision"), "its type is decision"),
    (dict(blocker_kind="human"), "it has an open blocker"),
    (dict(gates=dict(status="exact", gates=[{}])), "it has an open gate"),
    (dict(dependents=[dict(id="demo-zz", status="deferred", dependency_type="parent-child")]),
     "child demo-zz is open"),
    (dict(dependency_count=1, dependencies=[dict(id="demo-zz", status="open", dependency_type="blocks")]),
     "blocker demo-zz is open"),
    (dict(status="closed"), None),
])
def test_merge_says_why_an_item_stays_open(monkeypatch, change, why):
    row = merge_row("demo-aa", **change)
    monkeypatch.setattr(pl, "tracker", lambda cfg, cmd, *args: merge_reads(row)[cmd])
    expected = why and ("comments", "add", "demo-aa", f"{H2}. Left open because {why}.")
    assert pl.merge_action(CFG, row["id"], H2, ("example/project", 12)) == expected


def edge(kind, status="open", item="demo-zz"):
    return dict(id=item, status=status, dependency_type=kind)


@pytest.mark.parametrize("status", ["open", "closed"])
@pytest.mark.parametrize("kind, down, up", [
    ("in-haul", None, None),
    ("related", None, None),
    ("discovered-from", None, None),
    ("blocks", "blocker demo-zz is open", None),
    ("parent-child", None, "child demo-zz is open"),
])
def test_merge_dependency_types(monkeypatch, kind, down, up, status):
    """Each type the tracker writes, alone and beside a haul, at both ends."""
    haul = edge("in-haul", item="demo-haul")
    for deps, dependents, why in (([edge(kind, status)], [], down), ([], [edge(kind, status)], up),
                                  ([haul, edge(kind, status)], [], down), ([haul], [edge(kind, status)], up)):
        row = merge_row("demo-aa", dependencies=deps, dependency_count=len(deps), dependents=dependents)
        monkeypatch.setattr(pl, "tracker", lambda cfg, cmd, *args: merge_reads(row)[cmd])
        why = why if status == "open" else None
        assert pl.merge_action(CFG, row["id"], H2, ("example/project", 12), NOW.isoformat()) == (
            ("comments", "add", "demo-aa", f"{H2}. Left open because {why}.") if why
            else ("close", "demo-aa", "--reason", H2))


@pytest.mark.parametrize("change", [
    dict(has_more=True), dict(total=1), dict(offset=1), dict(limit=0), dict(total=False),
    dict(truncated=True), dict(issues=[{}], total=1), dict(issues=None),
])
def test_merge_partial_page(monkeypatch, change):
    reads = merge_reads(merge_row("demo-aa"))
    reads["search"].update(change)
    monkeypatch.setattr(pl, "tracker", lambda cfg, cmd, *args: reads[cmd])
    with pytest.raises((ValueError, KeyError)):
        pl.merge_action(CFG, "demo-aa", H2, ("example/project", 12))


@pytest.mark.parametrize("change", [
    dict(labels_complete=False), dict(dependents=None), dict(dependency_count=1),
    dict(dependents=[dict(id="demo-zz", dependency_type=None, status="open")]),
    dict(dependents=[dict(id="demo-zz", dependency_type="in-haul", status="open")] * 2),
    dict(gates=dict(status="unknown")), dict(status="unknown"), dict(unreadable_deps=1),
])
def test_merge_unknown_target(monkeypatch, change):
    row = merge_row("demo-aa", **change)
    monkeypatch.setattr(pl, "tracker", lambda *args: [row])
    with pytest.raises(ValueError):
        pl.merge_action(CFG, row["id"], H2, ("example/project", 12))


KEPT = "Left open because it has the label needs-proof."


@pytest.mark.parametrize("configured, labels, stays", [
    (["needs-proof"], ["bug", "needs-proof"], True),
    (["needs-proof"], ["bug"], False),
    (["needs-proof"], ["Needs-Proof"], False),
    ([], ["needs-proof"], False),
])
def test_keep_open_label(tmp_path, monkeypatch, capsys, configured, labels, stays):
    keep = f"keep_open_labels: {json.dumps(configured)}\n" if configured else ""
    loaded = pl.load_config(_write(tmp_path, f"repos: [example/project]\n{keep}"))
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    cfg = replace(loaded, item_prefixes=("demo",), trusted_logins={"dev"}, merge_inbox=str(inbox))
    row = merge_row("demo-aa.2", labels=labels, assignee="dev")
    writes = []

    def tracker(cfg, op, *args):
        if op in ("show", "list", "search"):
            return merge_reads(row)[op]
        writes.append((op, *args))

    monkeypatch.setattr(pl, "tracker", tracker)
    evidence = f"github example/project#12 head {H1} -> merged {H2}"
    for _ in range(2):
        (inbox / "event.json").write_text(json.dumps(merged_event()))
        pl.drain_merges(cfg)
        assert not (inbox / "event.json").exists()
    # The comment is the only write, so status and owner stay as they are.
    assert writes == [("comments", "add", "demo-aa.2", f"{evidence}. {KEPT}") if stays
                      else ("close", "demo-aa.2", "--reason", evidence)]
    assert "unresolved" not in capsys.readouterr().err


def test_keep_open_label_in_a_haul(monkeypatch):
    cfg = replace(CFG, keep_open_labels=frozenset({"needs-proof"}))
    row = merge_row("demo-aa", labels=["needs-proof"], dependencies=[edge("in-haul")], dependency_count=1)
    monkeypatch.setattr(pl, "tracker", lambda cfg, cmd, *args: merge_reads(row)[cmd])
    assert pl.merge_action(cfg, "demo-aa", H2, ("example/project", 12)) == (
        "comments", "add", "demo-aa", f"{H2}. {KEPT}")


@pytest.mark.parametrize("labels", [
    dict(labels=None), dict(labels="needs-proof"), dict(labels=["bug", None]), dict(labels=[{"name": "bug"}]),
    dict(labels=[], labels_complete=False), dict(labels=["needs-proof"], labels_complete=False), None,
])
def test_keep_open_label_unreadable(tmp_path, monkeypatch, labels):
    cfg = pl.Config(("example/project",), item_prefixes=("demo",), trusted_logins={"dev"},
                    merge_inbox=str(tmp_path), keep_open_labels=frozenset({"needs-proof"}))
    row = merge_row("demo-aa.2", **(labels or {}))
    if labels is None:
        del row["labels"]

    def tracker(cfg, op, *args):
        assert op in ("show", "list", "search"), "wrote without knowing the labels"
        return merge_reads(row)[op]

    monkeypatch.setattr(pl, "tracker", tracker)
    delivery = tmp_path / "event.json"
    delivery.write_text(json.dumps(merged_event()))
    pl.drain_merges(cfg)
    assert delivery.exists() and not list((tmp_path / "receipts").iterdir())


@pytest.mark.parametrize("first", ["failed", "changed"])
def test_keep_open_label_added_between_passes(tmp_path, monkeypatch, first):
    """The first pass reads no label and stays unresolved. The second reads the label."""
    cfg = pl.Config(("example/project",), item_prefixes=("demo",), trusted_logins={"dev"},
                    merge_inbox=str(tmp_path), keep_open_labels=frozenset({"needs-proof"}))
    before = merge_row("demo-aa.2")
    after = merge_row("demo-aa.2", labels=["needs-proof"], revision=2)
    second, writes = False, []

    def tracker(cfg, op, *args):
        if op not in ("show", "list", "search"):
            writes.append((op, *args))
            return None
        if op == "show" and not second:
            return merge_reads(before)[op]
        if not second and first == "failed":
            raise pl.TrackerReadError("tracker list failed")
        return merge_reads(after)[op]

    monkeypatch.setattr(pl, "tracker", tracker)
    delivery = tmp_path / "event.json"
    delivery.write_text(json.dumps(merged_event()))
    pl.drain_merges(cfg)
    assert delivery.exists() and not writes
    second = True
    pl.drain_merges(cfg)
    assert not delivery.exists()
    assert [w[:3] for w in writes] == [("comments", "add", "demo-aa.2")] and writes[0][3].endswith(KEPT)


@pytest.mark.parametrize("value", ["needs-proof", "[1]", "['']", "{a: b}"])
def test_keep_open_labels_must_be_a_list_of_names(tmp_path, value):
    with pytest.raises(pl.ConfigError, match="keep_open_labels"):
        pl.load_config(_write(tmp_path, f"repos: [example/project]\nkeep_open_labels: {value}\n"))


def test_merge_missing_dependent(monkeypatch):
    reads = merge_reads(merge_row("demo-aa"))
    reads["list"]["issues"][0]["dependent_count"] = 1
    monkeypatch.setattr(pl, "tracker", lambda cfg, cmd, *args: reads[cmd])
    with pytest.raises(ValueError):
        pl.merge_action(CFG, "demo-aa", H2, ("example/project", 12))


@pytest.mark.parametrize("forge, sort", [
    ("github", "sort=updated&direction=desc&per_page=50"),
    ("forgejo", "sort=recentupdate&limit=50"),
])
@pytest.mark.parametrize("proof, action", [("", "close"), ("Acceptance: verify", "comments")])
def test_merge_poll_and_drain_same_tick(tmp_path, monkeypatch, forge, sort, proof, action):
    cfg = pl.Config(("example/project",), item_prefixes=("demo",), trusted_logins={"dev"},
                    forge=forge, merge_inbox=str(tmp_path))
    monkeypatch.setattr(pl, "load_config", lambda path: cfg)
    monkeypatch.setattr(pl, "list_open", lambda cfg: [])
    monkeypatch.setattr(pl, "forgejo_prs", lambda cfg: [])
    now = dt.datetime.now(dt.timezone.utc)
    pl.observe_merges(cfg, now - dt.timedelta(seconds=30))
    pr = merged_event()["pull_request"]
    at = (now - dt.timedelta(seconds=5)).isoformat()
    pr.update(merged_at=at, updated_at=at)
    writes = []

    def read(path):
        if path.endswith("/12"):
            return pr
        assert path.startswith(f"repos/example/project/pulls?state=closed&{sort}&page=")
        return [pr] if path.endswith("page=1") else []

    def github(cmd, **kwargs):
        assert cmd[:-1] == ["gh", "api", "--hostname", "github.com"]
        return pl.subprocess.CompletedProcess(cmd, 0, json.dumps(read(cmd[-1])).encode())

    def tracker(config, cmd, *args):
        if cmd in ("show", "list", "search"):
            item = args[1] if cmd == "list" else args[0]
            row = merge_row(item, description=proof)
            return merge_reads(row)[cmd]
        writes.append((cmd, args[0] if cmd == "close" else args[1]))

    monkeypatch.setattr(pl, "tracker", tracker)
    monkeypatch.setenv(cfg.forgejo_token_env, "fixture")
    monkeypatch.setattr(pl, "_forgejo_get", lambda config, path: read(path))
    monkeypatch.setattr(pl.subprocess, "run", github)
    observation = tmp_path / "receipts" / ".natural-close"
    for tick in range(2):
        assert pl.main(["--config", "fixture.yaml"]) == 0
        assert writes == [(action, "demo-aa.2")]
        assert not list(tmp_path.glob("*.json"))
        if action == "comments":
            assert not observation.exists()
            continue
        row = json.loads(observation.read_bytes())
        assert row["merged_at"] == at and pl.timestamp(row["closed_at"]) >= now
        assert row["forge"] == forge and row["item"] == "demo-aa.2"
        assert row["event"] == pl.event_id("example/project", 12, H1, f"{forge}:merged")
        assert row["receipt"] == pl.event_id("example/project", 12, H1, f"{forge}:merged:demo-aa.2")
        assert row["evidence"] == f"{forge} example/project#12 head {H1} -> merged {H2}"
        if tick == 0:
            original = row
        else:
            assert row == original


def test_close_telemetry_does_not_affect_delivery(tmp_path, monkeypatch, capsys):
    cfg = replace(CFG, merge_inbox=str(tmp_path))
    calls = []
    monkeypatch.setattr(pl, "merge_action", lambda cfg, item, evidence, *merged: ("close", item, "--reason", evidence))
    monkeypatch.setattr(pl, "tracker", lambda cfg, *args: calls.append(args[1]))
    monkeypatch.setattr(pl, "_publish_json", lambda *args: (_ for _ in ()).throw(OSError()))
    targets = [("demo-aa", "first", "reason"), ("demo-bb", "second", "reason")]
    for _ in range(2):
        pl.apply_merge(cfg, tmp_path, "event", targets, merged=("example/project", 12), observed=NOW.isoformat())
    assert calls == ["demo-aa", "demo-bb"]
    assert capsys.readouterr().err.count("close observation unavailable") == 2


def test_merge_no_anonymous_forgejo(monkeypatch):
    cfg = replace(CFG, forge="forgejo")
    monkeypatch.delenv(cfg.forgejo_token_env, raising=False)
    monkeypatch.setattr(pl, "_forgejo_get", lambda *args: pytest.fail("anonymous read"))
    with pytest.raises(RuntimeError, match="authentication"):
        pl._merge_get(cfg, "repos/example/project/pulls")


@pytest.mark.parametrize("change", [{"merged": False}, {"merge_commit_sha": "bad"}, {"number": 15},
                                    {"base": {"repo": {"full_name": "another/project"}}}])
def test_unverified_merge_is_kept_apart_and_delivered_later(tmp_path, monkeypatch, capsys, change):
    cfg = pl.Config(("example/project",), item_prefixes=("demo",), trusted_logins={"dev"},
                    merge_inbox=str(tmp_path))
    pl.observe_merges(cfg, NOW)
    cursor, = tmp_path.glob("*.cursor")
    pr = merged_event()["pull_request"]
    at = (NOW + dt.timedelta(seconds=1)).isoformat()
    pr.update(merged_at=at, updated_at=at)
    answer = dict(pr, **change)
    monkeypatch.setattr(pl, "_merge_get", lambda cfg, path: answer if path.endswith("/12") else
                        [pr] if path.endswith("page=1") else [])
    for minute in (1, 60):
        now = NOW + dt.timedelta(minutes=minute)
        fresh, behind = pl.observe_merges(cfg, now)
        state = json.loads(cursor.read_bytes())
        assert state["through"] == now.isoformat() and state["unresolved"] == {"12": at}
        first = NOW + dt.timedelta(minutes=1)
        assert state["first_seen"] == {"12": first.isoformat()}
        assert not fresh and behind == {"example/project#12": (pl.timestamp(at).timestamp(), first.timestamp())}
        assert not list(tmp_path.glob("*.json"))
        assert "unresolved merge example/project#12: ValueError: in" in capsys.readouterr().err
    answer = pr
    assert pl.observe_merges(cfg, now + dt.timedelta(minutes=1))[1] == {}
    delivery, = tmp_path.glob("*.json")
    assert json.loads(delivery.read_bytes())["first_seen"] == first.isoformat()
    assert not {"unresolved", "first_seen"} & set(json.loads(cursor.read_bytes()))


def test_a_cursor_without_first_seen_uses_the_merge_time(tmp_path, monkeypatch):
    cfg = pl.Config(("example/project",), item_prefixes=("demo",), merge_inbox=str(tmp_path))
    pl.observe_merges(cfg, NOW)
    cursor, = tmp_path.glob("*.cursor")
    at = NOW - dt.timedelta(days=3)
    cursor.write_text(json.dumps(dict(json.loads(cursor.read_bytes()), unresolved={"12": at.isoformat()})))
    monkeypatch.setattr(pl, "_merge_get", lambda cfg, path: {} if path.endswith("/12") else [])
    _, behind = pl.observe_merges(cfg, NOW + dt.timedelta(minutes=1))
    assert behind == {"example/project#12": (at.timestamp(), at.timestamp())}


def test_forgejo_full_inventory_with_overlapping_and_repeated_pages():
    cfg = replace(FJ, repos=FJ.repos[:1])
    get, _, detail = forgejo_api()
    pages = [range(1, 26), range(1, 26), range(24, 48), []]

    def inventory(cfg, path):
        if "/pulls?" in path:
            page = int(path.split("page=")[1])
            return [{"number": n, "updated": page} for n in pages[page - 1]]
        if path.split("/")[-1].isdigit():
            return dict(detail, number=int(path.split("/")[-1]))
        return get(cfg, path)

    batches = [pl.forgejo_prs(cfg, inventory, tick=i) for i in range(2)]
    assert [len(batch) for batch in batches] == [30, 17]
    assert [p["number"] for batch in batches for p in batch] == list(range(1, 48))


def test_forgejo_repeated_verdict_rows_and_unfinished_review_pages(capsys):
    comment = {"id": 42, "user": {"login": "crew"}, "body": f"REQUEST CHANGES at head {H1}",
               "created_at": "2026-01-01T00:00:00Z"}
    get, calls, _ = forgejo_api(comments=[comment, comment])

    def repeated(cfg, path):
        if "/infra/pulls/7/reviews?" in path:
            return [{"id": 1}]
        return get(cfg, path)

    pr, = pl.forgejo_prs(FJ, repeated)
    assert pr["repo"] == "owner/config"
    assert pl.head_verdicts(FJ, pr) == ["changes"]
    assert len([path for path in calls if "/comments" in path]) == 1
    assert "owner/infra#7: Forgejo pagination bound" in capsys.readouterr().err


def test_forgejo_status_rows_repeated_between_pages_skip_only_that_pr(capsys):
    # Rows moved between two reads: page 2 repeats one, so another was never seen.
    get, calls, _ = forgejo_api()
    rows = [{"id": i, "context": f"check-{i}", "status": "success"} for i in range(1, 61)]
    shift = [1]

    def read(cfg, path):
        if "/statuses/" not in path:
            return get(cfg, path)
        assert "sort=highestindex" in path
        page = int(path.rsplit("page=", 1)[1])
        start = (page - 1) * 50 - (shift[0] if page == 2 and "owner/infra" in path else 0)
        return rows[start:page * 50]

    assert [p["repo"] for p in pl.forgejo_prs(FJ, read)] == ["owner/config"]
    assert "owner/infra#7: Forgejo list repeated a row between pages" in capsys.readouterr().err
    shift[0] = 0
    prs = pl.forgejo_prs(FJ, read)
    assert [len(p["checks"]) for p in prs] == [60, 60]


def test_forgejo_conflicting_comment_id_cannot_authorize_merge():
    comment = {"id": 42, "user": {"login": "crew"}, "body": f"REQUEST CHANGES at head {H1}",
               "created_at": "2026-01-01T00:00:00Z"}
    assert fj_jobs(comments=[comment, dict(comment, body=f"APPROVE at head {H1}")],
                   statuses=[{"id": 1, "context": "ci", "status": "success"}]) == []


@pytest.fixture(params=["eph-task-test-12", "raptor-3f9a1c"])
def publication(tmp_path, request):
    cfg = pl.load_config(_write(tmp_path, f"""repos: [example/project]
item_prefixes: [demo]
trusted_logins: [dev]
unbound_triage: true
publication_dir: {tmp_path}
"""))
    name = request.param
    branch = f"wt/{name}"
    binding = dict(repo=cfg.repos[0], pr=12, head=H1, branch=branch)
    row = dict(name=name, job="task", forge="github", repo=cfg.repos[0], pr=12, item="demo-ab",
               state="done", publication_binding=binding, publication=dict(binding, verified=True, final=True),
               end_publication=dict(state="published", pr=12, head=H1, final=True))
    path = tmp_path / f"{name}.json"
    path.write_text(json.dumps(row))
    path.chmod(0o600)
    opened = pr(repo=cfg.repos[0], number=12, author="dev", author_association="NONE",
                head_ref=branch, title="Fix", cross_repository=False,
                updated_at=(NOW - dt.timedelta(days=3)).isoformat())
    event = merged_event()
    event["pull_request"].update(title="Fix", body="")
    event["pull_request"]["head"]["ref"] = branch
    return cfg, opened, event, path


def assert_unmatched(cfg, event, reason=None):
    with pytest.raises(pl.UnmatchedMerge, match=reason):
        list(pl.merge_targets(cfg, event))


def test_publication_private_binding(publication, monkeypatch):
    cfg, opened, event, path = publication
    inventory = opened.copy()
    del inventory["head"]
    calls = []
    read = pl._publication

    def counted(*args):
        calls.append(args)
        return read(*args)

    monkeypatch.setattr(pl, "_publication", counted)
    action, = pl.records(cfg, [opened], NOW, inventory=[inventory])
    assert len(calls) == 1
    assert action["action"]["item"] == "demo-ab"
    assert action["action"]["job"] == "review"
    assert action["event_id"] == pl.event_id(cfg.repos[0], 12, H1, "review")
    target, = pl.merge_targets(cfg, event)
    assert target[:2] == ("demo-ab", pl.event_id(cfg.repos[0], 12, H1, "github:merged:demo-ab"))
    assert list(pl.merge_targets(cfg, event)) == [target]
    assert pl.seed_item(cfg, dict(opened, title="Fix demo-xy")) == "demo-xy"
    event["pull_request"]["title"] = "Fix demo-xy"
    assert_unmatched(cfg, event, "only the title")
    event["pull_request"]["body"] = "Closes demo-cd"
    assert [t[0] for t in pl.merge_targets(cfg, event)] == ["demo-cd"]
    event["pull_request"]["labels"] = [{"name": "hold"}]
    assert not list(pl.merge_targets(cfg, event))


@pytest.mark.parametrize("field,value", [
    ("name", "other"), ("job", "review"), ("state", "live"), ("forge", "forgejo"),
    ("item", "demo-ab demo-cd"), ("item", "other-ab"), ("pr", 13), ("repo", "other/project"),
    ("publication_refusal", "refused"), ("publication.verified", 1), ("publication.final", False),
    ("publication.head", H2), ("publication.branch", "wt/other"), ("publication.repo", "other/project"),
    ("publication.pr", 13), ("publication_binding.head", H2), ("end_publication.state", "unpublished"),
    ("end_publication.pr", 13), ("end_publication.head", H2), ("publication", None),
])
def test_publication_mismatch_preserves_triage(publication, field, value):
    cfg, opened, event, path = publication
    row = json.loads(path.read_text())
    parent, _, key = field.rpartition(".")
    (row[parent] if parent else row)[key] = value
    path.write_text(json.dumps(row))
    task, due = pl.records(cfg, [opened], NOW)
    assert task["action"]["reason"] == "unbound-triage" and task["action"]["item"] is None
    assert due["evidence"] == "unbound-triage-due"
    assert_unmatched(cfg, event)


def test_publication_trust_and_unavailable_evidence(publication):
    cfg, opened, event, path = publication
    for change in (dict(cross_repository=True), dict(cross_repository=None), dict(author="stranger"),
                   dict(head=H2), dict(head_ref_oid=None), dict(head_ref="wt/../other"), dict(number=13)):
        assert pl.seed_item(cfg, dict(opened, **change)) is None
    assert pl.seed_item(replace(cfg, publication_dir=None), opened) is None
    event["pull_request"]["head"]["repo"] = {"full_name": "fork/project"}
    assert not list(pl.merge_targets(cfg, event))
    data = path.read_text()
    for invalid in ('{"item":"demo-cd",' + data[1:], data[:-1], data + " " * 1048576):
        path.write_text(invalid)
        assert pl.seed_item(cfg, opened) is None
    path.unlink()
    assert pl.seed_item(cfg, opened) is None
    other = path.with_suffix(".other")
    other.write_text(data)
    path.symlink_to(other)
    assert pl.seed_item(cfg, opened) is None


def test_publication_merge_delivery_once(publication, monkeypatch, tmp_path):
    cfg, _, event, _ = publication
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    calls = []

    def tracker(cfg, cmd, *args):
        calls.append((cmd, args))
        return merge_reads(merge_row("demo-ab")).get(cmd)

    monkeypatch.setattr(pl, "tracker", tracker)
    for i in range(2):
        (inbox / f"{i}.json").write_text(json.dumps(event))
        pl.drain_merges(replace(cfg, merge_inbox=str(inbox)))
    assert [cmd for cmd, _ in calls] == ["show", "list", "search", "close"]
    assert calls[-1][1][0] == "demo-ab"
    assert not list(inbox.glob("*.json"))


@pytest.fixture
def sidecar(publication, monkeypatch, tmp_path):
    monkeypatch.setenv("HOME", str(tmp_path))
    cfg, opened, event, legacy = publication
    path = legacy.with_suffix(".binding-v1.json")
    row = dict(version=1, forge="github", repo="example/project", pr=12, branch=opened["head_ref"],
               head=H1, owner_job=legacy.stem, publisher_job="eph-task-next-13",
               items=["demo-ab", "demo-cd.2"], verified=True, final=True)
    path.write_text(json.dumps(row))
    path.chmod(0o600)
    return cfg, opened, event, path, row


@pytest.mark.parametrize("name,job", [
    ("raptor-3f9a1c", True), ("rex-000000", True), ("eph-task-raptor", True), ("eph-task-raptor-190", True),
    ("eph-task-16c32a", True), ("eph-review-raptor-1", False), ("raptor-190", False), ("raptor-3f9a1", False),
    ("raptor-3F9A1C", False), ("wolf-3f9a1c", False), ("team-facade", False), ("raptor-3f9a1c\n", False)])
def test_job_name_shapes(name, job):
    assert bool(pl._JOB.fullmatch(name)) is job
    assert bool(pl._JOB_BRANCH.fullmatch(f"wt/{name}")) is job


def test_a_plain_publisher_is_accepted(sidecar):
    cfg, opened, _, path, row = sidecar
    path.write_text(json.dumps(dict(row, publisher_job="rex-000000")))
    assert pl.seed_item(cfg, opened) == "demo-ab"


@pytest.mark.parametrize("repair_item", ["demo-ab", "demo-zz"])
def test_publication_successor(sidecar, repair_item):
    cfg, opened, event, path, row = sidecar
    (path.parent / f"{row['publisher_job']}.json").write_text(json.dumps(dict(item=repair_item)))
    path.write_text(json.dumps(dict(row, head=H2, items=["demo-ab"])))
    assert pl.seed_item(cfg, opened) is None
    opened.update(head=H2, head_ref_oid=H2)
    event["pull_request"]["head"]["sha"] = H2
    assert pl.seed_item(cfg, opened) == "demo-ab"
    assert [t[0] for t in pl.merge_targets(cfg, event)] == ["demo-ab"]


@pytest.mark.parametrize("change", [
    dict(version=True), dict(version=2), dict(extra=None), dict(forge="forgejo"), dict(repo="other/project"),
    dict(pr=12.0), dict(pr=13), dict(head=H1.upper()), dict(branch="wt/eph-task-next-13"),
    dict(owner_job="eph-task-next-13"), dict(publisher_job="../bad"), dict(publisher_job=None),
    dict(verified=1), dict(final=False), dict(items=[]), dict(items="demo-ab"), dict(items=["demo-ab", []]),
    dict(items=["demo-ab", "demo-ab"]), dict(items=["other-ab"]), dict(items=[f"demo-a{i}" for i in range(6)]),
])
def test_publication_invalid_sidecar_blocks_legacy(sidecar, change):
    cfg, opened, event, path, row = sidecar
    path.write_text(json.dumps(dict(row, **change)))
    assert pl.seed_item(cfg, opened) is None
    assert_unmatched(cfg, event, "publication record")


def test_publication_unsafe_sidecar(sidecar, monkeypatch):
    cfg, opened, _, path, row = sidecar
    data = json.dumps(row)
    for invalid in ('{"version":1,' + data[1:], data[:-1], data + " " * 1048576, "[]"):
        path.write_text(invalid)
        assert pl.seed_item(cfg, opened) is None
    path.write_text(data)
    path.chmod(0o640)
    assert pl.seed_item(cfg, opened) is None
    path.chmod(0o600)
    path.parent.chmod(0o750)
    assert pl.seed_item(cfg, opened) is None
    path.parent.chmod(0o700)
    with monkeypatch.context() as patch:
        patch.setattr(pl.os, "geteuid", lambda: -1)
        assert pl.seed_item(cfg, opened) is None
    other = path.rename(path.with_suffix(".other"))
    path.symlink_to(other)
    assert pl.seed_item(cfg, opened) is None
    path.unlink()
    path.mkdir()
    assert pl.seed_item(cfg, opened) is None


def test_publication_sidecar_precedence(sidecar):
    cfg, opened, event, path, row = sidecar
    assert pl.seed_item(cfg, opened) == row["items"][0]
    assert pl.seed_item(cfg, dict(opened, body="demo-xy")) == "demo-xy"
    assert pl.seed_item(cfg, dict(opened, cross_repository=True)) is None
    assert pl.seed_item(cfg, dict(opened, author="stranger")) is None
    assert_unmatched(replace(cfg, forge="forgejo"), event, "no publication records")
    pr_data = event["pull_request"]
    pr_data["title_has_item"] = True
    assert_unmatched(cfg, event, "only the title")
    pr_data["body"] = "Closes demo-xy"
    assert [t[0] for t in pl.merge_targets(cfg, event)] == ["demo-xy"]
    pr_data.update(body="", title_has_item=False, labels=[{"name": "hold"}])
    assert not list(pl.merge_targets(cfg, event))


def test_publication_sidecar_replay(sidecar, monkeypatch, tmp_path):
    cfg, _, event, path, row = sidecar
    path.write_text(json.dumps(dict(row, publisher_job=row["owner_job"])))
    assert [t[0] for t in pl.merge_targets(cfg, event)] == row["items"]
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    calls = []

    def tracker(cfg, cmd, *args):
        calls.append((cmd, args))
        item = next(args[0] for op, args in reversed(calls) if op == "show")
        return merge_reads(merge_row(item, description="Acceptance: receipt" if item == "demo-cd.2" else None)).get(cmd)

    monkeypatch.setattr(pl, "tracker", tracker)
    for i in range(2):
        (inbox / f"{i}.json").write_text(json.dumps(event))
        pl.drain_merges(replace(cfg, merge_inbox=str(inbox)))
    assert [cmd for cmd, _ in calls] == ["show", "list", "search", "close", "show", "list", "search", "comments"]
    assert calls[3][1][0] == "demo-ab"
    assert calls[-1][1][:2] == ("add", "demo-cd.2")
    assert not list(inbox.glob("*.json"))


def test_publication_sidecar_without_legacy(sidecar):
    cfg, opened, event, path, row = sidecar
    (path.parent / f"{row['owner_job']}.json").unlink()
    items = [f"demo-a{i}" for i in range(5)]
    path.write_text(json.dumps(dict(row, items=items)))
    assert pl.seed_item(cfg, opened) == items[0]
    assert [t[0] for t in pl.merge_targets(cfg, event)] == items
    alias = path.parent / "alias"
    alias.symlink_to(path.parent, target_is_directory=True)
    assert pl.seed_item(replace(cfg, publication_dir=str(alias)), opened) is None


class Tracker:
    """Items by ID. A failure is raised once per listed (command, item)."""

    def __init__(self, *rows, failures=()):
        self.rows = {row["id"]: row for row in rows}
        self.failures = dict(failures)
        self.calls, self.writes = [], []
        self.records, self.searches = [], []
        self.versions = {item: [dict(row)] for item, row in self.rows.items()}

    def edit(self, item, at, **changes):
        """A write other than a comment. Like sd, it adds one revision and moves updated_at."""
        row = self.rows[item]
        row.update(changes, revision=row["revision"] + 1, updated_at=at.isoformat())
        self.versions[item].append(dict(row))

    def __call__(self, cfg, cmd, *args):
        if "--notes-contains" in args:
            self.searches.append((cmd, *args))
            if isinstance(self.records, Exception):
                raise self.records
            return dict(issues=self.records, total=len(self.records), limit=20, offset=0, has_more=False)
        item = args[1] if cmd in ("list", "comments") else args[0]
        self.calls.append((cmd, item))
        failure = self.failures.pop((cmd, item), None)
        if failure:
            raise failure
        if item not in self.rows:
            raise pl.TrackerNotFound("not in the tracker")
        row = self.rows[item]
        if cmd == "close":
            self.writes.append((cmd, item))
            row["status"] = "closed"
        elif cmd == "comments":
            self.writes.append((cmd, item, args[2]))
            row["comments"] = row["comments"] + [dict(text=args[2])]
            row["comments_total"] += 1
        elif cmd == "history":
            return dict(id=item, versions=self.versions[item])
        else:
            return merge_reads(row)[cmd]


@pytest.fixture(params=["github", "forgejo"])
def merge_drain(tmp_path, monkeypatch, request):
    cfg = pl.Config(("example/project",), forge=request.param, item_prefixes=("demo",),
                    trusted_logins={"dev"}, merge_inbox=str(tmp_path), graph="https://tracker.example/demo",
                    merge_metrics=str(tmp_path / "merges.prom"))
    delivery = tmp_path / "merge.json"

    def drain(tracker, body="", passes=1, number=12, path=delivery, merged_at=NOW.isoformat()):
        event = merged_event()
        event["pull_request"].update(body=body, number=number, merged_at=merged_at)
        event["pull_request"]["head"]["ref"] = "fix/demo-aa"
        path.write_text(json.dumps(event))
        monkeypatch.setattr(pl, "tracker", tracker)
        for _ in range(passes):
            pl.drain_merges(cfg)
        return list(pl.merge_targets(cfg, event))

    return cfg, delivery, drain


def metric(cfg, name):
    row, = [line for line in pl.Path(cfg.merge_metrics).read_text().splitlines()
            if line.startswith(f"chaski_merge_{name}{{")]
    assert f'forge="{cfg.forge}",graph="{cfg.graph}"' in row
    return float(row.split()[-1])


def after(minutes):
    return NOW + dt.timedelta(minutes=minutes)


def reopen(tracker):
    tracker.edit("demo-aa", after(2), status="closed")
    tracker.edit("demo-aa", after(3), status="open")


REOPENED = "it was reopened after the merge"


@pytest.mark.parametrize("change, why", [
    (lambda t: None, None),
    (lambda t: t(CFG, "comments", "add", "demo-aa", "Waiting for merge"), None),
    (lambda t: t.edit("demo-aa", after(2), status="in_review", assignee="dev", labels=["bug"]), None),
    (lambda t: (t.edit("demo-aa", after(2), notes="typo"), t.edit("demo-aa", after(3), notes=None)), None),
    (reopen, REOPENED),
    (lambda t: (reopen(t), t.edit("demo-aa", after(4), status="in_progress")), REOPENED),
    (lambda t: t.edit("demo-aa", NOW, title="Also do this"), "its title changed after the merge"),
    *((lambda t, key=key: t.edit("demo-aa", after(2), **{key: "Also do this"}), f"its {name} changed after the merge")
      for key, name in (("description", "description"), ("design", "design"), ("notes", "notes"),
                        ("acceptance_criteria", "acceptance criteria"))),
])
@pytest.mark.parametrize("failed", ["show", "list", "search"])
def test_late_pass_respects_changes_after_the_merge(merge_drain, change, why, failed):
    """The board could not be read at the merge. A later pass must not undo what happened since."""
    cfg, delivery, drain = merge_drain
    tracker = Tracker(merge_row("demo-aa"), failures={("show", "demo-aa"): pl.TrackerReadError("unread")})
    if failed != "show":
        tracker.failures = {(failed, "demo-aa"): pl.TrackerReadError("unread")}
    (_, _, evidence), = drain(tracker)
    assert delivery.exists() and not tracker.writes
    change(tracker)
    tracker.writes.clear()
    pl.drain_merges(cfg)
    assert not delivery.exists() and metric(cfg, "unresolved") == 0
    assert tracker.writes == [("comments", "demo-aa", f"{evidence}. Left open because {why}.") if why
                              else ("close", "demo-aa")]


def test_reopened_before_the_merge_closes(merge_drain):
    _, delivery, drain = merge_drain
    tracker = Tracker(merge_row("demo-aa"))
    tracker.edit("demo-aa", after(-9), status="closed")
    tracker.edit("demo-aa", after(-8), status="open", description="More work")
    tracker.edit("demo-aa", after(1), assignee="dev")
    drain(tracker)
    assert tracker.writes == [("close", "demo-aa")] and not delivery.exists()


def test_closed_before_and_reopened_after_the_merge_stays_open(merge_drain):
    _, _, drain = merge_drain
    tracker = Tracker(merge_row("demo-aa", status="closed"))
    tracker.edit("demo-aa", after(3), status="open")
    drain(tracker)
    (cmd, _, text), = tracker.writes
    assert cmd == "comments" and text.endswith(f"Left open because {REOPENED}.")


def test_item_without_a_version_before_the_merge_stays_open(merge_drain):
    _, delivery, drain = merge_drain
    tracker = Tracker(merge_row("demo-aa", updated_at=after(1).isoformat()))
    drain(tracker)
    (cmd, _, text), = tracker.writes
    assert cmd == "comments"
    assert text.endswith("Left open because the tracker has no version of it from before the merge.")
    assert not delivery.exists()


def test_history_is_read_only_for_an_item_changed_since_the_merge(merge_drain):
    _, _, drain = merge_drain
    tracker = Tracker(merge_row("demo-aa"), merge_row("demo-bb"), merge_row("demo-cc", issue_type="epic"))
    for item in ("demo-bb", "demo-cc"):
        tracker.edit(item, after(1), assignee="dev")
    drain(tracker, body="demo-bb demo-cc")
    assert [call for call in tracker.calls if call[0] == "history"] == [("history", "demo-bb")]
    assert [write[:2] for write in tracker.writes] == [
        ("close", "demo-aa"), ("comments", "demo-cc"), ("close", "demo-bb")]


@pytest.mark.parametrize("damage", [
    lambda v: v.pop(), lambda v: v.pop(1), lambda v: v.clear(), lambda v: v[1].pop("status"),
    lambda v: v[1].update(status="unheard-of"), lambda v: v[0].pop("notes"), lambda v: v[1].update(id="demo-zz"),
    lambda v: v[1].update(updated_at=None), lambda v: v[1].update(revision="2"), pl.TrackerReadError("refused"),
    pl.subprocess.TimeoutExpired("sd", 1),
])
def test_unproven_history_never_closes(merge_drain, capsys, damage):
    cfg, delivery, drain = merge_drain
    tracker = Tracker(merge_row("demo-aa"), merge_row("demo-bb"))
    for minute in (1, 2):
        tracker.edit("demo-aa", after(minute), assignee=f"dev{minute}")
    intact = [dict(version) for version in tracker.versions["demo-aa"]]
    if isinstance(damage, Exception):
        tracker.failures["history", "demo-aa"] = damage
    else:
        damage(tracker.versions["demo-aa"])
    drain(tracker, body="demo-bb")
    assert tracker.writes == [("close", "demo-bb")]  # Only the item in doubt waits.
    assert delivery.exists() and metric(cfg, "unresolved") == 1
    assert "unresolved merge example/project#12 demo-aa: " in capsys.readouterr().err
    tracker.versions["demo-aa"] = intact
    pl.drain_merges(cfg)
    assert tracker.writes[1:] == [("close", "demo-aa")] and not delivery.exists()


class SlowHistory(Tracker):
    """History reads that take `cost` seconds of a made-up clock and stop at the read deadline."""

    def __init__(self, monkeypatch, *slow, plain=(), cost=10**6):
        super().__init__(*map(merge_row, (*slow, *plain)))
        self.clock, self.cost = 0, dict.fromkeys(slow, cost)
        monkeypatch.setattr(pl.time, "monotonic", lambda: self.clock)
        for item in slow:
            self.edit(item, after(1), labels=["bug"])

    def __call__(self, cfg, cmd, *args):
        left = cfg.read_deadline - self.clock
        if cmd in pl._TRACKER_READS and left <= 0:
            raise pl.TrackerReadError("no read time left in this pass")
        if cmd == "history":
            self.clock += min(left, self.cost[args[0]])
            if self.cost[args[0]] > left:
                self.calls.append((cmd, args[0]))
                raise pl.subprocess.TimeoutExpired("sd", left)
        return super().__call__(cfg, cmd, *args)

    def histories(self):
        return [item for cmd, item in self.calls if cmd == "history"]


@pytest.mark.parametrize("slow", [["demo-aa"], ["demo-aa", "demo-bb"]])
def test_slow_histories_leave_untouched_items_their_time(merge_drain, monkeypatch, capsys, slow):
    cfg, delivery, drain = merge_drain
    tracker = SlowHistory(monkeypatch, *slow, plain=["demo-cc"])
    drain(tracker, body=" ".join([*slow, "demo-cc"]))
    assert tracker.writes == [("close", "demo-cc")]
    for _ in range(9):
        pl.drain_merges(cfg)
    assert tracker.writes == [("close", "demo-cc")] and delivery.exists()
    assert metric(cfg, "unresolved") == 1
    assert tracker.histories() == (slow * 10)[:10]  # One per pass, in turn.
    assert "demo-aa: TimeoutExpired: tracker did not answer in time" in capsys.readouterr().err


def test_slow_history_leaves_other_merges_their_time(merge_drain, monkeypatch):
    """The delivery with the slow item comes first, also in a pass with a new merge."""
    cfg, delivery, drain = merge_drain
    tracker = SlowHistory(monkeypatch, "demo-aa", plain=["demo-cc", "demo-dd"])
    later = delivery.with_name("z.json")
    drain(tracker, passes=0)
    event = json.loads(delivery.read_text())
    event["pull_request"]["number"] = 13
    for item in ("demo-cc", "demo-dd"):
        event["pull_request"]["head"]["ref"] = f"fix/{item}"
        later.write_text(json.dumps(event))
        digest = pl.hashlib.sha256(delivery.read_bytes()).digest()
        pl.drain_merges(cfg, fresh={delivery: digest})
        assert tracker.writes[-1] == ("close", item) and not later.exists()
    assert delivery.exists() and len(tracker.writes) == 2


@pytest.mark.parametrize("readable", ["demo-aa", "demo-bb"])
def test_slow_history_that_becomes_readable_closes(merge_drain, monkeypatch, readable):
    """It needs most of a pass, and the other one never answers."""
    cfg, delivery, drain = merge_drain
    tracker = SlowHistory(monkeypatch, "demo-aa", "demo-bb")
    drain(tracker, body="demo-bb", passes=3)
    assert not tracker.writes
    tracker.cost[readable] = cfg.merge_budget_s - 1
    for _ in range(2):
        pl.drain_merges(cfg)
    assert tracker.writes == [("close", readable)] and delivery.exists()
    other, = {"demo-aa", "demo-bb"} - {readable}
    tracker.cost[other] = 1
    pl.drain_merges(cfg)
    assert tracker.writes[1:] == [("close", other)] and not delivery.exists()
    assert metric(cfg, "unresolved") == 0
    assert not list((delivery.parent / "receipts").glob("*.history"))


def test_partly_slow_history_cannot_keep_the_first_turn(merge_drain, monkeypatch):
    """A read that ends before the pass does leaves the next one too little, but only every other pass."""
    cfg, delivery, drain = merge_drain
    tracker = SlowHistory(monkeypatch, "demo-aa", "demo-bb", cost=20)
    tracker.versions["demo-aa"].clear()
    drain(tracker, body="demo-bb", passes=2)
    assert tracker.histories()[:3] == ["demo-aa", "demo-bb", "demo-bb"]
    assert tracker.writes == [("close", "demo-bb")] and delivery.exists()


def test_reopened_while_its_history_waited_stays_open(merge_drain, monkeypatch):
    cfg, delivery, drain = merge_drain
    tracker = SlowHistory(monkeypatch, "demo-aa")
    drain(tracker)
    reopen(tracker)
    tracker.cost["demo-aa"] = 1
    pl.drain_merges(cfg)
    (cmd, _, text), = tracker.writes
    assert cmd == "comments" and text.endswith(f"Left open because {REOPENED}.") and not delivery.exists()


def test_same_merge_delivered_twice_reads_a_history_once_per_pass(merge_drain):
    cfg, delivery, drain = merge_drain
    tracker = Tracker(merge_row("demo-aa"))
    tracker.edit("demo-aa", after(1), labels=["bug"])
    tracker.failures["history", "demo-aa"] = pl.TrackerReadError("refused")
    drain(tracker, passes=0)
    twin = delivery.with_name("twin.json")
    twin.write_bytes(delivery.read_bytes())
    pl.drain_merges(cfg)
    assert not tracker.writes and delivery.exists() and twin.exists()
    pl.drain_merges(cfg)
    assert tracker.writes == [("close", "demo-aa")] and not delivery.exists() and not twin.exists()
    assert len([call for call in tracker.calls if call[0] == "history"]) == 2


def test_unknown_merge_time_never_closes(merge_drain):
    _, delivery, drain = merge_drain
    tracker = Tracker(merge_row("demo-aa"))
    drain(tracker, merged_at=None)
    assert not tracker.writes and delivery.exists()


def test_tracker_history_envelope(monkeypatch):
    doc = dict(schema="tracker-result/v1", ok=True, graph=CFG.graph, operation="history", tasks=[], exit_code=0,
               error=None, phase="READ", mutation_outcome="NOT_APPLICABLE", data=dict(id="demo-aa", versions=[]))
    code = 0

    def run(cmd, **kwargs):
        assert cmd[-3:] == ["history", "demo-aa", "--result-json"]
        return pl.subprocess.CompletedProcess(cmd, code, json.dumps(doc).encode(), b"")

    monkeypatch.setattr(pl.subprocess, "run", run)
    assert pl.tracker(CFG, "history", "demo-aa") == doc["data"]
    doc["truncated"] = True
    with pytest.raises(RuntimeError, match="unverified tracker result"):
        pl.tracker(CFG, "history", "demo-aa")
    code = 3
    with pytest.raises(pl.TrackerReadError, match="tracker history failed"):
        pl.tracker(CFG, "history", "demo-aa")
    with pytest.raises(pl.TrackerReadError, match="no read time left"):
        pl.tracker(replace(CFG, read_deadline=0), "history", "demo-aa")


@pytest.mark.parametrize("changes", [
    dict(issue_type="ask", labels_complete=False),
    dict(labels=["private"]),
    dict(labels=["private"], status="blocked"),
    dict(labels=["private"], issue_type="epic"),
])
def test_merge_leaves_protected_items_untouched(merge_drain, tmp_path, monkeypatch, capsys, changes):
    cfg, delivery, _ = merge_drain
    loaded = pl.load_config(_write(tmp_path, "repos: [example/project]\nno_touch_labels: [private]\n"))
    assert not cfg.no_touch_labels
    if changes.get("labels"):
        cfg = replace(cfg, no_touch_labels=loaded.no_touch_labels, keep_open_labels=loaded.no_touch_labels)
    tracker = Tracker(merge_row("demo-aa", **changes), merge_row("demo-bb"))
    monkeypatch.setattr(pl, "tracker", tracker)
    event = merged_event()
    event["pull_request"].update(title="Update", body="demo-bb")
    event["pull_request"]["head"]["ref"] = "fix/demo-aa"
    for expected in (1, 0):
        delivery.write_text(json.dumps(event))
        pl.drain_merges(cfg)
        assert not delivery.exists()
        assert tracker.writes == [("close", "demo-bb")]
        assert tracker.calls.count(("show", "demo-aa")) == 1
        assert metric(cfg, "protected") == expected
        assert metric(cfg, "unresolved") == 0
        assert capsys.readouterr().err.count("left protected merge target untouched") == expected


@pytest.mark.parametrize("kind", [None, "", " ", 7])
def test_merge_never_writes_to_an_item_without_a_readable_type(merge_drain, capsys, kind):
    # It could be a question that waits for a person. A blocked one would get a comment.
    cfg, delivery, drain = merge_drain
    tracker = Tracker(merge_row("demo-aa", issue_type=kind, status="blocked"))
    target, = drain(tracker, passes=2)
    assert not tracker.writes and delivery.exists()
    assert metric(cfg, "unresolved") == 1 and "invalid target type" in capsys.readouterr().err
    assert not list((delivery.parent / "receipts").glob(target[1] + "*"))
    tracker.rows["demo-aa"].update(issue_type="ask", status="open")
    drain(tracker)
    assert not tracker.writes and not delivery.exists() and metric(cfg, "protected") == 1



@pytest.fixture(params=["sidecar", "legacy"])
def late_merge(sidecar, monkeypatch, tmp_path, request):
    """A job branch merged at H2 after its job published H1, seen by the tick's own scan."""
    cfg, _, event, path, row = sidecar
    if request.param == "legacy":
        path.unlink()
        path = path.with_name(f"{row['owner_job']}.json")
    else:
        path.write_text(json.dumps(dict(row, items=["demo-ab"])))
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    cfg = replace(cfg, merge_inbox=str(inbox), merge_metrics=str(tmp_path / "merges.prom"),
                  graph="https://tracker.example/demo", keep_open_labels=frozenset({"later"}))
    start = dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=1)
    pl.observe_merges(cfg, start)
    merged = event["pull_request"]
    at = (start + dt.timedelta(seconds=5)).isoformat()
    merged["head"]["sha"] = H2
    merged.update(merged_at=at, updated_at=at)
    compares = []

    def read(config, api):
        if api.endswith("/12"):
            return merged
        if "/compare/" in api:
            compares.append(api)
            if isinstance(state.compare, Exception):
                raise state.compare
            return state.compare
        return [merged] if api.endswith("page=1") else []

    def tick():
        now = dt.datetime.now(dt.timezone.utc)
        fresh, behind = pl.observe_merges(cfg, now)
        pl.drain_merges(cfg, fresh=fresh, behind=behind)
        return len(list(inbox.glob("*.json")))

    monkeypatch.setattr(pl, "_merge_get", read)
    tracker = Tracker(merge_row("demo-ab"))
    monkeypatch.setattr(pl, "tracker", tracker)
    state = SimpleNamespace(cfg=cfg, path=path, tick=tick, tracker=tracker, compares=compares, merged=merged,
                            compare=dict(status="ahead", merge_base_commit=dict(sha=H1)))
    return state


@pytest.mark.parametrize("labels, write", [([], "close"), (["later"], "comments")])
def test_a_later_commit_still_finishes_the_item(late_merge, labels, write):
    m = late_merge
    m.tracker.rows["demo-ab"]["labels"] = labels
    assert m.tick() == 0
    assert [w[:2] for w in m.tracker.writes] == [(write, "demo-ab")]
    assert m.compares == [f"repos/example/project/compare/{H1}...{H2}?per_page=1"]
    assert metric(m.cfg, "unresolved") == 0


def test_a_rewritten_branch_stays_unresolved(late_merge, capsys):
    m = late_merge
    m.compare = dict(status="diverged", merge_base_commit=dict(sha="c" * 40))
    for _ in range(2):
        assert m.tick() == 1
        err = capsys.readouterr().err
        assert "unresolved merge example/project#12: UnmatchedMerge: the merged head does not contain" in err
        assert metric(m.cfg, "unresolved") == 1
        assert metric(m.cfg, "oldest_unresolved_age_seconds") > 3000
    assert not m.tracker.calls
    # The controller's record of the rewritten head settles it.
    m.path.write_text(m.path.read_text().replace(H1, H2))
    assert m.tick() == 0
    assert m.tracker.writes == [("close", "demo-ab")]
    assert len(m.compares) == 2


@pytest.mark.parametrize("broken", [
    RuntimeError("GitHub merge read failed"), pl.subprocess.TimeoutExpired(["gh"], 1), {}, [],
    dict(status="unknown", merge_base_commit=dict(sha=H1)), dict(status="ahead", merge_base_commit=None),
])
def test_an_unreadable_comparison_is_tried_again(late_merge, capsys, broken):
    m = late_merge
    good, m.compare = m.compare, broken
    assert m.tick() == 1
    assert "UnmatchedMerge: cannot compare the merged head" in capsys.readouterr().err
    assert metric(m.cfg, "unresolved") == 1 and not m.tracker.calls
    m.compare = good
    assert m.tick() == 0
    assert m.tracker.writes == [("close", "demo-ab")]


def test_the_ahead_claim_needs_the_published_head_as_base(late_merge):
    late_merge.compare = dict(status="ahead", merge_base_commit=dict(sha="c" * 40))
    assert late_merge.tick() == 1
    assert not late_merge.tracker.calls


def test_a_job_merge_waits_for_its_record(late_merge, capsys):
    m = late_merge
    record = m.path.read_text()
    legacy = m.path.name.endswith(".binding-v1.json") and m.path.with_name(
        m.path.name.replace(".binding-v1", ""))
    if legacy:
        legacy.unlink()
    m.path.unlink()
    assert m.tick() == 1
    assert "UnmatchedMerge: the job has no publication record here or on the board (" in capsys.readouterr().err
    assert len(m.tracker.searches) == 1
    m.path.write_text(json.dumps(dict(json.loads(record), publication_refusal="no")))
    m.path.chmod(0o600)
    assert m.tick() == 1
    assert "UnmatchedMerge: the publication" in capsys.readouterr().err
    m.path.write_text(record)
    assert not m.tracker.calls
    assert m.tick() == 0
    assert m.tracker.writes == [("close", "demo-ab")]


KEY = "binding-v1 github:example/project#12;"


def board_record(job, *, id="demo-ab.1", at="2026-12-25T10:00:00Z", key=KEY, line=None, row=(), **fields):
    """The closed item in whose notes a controller of any host keeps the record of its job."""
    record = dict(version=1, forge="github", repo="example/project", pr=12, branch=f"wt/{job}", head=H1,
                  owner_job=job, publisher_job=job, items=["demo-ab"], verified=True, final=True) | fields
    return dict(id=id, title="Any title", status="closed", created_by=record["publisher_job"], created_at=at,
                notes=f"{key}\n{json.dumps(record) if line is None else line}") | dict(row)


@pytest.fixture
def other_host(late_merge):
    """The same merge of a job that another host ran, so this one has no record of it."""
    m = late_merge
    for record in m.path.parent.glob("*.json"):
        record.unlink()
    m.job = "eph-task-4b7e2a"
    m.merged["head"]["ref"] = f"wt/{m.job}"
    m.tracker.records = [board_record(m.job)]

    def delivery():
        path, = pl.Path(m.cfg.merge_inbox).glob("*.json")
        return path

    def later(**ago):
        """Let time pass since the last search. The delivery is all that a restart keeps."""
        event = json.loads(delivery().read_bytes())
        state = event["record_search"]
        state["at"] = (dt.datetime.fromisoformat(state["at"]) - dt.timedelta(**ago)).isoformat()
        delivery().write_text(json.dumps(event))

    m.delivery, m.later = delivery, later
    return m


@pytest.mark.parametrize("head, compares", [(H1, 0), (H2, 1)])
@pytest.mark.parametrize("labels, write", [([], "close"), (["later"], "comments")])
def test_a_record_on_the_board_finishes_the_item(other_host, head, compares, labels, write):
    m = other_host
    m.merged["head"]["sha"] = head
    m.tracker.rows["demo-ab"]["labels"] = labels
    m.tracker.records.append(board_record(m.job, id="demo-ab.3"))  # the same record, delivered twice
    # The search also finds these, but their first line is not the key.
    m.tracker.records += [dict(id="demo-x", notes=f"See {KEY}\n{{}}"), dict(id="demo-y", notes=KEY.upper()),
                          dict(id="demo-z", notes=f"\n{KEY}\n{{}}")]
    assert m.tick() == 0
    assert m.tracker.searches == [("list", "--all", "--notes-contains", KEY, "--limit", "20")]
    assert [w[:2] for w in m.tracker.writes] == [(write, "demo-ab")]
    assert len(m.compares) == compares


def test_a_record_on_the_board_can_name_several_items(other_host):
    m = other_host
    m.tracker.rows["demo-cd"] = merge_row("demo-cd")
    m.tracker.records = [board_record(m.job, items=["demo-ab", "demo-cd"])]
    assert m.tick() == 0
    assert m.tracker.writes == [("close", "demo-ab"), ("close", "demo-cd")]


def test_an_open_child_of_the_recorded_item_keeps_it_open(other_host):
    m = other_host
    m.tracker.rows["demo-ab"]["dependents"] = [dict(id="demo-ab.2", dependency_type="parent-child", status="open")]
    m.tracker.rows["demo-ab"]["dependent_count"] = 1
    assert m.tick() == 0
    (cmd, item, text), = m.tracker.writes
    assert (cmd, item) == ("comments", "demo-ab") and text.endswith("Left open because child demo-ab.2 is open.")


NO_MATCH = "the publication record is not final or does not agree with this pull request"
UNREADABLE = "a record on the board is unreadable"


@pytest.mark.parametrize("change, reason", [
    (dict(final=False), NO_MATCH), (dict(final=1), NO_MATCH), (dict(verified=False), NO_MATCH),
    (dict(repo="other/project"), NO_MATCH), (dict(branch="wt/raptor-3f9a1c"), NO_MATCH), (dict(pr=13), NO_MATCH),
    (dict(owner_job="raptor-3f9a1c"), NO_MATCH), (dict(forge="forgejo"), NO_MATCH), (dict(version=2), NO_MATCH),
    (dict(head="main"), NO_MATCH), (dict(items=[]), NO_MATCH), (dict(items=["other-ab"]), NO_MATCH),
    (dict(extra=1), NO_MATCH), (dict(line="[]"), NO_MATCH), (dict(line="{}"), NO_MATCH),
    (dict(row=dict(created_by="dev")), "a record on the board was not written by its publisher"),
    (dict(row=dict(created_by=None)), "a record on the board was not written by its publisher"),
    (dict(line="{"), UNREADABLE), (dict(line='{"pr": 12, "pr": 12}'), UNREADABLE), (dict(line=""), UNREADABLE),
    (dict(line="[" * 100000), UNREADABLE), (dict(line="{}\nmore"), UNREADABLE), (dict(row=dict(notes=KEY)), UNREADABLE),
    (dict(at="yesterday"), UNREADABLE), (dict(at=None), UNREADABLE),
    (dict(key="binding-v1 github:example/project#123;"), "the job has no publication record here or on the board"),
])
def test_an_unproven_board_record_closes_nothing(other_host, capsys, change, reason):
    m = other_host
    m.tracker.records = [board_record(m.job, **change)]
    assert m.tick() == 1
    assert f"example/project#12: UnmatchedMerge: {reason} (" in capsys.readouterr().err
    assert metric(m.cfg, "unresolved") == 1 and len(m.tracker.searches) == 1
    assert not m.tracker.calls and not m.compares


@pytest.mark.parametrize("change, left", [
    (dict(final=False), 1), (dict(line="{"), 1), (dict(row=dict(created_by="dev")), 1),
    (dict(key="binding-v1 github:example/project#123;", pr=123), 0),
])
def test_one_bad_record_spoils_a_good_one(other_host, change, left):
    """Also when it is the older one. A record of another pull request is not one of them."""
    m = other_host
    m.tracker.records.append(board_record(m.job, id="demo-ab.2", at="2026-12-25T09:00:00Z", **change))
    assert m.tick() == left
    assert m.tracker.writes == ([] if left else [("close", "demo-ab")])


@pytest.mark.parametrize("field", ["final", "verified"])
def test_a_file_that_is_not_final_or_verified_is_refused(sidecar, field):
    cfg, opened, event, path, row = sidecar
    for value in (False, None, 1):
        path.write_text(json.dumps(dict(row, **{field: value})))
        assert pl.seed_item(cfg, opened) is None
        assert_unmatched(cfg, event, NO_MATCH)


def test_records_with_other_items_contradict(other_host, capsys):
    m = other_host
    m.tracker.records.append(board_record(m.job, id="demo-cd.1", at="2026-12-25T11:00:00Z", items=["demo-cd"]))
    assert m.tick() == 1
    assert "UnmatchedMerge: the records on the board name different items (" in capsys.readouterr().err
    assert not m.tracker.calls


REPAIR = dict(id="demo-ab.2", at="2026-12-25T11:00:00+00:00", publisher_job="eph-task-next-13")


@pytest.mark.parametrize("newest_first", [False, True])
def test_a_repair_job_publishes_a_newer_head(other_host, newest_first):
    m = other_host
    m.tracker.records.append(board_record(m.job, head=H2, **REPAIR))
    m.tracker.records.sort(key=lambda row: row["id"], reverse=newest_first)
    assert m.tick() == 0
    assert m.tracker.writes == [("close", "demo-ab")] and not m.compares


@pytest.mark.parametrize("newest_first", [False, True])
def test_an_older_record_that_fits_is_not_picked(other_host, capsys, newest_first):
    m = other_host
    m.merged["head"]["sha"] = H1
    m.tracker.records.append(board_record(m.job, head=H2, **REPAIR))
    m.tracker.records.sort(key=lambda row: row["id"], reverse=newest_first)
    m.compare = dict(status="behind", merge_base_commit=dict(sha=H1))
    assert m.tick() == 1
    assert f"UnmatchedMerge: the merged head does not contain the published head {H2} (" in capsys.readouterr().err
    assert m.compares == [f"repos/example/project/compare/{H2}...{H1}?per_page=1"] and not m.tracker.calls


@pytest.mark.parametrize("head, left", [(H1, 0), (H2, 1)])
def test_two_newest_records_must_name_one_head(other_host, capsys, head, left):
    m = other_host
    m.tracker.records = [board_record(m.job, **REPAIR), board_record(m.job, head=head, **REPAIR | dict(id="demo-c"))]
    assert m.tick() == left
    assert ("the newest records on the board name different heads (" in capsys.readouterr().err) is bool(left)


def test_a_search_is_repeated_after_growing_pauses(other_host, capsys):
    m = other_host
    good, m.tracker.records = m.tracker.records, []
    text = "example/project#12: UnmatchedMerge: the job has no publication record here or on the board ("
    for searches, hours in ((1, 1), (2, 6), (3, 24)):
        for wait in (dict(), dict(hours=hours, minutes=-1)):
            m.later(**wait) if wait else None
            assert m.tick() == 1
            assert len(m.tracker.searches) == searches and metric(m.cfg, "unresolved") == 1
            assert text + "next board search after 20" in capsys.readouterr().err
        m.later(minutes=1)
    m.tick()
    m.later(days=365)
    m.tracker.records = good
    assert m.tick() == 1
    assert len(m.tracker.searches) == 4 and metric(m.cfg, "unresolved") == 1
    assert capsys.readouterr().err.count(text + "no more board searches)") == 2
    # A new delivery of the merge starts again.
    event = json.loads(m.delivery().read_bytes())
    del event["record_search"]
    m.delivery().write_text(json.dumps(event))
    assert m.tick() == 0
    assert m.tracker.writes == [("close", "demo-ab")]


def test_a_record_that_arrives_here_needs_no_search(other_host):
    m = other_host
    m.tracker.records = []
    assert m.tick() == 1
    path = m.path.with_name(f"{m.job}.binding-v1.json")
    path.write_text(board_record(m.job)["notes"].splitlines()[1])
    path.chmod(0o600)
    assert m.tick() == 0
    assert m.tracker.writes == [("close", "demo-ab")] and len(m.tracker.searches) == 1


@pytest.mark.parametrize("answer, reason", [
    (pl.TrackerReadError("tracker list failed"), "TrackerReadError: tracker list failed"),
    (pl.subprocess.TimeoutExpired(["sd", "private"], 1), "TimeoutExpired: tracker did not answer in time"),
    ([dict(id=f"demo-{n}", notes="x") for n in range(20)], "ValueError: incomplete tracker page"),
    ([dict(id="demo-a")], "KeyError: missing field 'notes'"),
])
def test_an_unreadable_board_is_searched_again_later(other_host, capsys, answer, reason):
    m = other_host
    records, m.tracker.records = m.tracker.records, answer
    for _ in range(2):
        assert m.tick() == 1
        assert f"UnmatchedMerge: the board cannot be read: {reason} (next" in capsys.readouterr().err
        assert len(m.tracker.searches) == 1 and not m.tracker.calls
    m.tracker.records = records
    m.later(hours=1)
    assert m.tick() == 0
    assert m.tracker.writes == [("close", "demo-ab")]


@pytest.mark.parametrize("status", ["open", "in_review", None])
def test_only_closed_results_can_authorize_closure(other_host, capsys, status):
    m = other_host
    row, = m.tracker.records
    if status is None:
        del row["status"]
    else:
        row["status"] = status
    assert m.tick() == 1
    assert "result item is not closed" in capsys.readouterr().err
    assert not m.tracker.calls


def test_a_retry_checks_the_newest_publication(other_host):
    m = other_host
    m.merged["head"]["sha"] = H1
    m.tracker.failures[("show", "demo-ab")] = pl.TrackerReadError("tracker show failed")
    assert m.tick() == 1
    m.tracker.records.append(board_record(m.job, head=H2, **REPAIR))
    m.compare = dict(status="behind", merge_base_commit=dict(sha=H1))
    assert m.tick() == 1
    assert len(m.tracker.searches) == 2 and len(m.compares) == 1
    assert not m.tracker.writes
    assert json.loads(m.delivery().read_bytes())["record_search"]["count"] == 1


def test_matched_retries_search_next_pass_then_hourly(other_host):
    m = other_host
    for searches in range(1, 8):
        m.tracker.failures[("show", "demo-ab")] = pl.TrackerReadError("tracker show failed")
        assert m.tick() == 1
        assert len(m.tracker.searches) == searches
        assert set(json.loads(m.delivery().read_bytes())["record_search"]) == {"count", "at", "reason"}
        if searches >= 2:
            m.later(minutes=59)
            assert m.tick() == 1
            assert len(m.tracker.searches) == searches
            m.later(minutes=1)
    assert m.tick() == 0
    assert m.tracker.writes == [("close", "demo-ab")]
    assert len(m.tracker.searches) == 8


@pytest.mark.parametrize("damage", [
    "bad", 42, ["items"], dict(items=["demo-cd"]), dict(count=0), dict(count=-1),
    dict(count=5), dict(count=True), dict(count=1.0), dict(count="1"), dict(reason=[]),
    dict(at=None), dict(at="bad"), dict(at="2999-01-01T00:00:00Z"),
])
def test_damaged_search_state_cannot_name_or_suppress_items(other_host, damage):
    m = other_host
    m.tracker.rows["demo-cd"] = merge_row("demo-cd")
    m.tracker.records = []
    assert m.tick() == 1
    event = json.loads(m.delivery().read_bytes())
    state = event["record_search"]
    event["record_search"] = state | damage if isinstance(damage, dict) else damage
    m.delivery().write_text(json.dumps(event))
    assert m.tick() == 1
    assert not m.tracker.calls and len(m.tracker.searches) == 2
    saved = json.loads(m.delivery().read_bytes())["record_search"]
    assert saved["count"] == 1 and "items" not in saved


def test_no_board_search_without_read_time(other_host, monkeypatch):
    m = other_host
    pl.observe_merges(m.cfg, dt.datetime.now(dt.timezone.utc))
    event = json.loads(m.delivery().read_bytes())
    assert_unmatched(replace(m.cfg, read_deadline=0), event, "no read time left in this pass")
    assert not m.tracker.searches and "record_search" not in event


def test_a_search_keeps_the_age_of_a_delivery_without_times(other_host):
    m = other_host
    m.tracker.records = []
    assert m.tick() == 1
    event = json.loads(m.delivery().read_bytes())
    for field in ("first_seen", "record_search"):
        del event[field]
    m.delivery().write_text(json.dumps(event))
    old = dt.datetime.now().timestamp() - 48 * 3600
    pl.os.utime(m.delivery(), (old, old))
    pl.drain_merges(m.cfg)
    assert len(m.tracker.searches) == 2
    assert m.delivery().stat().st_mtime == pytest.approx(old, abs=1)


def test_only_a_missing_record_reads_the_board(late_merge):
    """A record here wins, also one that does not match. An open PR never reads the board."""
    m = late_merge
    m.path.write_text(m.path.read_text().replace(H1, "c" * 40))
    m.compare = dict(status="diverged", merge_base_commit=dict(sha=H1))
    assert m.tick() == 1
    m.path.write_text("{")
    assert m.tick() == 1
    opened = pr(repo="example/project", number=12, author="dev", head_ref="wt/eph-task-4b7e2a", title="Fix",
                cross_repository=False)
    assert pl.seed_item(m.cfg, opened) is None
    assert not m.tracker.searches


def test_no_comparison_without_read_time(late_merge):
    m = late_merge
    pl.observe_merges(m.cfg, dt.datetime.now(dt.timezone.utc))
    pl.drain_merges(replace(m.cfg, merge_budget_s=0))
    assert not m.compares and metric(m.cfg, "unresolved") == 1


@pytest.mark.parametrize("labels, branch", [([{"name": "hold"}], None), ([], "fix/something"), ([], "wt/something")])
def test_held_or_ordinary_merges_are_still_ignored(late_merge, labels, branch):
    m = late_merge
    m.merged["labels"] = labels
    m.merged["head"]["ref"] = branch or m.merged["head"]["ref"]
    assert m.tick() == 0
    assert metric(m.cfg, "unresolved") == 0 and not m.compares


def test_a_wrong_publication_folder_or_branch_has_its_own_reason(late_merge, capsys):
    m = late_merge
    pl.observe_merges(m.cfg, dt.datetime.now(dt.timezone.utc))
    for folder in ("absent", "absent/jobs"):
        pl.drain_merges(replace(m.cfg, publication_dir=str(m.path.parent / folder)))
        assert "UnmatchedMerge: the publication folder does not exist" in capsys.readouterr().err
    delivery, = pl.Path(m.cfg.merge_inbox).glob("*.json")
    event = json.loads(delivery.read_bytes())
    event["pull_request"]["head"]["ref"] = "wt/eph-task-Not_A_Job"
    delivery.write_text(json.dumps(event))
    pl.drain_merges(m.cfg)
    assert "UnmatchedMerge: the branch does not name a job" in capsys.readouterr().err
    assert metric(m.cfg, "unresolved") == 1 and not m.tracker.calls


@pytest.mark.parametrize("merged, seen, new", [
    (0.9, 0.9, 0), (1.1, 1.1, 1), (23.9, 23.9, 1), (24.1, 24.1, 0),
    (200, 0.1, 1),  # an old merge that the scan found only now
    (200, 200, 0),
])
def test_only_new_unresolved_merges_count_as_new(merge_drain, merged, seen, new):
    cfg, delivery, _ = merge_drain
    now = dt.datetime.now(dt.timezone.utc)
    ago = [(now - dt.timedelta(hours=h)) for h in (merged, seen)]
    event = merged_event()
    event["pull_request"].update(title="Fix", body="", merged_at=ago[0].isoformat())
    event["pull_request"]["head"]["ref"] = "wt/eph-task-test-12"
    for stored in (True, False):  # in the delivery, else the time of its file
        if stored:
            event["first_seen"] = ago[1].isoformat()
        else:
            del event["first_seen"]
        delivery.write_text(json.dumps(event))
        if not stored:
            pl.os.utime(delivery, (ago[1].timestamp(),) * 2)
        for _ in range(2):  # a pass does not make it new again
            pl.drain_merges(cfg)
            assert metric(cfg, "unresolved") == 1 and metric(cfg, "unresolved_new") == new
            assert metric(cfg, "oldest_unresolved_age_seconds") == pytest.approx(merged * 3600, abs=60)


def test_two_deliveries_of_a_merge_keep_the_earlier_first_seen(merge_drain):
    cfg, delivery, _ = merge_drain
    now = dt.datetime.now(dt.timezone.utc)
    event = merged_event()
    event["pull_request"].update(title="Fix", body="", merged_at=(now - dt.timedelta(days=3)).isoformat())
    event["pull_request"]["head"]["ref"] = "wt/eph-task-test-12"
    for name, hours in (("a", 1), ("b", 72), ("c", 1)):
        event["first_seen"] = (now - dt.timedelta(hours=hours)).isoformat()
        delivery.with_name(f"{name}.json").write_text(json.dumps(event))
    pl.drain_merges(cfg)
    assert metric(cfg, "unresolved") == 1 and metric(cfg, "unresolved_new") == 0


def test_a_scan_that_stays_behind_never_becomes_known(merge_drain, monkeypatch):
    cfg, _, _ = merge_drain
    now = dt.datetime.now(dt.timezone.utc)
    pl.observe_merges(cfg, now - dt.timedelta(days=3))
    monkeypatch.setattr(pl, "_merge_get", lambda *args: {})
    fresh, behind = pl.observe_merges(cfg, now)
    pl.drain_merges(cfg, fresh=fresh, behind=behind)
    assert metric(cfg, "unresolved") == metric(cfg, "unresolved_new") == 1


def test_job_branch_without_an_item_is_not_silent(merge_drain, monkeypatch, capsys):
    cfg, delivery, _ = merge_drain
    event = merged_event()
    event["pull_request"].update(title="Fix", body="")
    event["pull_request"]["head"]["ref"] = "wt/eph-task-test-12"
    delivery.write_text(json.dumps(event))
    monkeypatch.setattr(pl, "tracker", lambda *args: pytest.fail("unexpected tracker access"))
    for _ in range(2):
        pl.drain_merges(cfg)
        assert delivery.exists() and metric(cfg, "unresolved") == 1
        assert "UnmatchedMerge: the branch and body name no item" in capsys.readouterr().err


def test_failed_merge_read_then_success(merge_drain, capsys):
    cfg, delivery, drain = merge_drain
    tracker = Tracker(merge_row("demo-aa"), failures={
        ("show", "demo-aa"): pl.subprocess.TimeoutExpired(["sd", "https://private.example"], 1)})
    target, = drain(tracker, merged_at=(dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=2)).isoformat())
    err = capsys.readouterr().err
    assert delivery.exists() and not tracker.writes
    assert "unresolved merge example/project#12 demo-aa: TimeoutExpired: tracker did not answer in time" in err
    assert "private.example" not in err and "1 unresolved merges, oldest 72" in err
    assert not (delivery.parent / "receipts" / target[1]).with_suffix(".pending").exists()
    assert metric(cfg, "unresolved") == 1
    assert 7200 <= metric(cfg, "oldest_unresolved_age_seconds") < 7300
    assert metric(cfg, "last_pass_timestamp_seconds") > 0
    assert pl.Path(cfg.merge_metrics).stat().st_mode & 0o777 == 0o644
    drain(tracker, passes=2)
    assert tracker.writes == [("close", "demo-aa")] and not delivery.exists()
    assert metric(cfg, "unresolved") == metric(cfg, "oldest_unresolved_age_seconds") == 0


def test_unknown_dependency_type_is_named_once_per_item(merge_drain, capsys):
    cfg, delivery, drain = merge_drain
    tracker = Tracker(merge_row(
        "demo-aa", dependency_count=4, dependents=[edge("mirrors")],
        dependencies=[edge("blocks"), edge("mirrors", "closed"), edge("mirrors", item="demo-yy"), edge("echoes")]),
        merge_row("demo-bb", dependency_count=1, dependencies=[edge("in-haul")]))
    drain(tracker, body="demo-bb")
    err = capsys.readouterr().err
    assert err.count("demo-aa") == 1
    assert "unresolved merge example/project#12 demo-aa: ValueError: unknown dependency type echoes, mirrors\n" in err
    assert tracker.writes == [("close", "demo-bb")] and delivery.exists()
    assert metric(cfg, "unresolved") == 1


def test_legacy_read_reservation_is_retried(merge_drain):
    cfg, delivery, drain = merge_drain
    receipts = delivery.parent / "receipts"
    receipts.mkdir()
    name = pl.event_id("example/project", 12, H1, f"{cfg.forge}:merged")
    for suffix in (".read", ".started"):
        pl._reserve_receipt(receipts / f"{name}{suffix}", "demo-aa", "earlier evidence")
    tracker = Tracker(merge_row("demo-aa"))
    drain(tracker, passes=2)
    assert tracker.writes == [("close", "demo-aa")] and not delivery.exists()


def test_absent_item_does_not_stop_a_real_one(merge_drain, capsys):
    cfg, delivery, drain = merge_drain
    tracker = Tracker(merge_row("demo-bb"))
    drain(tracker, body="demo-bb")
    assert tracker.writes == [("close", "demo-bb")] and not delivery.exists()
    assert "skipped merge reference example/project#12 demo-aa: not in the tracker" in capsys.readouterr().err


def test_epic_stays_open_beside_a_task(merge_drain):
    cfg, delivery, drain = merge_drain
    tracker = Tracker(merge_row("demo-aa", issue_type="epic"), merge_row("demo-bb"))
    for _ in range(2):
        drain(tracker, body="demo-bb")
        assert not delivery.exists()
        (_, item, text), close = tracker.writes
        assert item == "demo-aa" and text.endswith(f"-> merged {H2}. Left open because it is an epic.")
        assert close == ("close", "demo-bb")


@pytest.mark.parametrize("proof", [None, "After: verify rollout"])
def test_lost_write_reply_is_settled_by_reading(merge_drain, proof):
    cfg, delivery, drain = merge_drain
    tracker = Tracker(merge_row("demo-aa", description=proof), merge_row("demo-bb"))

    def lossy(cfg, cmd, *args):
        result = tracker(cfg, cmd, *args)
        if cmd in ("close", "comments") and "demo-aa" in args:
            raise pl.subprocess.TimeoutExpired(cmd, 1)
        return result

    drain(lossy, body="demo-bb")
    assert delivery.exists() and len(tracker.writes) == 2
    drain(tracker, body="demo-bb", passes=2)
    assert not delivery.exists() and len(tracker.writes) == 2
    assert not list((delivery.parent / "receipts").glob("*.pending"))


def test_crash_between_reservation_and_write(merge_drain, capsys):
    cfg, delivery, drain = merge_drain
    tracker = Tracker(merge_row("demo-aa", comments=[dict(text="unrelated")], comments_total=1), merge_row("demo-bb"))

    def crash(cfg, cmd, *args):
        if cmd == "close":
            raise KeyboardInterrupt
        return tracker(cfg, cmd, *args)

    with pytest.raises(KeyboardInterrupt):
        drain(crash, body="demo-bb")
    drain(tracker, body="demo-bb", passes=2)
    # Nothing proves whether the first write ran, so it is never sent again.
    assert tracker.writes == [("close", "demo-bb")] and delivery.exists()
    assert "example/project#12 demo-aa: RuntimeError: an earlier write is uncertain" in capsys.readouterr().err
    assert metric(cfg, "unresolved") == 1
    tracker.rows["demo-aa"]["comments_total"] = 7  # folded history proves nothing
    drain(tracker, body="demo-bb")
    assert "incomplete comments" in capsys.readouterr().err
    tracker.rows["demo-aa"]["status"] = "closed"
    drain(tracker, body="demo-bb")
    assert not delivery.exists() and len(tracker.writes) == 1


def test_slow_tracker_leaves_the_backlog_to_later_passes(merge_drain, monkeypatch, capsys):
    cfg, delivery, drain = merge_drain
    clock = [0]
    monkeypatch.setattr(pl.time, "monotonic", lambda: clock[0])
    seen = []

    def slow(config, cmd, *args):
        clock[0] += cfg.merge_budget_s
        raise pl.TrackerReadError("tracker show failed")

    paths = [delivery.with_name(f"{n}.json") for n in "abc"]
    apply = pl.apply_merge
    monkeypatch.setattr(pl, "apply_merge", lambda *args, **kw: (seen.append(kw["merged"][1]), apply(*args, **kw))[1])
    for number, path in enumerate(paths, 1):
        drain(slow, number=number, path=path, passes=0)
    for _ in range(4):
        pl.drain_merges(cfg)
    assert seen == [1, 2, 3, 1]
    assert metric(cfg, "unresolved") == 3
    assert "3 unresolved merges" in capsys.readouterr().err


def test_merge_budget_limits_reads_but_not_writes(monkeypatch):
    cfg = replace(CFG, read_deadline=10, timeout_s=60)
    monkeypatch.setattr(pl.time, "monotonic", lambda: now)
    limits = []

    def run(cmd, *, timeout, **kwargs):
        limits.append(timeout)
        raise pl.subprocess.TimeoutExpired(cmd, timeout)

    monkeypatch.setattr(pl.subprocess, "run", run)
    for now, args in ((4, ("show", "demo-aa")), (11, ("close", "demo-aa", "--reason", "merged"))):
        with pytest.raises(pl.subprocess.TimeoutExpired):
            pl.tracker(cfg, *args)
    with pytest.raises(pl.TrackerReadError, match="no read time left"):
        pl.tracker(cfg, "show", "demo-aa")
    assert limits == [6, 60]


@pytest.mark.parametrize("change", [
    None, {"tasks": ["demo-bb"]}, {"graph": "https://other.example"}, {"ok": True}, {"exit_code": 1},
    {"error": {"category": "NOT_FOUND", "code": "NOT_FOUND", "http_status": 404}},
    {"error": {"category": "UNREACHABLE", "code": "UNREACHABLE", "http_status": None}},
    {"error": None}, {"mutation_outcome": "UNKNOWN"}, {"partial": True},
])
def test_only_a_complete_answer_proves_absence(monkeypatch, change):
    cfg = replace(CFG, graph="https://tracker.example/project")
    doc = dict(schema="tracker-result/v1", ok=False, graph=cfg.graph, operation="show", tasks=["demo-aa"], data=None,
               error=dict(category="NOT_FOUND", code="NOT_FOUND", http_status=None), exit_code=3, phase="PREPARE",
               mutation_outcome="NOT_APPLICABLE")
    result = pl.subprocess.CompletedProcess([], 3, json.dumps({**doc, **(change or {})}).encode(), b"failed")
    monkeypatch.setattr(pl.subprocess, "run", lambda *a, **kw: result)
    with pytest.raises(pl.TrackerReadError) as caught:
        pl.tracker(cfg, "show", "demo-aa")
    assert (caught.type is pl.TrackerNotFound) == (change is None)


@pytest.mark.parametrize("value", ["0", "601", "true", "1.5"])
def test_merge_budget_config(tmp_path, value):
    with pytest.raises(pl.ConfigError, match="merge_budget_s"):
        pl.load_config(_write(tmp_path, f"repos: [example/project]\nmerge_budget_s: {value}\n"))


@pytest.mark.parametrize("value", ["/var/lib/merges.prom", "merges.prom", "/var/lib/merges.txt", "3"])
def test_merge_metrics_config(tmp_path, value):
    extra = f"merge_metrics: {value}\n"
    base = "repos: [example/project]\n"
    inbox = "merge_inbox: /var/lib/merges\nquipu_url: https://tracker.example\ngraph: demo\n"
    with pytest.raises(pl.ConfigError, match="merge_metrics"):
        pl.load_config(_write(tmp_path, base + extra))
    if value == "/var/lib/merges.prom":
        assert pl.load_config(_write(tmp_path, base + inbox + extra)).merge_metrics == value
    else:
        with pytest.raises(pl.ConfigError, match="merge_metrics"):
            pl.load_config(_write(tmp_path, base + inbox + extra))


@pytest.fixture
def retained_merge(tmp_path, monkeypatch):
    cfg = pl.Config(("example/project",), forge="forgejo", item_prefixes=("demo",),
                    trusted_logins={"dev"}, merge_inbox=str(tmp_path))
    event = merged_event()
    event["pull_request"]["body"] = "demo-bb demo-cc"
    delivery = tmp_path / "merge.json"
    delivery.write_text(json.dumps(event))
    receipts = tmp_path / "receipts"
    receipts.mkdir()
    targets = list(pl.merge_targets(cfg, event))
    reservation = receipts / (pl.event_id("example/project", 12, H1, "forgejo:merged") + ".read")
    pl._reserve_receipt(reservation, "demo-aa.2 demo-bb demo-cc", targets[0][2])
    pl._reserve_receipt(receipts / targets[0][1], targets[0][0], targets[0][2])
    monkeypatch.setattr(pl, "tracker", lambda *args: pytest.fail("unexpected tracker access"))
    return cfg, delivery, reservation, targets


def test_resume_retained_merge(retained_merge, monkeypatch):
    cfg, delivery, reservation, targets = retained_merge
    original = reservation.read_bytes()
    payload = delivery.read_bytes()
    calls = []

    def track(cfg, cmd, *args):
        item = args[1] if cmd in ("list", "comments") else args[0]
        calls.append((cmd, item))
        if cmd in ("show", "list", "search"):
            proof = "After: verify rollout" if item == "demo-cc" else None
            return merge_reads(merge_row(item, acceptance_criteria=proof))[cmd]

    monkeypatch.setattr(pl, "tracker", track)
    for _ in range(2):
        delivery.write_bytes(payload)
        pl.drain_merges(cfg)
        assert not delivery.exists()
        assert reservation.read_bytes() == original
        for item, key, evidence in targets:
            assert (reservation.parent / key).read_text() == f"{item} {evidence}\n"
    assert calls == [(cmd, item) for item, write in (("demo-bb", "close"), ("demo-cc", "comments"))
                     for cmd in ("show", "list", "search", write)]


@pytest.mark.parametrize("change", ["bad_done", "bad_pending", "symlink", "busy"])
def test_unreadable_receipt_blocks_only_its_item(retained_merge, monkeypatch, change):
    cfg, delivery, reservation, targets = retained_merge
    done = reservation.parent / targets[0][1]
    pending = done.with_suffix(".pending")
    held = None
    if change == "bad_done":
        done.write_text("wrong\n")
    elif change == "bad_pending":
        done.rename(pending)
        pending.write_text("wrong\n")
    elif change == "symlink":
        done.symlink_to(done.rename(done.with_suffix(".other")))
    else:
        held = done.open("rb")
        pl.fcntl.flock(held, pl.fcntl.LOCK_EX)
    before = {p: p.read_bytes() for p in reservation.parent.iterdir()}
    tracker = Tracker(*(merge_row(item) for item, _, _ in targets))
    monkeypatch.setattr(pl, "tracker", tracker)
    pl.drain_merges(cfg)
    if held:
        held.close()
    assert delivery.exists()
    assert tracker.writes == [("close", "demo-bb"), ("close", "demo-cc")]
    assert {p: p.read_bytes() for p in before} == before


@pytest.mark.parametrize("phase", ["before", "after", "timeout"])
def test_settlement_survives_interrupted_notice(merge_drain, monkeypatch, phase):
    cfg, delivery, _ = merge_drain
    cfg = replace(cfg, repo_lanes={cfg.repos[0]: "project"}, lane_leads={"project": "maintainer"},
                  forgejo_url="https://example.invalid")
    event = merged_event()
    event["pull_request"]["body"] = extra_items(5)
    delivery.write_text(json.dumps(event))
    sends = []

    def send(command, **kwargs):
        assert command[:5] == ["st", "inbox", "broadcast", "--to", "maintainer"]
        if phase == "before":
            raise SystemExit
        sends.append(kwargs["input"])
        if phase == "after":
            raise SystemExit
        raise pl.subprocess.TimeoutExpired(command, 1)

    monkeypatch.setattr(pl.subprocess, "run", send)
    monkeypatch.setattr(pl, "tracker", lambda *args: pytest.fail("unexpected tracker access"))
    if phase == "timeout":
        pl.drain_merges(cfg)
    else:
        with pytest.raises(SystemExit):
            pl.drain_merges(cfg)
        assert delivery.exists()
    pl.drain_merges(cfg)
    assert not delivery.exists() and metric(cfg, "unresolved") == 0
    receipt, = (delivery.parent / "receipts").glob("*.settled")
    assert "uncertain" in json.loads(receipt.read_bytes())["notice"]
    assert len(sends) == int(phase != "before")
    if sends:
        segment = cfg.provider.pull_route
        assert f"/{segment}/12 names 6 items, close the finished items by hand" in sends[0]


def test_settlement_identity_and_scan(merge_drain, monkeypatch, capsys):
    cfg, delivery, drain = merge_drain
    drain(lambda *args: pytest.fail("unexpected tracker access"), extra_items(5))
    merged = merged_event()["pull_request"]
    merged.update(merged_at=NOW.isoformat(), updated_at=NOW.isoformat(), body=extra_items(5))
    monkeypatch.setattr(pl, "_merge_get", lambda *args: pytest.fail("settled merge detail read"))
    assert list(pl._verified_merges(cfg, cfg.repos[0], [(12, merged)], {}, NOW)) == [(12, None)]
    monkeypatch.setattr(pl, "_merge_get", lambda *args: merged)
    assert list(pl._verified_merges(cfg, cfg.repos[0], [(12, None)], {}, NOW)) == [(12, None)]
    for number, head in [(12, H2), (13, H1)]:
        merged["number"] = number
        merged["head"]["sha"] = head
        _, event = next(pl._verified_merges(cfg, cfg.repos[0], [(number, merged)], {}, NOW))
        delivery.write_text(json.dumps(event))
        pl.drain_merges(cfg)
        assert not delivery.exists()
    assert capsys.readouterr().err.count("close the finished items by hand") == 3
    assert 'reason="too many items"} 3' in Path(cfg.merge_metrics).read_text()


def test_settled_merge_does_not_mask_failure(merge_drain):
    cfg, delivery, drain = merge_drain
    now = dt.datetime.now(dt.timezone.utc)
    tracker = Tracker(merge_row("demo-aa"), failures={("show", "demo-aa"): TimeoutError()})
    drain(tracker, extra_items(5), number=13, merged_at=(now - dt.timedelta(days=3)).isoformat())
    drain(tracker, merged_at=(now - dt.timedelta(hours=2)).isoformat())
    assert delivery.exists() and not tracker.writes
    assert metric(cfg, "unresolved") == metric(cfg, "unresolved_new") == 1
    assert metric(cfg, "oldest_unresolved_age_seconds") == pytest.approx(7200, abs=60)


def test_open_reference_warning(merge_drain, monkeypatch):
    cfg, _, _ = merge_drain
    cfg = replace(cfg, forgejo_url="https://example.invalid")
    pl.drain_merges(cfg)
    messages = []

    def github(command, **kwargs):
        assert "POST" in command and command[-3].endswith("/issues/12/comments")
        messages.append(command[-1].removeprefix("body="))

    def post(req, timeout):
        assert req.get_method() == "POST" and req.full_url.endswith("/issues/12/comments")
        messages.append(json.loads(req.data)["body"])
        raise TimeoutError

    monkeypatch.setattr(pl.subprocess, "run", github)
    monkeypatch.setenv(cfg.forgejo_token_env, "test")
    monkeypatch.setattr(pl.urllib.request, "build_opener", lambda *args: SimpleNamespace(open=post))
    merged = merged_event()["pull_request"]
    pull = pr(repo=cfg.repos[0], number=12, author="dev", head_ref=merged["head"]["ref"])
    pull.update(body=extra_items(4))
    pl.warn_open(cfg, [pull])
    assert not messages
    for count, head in [(5, H1), (5, H1), (6, H2), (4, H2)]:
        pull.update(body=extra_items(count), head=head, head_ref_oid=head)
        pl.warn_open(cfg, [pull])
    message, = messages
    assert "6 distinct items" in message and "5" in message
    assert "nothing will be closed automatically" in message and "Keep only" in message
    assert not cfg.item_re.search(message)


@pytest.mark.parametrize("branch,prefix,count", [
    ("release", "", None),
    ("release", "demo-aa ", 1),
    ("wt/eph-task-example", "", 0),
])
def test_long_description(merge_drain, monkeypatch, capsys, branch, prefix, count):
    cfg, delivery, _ = merge_drain
    body = prefix.ljust(20_000, "x")
    messages = []
    monkeypatch.setattr(cfg.provider, "post_comment", lambda *args: messages.append(args[3]) or "sent")
    monkeypatch.setattr(pl, "tracker", lambda *args: pytest.fail("unexpected tracker access"))
    pull = pr(repo=cfg.repos[0], number=12, author="dev", head_ref=branch, body=body)
    event = merged_event()
    event["pull_request"]["head"]["ref"] = branch
    event["pull_request"]["body"] = body
    for _ in range(2):
        pl.warn_open(cfg, [pull])
        delivery.write_text(json.dumps(event))
        pl.drain_merges(cfg)
        assert not delivery.exists()
        assert metric(cfg, "unresolved") == metric(cfg, "oldest_unresolved_age_seconds") == 0
    receipts = list((delivery.parent / "receipts").glob("*.settled"))
    notices = capsys.readouterr().err.count("close the finished items by hand")
    assert len(receipts) == len(messages) == notices == int(count is not None)
    if count is not None:
        record = json.loads(receipts[0].read_bytes())
        assert (record["reason"], record["count"]) == ("text too long", count)
        assert f"{count} distinct items" in messages[0]


@pytest.mark.parametrize("changes", [
    dict(labels=["hold"]), dict(labels_complete=False), dict(draft=True),
    dict(author="outside", author_association="NONE"), dict(cross_repository=True),
])
def test_skip_open_warning(merge_drain, monkeypatch, changes):
    cfg, delivery, _ = merge_drain
    pl.drain_merges(cfg)
    monkeypatch.setattr(cfg.provider, "post_comment", lambda *args: pytest.fail("unexpected comment"))
    pull = pr(repo=cfg.repos[0], head_ref="release", body=extra_items(6))
    pull.update(author="dev")
    pull.update(changes)
    pl.warn_open(cfg, [pull])
    assert not list((delivery.parent / "receipts").glob("*.warning"))
