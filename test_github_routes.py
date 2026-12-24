"""GitHub routing rules over recorded activity facts.

The facts are camayoc's recorded GitHub deliveries (intigraph/camayoc, PR 177,
its lint check run, a main workflow run, release v0.1.3), mapped by camayoc's
own ingress mapper into the /episode bodies Quipu stores
(fixtures/github/episodes.json). A scenario selects recorded episodes and,
where a rule needs a second state, derives a variant of a recorded one with
named field changes. Verdict records are synthetic: no verdict writer exists
yet, and their shape is the contract docs/github-routing.md defines.
"""
from __future__ import annotations

import copy
import hashlib
import json
import re
import subprocess
import sys
from datetime import datetime
from pathlib import Path

import pytest

import github_routes as gr
from emitter import Emitter, connect, observe

HERE = Path(__file__).parent
EPISODES = {e["delivery"].removesuffix(".json"): e["episode"]
            for e in json.loads((HERE / "fixtures/github/episodes.json").read_text())["episodes"]}
# The recorded run's own values for the fields camayoc's next mapper adds.
RUN_FACTS = {"githubWorkflowId": 328359837, "githubRunEvent": "push"}
RUNS = "https://github.com/intigraph/camayoc/actions/runs/"
for _name, _body in EPISODES.items():
    if _name.startswith("workflow_run."):
        _body["nodes"][0]["properties"]["githubCreatedAt"] = "2026-10-27T18:56:21Z"
        _body["nodes"][1]["properties"].update(RUN_FACTS)
REPO = "intigraph/camayoc"
PR177 = gr.AEGIS + "github.PR_kwDOTvaTnM8AAAABLF8ZkA"
HEAD = "256a7e1433679ba0ccbff647d46738a65fdfc6af"   # PR 177's recorded head
GREEN_AT = "2026-10-27T18:51:29Z"                    # its recorded lint check completion
MAIN_SHA = "24091efeed09250206b3f3295bc7a31867c5b2c2"  # recorded main workflow run


def ts(text):
    return datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()


def ep(name):
    return copy.deepcopy(EPISODES[name])


def variant(name, tag, props=None, subject=None, subject_props=None):
    """A recorded episode with named changes. The activity (and, with
    `subject`, the entity) gets a new node name so it is a distinct record."""
    body = ep(name)
    act = body["nodes"][0]
    old_act, old_subj = act["name"], body["nodes"][1]["name"]
    act["name"] = f"{old_act}.{tag}"
    act["properties"].update(props or {})
    if subject:
        body["nodes"][1]["name"] = subject
    body["nodes"][1].setdefault("properties", {}).update(subject_props or {})
    for e in body["edges"]:
        if e["source"] == old_act:
            e["source"] = act["name"]
        if subject and e["source"] == old_subj:
            e["source"] = subject
        if subject and e["target"] == old_subj:
            e["target"] = subject
    return body


def verdict(by, outcome="approve", sha=HEAD, at="2026-10-27T18:55:00Z", number=177, trusted=True, v=None):
    """A stored signed review verdict as the fixture source sees it after
    /verdict/verify: `trusted` and `at` (the recorded instant) come from quipu."""
    return {"v": v or f"urn:verdict:{by}:{outcome}:{at}", "target": gr.review_target(REPO, number, sha),
            "outcome": {"approve": "satisfied", "changes": "unsatisfied"}[outcome],
            "verifier": gr.AEGIS + "verifier/" + by, "at": at, "trusted": trusted}


def config(**repo):
    return gr.parse_config({
        "version": 1, "graph": "https://camayoc.local/operational/github", "administrator": "hammond",
        "members": ["scbrown"], "window_days": 30,
        "repos": {REPO: {"review_after_minutes": 15, **repo}}})


def decide(episodes, now, verdicts=(), authors=None, lane=(), cfg=None, **repo):
    cfg = cfg or config(**repo)
    facts = gr.FixtureFacts(episodes, list(verdicts), authors)
    return gr.evaluate_repo(cfg, cfg.repos[REPO], facts.snapshot(REPO, now), list(lane), now)


def only(decisions, kind):
    return {k: d for k, d in decisions.items() if d.kind == kind}


BASE = ["pull_request.opened", "check_run.completed"]


# ---------------------------------------------------------------- (a) review

def test_review_waits_for_its_timer_then_requests_once():
    episodes = [ep(n) for n in BASE]
    item = gr.item_key("review", REPO, "pr/177", HEAD)
    early = decide(episodes, ts(GREEN_AT) + 600)
    assert early[item].verdict == gr.WAIT
    assert early[item].next_check == ts(GREEN_AT) + 900
    late = decide(episodes, ts(GREEN_AT) + 901)
    assert late[item].verdict == gr.READY
    rec = gr.record_for(config(), late[item])
    assert rec["event_id"] == gr.request_id(item) == hashlib.sha256(f"{gr.SCHEMA}\n{item}".encode()).hexdigest()
    facts = json.loads(rec["evidence"])["facts"]
    assert facts["head_sha"] == HEAD and facts["ci"]["state"] == "green" and facts["pr"] == 177


def test_review_needs_green_ci():
    d = decide([ep("pull_request.opened")], ts(GREEN_AT) + 3600)
    item = gr.item_key("review", REPO, "pr/177", HEAD)
    assert d[item].verdict == gr.WAIT and d[item].next_check is None
    red = variant("check_run.completed", "red", {"githubConclusion": "failure"})
    assert decide([ep("pull_request.opened"), red], ts(GREEN_AT) + 3600)[item].verdict == gr.WAIT


def test_required_check_missing_is_not_green():
    d = decide([ep(n) for n in BASE], ts(GREEN_AT) + 3600, required_checks=["ci"])
    assert d[gr.item_key("review", REPO, "pr/177", HEAD)].verdict == gr.WAIT


def test_a_non_author_verdict_on_the_head_ends_the_review_rule():
    now = ts(GREEN_AT) + 3600
    d = decide([ep(n) for n in BASE], now, [verdict("sattler")], {PR177: "lex"})
    assert not only(d, "review")


def test_self_review_and_other_head_verdicts_do_not_count():
    now = ts(GREEN_AT) + 3600
    d = decide([ep(n) for n in BASE], now, [verdict("lex"), verdict("sattler", sha="0" * 40)], {PR177: "lex"})
    assert only(d, "review")[gr.item_key("review", REPO, "pr/177", HEAD)].verdict == gr.READY
    assert not only(d, "merge")


def test_recorded_github_review_by_the_pr_author_does_not_approve():
    # The recorded review is an APPROVE by scbrown on scbrown's PR: the shared
    # account. Retargeted onto PR 177's head, it is still a self-review.
    review = variant("pull_request_review.submitted", "on177", {"commitSha": HEAD}, subject_props={})
    for e in review["edges"]:
        if e["relation"] == "onGitHubThread":
            e["target"] = "github.PR_kwDOTvaTnM8AAAABLF8ZkA"
    review["nodes"] = [n for n in review["nodes"] if n["name"] != "github.PR_kwDOTvaTnM8AAAABKlkOYg"]
    review["nodes"].append(ep("pull_request.opened")["nodes"][1])
    d = decide([ep(n) for n in BASE] + [review], ts(GREEN_AT) + 3600, approval_sources=["verdict", "github_review"])
    assert not only(d, "merge")
    assert only(d, "review")  # a self-review is not a review


# ---------------------------------------------------------------- (b) merge

def test_approve_and_green_on_the_same_head_requests_a_merge():
    d = decide([ep(n) for n in BASE], ts(GREEN_AT) + 600, [verdict("sattler")], {PR177: "lex"})
    item = gr.item_key("merge", REPO, "pr/177", HEAD)
    assert d[item].verdict == gr.READY
    approval = d[item].facts["approval"]
    assert approval["approvals"][0]["by"] == "sattler" and approval["author_agent"] == "lex"


def test_untrusted_verdicts_count_as_nothing():
    d = decide([ep(n) for n in BASE], ts(GREEN_AT) + 3600, [verdict("sattler", trusted=False)], {PR177: "lex"})
    assert not only(d, "merge")
    assert only(d, "review")  # not even a review: an unverified record is no verdict at all


def test_ambiguous_author_agents_never_merge_and_nothing_falls_back():
    d = decide([ep(n) for n in BASE], ts(GREEN_AT) + 600, [verdict("malcolm")], {PR177: ["hammond", "malcolm"]})
    assert not only(d, "merge")


def test_unknown_author_agent_never_merges():
    d = decide([ep(n) for n in BASE], ts(GREEN_AT) + 600, [verdict("sattler")])
    assert not only(d, "merge") and not only(d, "review")


def test_merge_waits_for_green_and_a_later_changes_verdict_blocks():
    item = gr.item_key("merge", REPO, "pr/177", HEAD)
    d = decide([ep("pull_request.opened")], ts(GREEN_AT) + 600, [verdict("sattler")], {PR177: "lex"})
    assert d[item].verdict == gr.WAIT
    later = verdict("sattler", "changes", at="2026-10-27T18:58:00Z")
    d = decide([ep(n) for n in BASE], ts(GREEN_AT) + 600, [verdict("sattler"), later], {PR177: "lex"})
    assert not only(d, "merge")
    earlier = verdict("sattler", "changes", at="2026-10-27T18:50:00Z")
    d = decide([ep(n) for n in BASE], ts(GREEN_AT) + 600, [verdict("sattler"), earlier], {PR177: "lex"})
    assert d[item].verdict == gr.READY


def test_new_push_is_a_new_head_and_drops_the_old_approval():
    sync = variant("pull_request.opened", "sync", {"githubEventKind": "pull_request.synchronize",
                                                    "commitSha": "1" * 40, "occurredAt": "2026-10-27T19:00:00Z"})
    d = decide([ep(n) for n in BASE] + [sync], ts(GREEN_AT) + 3600, [verdict("sattler")], {PR177: "lex"})
    assert not only(d, "merge")
    assert set(only(d, "review")) == {gr.item_key("review", REPO, "pr/177", "1" * 40)}


def test_draft_and_closed_prs_get_nothing():
    draft = variant("pull_request.opened", "draft", {"githubDraft": True})
    assert decide([draft, ep("check_run.completed")], ts(GREEN_AT) + 3600, [verdict("sattler")], {PR177: "lex"}) == {}
    closed = [ep(n) for n in BASE] + [ep("pull_request.closed")]
    assert decide(closed, ts(GREEN_AT) + 3600, [verdict("sattler")], {PR177: "lex"}) == {}


def test_outside_contribution_goes_to_the_administrator_never_the_lane():
    outside = variant("pull_request.opened", "alice", subject_props={"githubAuthorLogin": "alice"})
    d = decide([outside, ep("check_run.completed")], ts(GREEN_AT) + 600, [verdict("sattler")], {PR177: "lex"})
    assert not only(d, "merge")
    item = gr.item_key("outside-contribution", REPO, "pr/177", HEAD)
    assert d[item].verdict == gr.READY
    rec = json.loads(gr.record_for(config(), d[item])["evidence"])
    assert rec["route"] == "administrator" and rec["facts"]["outside"] is True


def second_pr(number=178, head="2" * 40, opened="2026-10-27T18:52:00Z", green="2026-10-27T18:53:00Z"):
    node = f"github.PR_second{number}"
    pr = variant("pull_request.opened", f"pr{number}", {"commitSha": head, "occurredAt": opened}, subject=node,
                 subject_props={"githubNumber": number, "githubNodeId": node[7:],
                                "githubUrl": f"https://github.com/{REPO}/pull/{number}"})
    check = variant("check_run.completed", f"cr{number}", {"commitSha": head, "occurredAt": green},
                    subject=f"github.CR_second{number}", subject_props={"commitSha": head})
    return gr.AEGIS + node, head, [pr, check]


def lane_row(rid, pr, head, acquired, lease=4500, released=None, outcome=None):
    return gr.LaneRow(rid, pr, head, acquired, acquired + lease, released, outcome)


def test_one_lane_head_of_line_by_approval_time():
    iri178, head178, extra = second_pr()
    verdicts = [verdict("sattler", at="2026-10-27T18:55:00Z"),
                verdict("sattler", sha=head178, number=178, at="2026-10-27T18:54:00Z")]
    d = decide([ep(n) for n in BASE] + extra, ts(GREEN_AT) + 600, verdicts, {PR177: "lex", iri178: "lex"})
    m = only(d, "merge")
    assert m[gr.item_key("merge", REPO, "pr/178", head178)].verdict == gr.READY
    assert m[gr.item_key("merge", REPO, "pr/177", HEAD)].verdict == gr.WAIT


def test_lane_in_flight_then_merged_fact_then_spacing():
    iri178, head178, extra = second_pr()
    verdicts = [verdict("sattler"), verdict("sattler", sha=head178, number=178, at="2026-10-27T18:56:00Z")]
    authors = {PR177: "lex", iri178: "lex"}
    rid177 = gr.request_id(gr.item_key("merge", REPO, "pr/177", HEAD))
    now = ts("2026-10-27T18:56:10Z")
    inflight = [lane_row(rid177, 177, HEAD, now - 60)]
    d = decide([ep(n) for n in BASE] + extra, now, verdicts, authors, inflight)
    item178 = gr.item_key("merge", REPO, "pr/178", head178)
    assert d[gr.item_key("merge", REPO, "pr/177", HEAD)].verdict == gr.READY  # holds the lane, same id
    assert d[item178].verdict == gr.WAIT and d[item178].next_check <= now + gr.LANE_RECHECK_S

    # The recorded merge of PR 177 (18:56:18Z) frees the lane; spacing holds PR 178 for 10 min.
    merged = ep("pull_request.closed")
    at_merge = ts("2026-10-27T18:56:18Z")
    d = decide([ep(n) for n in BASE] + extra + [merged], at_merge + 60, verdicts, authors, inflight)
    assert d[item178].verdict == gr.WAIT and d[item178].next_check == at_merge + 600
    lane = d[item178].facts["lane"]
    assert lane["completed"] == [{"request_id": rid177, "pr": 177, "head": HEAD, "outcome": "merged",
                                  "at": "2026-10-27T18:56:18Z"}]
    d = decide([ep(n) for n in BASE] + extra + [merged], at_merge + 601, verdicts, authors, inflight)
    assert d[item178].verdict == gr.READY


def test_spacing_counts_hand_merges_and_quipu_spacing_is_configurable():
    iri178, head178, extra = second_pr()
    merged = ep("pull_request.closed")  # PR 177 merged by hand, no lane row
    v = [verdict("sattler", sha=head178, number=178, at="2026-10-27T18:56:00Z")]
    at_merge = ts("2026-10-27T18:56:18Z")
    item = gr.item_key("merge", REPO, "pr/178", head178)
    assert decide(extra + [merged], at_merge + 300, v, {iri178: "lex"})[item].verdict == gr.WAIT
    assert decide(extra + [merged], at_merge + 300, v, {iri178: "lex"},
                  merge={"spacing_minutes": 4})[item].verdict == gr.READY


def test_a_failed_merge_turn_does_not_block_the_lane_or_repeat():
    iri178, head178, extra = second_pr()
    verdicts = [verdict("sattler"), verdict("sattler", sha=head178, number=178, at="2026-10-27T18:56:00Z")]
    rid177 = gr.request_id(gr.item_key("merge", REPO, "pr/177", HEAD))
    now = ts("2026-10-27T19:30:00Z")
    blocked = [lane_row(rid177, 177, HEAD, now - 900, released=now - 300, outcome="blocked")]
    d = decide([ep(n) for n in BASE] + extra, now, verdicts, {PR177: "lex", iri178: "lex"}, blocked)
    assert gr.item_key("merge", REPO, "pr/177", HEAD) not in d
    assert d[gr.item_key("merge", REPO, "pr/178", head178)].verdict == gr.READY
    expired = [lane_row(rid177, 177, HEAD, now - 9000, lease=4500)]
    d = decide([ep(n) for n in BASE] + extra, now, verdicts, {PR177: "lex", iri178: "lex"}, expired)
    assert d[gr.item_key("merge", REPO, "pr/178", head178)].verdict == gr.READY


def test_merge_disabled_per_repo():
    d = decide([ep(n) for n in BASE], ts(GREEN_AT) + 600, [verdict("sattler")], {PR177: "lex"},
               merge={"enabled": False})
    assert not only(d, "merge")


# ---------------------------------------------------------------- (c) triage

def test_main_ci_red_requests_triage_and_a_later_green_supersedes_it():
    red = variant("workflow_run.completed", "red", {"githubConclusion": "failure"})
    d = decide([red], ts("2026-10-27T19:10:00Z"), required_checks=["ci"])
    item = gr.item_key("triage", REPO, "branch/main", MAIN_SHA)
    assert d[item].verdict == gr.READY
    assert d[item].facts["failed"][0]["name"] == "ci"
    assert decide([ep("workflow_run.completed")], ts("2026-10-27T19:10:00Z")) == {}
    fixed = variant("workflow_run.completed", "fixed", {"commitSha": "3" * 40, "occurredAt": "2026-10-27T19:20:00Z",
                                                          "githubCreatedAt": "2026-10-27T19:15:00Z"},
                    subject="github.WFR_next", subject_props={"commitSha": "3" * 40, "githubUrl": RUNS + "9"})
    assert not only(decide([red, fixed], ts("2026-10-27T19:30:00Z"), required_checks=["ci"]), "triage")


def test_a_rerun_attempt_that_passes_clears_triage():
    red = variant("workflow_run.completed", "red", {"githubConclusion": "failure"})
    rerun = variant("workflow_run.completed", "rerun", {"githubRunAttempt": 2, "occurredAt": "2026-10-27T19:12:00Z"})
    assert not only(decide([red, rerun], ts("2026-10-27T19:30:00Z"), required_checks=["ci"]), "triage")


def test_pr_branch_runs_never_trigger_triage():
    red = variant("check_run.completed", "red", {"githubConclusion": "failure"})
    assert not only(decide([red], ts(GREEN_AT) + 60), "triage")


# ---------------------------------------------------------------- (d) release

def test_release_published_requests_install_and_announce_inside_its_window():
    published = ts("2026-10-20T21:41:34Z")
    d = decide([ep("release.published")], published + 3600)
    kinds = {x.kind for x in d.values()}
    assert kinds == {"install", "announce"}
    assert all(x.verdict == gr.READY and x.facts["tag"] == "v0.1.3" for x in d.values())
    assert decide([ep("release.published")], published + 2 * 86400) == {}
    assert {x.kind for x in decide([ep("release.published")], published + 60,
                                    release={"jobs": ["install"]}).values()} == {"install"}
    pre = variant("release.published", "pre", {"githubPrerelease": True})
    assert decide([pre], published + 60) == {}


@pytest.mark.parametrize("compact", [False, True])
@pytest.mark.parametrize("etype, expected", [
    ("a:GitHubRelease", True),
    ("aegis:GitHubRelease", True),
    (gr.AEGIS + "GitHubRelease", True),
    ("a:GitHubIssue", False),
    (gr.AEGIS + "GitHubIssue", False),
])
def test_quipu_release_discovery_accepts_known_curie_and_iri_only(etype, expected, compact):
    """Exercise the real /query normalization and adapter discovery boundary."""
    now = ts("2026-10-20T22:41:34Z")
    raw = {"a": gr.AEGIS + "github.activity.release", "kind": "release.published",
           "at": "2026-10-20T21:41:34Z", "e": gr.AEGIS + "github.release.1",
           "etype": etype, "tag": "v0.1.3", "pre": False}
    if compact:
        raw["a"] = "a:github.activity.release"
        raw["e"] = "a:github.release.1"

    class RecordedQuipu(gr.QuipuFacts):
        def _post(self, path, body):
            assert path == "/query"  # no network or verdict writes
            q = body["query"]
            return {"rows": [] if "?etype" not in q else hour_counts([raw]) if "?hour" in q else [raw]}

        def _head(self):
            return 7

    cfg = config()
    facts = RecordedQuipu("https://quipu.example", cfg.graph, cfg.window_days)
    found = gr.Adapter(cfg, facts).handle({"now": now, "discover": True})
    want = sorted(gr.item_key(job, REPO, "release/v0.1.3", "github.release.1")
                  for job in ("install", "announce")) if expected else []
    assert sorted(found["items"]) == want


# ---------------------------------------------------------------- idempotency through chaski's emitter

def emitter_():
    return Emitter("github-routing", ["unused"], 86400, "hammond", event="work_requested",
                   from_verdict=gr.WAIT, to_verdict=gr.READY, baseline_emits=True, change_driven=True)


def test_replays_and_flaps_queue_one_request_per_item(tmp_path):
    conn = connect(tmp_path / "e.db")
    e = emitter_()
    cfg = config()
    facts = gr.FixtureFacts([ep(n) for n in BASE], [verdict("sattler")], {PR177: "lex"})
    adapter = gr.Adapter(cfg, facts)
    now = ts(GREEN_AT) + 600
    items = adapter.discover(now)
    first = adapter.evaluate(items, now)
    queued = observe(conn, e, first["records"], now, scope=set(first["scope"]))
    assert len(queued) == 1  # the merge; the review is not a candidate once reviewed
    for _ in range(3):  # replays of the same facts
        assert observe(conn, e, gr.Adapter(cfg, facts).evaluate(items, now)["records"], now,
                       scope=set(items)) == []
    # flap: CI goes pending (WAIT), then green again on the SAME head: same id, no new row
    pending = gr.Adapter(cfg, gr.FixtureFacts([ep("pull_request.opened")], [verdict("sattler")], {PR177: "lex"}))
    observe(conn, e, pending.evaluate(items, now)["records"], now + 1, scope=set(items))
    observe(conn, e, gr.Adapter(cfg, facts).evaluate(items, now)["records"], now + 2, scope=set(items))
    rows = conn.execute("SELECT event_id, payload FROM outbox").fetchall()
    assert len(rows) == 1
    payload = json.loads(rows[0][1])
    assert payload["work_kind"] == "merge" and payload["recipient"] is None  # lifecycle work, no lead
    assert payload["event_id"] == gr.request_id(gr.item_key("merge", REPO, "pr/177", HEAD))


def test_adapter_protocol_shapes():
    cfg = config()
    adapter = gr.Adapter(cfg, gr.FixtureFacts([ep(n) for n in BASE]))
    desc = adapter.describe()
    assert desc["graphs"] == [cfg.graph] and desc["types"] == [gr.AEGIS + "GitHubActivity"]
    now = ts(GREEN_AT) + 600
    routed = adapter.handle({"now": now, "route": [{"entity": gr.AEGIS + "github.activity.x",
                                                    "attribute": gr.AEGIS + "inGitHubRepository",
                                                    "value": {"ref": gr.AEGIS + "github.R_kgDOTvaTnA"}}]})
    assert routed == {"version": 1, "items": [gr.item_key("review", REPO, "pr/177", HEAD)]}
    stale = gr.item_key("review", REPO, "pr/177", "9" * 40)
    out = adapter.handle({"now": now, "items": [routed["items"][0], stale], "changes": []})
    assert out["scope"] == [routed["items"][0], stale]
    assert [r["item"] for r in out["records"]] == [routed["items"][0]]  # stale -> untracked
    assert set(out["next_checks"]) == {routed["items"][0]}
    assert out["next_checks"][routed["items"][0]] > now


def test_cli_fixture_dry_run(tmp_path):
    cfg = tmp_path / "routing.yaml"
    cfg.write_text(json.dumps({"version": 1, "graph": "https://camayoc.local/operational/github",
                               "administrator": "hammond", "members": ["scbrown"], "repos": {REPO: {}}}))
    fixture = tmp_path / "facts.json"
    fixture.write_text(json.dumps({"episodes": [{"episode": ep(n)} for n in BASE]}))
    base = [sys.executable, str(HERE / "github_routes.py"), "--config", str(cfg), "--fixture", str(fixture)]
    desc = json.loads(subprocess.run(base + ["--describe"], capture_output=True, text=True, check=True).stdout)
    assert desc["version"] == 1
    out = subprocess.run(base + ["--changes"], input=json.dumps({"now": ts(GREEN_AT) + 3600, "discover": True}),
                         capture_output=True, text=True, check=True)
    assert json.loads(out.stdout)["items"] == [gr.item_key("review", REPO, "pr/177", HEAD)]


def test_quipu_read_failure_is_unknown_not_empty():
    class Broken(gr.QuipuFacts):
        def _rows(self, sparql, limit=gr.KEYED_LIMIT):
            raise gr.FactsUnknown("down")
    adapter = gr.Adapter(config(), Broken("http://127.0.0.1:9", config().graph, 30))
    with pytest.raises(gr.FactsUnknown):
        adapter.handle({"now": 1.0e9, "discover": True})


def test_queries_are_bounded_to_the_one_graph_and_validated():
    q = gr.activity_query("https://camayoc.local/operational/github", REPO, "2026-10-01T00:00:00Z")
    assert "GRAPH <https://camayoc.local/operational/github>" in q and '"intigraph/camayoc"' in q
    # Speed: the repository comes before the class, and the group with the time
    # filter closes before any optional field.
    assert q.index("inGitHubRepository>") < q.index("GitHubActivity>")
    assert q.index('FILTER(STR(?at) >= "2026-10-01T00:00:00Z") } ') < q.index("OPTIONAL")
    with pytest.raises(ValueError):
        gr.activity_query("https://camayoc.local/operational/github", 'x/y" } DROP', "2026")
    vq = gr.verdict_query(config().graph, REPO, [gr.review_target(REPO, 177, HEAD)])
    assert "<https://w3id.org/intigraph/quipu/ns#Verdict>" in vq
    assert "<http://aegis.gastown.local/ontology/Verdict>" in vq
    assert "<https://w3id.org/intigraph/camayoc/core/ns#signature> ?sig" in vq
    assert f'VALUES ?target {{ "github:pr:intigraph/camayoc#177@{HEAD}" }}' in vq
    assert "STRSTARTS" not in vq and vq.endswith(f" LIMIT {gr.KEYED_LIMIT + 1}")
    with pytest.raises(ValueError):
        gr.verdict_query(config().graph, REPO, [gr.review_target("other/repo", 177, HEAD)])


def test_config_refuses_unknown_fields_and_needs_members():
    with pytest.raises(gr.ConfigError):
        gr.parse_config({"version": 1, "graph": "https://g.example/x", "administrator": "hammond",
                         "members": [], "repos": {REPO: {}}})
    with pytest.raises(gr.ConfigError):
        config(merge={"spacing": 10})
    assert config().repos[REPO].spacing_s == 600
    example = gr.load_config(HERE / "github-routing.example.yaml")
    assert example.repos["intigraph/quipu"].spacing_s == 600


def test_documented_emitter_definition_loads(tmp_path):
    import re as _re
    import textwrap

    import chaski
    doc = (HERE / "docs/github-routing.md").read_text()
    block = _re.search(r"```yaml\n(\s*emitters:.*?)```", doc, _re.S).group(1)
    path = tmp_path / "emitters.yaml"
    path.write_text(textwrap.dedent(block))
    [(e, sink)] = chaski.load_emitters(path)
    assert e.change_driven and e.from_verdict == gr.WAIT and e.to_verdict == gr.READY and e.baseline_emits
    assert set(sink) == {"graph", "command"}


# ---------------------------------------------------------------- the real quipu read path (HTTP)

HEAD_READ = "/changes?since=9223372036854775807&limit=1"


def hour_counts(rows):
    hours = [h for h, _ in {(r["at"][:13], r["a"]) for r in rows}]
    return [{"hour": h, "n": hours.count(h)} for h in sorted(set(hours))]


class FakeQuipu:
    """A local HTTP quipu answering /query by query shape and /verdict/verify
    from a trust table: QuipuFacts runs unmodified against it."""

    def __init__(self, activity_rows, verdict_rows, author_rows, trusted):
        import threading
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        fake = self
        self.verify_calls = []
        self.requests = []   # (path, X-Quipu-Operation, body)

        class H(BaseHTTPRequestHandler):
            def do_POST(self):  # noqa: N802
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                fake.requests.append((self.path, self.headers.get("X-Quipu-Operation"), body))
                if self.path == "/verdict/verify":
                    fake.verify_calls.append(body)
                    ok = trusted.get(body["verdict"], False)
                    out = {"trusted": ok, "signature_valid": ok,
                           "as_of": {"tx": 7, "at": "2026-10-27T18:55:00Z", "basis": "recorded"}}
                else:
                    q = body["query"]
                    rows = (author_rows if "authoredByAgent" in q else verdict_rows if "SELECT ?v ?target" in q
                            else hour_counts(activity_rows) if "?hour" in q else activity_rows)
                    out = {"rows": rows}
                self._reply(out)

            def do_GET(self):  # noqa: N802
                fake.requests.append((self.path, self.headers.get("X-Quipu-Operation"), None))
                self._reply({"records": [], "watermark_tx": 7})

            def _reply(self, out):
                data = json.dumps(out).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, *_):
                pass
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"

    def close(self):
        self.server.shutdown()


def stored_verdict(name, by, outcome="satisfied", sha=HEAD, sig="ab" * 32, **extra):
    return {"v": f"{gr.AEGIS}verdict.{name}", "target": gr.review_target(REPO, 177, sha), "outcome": outcome,
            "hash": "sha256:" + "0" * 64, "tier": "committed", "verifier": f"{gr.AEGIS}verifier/{by}",
            "sig": sig, **extra}


def quipu_decide(verdict_rows, author_rows, trusted):
    activity = [{k: v for k, v in r.items() if k != "ts"}
                for r in gr.rows_from_episodes([ep(n) for n in BASE])]
    fake = FakeQuipu(activity, verdict_rows, author_rows, trusted)
    try:
        cfg = config()
        facts = gr.QuipuFacts(fake.url, cfg.graph, 30)
        now = ts(GREEN_AT) + 600
        snap = facts.snapshot(REPO, now)
        return gr.evaluate_repo(cfg, cfg.repos[REPO], snap, [], now), snap, fake
    finally:
        fake.close()


def test_quipu_path_ambiguous_author_is_unknown_even_when_the_verdict_names_another():
    # Review repro: authors {hammond, malcolm}; malcolm's (trusted) verdict claims author sattler.
    v = stored_verdict("m1", "malcolm", authorAgent=gr.AEGIS + "agent/sattler")
    authors = [{"pr": PR177, "agent": gr.AEGIS + "agent/hammond"}, {"pr": PR177, "agent": gr.AEGIS + "agent/malcolm"}]
    d, snap, _ = quipu_decide([v], authors, {v["v"]: True})
    assert snap.authors[PR177] is gr.AMBIGUOUS
    assert not only(d, "merge")
    assert not only(d, "review")  # reviewed, by someone; never approved


def test_quipu_path_only_trusted_signed_verdicts_count():
    authors = [{"pr": PR177, "agent": gr.AEGIS + "agent/lex"}]
    good = stored_verdict("ok", "malcolm")
    d, _, fake = quipu_decide([good], authors, {good["v"]: True})
    item = gr.item_key("merge", REPO, "pr/177", HEAD)
    assert d[item].verdict == gr.READY
    assert fake.verify_calls[0]["verdict"] == good["v"] and fake.verify_calls[0]["predicate_id"] == gr.REVIEW_PREDICATE
    forged = stored_verdict("forged", "malcolm")
    d, _, _ = quipu_decide([forged], authors, {})  # signature does not verify against the registry
    assert item not in d
    unsigned = stored_verdict("unsigned", "malcolm", sig="")
    d, _, fake = quipu_decide([unsigned], authors, {unsigned["v"]: True})
    assert item not in d and fake.verify_calls == []
    stale = stored_verdict("stale", "malcolm", sha="4" * 40)
    d, _, fake = quipu_decide([stale], authors, {stale["v"]: True})
    assert item not in d and fake.verify_calls == []  # a verdict on another head is never even verified
    self_review = stored_verdict("self", "lex")
    d, _, _ = quipu_decide([self_review], authors, {self_review["v"]: True})
    assert item not in d

@pytest.mark.parametrize("field", ["etype", "a", "e", "thread"])
def test_quipu_unknown_curie_is_unknown_not_empty(field):
    raw = {"etype": "a:GitHubRelease", "e": "a:github.release.1"}
    raw[field] = "unknown:GitHubRelease"
    with pytest.raises(gr.FactsUnknown, match="unknown compact IRI prefix"):
        gr.normalize_row(raw)


@pytest.mark.parametrize('conclusion', ['failure', 'timed_out'])
def test_only_required_workflows_recruit_red_tasks(conclusion):
    red = variant('workflow_run.completed', 'red', {'githubConclusion': conclusion})
    now = ts('2026-10-27T19:10:00Z')
    assert only(decide([red], now, required_checks=['ci']), 'triage')
    assert not only(decide([red], now, required_checks=['other']), 'triage')
    assert not only(decide([red], now), 'triage')


@pytest.mark.parametrize('conclusion', ['success', 'cancelled', 'startup_failure', 'action_required'])
def test_other_workflow_outcomes_do_not_recruit_red_tasks(conclusion):
    run = variant('workflow_run.completed', conclusion, {'githubConclusion': conclusion})
    assert not only(decide([run], ts(GREEN_AT) + 3600, required_checks=['ci']), 'triage')


# ---------------------------------------------------------------- bounded, attributed Quipu reads

def _red_main_rows():
    red = variant("workflow_run.completed", "red", {"githubConclusion": "failure"})
    return [{k: v for k, v in r.items() if k != "ts"} for r in gr.rows_from_episodes([red])]


def _assert_bounded(query, graph):
    assert f"GRAPH <{graph}>" in query and "GRAPH ?" not in query
    assert "CONTAINS" not in query
    assert " LIMIT " in query


def test_triage_only_reads_are_bounded_keyed_and_attributed():
    """The default-branch triage consumer: only workflow/check runs of the one
    github graph, a declared LIMIT, no verdict or author scan, and an
    X-Quipu-Operation label on every request."""
    cfg = config(enabled_kinds=["triage"], required_checks=["ci"], merge={"enabled": False})
    assert gr.operation_label(cfg) == "github-main-red"
    assert gr.operation_label(config()) == "github-routes"
    fake = FakeQuipu(_red_main_rows(), [], [], {})
    try:
        facts = gr.QuipuFacts(fake.url, cfg.graph, 30, operation=gr.operation_label(cfg))
        now = ts("2026-10-27T19:10:00Z")
        routed = gr.Adapter(cfg, facts).handle({"now": now, "discover": True})
    finally:
        fake.close()
    assert routed["items"] == [gr.item_key("triage", REPO, "branch/main", MAIN_SHA)]
    assert [p for p, _, _ in fake.requests] == [HEAD_READ, "/query", "/query"]
    assert {op for _, op, _ in fake.requests} == {"github-main-red"}
    count = fake.requests[1][2]["query"]
    _assert_bounded(count, cfg.graph)
    path, operation, body = fake.requests[2]
    q = body["query"]
    assert path == "/query" and operation == "github-main-red"
    _assert_bounded(q, cfg.graph)
    assert "GRAPH ?g" not in q and "STRSTARTS" not in q
    assert f"GRAPH <{cfg.graph}>" in q and q.endswith(f" LIMIT {gr.SLICE_LIMIT + 1}")
    # Speed: one branch for each type, never a VALUES list or a filter on the type.
    for query in (count, q):
        assert "VALUES" not in query and "STR(?etype)" not in query
        assert (f"{{ {{ ?e a <{gr.AEGIS}GitHubWorkflowRun> . BIND(<{gr.AEGIS}GitHubWorkflowRun> AS ?etype) }} UNION "
                f"{{ ?e a <{gr.AEGIS}GitHubCheckRun> . BIND(<{gr.AEGIS}GitHubCheckRun> AS ?etype) }} }}") in query
    assert "authoredByAgent" not in q and "targetRef" not in q
    assert "githubState" not in q and "githubMergeable" not in q and "onGitHubThread" not in q


def test_pr_check_trigger_reads_only_runs_and_pr_heads(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["/bin/pr-check-failure-trigger.py", "--changes"])
    cfg = config()
    fake = FakeQuipu(_red_main_rows(), [], [], {})
    try:
        facts = gr.QuipuFacts(fake.url, cfg.graph, 1)
        assert facts.snapshot(REPO, ts("2026-10-27T19:10:00Z")).rows[0]["sha"] == MAIN_SHA
    finally:
        fake.close()
    assert [p for p, _, _ in fake.requests] == [HEAD_READ, "/query", "/query"]
    path, operation, body = fake.requests[2]
    assert (path, operation) == ("/query", "github-pr-check-red")
    q = body["query"]
    _assert_bounded(q, cfg.graph)
    assert "STRSTARTS" not in q and "githubMergeable" not in q and "onGitHubThread" not in q
    assert re.findall(r"\?e a <([^>]+)>", q) == [gr.AEGIS + t for t in gr.PR_CHECK_TYPES]
    assert "GitHubPullRequest" in q and "githubState" in q and "githubNumber" in q
    assert all("?" + field in q for field in ("sha", "base", "name", "attempt", "status", "conclusion", "url"))


def test_review_queries_reject_invalid_graph():
    with pytest.raises(ValueError):
        gr.author_query("?g", [PR177])
    with pytest.raises(ValueError):
        gr.verdict_query("?g", REPO, [gr.review_target(REPO, 177, HEAD)])


def test_pr_rule_reads_key_verdicts_and_authors_by_exact_values():
    authors = [{"pr": PR177, "agent": gr.AEGIS + "agent/lex"}]
    good = stored_verdict("ok", "malcolm")
    d, _, fake = quipu_decide([good], authors, {good["v"]: True})
    assert d[gr.item_key("merge", REPO, "pr/177", HEAD)].verdict == gr.READY
    queries = [b["query"] for p, _, b in fake.requests if p == "/query"]
    assert len(queries) == 4  # activity count, activity, verdicts of the open heads, authors of the open PRs
    for q in queries:
        _assert_bounded(q, config().graph)
    assert "STRSTARTS" not in queries[2] and f'"{gr.review_target(REPO, 177, HEAD)}"' in queries[2]
    assert f"VALUES ?pr {{ <{PR177}> }}" in queries[3]
    assert {op for _, op, _ in fake.requests} == {"github-routes"}


def test_no_open_heads_issue_no_verdict_or_author_read():
    fake = FakeQuipu(_red_main_rows(), [], [], {})
    try:
        cfg = config(required_checks=["ci"])
        gr.QuipuFacts(fake.url, cfg.graph, 30).snapshot(REPO, ts("2026-10-27T19:10:00Z"), cfg.repos[REPO].enabled_kinds)
    finally:
        fake.close()
    assert [p for p, _, _ in fake.requests] == [HEAD_READ, "/query", "/query"]


class Sliced(gr.QuipuFacts):
    """Answers activity reads from `stored` (activity, time), applying the time
    bounds of the query text the way Quipu does: as text."""

    def __init__(self, stored):
        super().__init__("https://quipu.example", config().graph, 30)
        self.stored, self.reads, self.answer = stored, [], lambda n, out: out

    def _send(self, path, body):
        if body is None:
            return {"watermark_tx": 41}
        q = body["query"]
        since, until = (re.findall(r'STR\(\?at\) '+op+' "([^"]*)"', q) for op in (">=", "<"))
        rows = [{"a": a, "at": at} for a, at in self.stored
                if at >= since[0] and all(at < u for u in until)]
        if "?hour" in q:
            assert body["tx"] == 41
            return {"rows": hour_counts(rows)}
        self.reads.append((since[0], until[0] if until else None, body["tx"]))
        return self.answer(len(self.reads), {"rows": rows})

    def read(self):
        return self._activity(REPO, "2026-10-01T00:30:00Z", ("GitHubWorkflowRun",))


def test_activity_slices_lose_nothing_and_repeat_nothing_at_their_edges(monkeypatch):
    monkeypatch.setattr(gr, "SLICE_TARGET", 2)
    monkeypatch.setattr(gr.activity_slices, "__defaults__", (2,))
    edges = ["2026-10-01T00:29:59Z",   # before the window
             "2026-10-01T00:30:00Z", "2026-10-01T00:59:59Z", "2026-10-01T00:59:59.999Z",
             "2026-10-01T01:00:00Z", "2026-10-01T01:00:00.000Z", "2026-10-01T01:59:59Z",
             "2026-10-02T00:00:00Z", "2026-10-09T23:59:59+02:00", "2026-10-10T00:00:00Z", "2027-01-01T00:00:00Z"]
    facts = Sliced([(f"a{i}", at) for i, at in enumerate(edges)] + [("twice", edges[4]), ("twice", edges[7])])
    rows = facts.read()
    assert sorted((r["a"], r["at"]) for r in rows) == sorted(x for x in facts.stored if x[1] >= "2026-10-01T00:30:00Z")
    # Newest first, each slice ending where the one before it began, one state.
    assert len(facts.reads) > 3 and {tx for _, _, tx in facts.reads} == {41}
    assert facts.reads[0][1] is None and facts.reads[-1][0] == "2026-10-01T00:30:00Z"
    assert all(b[1] == a[0] > b[0] for a, b in zip(facts.reads, facts.reads[1:]))


def test_activity_slices_are_whole_hours_up_to_the_target():
    hours = {"2026-10-01T05": 3, "2026-10-01T04": 3, "2026-10-01T03": 9, "2026-10-01T01": 1, "2026-09-30T23": 4}
    since = "2026-09-30T23:10:00Z"
    assert gr.activity_slices(hours, since, 6) == [
        ("2026-10-01T04", None, 6), ("2026-10-01T03", "2026-10-01T04", 9), (since, "2026-10-01T03", 5)]
    assert gr.activity_slices({}, since) == []


def test_an_activity_about_an_unlisted_type_is_incomplete_not_a_silent_gap():
    """All kinds: the count takes every GitHub type, the slices only the named ones."""
    count = gr.activity_hours_query(config().graph, REPO, "2026")
    q = gr.activity_query(config().graph, REPO, "2026")
    assert f'?e a ?etype . FILTER(STRSTARTS(STR(?etype), "{gr.AEGIS}GitHub"))' in count and "AS ?etype" not in count
    assert re.findall(r"\?e a <([^>]+)>", q) == [gr.AEGIS + t for t in gr.GITHUB_TYPES]
    assert "?e a ?etype" not in q and set(gr.PR_CHECK_TYPES) < set(gr.GITHUB_TYPES)
    stored = [{"a": "known", "at": "2026-10-02T00:00:00Z", "etype": "GitHubIssue"},
              {"a": "new", "at": "2026-10-02T00:01:00Z", "etype": "GitHubNewThing"}]

    class Typed(gr.QuipuFacts):
        def _send(self, path, body):
            if body is None:
                return {"watermark_tx": 41}
            named = re.findall(r"\?e a <[^>]*/(\w+)>", body["query"])
            rows = [r for r in stored if not named or r["etype"] in named]
            return {"rows": hour_counts(rows) if "?hour" in body["query"] else rows}
    facts = Typed("https://quipu.example", config().graph, 30)
    with pytest.raises(gr.FactsUnknown, match="incomplete: activity slice 1 of 1: 1 of 2 activities"):
        facts.snapshot(REPO, 1.0e9)
    stored.pop()
    assert [r["a"] for r in facts.snapshot(REPO, 1.0e9).rows] == ["known"]


def test_an_activity_with_two_times_in_one_slice_is_not_a_short_slice():
    facts = Sliced([("twice", "2026-10-02T00:00:00Z"), ("twice", "2026-10-02T03:00:00Z")])
    assert len(facts.read()) == 2 and len(facts.reads) == 1


@pytest.mark.parametrize("why, answer", [
    ("timed out", None),
    ("truncated", lambda out: {**out, "truncated": True}),
    ("LIMIT", lambda out: {"rows": out["rows"] * (gr.SLICE_LIMIT + 1)}),
    ("0 of 1 activities", lambda out: {"rows": []}),
    ("incomplete", lambda out: {"error": "deadline"}),
])
def test_a_slice_that_fails_or_falls_short_makes_the_whole_read_unknown(monkeypatch, why, answer):
    monkeypatch.setattr(gr.activity_slices, "__defaults__", (1,))
    facts = Sliced([(f"a{h}", f"2026-10-02T0{h}:00:00Z") for h in range(4)])

    def second(n, out):
        if n != 2:
            return out
        if answer is None:
            raise gr.FactsUnknown("timed out")
        return answer(out)
    facts.answer = second
    with pytest.raises(gr.FactsUnknown, match="incomplete: activity slice 2 of 4: .*" + why):
        facts.read()
    assert len(facts.reads) == 2  # it stops there: no retry, no older slice


@pytest.mark.parametrize("head", [{}, {"watermark_tx": None}, {"watermark_tx": True}, {"watermark_tx": 0}, []])
def test_activity_is_unknown_without_the_newest_transaction(head):
    class NoHead(Sliced):
        def _send(self, path, body):
            return head if body is None else super()._send(path, body)
    facts = NoHead([("a", "2026-10-02T00:00:00Z")])
    with pytest.raises(gr.FactsUnknown, match="transaction"):
        facts.read()
    assert facts.reads == []


@pytest.mark.parametrize("counts, why", [
    ([{"hour": "2026-10-02T00", "n": gr.ACTIVITY_LIMIT}, {"hour": "2026-10-02T01", "n": 1}], "LIMIT"),
    ([{"hour": None, "n": 1}], "unreadable"), ([{"hour": "2026-10-02T00", "n": "many"}], "unreadable"),
    ([{"hour": "2026-10-02T00", "n": 1}] * 2, "unreadable"),
])
def test_too_many_or_unreadable_activity_counts_are_unknown(counts, why):
    class Counted(gr.QuipuFacts):
        def _send(self, path, body):
            return {"watermark_tx": 41} if body is None else {"rows": counts}
    with pytest.raises(gr.FactsUnknown, match=why):
        Counted("https://quipu.example", config().graph, 30).snapshot(REPO, 1.0e9, ("triage",))


def test_repository_lookup_is_chunked_exact_keys():
    seen = []

    class Rec(gr.QuipuFacts):
        def _post(self, path, body):
            seen.append(body["query"])
            return {"rows": [{"name": REPO}]}
    iris = {f"{gr.AEGIS}github.activity.{i}" for i in range(gr.VALUES_MAX * 2 + 1)}
    assert Rec("https://quipu.example", config().graph, 30).repos_of(iris) == {REPO}
    assert len(seen) == 3
    for q in seen:
        _assert_bounded(q, config().graph)
        assert q.count("<" + gr.AEGIS + "github.activity.") <= gr.VALUES_MAX


def test_client_deadline_is_below_the_server_deadline_and_fails_as_unknown():
    import threading
    import time
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    assert gr.QUIPU_TIMEOUT_S < gr.QUIPU_SERVER_DEADLINE_S
    assert gr.QuipuFacts("https://quipu.example", config().graph, 30).timeout == gr.QUIPU_TIMEOUT_S
    for bad in (0, gr.QUIPU_SERVER_DEADLINE_S, 60, True):
        with pytest.raises(ValueError):
            gr.QuipuFacts("https://quipu.example", config().graph, 30, timeout=bad)
    release = threading.Event()

    class Slow(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802
            release.wait(5)

        do_POST = do_GET  # noqa: N815

        def log_message(self, *_):
            pass
    server = ThreadingHTTPServer(("127.0.0.1", 0), Slow)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        facts = gr.QuipuFacts(f"http://127.0.0.1:{server.server_address[1]}", config().graph, 30, timeout=0.2)
        start = time.monotonic()
        with pytest.raises(gr.FactsUnknown, match="timed out"):
            facts.snapshot(REPO, 1.0e9, ("triage",))
        assert time.monotonic() - start < 2
    finally:
        release.set()
        server.shutdown()


def test_cli_rejects_a_client_deadline_at_the_server_deadline(tmp_path):
    cfg = tmp_path / "routing.yaml"
    cfg.write_text(json.dumps({"version": 1, "graph": "https://camayoc.local/operational/github",
                               "administrator": "hammond", "members": ["scbrown"], "repos": {REPO: {}}}))
    out = subprocess.run([sys.executable, str(HERE / "github_routes.py"), "--config", str(cfg), "--quipu",
                          "http://127.0.0.1:9", "--quipu-timeout", "15", "--changes"],
                         input="{}", capture_output=True, text=True)
    assert out.returncode == 2 and "deadline" in out.stderr
