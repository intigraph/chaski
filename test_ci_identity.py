"""Which CI results still count when workflows or jobs share a name.

Synthetic rows only: no network, no Quipu. Every case runs in both arrival
orders, because rows carry no promise about the order they were stored in.
"""
from __future__ import annotations

import random

import pytest

import github_routes as gr
from test_github_routes import HEAD, PR177, REPO, config, ep, ts, verdict

SHA2 = "b" * 40
T = "2026-10-27T{:02}:00:00Z".format


def row(etype, e, at, conclusion, run, *, job=None, attempt=None, sha=HEAD, name="test", base="fix/x",
        kind=None, repo=REPO, **facts):
    prefix = {"GitHubWorkflowRun": "workflow_run", "GitHubCheckRun": "check_run"}[etype]
    url = f"https://github.com/{repo}/actions/runs/{run}" + (f"/job/{job}" if job else "") if run else None
    return gr.normalize_row({
        "a": gr.AEGIS + f"act.{e}.{at}.{conclusion}.{attempt}", "e": gr.AEGIS + e, "etype": gr.AEGIS + etype,
        "kind": kind or f"{prefix}.{'completed' if conclusion else 'requested'}", "at": at, "sha": sha,
        "status": "completed" if conclusion else "queued", "conclusion": conclusion, "attempt": attempt,
        "name": name, "base": base, "url": url, **facts})


def job(e, at, conclusion, run=101, app=15368, **kw):
    return row("GitHubCheckRun", f"CR_{e}", at, conclusion, run, job=e if run else None, app=app, **kw)


def flow(run, at, conclusion, created=None, attempt=1, workflow=1, event="push", name="CI", **kw):
    return row("GitHubWorkflowRun", f"WFR_{run}", at, conclusion, run, attempt=attempt, name=name,
               workflow=workflow, event=event, run_created=created or at, **kw)


def both_orders(rows):
    return [rows, rows[::-1]]


def states(rows, **kw):
    out = {gr.ci_state(r, HEAD, (), repo=REPO, **kw)["state"] for r in both_orders(rows)}
    assert len(out) == 1, out
    return out.pop()


# ---------------------------------------------------------------- jobs

def test_a_passing_job_of_another_run_never_hides_a_failure():
    rows = [job(1, T(1), "failure", run=101), job(2, T(2), "success", run=202)]
    assert states(rows) == "red"
    for r in both_orders(rows):
        assert len(gr.ci_state(r, HEAD, (), repo=REPO)["checks"]) == 2
    assert states(rows + [flow(101, T(1), "failure"), flow(202, T(2), "success", workflow=2)]) == "red"


RERUN = [flow(101, T(2), "failure"), job(1, T(1), "failure"),
         flow(101, T(4), "success", created=T(2), attempt=2, started=T(3)), job(2, T(4), "success")]


def test_a_true_rerun_clears_its_own_failure():
    assert states(RERUN) == "green"
    # Either edge of the attempt is enough: the first completion may be missing.
    assert states(RERUN[1:]) == "green"
    no_start = [dict(r, started=None) for r in RERUN]
    assert states(no_start) == "green"


def test_a_rerun_that_fails_again_stays_red_and_a_third_attempt_can_pass():
    again = [*RERUN[:2], flow(101, T(4), "failure", created=T(2), attempt=2, started=T(3)), job(2, T(4), "failure")]
    assert states(again) == "red"
    assert states([*again, flow(101, T(6), "success", created=T(2), attempt=3, started=T(5)),
                   job(3, T(6), "success")]) == "green"


@pytest.mark.parametrize("why, rows", [
    ("no attempt is known", [job(1, T(1), "failure"), job(2, T(4), "success")]),
    ("one attempt, two jobs of one name", [flow(101, T(5), "failure"), job(1, T(1), "failure"),
                                           job(2, T(4), "success")]),
    ("the pass came before the rerun", [*RERUN[:3], job(2, T(1), "success")]),
    ("the rerun has not finished", [*RERUN[:2], flow(101, T(3), None, created=T(2), attempt=2, started=T(3)),
                                    job(2, T(3), None)]),
    ("the rerun was skipped", [*RERUN[:3], job(2, T(4), "skipped")]),
    ("the job has another name", [*RERUN[:3], job(2, T(4), "success", name="lint")]),
    ("only one of two jobs ran again", [*RERUN, job(3, T(1), "success")]),
    ("the run belongs to another commit", [dict(r, sha=SHA2) if "WFR" in r["e"] else r for r in RERUN]),
])
def test_an_unproven_rerun_clears_nothing(why, rows):
    assert states(rows) == "red", why


def test_a_job_at_the_second_an_attempt_changes_belongs_to_neither():
    """dearing's case: twins of attempt 1, and attempt 2 starts as it ends."""
    twins = [flow(101, T(2), "failure"), job(1, T(1), "failure"), job(2, T(2), "success")]
    second = {"created": T(2), "attempt": 2}
    assert states([*twins, flow(101, T(4), "success", started=T(2), **second)]) == "red"
    assert states([*twins, flow(101, T(4), "success", started=T(3), **second)]) == "red"
    # Only one edge is known, and the pass sits on it.
    assert states([*twins[1:], flow(101, T(4), "success", started=T(2), **second)]) == "red"
    assert states([*twins, flow(101, T(4), "success", **second)]) == "red"
    # The same tie does not stop a real rerun that ends later.
    real = [*twins[:2], flow(101, T(4), "success", started=T(2), **second), job(2, T(3), "success")]
    assert states(real) == "green"
    # A failure on the tie may be from either attempt, so it stays.
    assert states([twins[0], job(1, T(2), "failure"), *real[2:]]) == "red"
    # Known and different edges place a job on either of them.
    edges = [flow(101, T(2), "failure"), job(1, T(2), "failure"),
             flow(101, T(4), "success", started=T(3), **second), job(2, T(3), "success")]
    assert states(edges) == "green"


def test_jobs_of_an_attempt_missing_from_the_facts_clear_nothing():
    """Two reruns of the passing twin are not one rerun of both."""
    rows = [flow(101, T(2), "failure"), job(1, T(1), "failure"), job(2, T(1), "success"),
            job(3, T(4), "success"), job(4, T(7), "success"),
            flow(101, T(8), "success", created=T(2), attempt=3, started=None)]
    assert states(rows) == "red"
    assert states([*RERUN[:2], job(2, T(4), "success")]) == "red"  # attempt 2 itself is not known yet
    # Attempt 2 has no end, so the last pass may be from an attempt nobody stored.
    assert states([*RERUN[:2], flow(101, T(3), None, created=T(2), attempt=2, started=T(3)),
                   job(2, T(4), "success")]) == "red"


def test_reruns_of_different_twins_do_not_clear_each_other():
    rows = [flow(101, T(2), "failure"), job(1, T(1), "failure"), job(2, T(1), "failure"),
            flow(101, T(5), "failure", created=T(2), attempt=2, started=T(3)), job(3, T(4), "failure"),
            flow(101, T(8), "success", created=T(2), attempt=3, started=T(6)), job(4, T(7), "success")]
    assert states(rows) == "red"


def random_run(rnd):
    """One run with same-named jobs, on a clock coarse enough for ties, some
    rows missing, sometimes a newer passing run of the workflow. Returns the
    rows and the stored jobs whose own latest result is a failure. A rerun job
    takes at least one tick; nothing starts and passes in the same second."""
    slots, clock, rows, n, latest = rnd.choice((1, 2, 2, 3)), 1, [], 0, {}
    for attempt in range(1, rnd.choice((1, 2, 2, 3)) + 1):
        start, ran = clock, range(slots) if attempt == 1 else rnd.sample(range(slots), rnd.randint(1, slots))
        for slot in ran:
            n, end = n + 1, start + rnd.randint(attempt > 1, 2)
            latest[slot] = (f"CR_{n}", rnd.choice(("success", "failure")))
            if rnd.random() < 0.85:
                rows.append(job(n, T(end), latest[slot][1]))
            clock = max(clock, end)
        clock += rnd.randint(0, 1)
        result = "failure" if any(c == "failure" for _, c in latest.values()) else "success"
        rows.append(flow(101, T(clock), result, created=T(1), attempt=attempt,
                         started=rnd.choice((T(start), T(start), None))))
        if rnd.random() < 0.2:
            rows.pop()
        clock += rnd.randint(0, 1)
    if rnd.random() < 0.5:
        rows.append(flow(202, T(23), "success", created=T(22)))
    rnd.shuffle(rows)
    stored = {r["e"].removeprefix(gr.AEGIS) for r in rows}
    return rows, {e for e, c in latest.values() if c == "failure" and e in stored}


def test_no_unresolved_failure_is_ever_dropped():
    rnd, cleared = random.Random(9), 0
    for _ in range(4000):
        rows, failing = random_run(rnd)
        kept = {r["e"].removeprefix(gr.AEGIS) for r in gr.current_runs(rows, REPO)}
        assert failing <= kept, rows
        failed = {r["e"].removeprefix(gr.AEGIS) for r in rows if r["conclusion"] == "failure"}
        cleared += bool(failed - kept)
    assert cleared > 500  # the rule still clears real reruns


def test_a_job_is_replaced_only_through_its_own_sound_run():
    def kept(rows):
        found = {tuple(sorted(r["e"][-4:] for r in gr.current_runs(o, REPO) if "CR_" in r["e"]))
                 for o in both_orders(rows)}
        assert len(found) == 1
        return found.pop()

    assert kept(RERUN) == ("CR_2",)
    for unsound in ({"sha": SHA2}, {"name": "CI", "workflow": 9}):  # another commit; contradicting IDs
        extra = [dict(RERUN[0], **unsound)] if "workflow" in unsound else []
        rows = [dict(r, **unsound) if "sha" in unsound and "WFR" in r["e"] else r for r in RERUN]
        assert kept(rows + extra) == ("CR_1", "CR_2"), unsound


def test_a_job_missing_from_the_facts_cannot_make_the_run_green():
    """Only the passing twin ran again, and its first pass was never stored.
    The run still ends in failure, so the pass does not repair the other job,
    even after a newer run replaces the state of this one."""
    twin = [*RERUN[:2], flow(101, T(4), "failure", created=T(2), attempt=2, started=T(3)), job(2, T(4), "success")]
    newer = flow(202, T(6), "success", created=T(5))
    assert states(twin) == "red"
    assert states([*twin, newer]) == "red"
    for rows in both_orders([*twin, newer]):
        assert {r["e"][-5:] for r in gr.current_runs(rows, REPO)} == {"R_202", "/CR_1", "/CR_2"}
    # Once the run itself passes, every job of it is repaired.
    fixed = flow(101, T(8), "success", created=T(2), attempt=3, started=T(7))
    assert states([*twin, fixed]) == "green"
    assert states([*twin, fixed, newer]) == "green"
    # A rerun that failed itself repairs nothing, whatever the run says later.
    again = [*RERUN[:2], flow(101, T(4), "failure", created=T(2), attempt=2, started=T(3)),
             job(2, T(4), "failure"), fixed]
    assert {"/CR_1", "/CR_2"} <= {r["e"][-5:] for r in gr.current_runs(again, REPO)}
    # Controls: a true rerun, and a run without a failed job.
    assert states([*RERUN, newer]) == "green"
    assert states([RERUN[0], newer]) == "green"


@pytest.mark.parametrize("facts", [{"app": 7}, {"run": None}, {"repo": "someone/else"}])
def test_a_failure_without_a_proven_run_is_unknown_and_never_green(facts):
    failed = job(1, T(1), "failure", **facts)
    assert states([failed]) == "unknown"
    assert states([failed, job(2, T(4), "success", **facts)]) == "unknown"
    assert states([failed, job(3, T(2), "failure", run=5)]) == "red"  # a known failure still shows


def test_an_old_job_without_an_app_is_known_by_its_actions_url():
    assert states([*RERUN[:1], job(1, T(1), "failure", app=None), RERUN[2], job(2, T(4), "success")]) == "green"


# ---------------------------------------------------------------- separate workflow runs of one commit

def test_only_the_same_workflow_and_event_clear_a_failed_run():
    failed = flow(101, T(1), "failure")
    assert states([failed, flow(202, T(2), "success")]) == "green"
    for other in ({"workflow": 2}, {"event": "workflow_dispatch"}, {"base": "fix/y"}, {"conclusion": "skipped"},
                  {"conclusion": "cancelled"}, {"conclusion": None}, {"created": "soon"}):
        newer = {"conclusion": "success", **other}
        assert states([failed, flow(202, T(2), newer.pop("conclusion"), **newer)]) == "red", other


def test_a_run_pass_does_not_clear_a_failed_job_of_another_run():
    assert states([flow(101, T(1), "failure"), job(1, T(1), "failure"), flow(202, T(2), "success")]) == "red"


def test_creation_decides_which_run_is_newer_not_the_finish():
    stale_pass = flow(101, T(9), "success", created=T(1))
    assert states([stale_pass, flow(202, T(3), "failure", created=T(2))]) == "red"
    assert states([flow(101, T(9), "failure", created=T(1)), flow(202, T(3), "success", created=T(2))]) == "green"


def test_a_run_approved_late_is_as_old_as_its_first_attempt():
    """GitHub gives a held run a new creation time when it is approved."""
    held = flow(101, T(1), "action_required")
    approved = flow(101, T(6), "success", created=T(5), attempt=2)
    assert states([held, approved]) == "green"
    assert states([held, approved, flow(202, T(4), "failure", created=T(3))]) == "red"
    # Its first attempt is not in the facts, so its creation is not proven.
    assert states([approved, flow(202, T(4), "failure", created=T(3))]) == "red"
    # A later bound still proves that a run is the older one.
    late = flow(101, T(6), "failure", created=T(5), attempt=2)
    assert states([late, flow(202, T(8), "success", created=T(7))]) == "green"
    assert states([late, flow(202, T(8), "success", created=T(4))]) == "red"


def test_a_tie_clears_nothing():
    assert states([flow(101, T(3), "failure", created=T(1)), flow(202, T(4), "success", created=T(1))]) == "red"
    same = [flow(101, T(1), "failure"), flow(101, T(1), "success")]
    assert states(same) == "red"


def test_equal_instants_written_differently_do_not_conflict():
    a, b = flow(101, T(2), None, created="2026-10-27T01:00:00Z"), flow(
        101, T(3), "success", created="2026-10-27T02:00:00.000+01:00")
    assert states([a, b]) == "green"


@pytest.mark.parametrize("old, new, state", [
    ("177", "177", "green"), ("177", "180", "red"), (None, "177", "red"), (None, None, "red"),
    ("177,180", "177,180", "red")])  # two PRs of one head: which one ran is not shown
def test_pull_request_runs_need_the_same_single_pr(old, new, state):
    assert states([flow(101, T(1), "failure", event="pull_request", prs=old),
                   flow(202, T(2), "success", event="pull_request", prs=new)]) == state


def test_conflicting_facts_are_never_green():
    a, b = flow(101, T(1), None), flow(101, T(2), "success", workflow=2)
    assert states([a, b]) == "unknown"
    twice = [flow(101, T(1), "success"), dict(flow(101, T(2), "success"), e=gr.AEGIS + "WFR_other")]
    assert states(twice) == "unknown"


def test_an_old_run_without_a_workflow_is_unknown_only_when_it_failed():
    legacy = {"workflow": None, "event": None}
    assert states([flow(101, T(1), "success", **legacy)]) == "green"
    assert states([flow(101, T(1), "failure", **legacy), flow(202, T(2), "success")]) == "unknown"
    assert states([flow(101, T(1), "failure"), flow(202, T(2), "success", **legacy)]) == "red"
    # A rerun is the same run, so it needs no workflow ID.
    assert states([flow(101, T(1), "failure", **legacy),
                   flow(101, T(2), "success", created=T(1), attempt=2, **legacy)]) == "green"


# ---------------------------------------------------------------- an approved PR

def merge_decisions(rows):
    cfg = config()
    snap = gr.FixtureFacts([ep("pull_request.opened")], [verdict("sattler")], {PR177: "lex"}).snapshot(REPO, 0)
    snap.rows += rows
    now = ts("2026-10-28T00:00:00Z")
    decisions = gr.evaluate_repo(cfg, cfg.repos[REPO], snap, [], now)
    [record] = gr.flow_summary(cfg, {REPO: snap}, now)["records"]
    return {d.verdict for d in decisions.values() if d.kind == "merge"}, record["state"]


@pytest.mark.parametrize("rows, flow_state", [
    ([job(1, T(20), "failure", run=101), job(2, T(21), "success", run=202)], "red"),
    ([job(1, T(20), "failure", run=None), job(2, T(21), "success", run=None)], "UNKNOWN")])
def test_an_approved_pr_with_a_hidden_failure_is_not_merge_ready(rows, flow_state):
    for r in both_orders(rows):
        assert merge_decisions(r) == ({gr.WAIT}, flow_state)
    assert merge_decisions(rows[1:]) == ({gr.READY}, "approved")


# ---------------------------------------------------------------- default branch

def health(rows, want_failed, want_unknown=()):
    cfg = config(required_checks=["CI"])
    for r in both_orders(rows):
        got = gr.branch_health(cfg.repos[REPO], r)
        assert [sorted(x["run_id"][1] for x in got[k]) for k in ("failed", "unknown")] == [
            sorted(want_failed), sorted(want_unknown)]
        triage = [d for d in gr.evaluate_repo(cfg, cfg.repos[REPO], gr.Snapshot(r), [], ts(T(23))).values()
                  if d.kind == "triage"]
        assert sorted(f["url"].rsplit("/", 1)[1] for d in triage for f in d.facts["failed"]) == sorted(want_failed)


def main(run, at, conclusion, sha=SHA2, **kw):
    return flow(run, at, conclusion, base="main", sha=sha, **kw)


def test_default_branch_health_follows_one_workflow_and_event_across_commits():
    failed = main(101, T(1), "failure", sha=HEAD)
    health([failed, main(202, T(2), "success")], [])
    health([failed, main(202, T(2), "failure")], ["202"])
    health([failed, main(202, T(2), "success", workflow=2)], ["101"])
    health([failed, main(202, T(2), "success", event="workflow_dispatch")], ["101"])
    health([failed, main(202, T(2), "cancelled")], ["101"])
    # A stale failure that finishes last does not reverse a newer pass.
    health([main(101, T(9), "failure", sha=HEAD, created=T(1)), main(202, T(3), "success", created=T(2))], [])


def test_old_failures_on_main_are_reported_but_start_no_repair():
    legacy = main(101, T(1), "failure", sha=HEAD, workflow=None, event=None)
    health([legacy], [], ["101"])
    health([legacy, main(202, T(2), "success")], [], ["101"])
    health([legacy, main(202, T(2), "failure", workflow=2)], ["202"], ["101"])  # the known one still counts
    cfg = config(required_checks=["CI"])
    snap = gr.FixtureFacts([ep("pull_request.opened")], [], None).snapshot(REPO, 0)
    snap.rows.append(legacy)
    [branch] = gr.flow_summary(cfg, {REPO: snap}, ts(T(23)))["default_branches"]
    assert (branch["branch"], branch["failed"], [r["head"] for r in branch["unknown"]]) == ("main", [], [HEAD])


def test_a_fork_branch_named_main_is_not_the_default_branch():
    health([main(101, T(1), "failure", event="pull_request", prs="177")], [])
