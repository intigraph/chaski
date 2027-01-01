"""One review request for a held pull request whose job has finished."""
from __future__ import annotations

import datetime as dt
import json
from dataclasses import replace

import pytest

import emitter as em
import pr_lifecycle as pl

REPO, OTHER = "example/widget", "example/gadget"
H1, H2, H3, BASE = "a" * 40, "b" * 40, "c" * 40, "d" * 40
NOW = dt.datetime(2026, 11, 27, 8, 0, tzinfo=dt.timezone.utc)
SINCE = NOW - dt.timedelta(hours=6)
ASK = [("review", "held-unreviewed")]
GATE = {"name": "hold-gate", "state": "FAILURE", "required": True}
BUILD = {"name": "Build", "state": "SUCCESS", "required": True}


def pr(**kw):
    base = {"repo": REPO, "number": 7, "draft": False, "author": "dev", "author_association": "OWNER",
            "author_is_bot": False, "head_ref": "wt/eph-task-abc123", "head_ref_oid": kw.get("head", H1),
            "cross_repository": False, "title": "feat: widget (demo-abc1)", "body": "", "head": H1,
            "labels": ["hold"], "labels_complete": True, "review_mode": "none",
            "updated_at": (NOW - dt.timedelta(hours=1)).isoformat(),
            "last_commit_at": (NOW - dt.timedelta(hours=2)).isoformat(),
            "checks": [GATE, BUILD], "checks_complete": True, "workflow_change": False,
            "reviews": [], "reviews_complete": True, "comments": [], "comments_complete": True}
    return {**base, **kw}


def ended(head=H1, number=7, repo=REPO):
    return {"state": "author-ended", "repo": repo, "pr": number, "head": head}


def comment(body, at="2026-11-27T07:30:00Z", **kw):
    return {"author": "crew", "association": "MEMBER", "at": at, "body": body, **kw}


@pytest.fixture
def config(tmp_path):
    def make(jobs=(ended(),), **kw):
        path = tmp_path / "jobs.json"
        doc = {"complete": True, "observed_at": NOW.isoformat(), "jobs": list(jobs),
               "recruits_last_hour": 0, "offered": [], **kw.pop("snapshot", {})}
        path.write_text(json.dumps(doc))
        fields = dict(repos=(REPO, OTHER), verdict_logins=frozenset({"crew"}), draft_jobs=str(path),
                      item_prefixes=("demo",), held_reviews={REPO: SINCE})
        return pl.Config(**{**fields, **kw})
    return make


def asked(cfg, *prs, **kw):
    rows = pl.records(cfg, list(prs), NOW, **kw)
    return [(r["work_kind"], r["evidence"]) for r in rows if r["verdict"] == "READY"]


# ---------------------------------------------------------------- when it asks

@pytest.mark.parametrize("change", [
    {},                                                         # review waived, only the gate is red
    {"review_mode": "non-author"},
    {"review_mode": None},
    {"draft": True},
    {"workflow_change": True},
    {"checks": [BUILD]},
    {"checks": None, "checks_complete": False},                 # nothing reported yet
    {"checks": [GATE, {**BUILD, "state": "PENDING"}]},
    {"checks": [GATE, BUILD, {"name": "Lint", "state": "FAILURE", "required": False}]},
    {"comments": [comment(f"APPROVE at head {H2}")]},           # a verdict for another head
    {"comments": [comment("no review yet", author="stranger", association="NONE")]},
    {"body": "There is no review yet, please look."},
])
def test_held_and_finished_without_verdict_asks_for_one_review(config, change):
    assert asked(config(), pr(**change)) == ASK


def test_the_request_keeps_the_event_contract_and_arms_nothing(config):
    [row] = pl.records(config(), [pr()], NOW)
    assert row["item"] == f"{REPO}#7@{H1}:review"
    assert row["action"] == {"event_id": pl.event_id(REPO, 7, H1, "review"), "repo": REPO, "pr": 7,
                             "head": H1, "job": "review", "item": "demo-abc1", "reason": "held-unreviewed",
                             "observed_at": "2026-11-27T08:00:00Z"}


# ---------------------------------------------------------------- when it does not

@pytest.mark.parametrize("state,change,jobs", [
    ("excluded", {"head_ref": "release-please--branches--main"}, [ended()]),
    ("excluded", {"head_ref": "release-plz-2026-11-27"}, [ended()]),  # not in the default skip list
    ("excluded", {"author_association": "NONE"}, [ended()]),
    ("excluded", {"author": "helper[bot]", "author_is_bot": True}, [ended()]),
    ("no-review-yet", {"body": "Intro\n\nNo review yet\n\nMore"}, [ended()]),
    ("no-review-yet", {"body": "Intro\r\n**No review yet.**\r\n"}, [ended()]),
    ("no-review-yet", {"comments": [comment("no review yet\nwaiting for a decision")]}, [ended()]),
    ("verdict", {"comments": [comment(f"APPROVE at head {H1}")]}, [ended()]),
    ("busy", {}, [ended(), {"state": "live", "repo": REPO, "pr": 7}]),
    ("busy", {}, [ended(), {"state": "queued", "repo": REPO, "pr": 7}]),
    ("busy", {}, [ended(), {"state": "live", "item": "demo-abc1"}]),
    ("not-finished", {}, []),
    ("not-finished", {"head": H2}, [ended(H1)]),
    ("checks-red", {"checks": [GATE, {**BUILD, "state": "FAILURE"}]}, [ended()]),
    ("checks-red", {"checks": [GATE, {"name": "Lint", "state": "ERROR", "required": True}]}, [ended()]),
    ("checks-unknown", {"checks_complete": False}, [ended()]),
    ("unreadable", {"comments_complete": False}, [ended()]),
    ("unreadable", {"updated_at": None}, [ended()]),
    ("changed", {"head_ref_oid": H2}, [ended()]),
    ("changed", {"merge_queue": "QUEUED"}, [ended()]),
    ("changed", {"state": "MERGED"}, [ended()]),
    ("before", {"updated_at": (SINCE - dt.timedelta(seconds=1)).isoformat()}, [ended()]),
])
def test_no_request(config, state, change, jobs):
    census = []
    assert asked(config(jobs), pr(**change), census=census) == []
    assert [s for _, s in census] == [state]


def test_changes_requested_still_asks_for_the_fix_only(config):
    refused = pr(comments=[comment(f"REQUEST CHANGES at head {H1}")])
    assert asked(config(), refused) == [("task", "changes-requested")]


def test_a_job_on_another_pr_of_the_same_item_does_not_block(config):
    jobs = [ended(), {"state": "live", "repo": REPO, "pr": 8, "item": "demo-abc1"}]
    assert asked(config(jobs), pr()) == ASK


@pytest.mark.parametrize("snapshot", [
    {"complete": False}, {"jobs": [{}]}, {"observed_at": (NOW - dt.timedelta(minutes=6)).isoformat()}])
def test_unknown_jobs_never_ask_and_never_spend_the_request(config, snapshot):
    cfg = config(snapshot=snapshot)
    assert asked(cfg, pr()) == []
    # The ordinary request has the same event ID, so it waits as well.
    assert asked(cfg, pr(review_mode="non-author", checks=[BUILD])) == []
    assert asked(replace(cfg, draft_jobs="/does/not/exist"), pr()) == []


def test_off_is_the_default_and_the_way_back(config):
    off = config(held_reviews={})
    held = [pr(), pr(draft=True), pr(number=8, checks=[BUILD]), pr(number=9, review_mode="non-author", checks=[BUILD])]
    assert asked(off, *held) == [("review", "new-head-unreviewed")]
    assert asked(config(), pr(repo=OTHER)) == []  # the setting is for one repo


def test_prs_without_a_hold_are_judged_as_before(config):
    green = dict(checks=[BUILD])
    for labels, complete in (([], True), (["bug"], True)):
        free = dict(labels=labels, labels_complete=complete, **green)
        assert asked(config(), pr(**free)) == [("auto-merge", "review-satisfied")]
        assert asked(config(), pr(review_mode="non-author", **free)) == [("review", "new-head-unreviewed")]
        assert asked(config(), pr(draft=True, **free)) == []
    assert asked(config(), pr(labels=[], labels_complete=False)) == []


def test_a_held_pr_that_no_job_finished_keeps_its_ordinary_review(config):
    by_hand = pr(review_mode="non-author", checks=[BUILD])
    assert asked(config([]), by_hand) == [("review", "new-head-unreviewed")]
    # While a job changes the branch, that review would come too early.
    assert asked(config([{"state": "live", "repo": REPO, "pr": 7}]), by_hand) == []


def test_repeated_change_requests_go_to_the_lead_and_not_to_another_review(config):
    cfg = config(repo_lanes={REPO: "tools"}, lane_leads={"tools": "maintainer"})
    thread = [comment(f"REQUEST CHANGES at head {H2}", id=n) for n in range(3)]
    assert asked(cfg, pr(comments=thread)) == [("lead", "review-churn")]


def test_a_finished_head_that_only_merged_the_base_is_still_finished(config):
    commits = [{"oid": H1, "parents": [BASE]}, {"oid": H2, "parents": [H1, H3]}]
    synced = pr(head=H2, commits=commits, commits_complete=True)
    assert asked(config([ended(H1)]), synced) == ASK
    edited = [*commits, {"oid": BASE, "parents": [H2]}]
    assert asked(config([ended(H1)]), pr(head=BASE, commits=edited, commits_complete=True)) == []


def test_an_approval_of_a_held_draft_carries_over_a_clean_base_merge(config):
    commits = [{"oid": H1, "parents": [BASE]}, {"oid": H2, "parents": [H1, H3]}]
    synced = pr(head=H2, draft=True, commits=commits, commits_complete=True,
                comments=[comment(f"APPROVE at head {H1}")])
    cfg = config([ended(H2)])
    [proved] = pl.add_merge_proofs(cfg, [dict(synced)], prove=lambda *a: True)
    assert asked(cfg, proved) == []
    [edited] = pl.add_merge_proofs(cfg, [dict(synced)], prove=lambda *a: False)
    assert asked(cfg, edited) == ASK


# ---------------------------------------------------------------- once per head

def test_each_event_order_asks_once_per_head_also_after_a_restart(config, tmp_path):
    """Hold, job end and checks arrive in any order. The store is reopened before every run."""
    rule = em.Emitter(label="lifecycle", owner="example", interval_s=120, command=["true"], event="pr_action",
                      from_verdict="WAIT", to_verdict="READY", baseline_emits=True)
    sent, clock = [], [0.0]

    def run(jobs, p):
        clock[0] += 120
        conn = em.connect(tmp_path / "state.db")
        try:
            sent.extend(em.observe(conn, rule, pl.records(config(jobs), [p], NOW), clock[0]))
        finally:
            conn.close()
        return len(sent)

    working = [{"state": "live", "repo": REPO, "pr": 7}]
    red = [GATE, {**BUILD, "state": "FAILURE"}]
    assert run(working, pr()) == 0                       # the job still changes the branch
    assert run([ended()], pr(checks=red)) == 0           # finished, but its build is red
    assert run([ended()], pr()) == 1                     # checks completed
    assert run([ended()], pr()) == 1
    assert run([ended(), *working], pr()) == 1           # the review runs
    assert run([ended()], pr()) == 1                     # it ended without a verdict
    assert run([ended()], pr(labels=["hold", "bug"])) == 1
    assert run([ended(), *working], pr(head=H2)) == 1    # a repair pushes a new head
    assert run([ended(), ended(H2)], pr(head=H2)) == 2   # and finishes
    assert run([ended(), ended(H2)], pr(head=H2)) == 2


def test_label_set_after_the_job_ended_is_an_event(config):
    free = pr(labels=[], review_mode="non-author", checks=[{**BUILD, "state": "FAILURE"}])
    assert asked(config(), free) == [("task", "ci-red")]
    assert asked(config(), pr()) == ASK


def test_the_request_does_not_use_up_the_landing_request(config):
    held, freed = pr(), pr(labels=[], checks=[BUILD])
    [ask] = pl.records(config(), [held], NOW)
    [land] = pl.records(config(), [freed], NOW)
    assert land["work_kind"] == "auto-merge" and land["event_id"] != ask["event_id"]


# ---------------------------------------------------------------- readers

def test_github_reads_held_drafts_of_the_repo_and_no_others(config, monkeypatch):
    queries = []
    page = {"pageInfo": {"hasPreviousPage": False}, "nodes": []}
    node = {"state": "OPEN", "isDraft": True, "reviews": page, "comments": page,
            "commits": {"nodes": [{"commit": {"oid": H1, "committedDate": "2026-11-27T06:00:00Z"}}]}}
    monkeypatch.setattr(pl, "_graphql", lambda cfg, q: (queries.append(q), {"p0": {"pullRequest": node}})[1])
    listed = [pr(draft=True), pr(number=8, draft=True, labels=[]), pr(number=9, draft=True, repo=OTHER)]
    [read] = pl.add_details(config(), listed)
    assert read["number"] == 7 and len(queries) == 1 and "number: 8" not in queries[0]
    assert pl.add_details(config(held_reviews={}), listed) == []
    node["isDraft"] = False
    assert pl.add_details(config(), listed) == []  # it changed between the two reads
    node.update(isDraft=True, state="MERGED")
    assert pl.add_details(config(), listed) == []


def forgejo(cfg, *, draft=True, labels=("hold",), statuses=()):
    detail = {"number": 7, "state": "open", "merged": False, "draft": draft, "title": "feat", "body": "",
              "head": {"sha": H1, "ref": "wt/eph-task-abc123", "repo": {"full_name": REPO}},
              "user": {"login": "dev"}, "labels": [{"name": n} for n in labels],
              "updated_at": (NOW - dt.timedelta(hours=1)).isoformat()}

    def get(_, path):
        if "/git/commits/" in path:
            return {"commit": {"committer": {"date": "2026-11-27T05:00:00Z"}}}
        if path.endswith("/comments"):
            return []
        if "page=" in path:
            first = path.endswith("page=1") and path.startswith(f"repos/{REPO}/")
            rows = [detail] if "/pulls?" in path else list(statuses) if "/statuses/" in path else []
            return rows if first else []
        return dict(detail)
    return pl.forgejo_prs(cfg, get)


def test_forgejo_held_draft_asks_with_its_own_identity(config):
    cfg = config(forge="forgejo", forgejo_url="https://forge.example", trusted_logins=frozenset({"dev"}))
    gate = {"id": 1, "context": "CI / hold-gate (pull_request)", "status": "failure"}
    for draft in (True, False):
        prs = forgejo(cfg, draft=draft, statuses=[gate])
        [row] = pl.records(cfg, prs, NOW)
        assert (row["work_kind"], row["evidence"]) == ASK[0]
        assert cfg.provider.action_fields.items() <= row["action"].items()
        assert row["event_id"] == pl.event_id(f"forgejo:{REPO}", 7, H1, "review")
        assert prs[0]["last_commit_at"] == "2026-11-27T05:00:00Z"
    build = {"id": 2, "context": "CI / build (pull_request)", "status": "failure"}
    assert asked(cfg, *forgejo(cfg, statuses=[gate, build])) == []
    odd = {"id": 3, "context": "CI / part / hold-gate (pull_request)", "status": "failure"}
    assert asked(cfg, *forgejo(cfg, statuses=[odd])) == []  # it may be the gate or a real failure
    assert forgejo(cfg, labels=()) == []


# ---------------------------------------------------------------- settings

def load(tmp_path, text):
    path = tmp_path / "config.yaml"
    path.write_text(f"repos: [{REPO}]\n{text}")
    return pl.load_config(path)


def test_settings(tmp_path):
    assert load(tmp_path, "").held_reviews == {}
    jobs = "draft_jobs: /run/jobs.json\n"
    for value in ("2026-11-27T02:00:00Z", '"2026-11-27T02:00:00Z"', '"2026-11-27T03:00:00+01:00"'):
        cfg = load(tmp_path, f"{jobs}held_reviews: {{{REPO}: {value}}}\nhold_gates: [parked]\n")
        assert cfg.held_reviews == {REPO: SINCE} and cfg.hold_gates == {"parked"}


@pytest.mark.parametrize("text", [
    f"held_reviews: {{{REPO}: 2026-11-27T02:00:00Z}}\n",
    f"draft_jobs: jobs.json\nheld_reviews: {{{REPO}: 2026-11-27T02:00:00Z}}\n",
    f"draft_jobs: /j\nheld_reviews: {{{OTHER}: 2026-11-27T02:00:00Z}}\n",
    f"draft_jobs: /j\nheld_reviews: {{{REPO}: true}}\n",
    f"draft_jobs: /j\nheld_reviews: {{{REPO}: 2026-11-27}}\n",
    f'draft_jobs: /j\nheld_reviews: {{{REPO}: "2026-11-27T02:00:00"}}\n',
    f"draft_jobs: /j\nheld_reviews: [{REPO}]\n",
    "held_review_metrics: /m/held.prom\n",
    f"draft_jobs: /j\nheld_reviews: {{{REPO}: 2026-11-27T02:00:00Z}}\nheld_review_metrics: held.prom\n",
])
def test_settings_refuse_an_unclear_switch(tmp_path, text):
    with pytest.raises(pl.ConfigError):
        load(tmp_path, text)


# ---------------------------------------------------------------- the number and the list

def measure(cfg, tmp_path, prs, inventory=None):
    cfg = replace(cfg, held_review_metrics=str(tmp_path / "held.prom"))
    census = []
    pl.records(cfg, prs, NOW, census=census)
    pl.report_held(cfg, prs if inventory is None else inventory, census, NOW)
    lines = (tmp_path / "held.prom").read_text().splitlines()
    return {line.split("{")[0].removeprefix("chaski_held_unreviewed"): float(line.split()[-1])
            for line in lines if not line.startswith("#")}


def test_the_number_counts_what_waits_and_its_oldest_age(config, tmp_path):
    jobs = [ended(number=n) for n in range(7, 12)] + [{"state": "live", "repo": REPO, "pr": 9}]
    old = dict(last_commit_at=(NOW - dt.timedelta(hours=30)).isoformat(),
               updated_at=(NOW - dt.timedelta(hours=29)).isoformat())
    prs = [pr(), pr(number=8, **old), pr(number=9), pr(number=10, body="no review yet"),
           pr(number=11, comments=[comment(f"APPROVE at head {H1}")]), pr(number=12, labels=[])]
    got = measure(config(jobs), tmp_path, prs)
    assert got == {"": 2, "_oldest_age_seconds": 30 * 3600, "_known": 1,
                   "_last_pass_timestamp_seconds": NOW.timestamp()}
    assert measure(config(jobs), tmp_path, prs[2:])[""] == 0


@pytest.mark.parametrize("case", ["jobs", "details", "labels", "truncated", "thread"])
def test_an_unknown_number_is_never_zero(config, tmp_path, case):
    cfg, prs, inventory = config(), [pr()], [pr()]
    if case == "jobs":
        cfg = config(snapshot={"complete": False})
    elif case == "details":
        prs = []
    elif case == "labels":
        inventory = [pr(), pr(number=8, labels_complete=False)]
    elif case == "truncated":
        cfg = config(max_prs_per_repo=1)
    else:
        prs = [pr(reviews_complete=False)]
    got = measure(cfg, tmp_path, prs, inventory)
    assert got["_known"] == 0 and "" not in got and "_oldest_age_seconds" not in got


def cli(tmp_path, prs, jobs, *flags, observed=None):
    now = dt.datetime.now(dt.timezone.utc)
    (tmp_path / "jobs.json").write_text(json.dumps({
        "complete": True, "observed_at": observed or now.isoformat(), "jobs": jobs,
        "recruits_last_hour": 0, "offered": []}))
    (tmp_path / "prs.json").write_text(json.dumps(prs))
    config = tmp_path / "config.yaml"
    config.write_text(f"repos: [{REPO}]\nverdict_logins: [crew]\ndraft_jobs: {tmp_path}/jobs.json\n"
                      f"held_reviews: {{{REPO}: {SINCE.isoformat()}}}\n")
    return pl.main(["--config", str(config), "--fixture", str(tmp_path / "prs.json"), *flags])


def test_the_list_names_what_gets_no_event(tmp_path, capsys):
    before = (SINCE - dt.timedelta(hours=1)).isoformat()
    prs = [pr(number=8, updated_at=before), pr(), pr(number=9, labels=[])]
    jobs = [ended(), ended(number=8)]
    assert cli(tmp_path, prs, jobs, "--held-list") == 0
    header, *rows = [line.split("\t") for line in capsys.readouterr().out.splitlines()]
    assert header == ["repo", "pr", "head", "state", "age_hours"]
    assert [row[:4] for row in rows] == [[REPO, "7", H1, "request"], [REPO, "8", H1, "before"]]
    assert cli(tmp_path, prs, jobs, "--held-list", observed="2000-01-01T00:00:00Z") == 1
    assert "jobs-unknown" in capsys.readouterr().out
    assert cli(tmp_path, prs, jobs) == 0
    sent = [r for r in json.loads(capsys.readouterr().out) if r["evidence"] == "held-unreviewed"]
    assert [r["action"]["pr"] for r in sent] == [7]


def test_the_list_reads_once_and_writes_nothing(tmp_path, monkeypatch, capsys):
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    config = tmp_path / "config.yaml"
    config.write_text(f"repos: [{REPO}]\ndraft_jobs: {tmp_path}/none.json\nquipu_url: http://graph.example\n"
                      f"graph: https://graph.example/project\nmerge_inbox: {inbox}\n"
                      f"held_review_metrics: {tmp_path}/held.prom\n"
                      f"held_reviews: {{{REPO}: {SINCE.isoformat()}}}\n")
    reads = []
    monkeypatch.setattr(pl, "list_open", lambda cfg: (reads.append(1), [pr(labels=[])])[1])
    monkeypatch.setattr(pl, "add_details", lambda cfg, listed: listed)
    monkeypatch.setattr(pl, "review_modes", lambda *a, **k: {})
    for name in ("observe_merges", "drain_merges", "warn_open", "confirm_landings", "report_held"):
        monkeypatch.setattr(pl, name, lambda *a, **k: pytest.fail("the list must only read"))
    assert pl.main(["--config", str(config), "--held-list"]) == 0
    assert reads == [1] and not list(inbox.iterdir()) and not (tmp_path / "held.prom").exists()
    config.write_text(f"repos: [{REPO}]\n")
    assert pl.main(["--config", str(config), "--held-list"]) == 1
    capsys.readouterr()


def test_a_live_run_publishes_the_number(tmp_path, monkeypatch, capsys):
    now = dt.datetime.now(dt.timezone.utc)
    (tmp_path / "jobs.json").write_text(json.dumps({
        "complete": True, "observed_at": now.isoformat(), "jobs": [ended()], "recruits_last_hour": 0, "offered": []}))
    config = tmp_path / "config.yaml"
    config.write_text(f"repos: [{REPO}]\nitem_prefixes: [demo]\ndraft_jobs: {tmp_path}/jobs.json\n"
                      f"held_review_metrics: {tmp_path}/held.prom\n"
                      f"held_reviews: {{{REPO}: {SINCE.isoformat()}}}\n")
    monkeypatch.setattr(pl, "list_open", lambda cfg: [pr()])
    monkeypatch.setattr(pl, "add_details", lambda cfg, listed: listed)
    assert pl.main(["--config", str(config)]) == 0
    captured = capsys.readouterr()
    [row] = json.loads(captured.out)
    assert row["evidence"] == "held-unreviewed"
    assert "1 held pull requests wait for a review" in captured.err
    assert f'chaski_held_unreviewed{{forge="github",repo="{REPO}"}} 1\n' in (tmp_path / "held.prom").read_text()
