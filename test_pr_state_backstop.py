"""PR state backstop: one class and one action per open PR, capped and deduplicated."""
from __future__ import annotations

import argparse
import dataclasses
import datetime as dt
import io
import itertools
import json
import os

import pytest

import pr_lifecycle as pl
import pr_state_backstop as bs

H1, H2 = "a" * 40, "b" * 40
NOW = dt.datetime(2026, 12, 16, 18, 0, tzinfo=dt.UTC)
RECENT, OLD = "2026-12-16T12:00:00Z", "2026-12-10T12:00:00Z"
CFG = pl.Config(repos=("intigraph/quipu",), verdict_logins=frozenset({"scbrown"}), item_prefixes=("demo",))
FJ = pl.Config(repos=("stiwi/infra",), forge="forgejo", forgejo_url="https://forge.example",
               trusted_logins=frozenset({"author"}), verdict_logins=frozenset({"crew"}),
               item_prefixes=("demo",))
ON = bs.Settings(enabled=True)
GREEN = [{"name": "Build", "state": "SUCCESS", "required": True}]
RED = [{"name": "Build", "state": "FAILURE", "required": True}]
PENDING = [{"name": "Build", "state": "PENDING", "required": True}]


def pr(**kw):
    base = {"repo": "intigraph/quipu", "number": 7, "draft": False, "author": "scbrown",
            "author_association": "OWNER", "author_is_bot": False, "head_ref": "wt/feature",
            "head_ref_oid": H1, "head": H1, "title": "fix(x): y", "body": "Bead: demo-ab1\n",
            "labels": [], "labels_complete": True, "checks": GREEN, "checks_complete": True,
            "reviews": [], "reviews_complete": True, "comments": [], "comments_complete": True,
            "workflow_change": False, "mergeable": "MERGEABLE", "merge_state": "CLEAN",
            "auto_merge": False, "last_commit_at": RECENT}
    base.update(kw)
    return base


def stamp(at):
    return at.strftime("%Y-%m-%dT%H:%M:%SZ")


def snapshot(*jobs, now=NOW, **fields):
    """A complete job snapshot observed a minute ago."""
    observed = now - dt.timedelta(minutes=1)
    return json.dumps({"schema": bs.JOBS_SCHEMA, "complete": True, "observed_at": stamp(observed),
                       "expires_at": stamp(observed + dt.timedelta(minutes=5)), "jobs": list(jobs), **fields})


def job(repo="intigraph/quipu", number=7, state="live", forge="github", **fields):
    return {"state": state, "forge": forge, "repo": repo, "pr": number, **fields}


def approve(head=H1):
    return [{"author": "scbrown", "at": RECENT, "body": f"APPROVE at head {head}"}]


def cls(p, cfg=CFG, settings=ON):
    row = bs.classify(cfg, settings, p, NOW)
    return row["class"], row["action"]


@pytest.mark.parametrize("p,expected", [
    (pr(checks=RED), ("ci-red", "fix")),
    (pr(mergeable="CONFLICTING", merge_state="DIRTY"), ("conflict-or-behind", "rebase")),
    (pr(merge_state="BEHIND"), ("conflict-or-behind", "rebase")),
    (pr(comments=approve()), ("unarmed", "arm")),
    (pr(review_mode="none"), ("unarmed", "arm")),
    (pr(), ("unreviewed", "review")),
    (pr(draft=True, checks=RED), ("draft-or-stale", "finish-or-close")),
    (pr(checks=PENDING, last_commit_at=OLD), ("draft-or-stale", "finish-or-close")),
])
def test_one_class_per_state(p, expected):
    assert cls(p) == expected


@pytest.mark.parametrize("p,expected", [
    (pr(comments=approve(), auto_merge=True), "armed"),
    (pr(checks=PENDING), "pending"),
    (pr(checks=None), "unknown"),
    (pr(reviews_complete=False), "unknown"),
    (pr(head="nothex"), "unknown"),
    (pr(head_ref_oid=H2), "unknown"),
    (pr(comments=[{"author": "scbrown", "at": RECENT, "body": f"REQUEST CHANGES at head {H1}"}]),
     "changes-requested"),
    (pr(author="drive-by", author_association="NONE"), "not-judged"),
    (pr(author="renovate[bot]"), "not-judged"),
    (pr(merge_queue="QUEUED"), "queued"),
    # Unreadable mergeability is not a conflict.
    (pr(mergeable="UNKNOWN", merge_state="UNKNOWN"), "unreviewed"),
])
def test_no_action_states(p, expected):
    assert cls(p)[0] == expected
    assert bs.classify(CFG, ON, p, NOW)["job"] is None or expected == "unreviewed"


@pytest.mark.parametrize("p,settings,holder", [
    (pr(labels=["hold"], checks=RED), ON, "label:hold"),
    (pr(labels=["needs-stiwi"]), ON, "label:needs-stiwi"),
    (pr(labels_complete=False), ON, "labels-unreadable"),
    (pr(), bs.Settings(enabled=True, held_prs={"intigraph/quipu#7": "stiwi"}), "stiwi"),
    (pr(draft=True), bs.Settings(enabled=True, held_items={"demo-ab1": "lead"}), "lead"),
])
def test_held_prs_name_their_holder(p, settings, holder):
    row = bs.classify(CFG, settings, p, NOW)
    assert (row["class"], row["action"], row["held_by"], row["job"]) == ("held", "none", holder, None)


def fresh(**kw):
    return {"state": "OPEN", "draft": False, "head_ref_oid": H1, "labels": [], "labels_complete": True, **kw}


@pytest.mark.parametrize("execute", [False, True])
def test_an_unheld_pr_is_armed_once_and_a_hold_before_the_write_stops_it(tmp_path, execute):
    jobs, ledger = tmp_path / "jobs", tmp_path / "ledger"
    jobs.write_text(snapshot())
    ledger.touch()
    options = args(jobs=jobs, ledger=ledger, backlog=execute, execute=execute, emitter=not execute)
    settings = bs.Settings(enabled=True, held_prs={"intigraph/quipu#8": "lead"})

    def tick(answer, *pulls):
        out = io.StringIO()
        bs.run(settings, judged(*pulls or [pr(comments=approve())]), options, NOW, out,
               reread=lambda cfg, prs: {(p["repo"], p["number"]): answer for p in prs if answer})
        if not execute:
            with ledger.open("a") as stream:
                stream.writelines(json.dumps(r["action"]) + "\n" for r in json.loads(out.getvalue()))
        return [json.loads(line)["class"] for line in ledger.read_text().splitlines()]

    assert tick(fresh(), pr(comments=approve(), labels=["hold"])) == []
    assert tick(fresh(), pr(comments=approve(H2))) == ["unreviewed"]
    ledger.write_text("")
    for answer in (None, fresh(labels=["hold"]), fresh(labels=["desk"]), fresh(labels_complete=False),
                   fresh(head_ref_oid=H2), fresh(draft=True), fresh(state="CLOSED")):
        assert tick(answer) == []
    assert tick(fresh()) == ["unarmed"]
    assert tick(fresh()) == ["unarmed"]  # replay


def test_only_arms_are_read_again(tmp_path):
    (tmp_path / "jobs").write_text(snapshot())
    (tmp_path / "ledger").touch()
    out = io.StringIO()
    bs.run(ON, judged(pr(checks=RED)), args(jobs=tmp_path / "jobs", ledger=tmp_path / "ledger"), NOW, out,
           reread=lambda *a: pytest.fail("a repair makes no landing read"))
    assert len(json.loads(out.getvalue())) == 1


def test_item_prefers_bead_line_then_branch():
    assert bs.item_of(CFG, pr()) == "demo-ab1"
    assert bs.item_of(CFG, pr(body="", head_ref="wt/demo-cd2.3-x")) == "demo-cd2.3"
    assert bs.item_of(CFG, pr(body="", title="t")) is None


@pytest.mark.parametrize("cfg, other", [(CFG, FJ), (FJ, CFG)])
def test_provider_scope_and_holds(cfg, other):
    with pytest.raises(ValueError, match="forge differs"):
        bs.classify(cfg, ON, pr(forge=other.forge), NOW)
    for labels in ({"labels": ["hold"]}, {"labels_complete": False}):
        row = bs.classify(cfg, ON, pr(repo=cfg.repos[0], forge=cfg.forge, **labels), NOW)
        assert row["job"] is None and row["held_by"]


def test_arm_lane_per_forge_and_diff_bound():
    settings = bs.Settings(enabled=True, diff_bound_repos=frozenset({"intigraph/quipu"}))
    gh = bs.action_of(settings, bs.classify(CFG, settings, pr(comments=approve()), NOW), NOW, "tick")
    assert (gh["job"], gh["lane"], gh["diff_bound"]) == ("arm", "pr-risk-arm", True)
    fj = bs.classify(FJ, settings, pr(repo="stiwi/infra", forge="forgejo", author="author",
                                     author_association=None, review_mode="none", mergeable=True), NOW)
    action = bs.action_of(settings, fj, NOW, "tick")
    assert (action["lane"], action["diff_bound"], action["forge"]) == ("pr-risk-merge", False, "forgejo")
    assert action["event_id"] != bs.event_id({**fj, "forge": "github"})


def test_forgejo_unmergeable_is_conflict():
    p = pr(repo="stiwi/infra", forge="forgejo", author="author", author_association=None, mergeable=False)
    assert cls(p, FJ) == ("conflict-or-behind", "rebase")


def rows(*prs):
    return [bs.classify(CFG, ON, p, NOW) for p in prs]


def test_caps_and_dedupe():
    many = rows(*(pr(number=n, checks=RED, body=f"Bead: demo-x{n}") for n in range(1, 6)))
    verdicts = bs.admit(ON, many, (set(), set()), [], NOW, one_shot=False)
    assert list(verdicts.values()) == ["admit", "admit", "capped", "capped", "capped"]
    # Hourly cap counts earlier tick dispatches, not the one-shot backlog.
    ledger = [{"event_id": f"e{i}", "observed_at": "2026-12-16T17:30:00Z", "mode": "tick"} for i in range(5)]
    ledger.append({"event_id": "b", "observed_at": "2026-12-16T17:30:00Z", "mode": "backlog"})
    ledger.append({"event_id": "old", "observed_at": "2026-12-16T16:30:00Z", "mode": "tick"})
    assert list(bs.admit(ON, many, (set(), set()), ledger, NOW, one_shot=False).values()).count("admit") == 1
    assert set(bs.admit(ON, many, (set(), set()), ledger, NOW, one_shot=True).values()) == {"admit"}
    first = bs.event_id(many[0])
    live = ({("github:intigraph/quipu", 2)}, {"demo-x3"})
    out = bs.admit(ON, many, live, [{"event_id": first, "observed_at": RECENT}], NOW, one_shot=True)
    assert list(out.values()) == ["deduped-ledger", "deduped-live", "deduped-live", "admit", "admit"]


def test_new_head_is_a_new_event():
    a, b = rows(pr(checks=RED), pr(checks=RED, head=H2, head_ref_oid=H2))
    assert bs.event_id(a) != bs.event_id(b)
    assert bs.event_id(a) == bs.event_id(rows(pr(checks=RED))[0])


def test_live_jobs_compare_by_forge_and_name_without_case(tmp_path):
    path = tmp_path / "jobs.json"
    same = [job("Owner/Name", 1), {"state": "queued", "repo": "github:owner/NAME", "pr": 1},
            job("github:owner/name", 1)]
    path.write_text(snapshot(*same, job("Owner/Name", 1, forge="forgejo"), {"state": "queued", "item": "demo-1"}))
    live = bs.read_jobs(path, NOW)
    assert (live.prs, live.items) == ({("github:owner/name", 1), ("forgejo:owner/name", 1)}, {"demo-1"})


@pytest.mark.parametrize("entry", [
    {}, 1, {"state": "live"}, {"item": "demo-1"}, job(state="active"), job(extra=1), job(item=" "), job(item=3),
    {"state": "live", "repo": "a/b", "pr": 1},  # no forge stated
    {"state": "live", "forge": "github", "repo": "a/b"}, {"state": "live", "pr": 1, "item": "demo-1"},
    job(number=0), job(number=True), job(number="7"), job(repo=3), job(repo="a"), job(forge="gitlab"), job(forge=3),
    job("gitlab:a/b", forge=None), job("forgejo:a/b"), job("forgejo:forgejo:a/b", forge="forgejo"),
    job("a", item="demo-1"),
])
def test_one_malformed_job_refuses_the_snapshot(tmp_path, entry):
    path = tmp_path / "jobs.json"
    path.write_text(snapshot(job(), entry))
    with pytest.raises(bs.Unreadable):
        bs.read_jobs(path, NOW)


MINUTE = dt.timedelta(minutes=1)
UNUSABLE = [None, "{", "[]", "[1]", "{}", snapshot(complete=False), snapshot(complete="true"), snapshot(jobs={}),
            snapshot(schema="chaski.live-jobs/v2"), snapshot(surprise=1),
            snapshot()[:-1] + ', "complete": true}',
            snapshot(observed_at=None), snapshot(observed_at=1), snapshot(expires_at="2026-12-16T18:04:00+00:00"),
            snapshot(now=NOW - 4 * MINUTE),                       # expires exactly now
            snapshot(now=NOW - dt.timedelta(days=1)),
            snapshot(now=NOW + MINUTE + dt.timedelta(seconds=1)),   # observed in the future
            snapshot(expires_at=stamp(NOW + 4 * MINUTE + dt.timedelta(seconds=1))),
            snapshot(expires_at=stamp(NOW - MINUTE))]


@pytest.mark.parametrize("backlog", [False, True])
@pytest.mark.parametrize("text", UNUSABLE)
def test_an_unusable_snapshot_offers_nothing(tmp_path, text, backlog):
    jobs, ledger, out = tmp_path / "jobs", tmp_path / "ledger", io.StringIO()
    ledger.touch()
    if text is not None:
        jobs.write_text(text)
    with pytest.raises(bs.Unreadable, match="job"):
        bs.run(ON, judged(pr(checks=RED)), args(backlog=backlog, execute=backlog, emitter=not backlog,
                                               jobs=jobs, ledger=ledger), NOW, out)
    assert (out.getvalue(), ledger.read_bytes()) == ("", b"")


def test_a_fresh_empty_snapshot_offers_until_it_expires(tmp_path):
    jobs, ledger = tmp_path / "jobs", tmp_path / "ledger"
    ledger.touch()
    jobs.write_text(snapshot())
    os.utime(jobs, (1, 1))  # the file time proves nothing either way

    def tick(clock=None):
        out = io.StringIO()
        bs.run(ON, judged(pr(checks=RED)), args(jobs=jobs, ledger=ledger), NOW, out, clock)
        return json.loads(out.getvalue())

    assert len(tick()) == len(tick(lambda: NOW + dt.timedelta(seconds=239))) == 1
    # A slow PR read, or a wait inside admission, outlasts the snapshot.
    for times in ([NOW + 4 * MINUTE], [NOW, NOW + 4 * MINUTE]):
        with pytest.raises(bs.Unreadable, match="expired"):
            tick(iter(times).__next__)


def test_a_backlog_that_expires_before_the_append_writes_nothing(tmp_path):
    jobs, ledger, out = tmp_path / "jobs", tmp_path / "ledger", io.StringIO()
    ledger.touch()
    jobs.write_text(snapshot())
    with pytest.raises(bs.Unreadable, match="expired"):
        bs.run(ON, judged(pr(checks=RED)), args(backlog=True, execute=True, emitter=False, jobs=jobs, ledger=ledger),
               NOW, out, iter([NOW, NOW + 4 * MINUTE]).__next__)
    assert (out.getvalue(), ledger.read_bytes()) == ("", b"")


@pytest.mark.parametrize("spelling", ["intigraph/quipu", "Intigraph/Quipu"])
@pytest.mark.parametrize("entry,offers", [
    (job("Intigraph/Quipu"), 0), (job("github:intigraph/quipu", forge=None, state="queued"), 0),
    (job(forge="forgejo"), 1), (job(number=8), 1), (job("intigraph/other"), 1),
])
def test_a_live_job_suppresses_its_pr_however_it_is_spelled(tmp_path, spelling, entry, offers):
    jobs, ledger, out = tmp_path / "jobs", tmp_path / "ledger", io.StringIO()
    ledger.touch()
    jobs.write_text(snapshot(entry))
    bs.run(ON, judged(pr(repo=spelling, checks=RED)), args(jobs=jobs, ledger=ledger), NOW, out)
    assert len(json.loads(out.getvalue())) == offers


def test_ledger_replay_ignores_repository_case_but_not_forge():
    row, = rows(pr(checks=RED))
    renamed = {**row, "repo": "Intigraph/Quipu"}
    past = {**bs.action_of(ON, renamed, NOW, "tick"), "observed_at": RECENT}
    assert past["event_id"] != bs.event_id(row)
    assert set(bs.admit(ON, [row], (set(), set()), [past], NOW, one_shot=False).values()) == {"deduped-ledger"}
    other = {**past, "forge": "forgejo"}
    assert set(bs.admit(ON, [row], (set(), set()), [other], NOW, one_shot=False).values()) == {"admit"}


def test_settings_compare_repositories_like_prs():
    quipu = idle_pr(repo="Intigraph/quipu", checks=RED)
    for name in ("intigraph/quipu", "github:Intigraph/Quipu"):
        settings = bs.Settings(enabled=True, stale_hours={name: 6}, diff_bound_repos=frozenset({name}))
        assert cls(quipu, settings=settings) == ("ci-red", "fix")
        arm = bs.classify(CFG, settings, dict(quipu, checks=GREEN, review_mode="none"), NOW)
        assert bs.action_of(settings, arm, NOW, "tick")["diff_bound"] is True
        held = dataclasses.replace(settings, held_prs={f"{name}#7": "lead"})
        assert bs.classify(CFG, held, quipu, NOW)["held_by"] == "lead"
        assert cls(dict(quipu, number=8), settings=held) == ("ci-red", "fix")
    other = bs.Settings(enabled=True, stale_hours={"forgejo:intigraph/quipu": 6}, held_prs={"forgejo:a/b#7": "lead"})
    assert cls(quipu, settings=other)[0] == "not-judged"


@pytest.mark.parametrize("fields", [
    dict(stale_hours={"a/b": 6, "A/B": 6}), dict(stale_hours={"a/b": 6, "github:a/b": 6}),
    dict(held_prs={"a/b#7": "x", "github:A/b#7": "y"}), dict(diff_bound_repos=frozenset({"a/b", "A/b"})),
    dict(held_prs={"a/b": "x"}), dict(held_prs={"a/b#0": "x"}), dict(held_prs={"gitlab:a/b#7": "x"}),
])
def test_settings_refuse_colliding_or_unusable_repository_keys(fields):
    with pytest.raises(pl.ConfigError):
        bs.Settings(**fields)
    assert len(bs.Settings(stale_hours={"a/b": 6, "forgejo:a/b": 8}).stale_hours) == 2


@pytest.mark.parametrize("text", ["not json\n", '{"event_id": 1, "observed_at": "x"}\n', "[]\n"])
def test_unreadable_ledger_fails_closed(text):
    with pytest.raises(bs.Unreadable):
        bs.read_ledger(io.StringIO(text))
    with pytest.raises(bs.Unreadable):
        bs.admit(ON, rows(pr(checks=RED)), (set(), set()),
                 [{"event_id": "x", "observed_at": "yesterday"}], NOW, one_shot=False)


def args(**kw):
    base = dict(backlog=False, execute=False, emitter=True, jobs=None, ledger=None)
    base.update(kw)
    return argparse.Namespace(**base)


def judged(*prs):
    return [(CFG, p) for p in prs]


def test_tick_disabled_emits_nothing_and_needs_no_inputs():
    out = io.StringIO()
    assert bs.run(bs.Settings(), judged(pr(checks=RED)), args(), NOW, out) == 0
    assert json.loads(out.getvalue()) == []


def test_tick_without_jobs_or_ledger_fails_closed(tmp_path):
    with pytest.raises(bs.Unreadable):
        bs.run(ON, judged(pr(checks=RED)), args(ledger=str(tmp_path / "l")), NOW, io.StringIO())


def test_tick_emits_capped_records(tmp_path):
    (tmp_path / "jobs.json").write_text(snapshot())
    (tmp_path / "l").touch()
    out = io.StringIO()
    prs = [pr(number=n, checks=RED, body=f"Bead: demo-x{n}") for n in range(1, 4)] + [pr(number=9, checks=PENDING)]
    assert bs.run(ON, judged(*prs), args(jobs=str(tmp_path / "jobs.json"), ledger=str(tmp_path / "l")),
                  NOW, out) == 0
    records = json.loads(out.getvalue())
    assert [r["action"]["pr"] for r in records] == [1, 2]
    a = records[0]["action"]
    assert (a["condition"], a["class"], a["job"], a["action"], a["item"], a["mode"]) == \
        ("pr_state_backstop", "ci-red", "task", "fix", "demo-x1", "tick")
    assert records[0]["item"] == f"github:intigraph/quipu#1@{H1}:ci-red"


def census(out):
    lines = out.getvalue().splitlines()
    assert lines[0].split("\t") == list(bs.CENSUS)
    return [line.split("\t") for line in lines[1:]]


BACKLOG = [pr(number=1, checks=RED), pr(number=2, labels=["hold"]), pr(number=3, draft=True, body=""),
           pr(number=4, checks=PENDING),
           pr(repo="stiwi/infra", forge="forgejo", number=5, author="author", author_association=None,
              mergeable=False, body="Bead: demo-fj1")]


def backlog_judged():
    configs = {cfg.forge: cfg for cfg in (CFG, FJ)}
    return [(configs[p.get("forge", CFG.forge)], p) for p in BACKLOG]


def test_backlog_dry_run_writes_nothing(tmp_path):
    out = io.StringIO()
    assert bs.run(bs.Settings(), backlog_judged(), args(backlog=True, emitter=False), NOW, out) == 0
    assert census(out) == [
        ["forgejo:stiwi/infra", "5", "conflict-or-behind", "rebase", "demo-fj1", "-", "dry-run"],
        ["intigraph/quipu", "1", "ci-red", "fix", "demo-ab1", "-", "dry-run"],
        ["intigraph/quipu", "2", "held", "none", "demo-ab1", "label:hold", "none"],
        ["intigraph/quipu", "3", "draft-or-stale", "finish-or-close", "-", "-", "dry-run"],
        ["intigraph/quipu", "4", "pending", "none", "demo-ab1", "-", "none"],
    ]
    assert not list(tmp_path.iterdir())


def test_backlog_execute_appends_once_and_lifts_caps(tmp_path):
    jobs, ledger = tmp_path / "jobs.json", tmp_path / "ledger.jsonl"
    ledger.touch()
    jobs.write_text(snapshot(job(number=3, item=None)))
    a = args(backlog=True, execute=True, emitter=False, jobs=str(jobs), ledger=str(ledger))
    settings = bs.Settings(enabled=True, per_tick=1, per_hour=1)
    out = io.StringIO()
    assert bs.run(settings, backlog_judged(), a, NOW, out) == 0
    dispatch = {(r[0], r[1]): r[6] for r in census(out)}
    assert dispatch[("intigraph/quipu", "1")] == "queued"
    assert dispatch[("forgejo:stiwi/infra", "5")] == "queued"
    assert dispatch[("intigraph/quipu", "3")] == "deduped-live"
    lines = [json.loads(line) for line in ledger.read_text().splitlines()]
    assert sorted(line["pr"] for line in lines) == [1, 5]
    assert {line["mode"] for line in lines} == {"backlog"}
    out = io.StringIO()
    assert bs.run(settings, backlog_judged(), a, NOW, out) == 0
    assert {r[6] for r in census(out) if r[1] in ("1", "5")} == {"deduped-ledger"}
    assert len(ledger.read_text().splitlines()) == 2


def test_backlog_execute_refuses_when_disabled(tmp_path):
    a = args(backlog=True, execute=True, emitter=False, jobs=str(tmp_path / "j"), ledger=str(tmp_path / "l"))
    assert bs.run(bs.Settings(), backlog_judged(), a, NOW, io.StringIO()) == 2
    assert not (tmp_path / "l").exists()


def test_cli_fixture_and_fail_closed(tmp_path, capsys):
    settings = tmp_path / "s.yaml"
    settings.write_text("enabled: true\nper_tick: 2\nheld_labels: [hold]\n")
    gh = tmp_path / "gh.yaml"
    gh.write_text("repos: [intigraph/quipu]\nverdict_logins: [scbrown]\nitem_prefixes: [demo]\n")
    fixture = tmp_path / "prs.json"
    fixture.write_text(json.dumps([pr(checks=RED)]))
    base = ["--settings", str(settings), "--config", str(gh), "--fixture", str(fixture)]
    assert bs.main(base + ["--backlog"]) == 0
    assert "\tci-red\tfix\t" in capsys.readouterr().out
    assert bs.main(base + ["--emitter", "--jobs", str(tmp_path / "missing"), "--ledger", str(tmp_path / "l")]) == 1
    assert capsys.readouterr().out == ""
    settings.write_text("enabled: yes please\n")
    assert bs.main(base + ["--backlog"]) == 1
    settings.write_text("surprise: 1\n")
    assert bs.main(base + ["--backlog"]) == 1
    with pytest.raises(SystemExit):
        bs.main(base + ["--execute"])


def forgejo_get(draft=False, mergeable=True, date=OLD):
    detail = {"number": 5, "state": "open", "merged": False, "draft": draft, "mergeable": mergeable,
              "head": {"sha": H1, "ref": "wt/demo-fj1"}, "title": "t", "body": "",
              "user": {"login": "author"}, "labels": []}
    calls = []

    def get(cfg, path):
        calls.append(path)
        if path.endswith("/comments"):
            return []
        if "page=" in path:
            if "page=1" not in path:
                return []
            if path.split("?")[0].endswith("/pulls"):
                return [dict(detail)]
            if "/statuses/" in path:
                return [{"id": 1, "context": "ci", "status": "success"}]
            return []
        if "/git/commits/" in path:
            return {"sha": H1, "commit": {"committer": {"date": date}}}
        return dict(detail)
    return get, calls


def test_forgejo_reader_checks_draft_verdicts():
    get, calls = forgejo_get(draft=True)
    p, = bs.forgejo_prs(FJ, get)
    assert (p["forge"], p["draft"]) == ("forgejo", True)
    assert any(c.endswith("/comments") for c in calls)
    assert any("/reviews" in c for c in calls)
    assert not any("/git/commits/" in c for c in calls)
    assert cls(p, FJ) == ("draft-or-stale", "finish-or-close")
    # The lifecycle reader still skips drafts.
    assert pl.forgejo_prs(FJ, forgejo_get(draft=True)[0]) == []


def test_forgejo_reader_reads_mergeable_and_commit_date():
    p, = bs.forgejo_prs(FJ, forgejo_get(mergeable=False)[0])
    assert (p["mergeable"], p["last_commit_at"]) == (False, OLD)
    assert cls(p, FJ) == ("conflict-or-behind", "rebase")
    p, = bs.forgejo_prs(FJ, forgejo_get()[0])
    assert cls({**p, "review_mode": None}, FJ) == ("unreviewed", "review")


@pytest.mark.parametrize("draft", [False, True])
@pytest.mark.parametrize("facts,expected", [
    (dict(checks=None), "unknown"),
    (dict(checks=RED, checks_complete=False), "unknown"),
    (dict(reviews_complete=False), "unknown"),
    (dict(comments_complete=False), "unknown"),
    (dict(comments=[{"author": "scbrown", "at": RECENT, "body": f"REQUEST CHANGES at head {H1}"}]),
     "changes-requested"),
])
def test_stale_or_draft_cannot_override_missing_evidence_or_changes(draft, facts, expected):
    assert cls(pr(last_commit_at=OLD, draft=draft, **facts)) == (expected, "none")


@pytest.mark.parametrize("backlog", [False, True])
def test_dispatch_requires_an_existing_ledger(tmp_path, backlog):
    jobs, ledger, out = tmp_path / "jobs", tmp_path / "ledger", io.StringIO()
    jobs.write_text(snapshot())
    options = args(backlog=backlog, execute=backlog, emitter=not backlog, jobs=jobs, ledger=ledger)
    with pytest.raises(bs.Unreadable, match="ledger"):
        bs.run(ON, judged(pr(checks=RED)), options, NOW, out)
    assert out.getvalue() == "" and not ledger.exists()


@pytest.mark.parametrize("fields", [{}, {"labels": None}, {"labels": {}}, {"labels": [{}]},
                                    {"labels": [None]}, {"labels": [{"name": " "}]}])
def test_forgejo_requires_readable_labels(fields):
    get, _ = forgejo_get()

    def unreadable(cfg, path):
        data = get(cfg, path)
        if path.endswith("/pulls/5"):
            data.pop("labels")
            data.update(fields)
        return data

    p, = bs.forgejo_prs(FJ, unreadable)
    assert cls(p, FJ) == ("held", "none")
    assert bs.classify(FJ, ON, p, NOW)["held_by"] == "labels-unreadable"


def idle_pr(**facts):
    return pr(**{"updated_at": OLD, "last_commit_at": OLD, **facts})


IDLE = bs.Settings(enabled=True, stale_hours={CFG.repos[0]: 6, f"forgejo:{FJ.repos[0]}": 12})


@pytest.mark.parametrize("facts,action", [
    (dict(updated_at=RECENT), "none"),
    (dict(comments=approve()), "none"),
    (dict(checks=[dict(RED[0], at=RECENT)]), "none"),
    (dict(last_commit_at=RECENT), "none"),
    (dict(updated_at=None), "none"),
    (dict(updated_at="2026-12-10"), "none"),
    (dict(updated_at="2026-12-16T11:59:59Z"), "review"),
    (dict(repo="other/project"), "none"),
    (dict(state="CLOSED"), "none"),
    (dict(draft=True), "none"),
    (dict(head_ref_oid=H2), "none"),
    (dict(merge_queue="QUEUED"), "none"),
    (dict(labels_complete=False), "none"),
    (dict(checks=PENDING), "none"),
    (dict(checks=RED, mergeable="CONFLICTING"), "fix"),
    (dict(mergeable="CONFLICTING"), "rebase"),
    (dict(review_mode="none", workflow_change=True), "review"),
    (dict(comments=[dict(approve()[0], at=OLD)]), "arm"),
    (dict(comments=[dict(approve()[0], at=OLD)], auto_merge=True), "none"),
])
def test_inactivity_and_lifecycle_gates(facts, action):
    assert cls(idle_pr(**facts), settings=IDLE)[1] == action


def test_stale_forgejo_uses_provider_progress_and_risk_lane():
    get, _ = forgejo_get()

    def dated(cfg, path):
        data = get(cfg, path)
        if path.endswith("/pulls/5"):
            data["updated_at"] = OLD
        return data

    p, = bs.forgejo_prs(FJ, dated)
    p["review_mode"] = "none"
    row = bs.classify(FJ, IDLE, p, NOW)
    assert bs.action_of(IDLE, row, NOW, "tick")["lane"] == "pr-risk-merge"
    assert cls(dict(p, updated_at="2026-12-16T08:00:00Z"), FJ, IDLE)[1] == "none"


def test_stale_tick_restart_and_daily_hold_owner(tmp_path):
    settings = tmp_path / "settings"
    settings.write_text(f"enabled: true\nstale_hours: {{{CFG.repos[0]}: 6}}\nholds:\n  labels: {{hold: maintainer}}\n")
    jobs, ledger = tmp_path / "jobs", tmp_path / "ledger"
    ledger.touch()

    def tick(*pulls, now=NOW):
        jobs.write_text(snapshot(now=now))
        out = io.StringIO()
        bs.run(bs.load_settings(settings), judged(*pulls), args(jobs=jobs, ledger=ledger), now, out)
        records = json.loads(out.getvalue())
        with ledger.open("a") as stream:
            for record in records:
                print(json.dumps(record["action"]), file=stream)
        return records

    p = idle_pr(labels=["hold"], checks=RED)
    notice, = tick(p)
    assert notice["work_kind"] == "hold-notice"
    assert notice["action"]["held_by"] == "maintainer"
    assert notice["action"]["job"] is None
    moved = dict(p, head=H2, head_ref_oid=H2)
    assert tick(moved) == []
    tomorrow = NOW + dt.timedelta(days=1)
    again, = tick(moved, now=tomorrow)
    assert again["event_id"] != notice["event_id"]
    assert p["labels"] == ["hold"]


def test_stale_tick_reserves_pr_and_item_and_rearms_on_push(tmp_path):
    jobs, ledger = tmp_path / "jobs", tmp_path / "ledger"
    ledger.touch()

    def tick(*pulls, busy=()):
        jobs.write_text(snapshot(*busy))
        out = io.StringIO()
        bs.run(IDLE, judged(*pulls), args(jobs=jobs, ledger=ledger), NOW, out)
        return [r["action"] for r in json.loads(out.getvalue())]

    p = idle_pr(checks=RED)
    assert not tick(p, busy=[job()])
    assert not tick(p, busy=[dict(item="demo-ab1", state="queued")])
    with pytest.raises(bs.Unreadable, match="conflicting observations"):
        tick(p, idle_pr(body=""))
    first, = tick(p, p, idle_pr(number=8))
    assert first["action"] == "fix"
    ledger.write_text(json.dumps(first) + "\n")
    assert not tick(p)
    moved = dict(p, head=H2, head_ref_oid=H2)
    assert not tick(moved, busy=[job(state="queued")])
    second, = tick(moved)
    assert second["event_id"] != first["event_id"]


@pytest.mark.parametrize("value", ["{}", "0", "{a/b: false}", "{a/b: -1}", "{a: 1}"])
def test_invalid_stale_hours(tmp_path, value):
    path = tmp_path / "settings"
    path.write_text(f"stale_hours: {value}")
    with pytest.raises(pl.ConfigError, match="stale_hours"):
        bs.load_settings(path)


@pytest.mark.parametrize("update,expected", [(OLD, "review"), (RECENT, "none"), (None, "none")])
def test_idle_inventory_must_still_match_at_final_read(monkeypatch, update, expected):
    monkeypatch.setattr(pl, "list_open", lambda cfg: [idle_pr()])
    monkeypatch.setattr(pl, "add_details", lambda cfg, listed, keep_drafts: listed)

    def extra(cfg, query):
        assert "updatedAt" in query
        return {"p0": {"pullRequest": {
            "state": "OPEN", "isDraft": False, "updatedAt": update, "mergeable": "MERGEABLE",
            "commits": {"nodes": [{"commit": {"oid": H1, "committedDate": OLD}}]},
        }}}

    monkeypatch.setattr(pl, "_graphql", extra)
    p, = bs.github_prs(CFG)
    assert cls(p, settings=IDLE)[1] == expected


BUSY = "2026-12-16T17:50:00Z"
NOTICE = [{"author": "scbrown", "at": BUSY, "body": "re-armed"}]
OLD_RED = [dict(RED[0], at=OLD)]


@pytest.mark.parametrize("noise", [{}, dict(updated_at=BUSY), dict(comments=NOTICE),
                                   dict(updated_at=BUSY, comments=NOTICE, auto_merge=True)])
@pytest.mark.parametrize("state,action", [
    (dict(checks=OLD_RED), "fix"),
    (dict(mergeable="CONFLICTING", merge_state="DIRTY"), "rebase"),
    (dict(labels=["hold"], checks=OLD_RED), "hold-notice"),
    (dict(labels=["hold"]), "hold-notice"),
])
def test_activity_without_progress_does_not_hide_a_blocked_pr(state, action, noise):
    assert cls(idle_pr(**{**state, **noise}), settings=IDLE)[1] == action


@pytest.mark.parametrize("facts", [
    dict(checks=OLD_RED, last_commit_at=RECENT),
    dict(checks=[dict(RED[0], at=BUSY)]),
    dict(mergeable="CONFLICTING", last_commit_at=RECENT),
    dict(labels=["hold"], last_commit_at=RECENT),
    dict(checks=OLD_RED, updated_at=None),
    dict(checks=OLD_RED, updated_at=BUSY, merge_queue="QUEUED"),
    dict(updated_at=BUSY),
    dict(comments=approve(), updated_at=BUSY),
])
def test_a_blocked_pr_still_waits_for_recent_work_and_readable_facts(facts):
    assert cls(idle_pr(**facts), settings=IDLE)[1] == "none"


def test_forgejo_conflict_ignores_activity_through_the_provider():
    p = idle_pr(forge="forgejo", repo=FJ.repos[0], author="author", mergeable=False,
                merge_state=None, updated_at=BUSY)
    assert cls(p, FJ, IDLE)[1] == "rebase"


def test_every_stale_state_offers_at_most_one_action_once(tmp_path):
    """Any mix of facts gives one offer, and a restarted tick repeats none."""
    ledger, jobs = tmp_path / "ledger", tmp_path / "jobs"
    jobs.write_text(snapshot())
    ledger.touch()
    pulls = [idle_pr(number=n + 1, body=f"Bead: demo-n{n}", checks=checks, mergeable=mergeable,
                     auto_merge=armed, comments=comments, labels=labels)
             for n, (checks, mergeable, armed, comments, labels) in enumerate(itertools.product(
                 (OLD_RED, GREEN, PENDING), ("CONFLICTING", "MERGEABLE"), (True, False),
                 ([], [dict(approve()[0], at=OLD)]), ([], ["hold"])))]
    settings = dataclasses.replace(IDLE, per_tick=50, per_hour=500)

    def tick():
        out = io.StringIO()
        bs.run(settings, judged(*pulls), args(jobs=jobs, ledger=ledger), NOW, out)
        actions = [r["action"] for r in json.loads(out.getvalue())]
        with ledger.open("a") as stream:
            for action in actions:
                print(json.dumps(action), file=stream)
        return actions

    first = tick()
    assert len({a["pr"] for a in first}) == len(first)
    by_pr = {a["pr"]: a["action"] for a in first}
    for p in pulls:
        want = ("hold-notice" if p["labels"] else "fix" if p["checks"] is OLD_RED
                else "rebase" if p["mergeable"] == "CONFLICTING" else None if p["checks"] is PENDING
                else "review" if not p["comments"] else None if p["auto_merge"] else "arm")
        assert by_pr.get(p["number"]) == want
    assert tick() == []


def list_report(monkeypatch, capsys, cfg, expected_status=0):
    monkeypatch.setattr(pl, "load_config", lambda path: cfg)
    monkeypatch.setattr(bs, "load_settings", lambda path: bs.Settings(enabled=True, hold_end="list"))
    monkeypatch.setattr(bs, "admit", lambda *a, **kw: pytest.fail("unexpected admission"))
    monkeypatch.setattr(pl, "reread", lambda *a: pytest.fail("unexpected landing read"))
    status = bs.main(["--backlog", "--config", "offline", "--settings", "offline"])
    text, err = capsys.readouterr()
    assert status == expected_status, err
    assert ("incomplete census" in err) == bool(expected_status)
    return parse_list(text)


def parse_list(text):
    lines = text.splitlines()
    columns = (*bs.CENSUS, *bs.pr_holds.COLUMNS, "reason")
    assert lines[0].split("\t") == list(columns)
    return [dict(zip(columns, line.split("\t"), strict=True)) for line in lines[1:]]


@pytest.mark.parametrize("change,reason", [
    ("bot", "bot"), ("other", "untrusted"), ("skip", "skip-author"), ("branch", "skip-branch"),
    ("repeat", "incomplete-evidence"), ("head", "head-drift"), ("draft", "draft-drift"),
    ("closed", "closed"), ("merged", "merged"), ("timeout", "missing-detail"), ("stable", "-"),
])
def test_list_retains_forgejo_id(monkeypatch, capsys, change, reason):
    get, calls = forgejo_get()
    cfg = dataclasses.replace(FJ, skip_authors=("skip",), skip_branch_prefixes=("excluded/",))

    def read(cfg, path):
        value = get(cfg, path)
        if "/statuses/" in path and change == "repeat" and path.endswith("page=2"):
            return [{"id": 1, "context": "ci", "status": "success"}]
        if path.endswith("/pulls/5"):
            if change == "timeout":
                raise TimeoutError()
            if change == "bot":
                value["user"] = {"login": "author", "type": "bot"}
            if change in ("skip", "other"):
                value["user"] = {"login": change}
            if change == "branch":
                value["head"] = dict(value["head"], ref="excluded/work")
            if calls.count(path) == 2:
                if change == "head":
                    value["head"] = dict(value["head"], sha=H2)
                if change == "draft":
                    value["draft"] = True
                if change in ("closed", "merged"):
                    value.update(state="closed", merged=change == "merged")
        return value

    monkeypatch.setattr(pl, "_forgejo_get", read)
    failed = change in ("repeat", "head", "draft", "timeout")
    row, = list_report(monkeypatch, capsys, cfg, int(failed))
    assert (row["pr"], row["reason"]) == ("5", reason)
    if change != "stable":
        assert row["class"] == ("unknown" if failed else "not-judged")
        assert row["action"] == row["dispatch"] == "none"
        assert not any("/git/commits/" in path for path in calls)
    else:
        assert row["dispatch"] == "dry-run"


@pytest.mark.parametrize("truncated", [True, False])
def test_list_forgejo_duplicate_pages_and_detail_limit(monkeypatch, capsys, truncated):
    get, calls = forgejo_get()
    pages = []

    def read(cfg, path):
        if "/pulls?" in path:
            pages.append(path)
            return [{"number": 5}, {"number": 6}] if truncated or len(pages) <= 2 else []
        return get(cfg, path)

    monkeypatch.setattr(pl, "_forgejo_get", read)
    rows = list_report(monkeypatch, capsys, dataclasses.replace(FJ, max_prs_per_repo=1), 1)
    assert [r["pr"] for r in rows] == ["5", "6"]
    if truncated:
        assert len(pages) == 11 and not calls
        assert {r["reason"] for r in rows} == {"incomplete-inventory"}
    else:
        assert len(pages) == 3
        assert {r["reason"] for r in rows} == {"-", "detail-limit"}
        assert sum("/git/commits/" in path for path in calls) == 1


@pytest.mark.parametrize("change,reason", [
    ("missing", "missing-detail"), ("closed", "closed"), ("draft", "draft-drift"),
    ("head", "head-drift"), ("truncated", "-"), ("stable", "-"),
])
def test_list_github_snapshot_and_cap(monkeypatch, capsys, change, reason):
    item = {"number": 5, "isDraft": False, "headRefOid": H1, "headRefName": "work", "isInMergeQueue": False,
            "author": {"login": "scbrown"}, "updatedAt": OLD,
            "labels": {"nodes": [], "pageInfo": {"hasNextPage": False}}}
    bot = dict(item, number=6, author={"login": "other", "__typename": "Bot"})
    thread = {"nodes": [], "pageInfo": {"hasPreviousPage": False}}
    node = dict(item, state="OPEN", reviews=thread, comments=thread,
                commits={"nodes": [{"commit": {"oid": H1}}]})
    calls = []

    def graphql(cfg, query):
        calls.append(query)
        assert query.startswith("query ") and "p1:" not in query
        if "pullRequests(" in query:
            return {"r0": {"pullRequests": {"nodes": [item, bot, bot],
                                            "pageInfo": {"hasNextPage": change == "truncated"}}}}
        if change == "missing":
            return {"p0": None}
        if change == "draft" and len(calls) == 2:
            return {"p0": {"pullRequest": dict(node, isDraft=True)}}
        if len(calls) == 3:
            if change == "closed":
                return {"p0": {"pullRequest": dict(node, state="CLOSED")}}
            if change == "head":
                return {"p0": {"pullRequest": dict(node, commits={"nodes": [{"commit": {"oid": H2}}]})}}
        return {"p0": {"pullRequest": node}}

    monkeypatch.setattr(pl, "_graphql", graphql)
    failed = change not in ("stable", "closed")
    row, excluded = list_report(monkeypatch, capsys, CFG, int(failed))
    assert (excluded["pr"], excluded["reason"], excluded["dispatch"]) == ("6", "bot", "none")
    assert row["pr"] == "5" and row["dispatch"] == "none"
    assert row["reason"] == ("incomplete-checks" if reason == "-" else reason)
    assert len(calls) == (2 if change in ("missing", "draft") else 3)


def test_list_reasons_preserve_release_exception_and_veto_execution(tmp_path):
    release = pr(author="github-actions", author_is_bot=True, cross_repository=False,
                 head_ref="release-please--main", release_head=H1, comments=approve(), updated_at=OLD)
    parked = pr(number=8, labels=["hold"], checks=RED, updated_at=OLD)
    pulls = [release, parked, pr(number=9, draft=True), pr(number=10, state="closed"),
             pr(number=11, merged=True), pr(number=12, repo="example/other")]
    ledger = tmp_path / "ledger"
    ledger.write_text("")
    options = bs.Settings(hold_end="list", enabled=True, stale_hours={CFG.repos[0]: 1})
    args = argparse.Namespace(backlog=True, execute=False, jobs=None, ledger=ledger)
    judged = [(CFG, p) for p in pulls]
    out = io.StringIO()
    assert bs.run(options, judged, args, NOW, out) == 0
    rows = parse_list(out.getvalue())
    assert [r["reason"] for r in rows] == ["unmapped-repo", "-", "-", "draft", "not-open", "merged"]
    assert rows[1]["class"] == "unarmed" and rows[1]["dispatch"] == "dry-run"
    assert rows[2]["class"] == "held" and rows[2]["action"] != "fix"
    args.execute = True
    with pytest.raises(bs.Unreadable, match="read-only"):
        bs.run(options, judged, args, NOW)
    assert ledger.read_text() == ""


def test_list_partial_github_inventory_keeps_number_without_details(monkeypatch, capsys):
    def graphql(cfg, query):
        assert "pullRequests(" in query
        return {"r0": {"pullRequests": {"nodes": [None, {"number": 42}]}}, "r1": None}

    monkeypatch.setattr(pl, "_graphql", graphql)
    cfg = dataclasses.replace(CFG, repos=(*CFG.repos, "example/unreadable"))
    row, = list_report(monkeypatch, capsys, cfg, 1)
    assert (row["pr"], row["reason"], row["dispatch"]) == ("42", "incomplete-inventory", "none")


@pytest.mark.parametrize("bad,reason", [
    ([{"number": 5, "draft": True}], "inventory-drift"),
    ([None, {"number": 5}], "incomplete-inventory"),
])
def test_list_ambiguous_forgejo_inventory_never_reads_detail(monkeypatch, capsys, bad, reason):
    pages = iter([[{"number": 5, "draft": False}], bad, []])

    def read(cfg, path):
        assert "/pulls?" in path
        return next(pages)

    monkeypatch.setattr(pl, "_forgejo_get", read)
    row, = list_report(monkeypatch, capsys, FJ, 1)
    assert (row["pr"], row["reason"], row["dispatch"]) == ("5", reason, "none")
