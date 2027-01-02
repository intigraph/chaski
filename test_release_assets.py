"""release-assets route: one judgment per release, page only on incomplete.

Facts are camayoc's recorded release v0.1.3 plus derived variants: the tag
push (refs/tags/v0.1.3) and the trigger check run on the tag's commit.
Required: at most one fix job per release id; only a
SUCCESSFUL check run or the published+backstop arm judges; a replay never
files; a newer success corrects an open judgment; the kind is off by default.
"""
from __future__ import annotations

import json
import os
import sqlite3
import stat
import sys
from pathlib import Path

import pytest

import github_routes as gr
import github_work as gw
from test_github_routes import REPO, ep, ts, variant
from test_github_work import recording_st

TAG = "v0.1.3"
RELEASE = "github.RE_kwDOTvaTnM4Y-A2D"
PUBLISHED = "2026-10-20T21:41:34Z"
TAG_SHA = "3" * 40
TRIGGER = "Trusted repository share"
ITEM = gr.item_key("release-assets", REPO, f"release/{TAG}", RELEASE)
BACKSTOP = ts(PUBLISHED) + 180 * 60


def tag_push(sha=TAG_SHA, ref=f"refs/tags/{TAG}"):
    return variant("push", "tag", {"commitSha": sha, "occurredAt": PUBLISHED}, subject="github.push.tag",
                   subject_props={"githubRef": ref, "githubAfterSha": sha})


def trigger_run(at="2026-10-20T22:21:34Z", sha=TAG_SHA, name=TRIGGER, conclusion="success", tag="trigger"):
    return variant("check_run.completed", tag, {"commitSha": sha, "occurredAt": at, "githubConclusion": conclusion,
                                                "githubBaseRef": TAG},
                   subject=f"github.CR_{tag}", subject_props={"commitSha": sha, "githubName": name})


CHECKER = {"checker_argv": ["python3", "release_asset_check.py"], "release_argv": ["gh", "api"]}


def doc(enabled=True, **repo):
    r = {"enabled_kinds": ["release-assets"], "release_assets": {"trigger_check_run": TRIGGER}} if enabled else {}
    return {"version": 1, "graph": "https://camayoc.local/operational/github", "administrator": "hammond",
            "members": ["scbrown"], "window_days": 30, "repos": {REPO: {**r, **repo}},
            **({"release_assets": CHECKER} if enabled else {})}


def decide(episodes, now, cfg=None):
    cfg = cfg or gr.parse_config(doc())
    facts = gr.FixtureFacts(episodes, [], None)
    return {k: d for k, d in gr.evaluate_repo(cfg, cfg.repos[REPO], facts.snapshot(REPO, now), [], now).items()
            if d.kind == "release-assets"}


ALL = lambda: [ep("release.published"), tag_push(), trigger_run()]  # noqa: E731


# ---------------------------------------------------------------- off by default / config

def test_off_by_default_even_with_every_fact_present():
    cfg = gr.parse_config(doc(enabled=False))
    assert "release-assets" not in cfg.repos[REPO].enabled_kinds
    assert decide(ALL(), BACKSTOP + 1, cfg) == {}
    # the existing release jobs are unchanged by the new kind
    every = gr.evaluate_repo(cfg, cfg.repos[REPO], gr.FixtureFacts(ALL(), [], None).snapshot(REPO, ts(PUBLISHED) + 60),
                             [], ts(PUBLISHED) + 60)
    assert {d.kind for d in every.values()} == {"install", "announce"}


def test_enabling_requires_a_trigger_name_and_the_receiver_checker():
    with pytest.raises(gr.ConfigError, match="trigger_check_run"):
        gr.parse_config({**doc(), "repos": {REPO: {"enabled_kinds": ["release-assets"]}}})
    without_checker = doc()
    del without_checker["release_assets"]
    with pytest.raises(gr.ConfigError, match="release_assets"):
        gr.parse_config(without_checker)
    with pytest.raises(gr.ConfigError, match="argv"):
        gr.parse_config({**doc(), "release_assets": {"checker_argv": [], "release_argv": ["gh", "api"]}})


def test_a_backstop_at_or_past_the_release_window_is_refused():
    # Otherwise a release with no trigger ages out of the window before its
    # backstop arms, and is never judged.
    for minutes, hours in ((24 * 60, 24), (300, 4)):
        with pytest.raises(gr.ConfigError, match="shorter than release.window_hours"):
            gr.parse_config(doc(release_assets={"trigger_check_run": TRIGGER, "backstop_minutes": minutes},
                                release={"window_hours": hours}))
    ok = gr.parse_config(doc(release_assets={"trigger_check_run": TRIGGER, "backstop_minutes": 24 * 60 - 1},
                             release={"window_hours": 24}))
    assert ok.repos[REPO].asset_backstop_s == (24 * 60 - 1) * 60
    # the bound only applies when the kind is enabled
    gr.parse_config(doc(enabled=False, release_assets={"trigger_check_run": None, "backstop_minutes": 10080}))


# ---------------------------------------------------------------- adapter

def test_waits_for_the_trigger_with_the_backstop_as_its_only_time_arm():
    d = decide([ep("release.published"), tag_push()], ts(PUBLISHED) + 600)[ITEM]
    assert d.verdict == gr.WAIT and d.next_check == BACKSTOP and d.facts["trigger"] is None


def test_trigger_check_run_on_the_tag_commit_makes_it_ready():
    d = decide(ALL(), ts(PUBLISHED) + 2401)[ITEM]
    assert d.verdict == gr.READY
    assert (d.facts["trigger"], d.facts["as_of"], d.facts["head_sha"]) == ("check-run", "2026-10-20T22:21:34Z",
                                                                           TAG_SHA)


@pytest.mark.parametrize("run", [
    trigger_run(sha="4" * 40, tag="othersha"),          # same name, not the tag's commit
    trigger_run(name="Verify repository pendant", tag="wrongname"),  # a name quipu never emits
])
def test_other_check_runs_never_trigger(run):
    d = decide([ep("release.published"), tag_push(), run], ts(PUBLISHED) + 3600)[ITEM]
    assert d.verdict == gr.WAIT


def test_a_branch_push_is_not_the_tag_commit():
    d = decide([ep("release.published"), tag_push(ref="refs/heads/main"), trigger_run()], ts(PUBLISHED) + 3600)
    assert d[ITEM].verdict == gr.WAIT


def test_backstop_without_a_trigger_is_ready():
    d = decide([ep("release.published")], BACKSTOP)[ITEM]
    assert d.verdict == gr.READY and d.facts["trigger"] == "backstop" and d.facts["as_of"] == gr.iso(BACKSTOP)


def test_check_run_backstop_and_both_are_one_request_id():
    by_run = decide(ALL(), ts(PUBLISHED) + 2401)
    by_backstop = decide([ep("release.published")], BACKSTOP + 1)
    late_both = decide(ALL() + [trigger_run(at="2026-10-21T01:00:00Z", tag="rerun")], BACKSTOP + 3600)
    assert set(by_run) == set(by_backstop) == set(late_both) == {ITEM}
    # the latest success is the one recorded, whatever order the facts arrive in
    assert late_both[ITEM].facts["as_of"] == "2026-10-21T01:00:00Z"
    recs = [gr.record_for(gr.parse_config(doc()), d[ITEM]) for d in (by_run, by_backstop, late_both)]
    assert {json.loads(r["evidence"])["request_id"] for r in recs} == {gr.request_id(ITEM)}
    # ... but every success is its own delivery, or chaski would never send the late one
    assert len({r["event_id"] for r in recs}) == 3 and recs[1]["event_id"] == gr.request_id(ITEM)


def test_published_and_released_activities_are_one_release():
    released = variant("release.published", "released", {"githubEventKind": "release.released",
                                                         "occurredAt": "2026-10-20T21:41:40Z"})
    d = decide([ep("release.published"), released], ts(PUBLISHED) + 60)
    assert list(d) == [ITEM] and d[ITEM].next_check == BACKSTOP


def test_enabling_never_rejudges_releases_outside_the_window():
    assert decide(ALL(), ts(PUBLISHED) + 25 * 3600) == {}


# ---------------------------------------------------------------- receiver

class FakeChecker:
    def __init__(self, *codes):
        self.codes, self.calls = list(codes), []

    def check(self, req, now):
        self.calls.append((req["facts"]["trigger"], req["facts"]["as_of"]))
        code = self.codes.pop(0) if len(self.codes) > 1 else self.codes[0]
        if isinstance(code, Exception):
            raise code
        return code, f"fake exit {code}"


@pytest.fixture
def env(tmp_path):
    d = {**doc(), "ledger": str(tmp_path / "work.db"),
         "work_items": {"kind": "jsonl", "path": str(tmp_path / "items.jsonl")},
         "spawner": {"kind": "st", "argv_prefix": [str(recording_st(tmp_path))]}}
    cfg = gr.parse_config(d)
    ledger = gw.Ledger(cfg.ledger)
    items, spawner = gw.make_ports(cfg)
    yield cfg, ledger, items, spawner, tmp_path
    ledger.close()


def event(cfg, episodes, now):
    adapter = gr.Adapter(cfg, gr.FixtureFacts(episodes, [], None))
    recs = [r for r in adapter.evaluate(adapter.discover(now), now)["records"]
            if r["verdict"] == gr.READY and r["work_kind"] == "release-assets"]
    assert len(recs) == 1
    r = recs[0]
    return {"event_id": r["event_id"], "item": r["item"], "evidence": r["evidence"]}


def lines(path):
    return [json.loads(x) for x in Path(path).read_text().splitlines() if x] if Path(path).exists() else []


def test_complete_files_nothing_and_a_replay_does_not_recheck(env):
    cfg, ledger, items, spawner, tmp = env
    ev = event(cfg, ALL(), ts(PUBLISHED) + 2401)
    checker = FakeChecker(0)
    assert gw.deliver(ev, cfg, ledger, items, spawner, 1.0, checker=checker)[0] == 0
    code, msg = gw.deliver(ev, cfg, ledger, items, spawner, 2.0, checker=checker)
    assert code == 0 and "duplicate" in msg
    assert len(checker.calls) == 1
    assert lines(tmp / "items.jsonl") == [] and lines(tmp / "spawns.jsonl") == []


def test_incomplete_files_one_item_and_one_job_across_trigger_backstop_and_replay(env):
    cfg, ledger, items, spawner, tmp = env
    by_run = event(cfg, ALL(), ts(PUBLISHED) + 2401)
    by_backstop = event(cfg, [ep("release.published")], BACKSTOP + 1)
    assert by_run["event_id"] != by_backstop["event_id"]
    checker = FakeChecker(3)
    for i, ev in enumerate((by_run, by_run, by_backstop, by_backstop)):
        assert gw.deliver(ev, cfg, ledger, items, spawner, 10.0 + i, checker=checker)[0] == 0
    assert checker.calls == [("check-run", "2026-10-20T22:21:34Z")]  # ONE judgment, ONE fact
    filed, spawned = lines(tmp / "items.jsonl"), lines(tmp / "spawns.jsonl")
    assert len(filed) == 1 and len(spawned) == 1
    argv = spawned[0]["argv"]
    assert argv[argv.index("--job") + 1] == "task" and argv[argv.index("--repo") + 1] == REPO
    assert "[release-assets]" in filed[0]["title"] and TAG in filed[0]["title"]


def test_a_refused_spawn_retries_the_job_without_rejudging(env):
    cfg, ledger, items, _, tmp = env

    class Refusing:
        def spawn(self, req, work_item):
            return False, "cap"

    ev = event(cfg, ALL(), ts(PUBLISHED) + 2401)
    checker = FakeChecker(3, 0)  # a re-run checker would now say complete: it must not be asked
    assert gw.deliver(ev, cfg, ledger, items, Refusing(), 1.0, checker=checker)[0] == gw.EX_TEMPFAIL
    _, spawner = gw.make_ports(cfg)
    assert gw.deliver(ev, cfg, ledger, items, spawner, 2.0, checker=checker)[0] == 0
    assert len(checker.calls) == 1
    assert len(lines(tmp / "items.jsonl")) == 1 and len(lines(tmp / "spawns.jsonl")) == 1


def test_quarantined_is_unknown_and_never_pages(env):
    cfg, ledger, items, spawner, tmp = env
    ev = event(cfg, ALL(), ts(PUBLISHED) + 2401)
    checker = FakeChecker(2)
    code, msg = gw.deliver(ev, cfg, ledger, items, spawner, 1.0, checker=checker)
    assert code == 0 and "UNKNOWN" in msg
    assert gw.deliver(ev, cfg, ledger, items, spawner, 2.0, checker=checker)[0] == 0
    assert len(checker.calls) == 1 and lines(tmp / "spawns.jsonl") == []
    assert ledger.get(gr.request_id(ITEM))["state"] == "unknown"


@pytest.mark.parametrize("first", [4, 1, OSError("gh down"), gw.Refused("release read failed")])
def test_too_early_or_failed_checks_retry_then_judge_once(env, first):
    cfg, ledger, items, spawner, tmp = env
    ev = event(cfg, [ep("release.published")], BACKSTOP + 1)
    checker = FakeChecker(first, 3)
    assert gw.deliver(ev, cfg, ledger, items, spawner, 1.0, checker=checker)[0] == gw.EX_TEMPFAIL
    assert lines(tmp / "items.jsonl") == []
    assert gw.deliver(ev, cfg, ledger, items, spawner, 2.0, checker=checker)[0] == 0
    assert len(checker.calls) == 2 and len(lines(tmp / "spawns.jsonl")) == 1


def test_no_checker_configured_never_files(env):
    cfg, ledger, items, spawner, tmp = env
    ev = event(cfg, ALL(), ts(PUBLISHED) + 2401)
    assert gw.deliver(ev, cfg, ledger, items, spawner, 1.0, checker=None)[0] == gw.EX_TEMPFAIL
    assert lines(tmp / "items.jsonl") == []


def test_a_request_naming_another_release_is_refused(env):
    cfg, ledger, items, spawner, _ = env
    ev = event(cfg, ALL(), ts(PUBLISHED) + 2401)
    req = json.loads(ev["evidence"])
    req["facts"]["tag"] = "v9.9.9"
    with pytest.raises(gw.RequestError, match="its own release"):
        gw.deliver(dict(ev, evidence=json.dumps(req)), cfg, ledger, items, spawner, 1.0, checker=FakeChecker(3))
    req["facts"]["tag"], req["facts"]["trigger"] = TAG, "timer"
    ev = dict(ev, event_id=gr.event_id(ITEM, req["facts"]))
    with pytest.raises(gw.RequestError, match="trigger"):
        gw.deliver(dict(ev, evidence=json.dumps(req)), cfg, ledger, items, spawner, 1.0, checker=FakeChecker(3))


def test_kind_disabled_at_the_receiver_is_refused(tmp_path):
    on = gr.parse_config({**doc(), "ledger": str(tmp_path / "w.db")})
    ev = event(on, ALL(), ts(PUBLISHED) + 2401)
    off = gr.parse_config({**doc(enabled=False), "ledger": str(tmp_path / "w.db")})
    ledger = gw.Ledger(off.ledger)
    try:
        with pytest.raises(gw.RequestError, match="disabled"):
            gw.deliver(ev, off, ledger, None, None, 1.0, checker=FakeChecker(3))
    finally:
        ledger.close()


# ---------------------------------------------------------------- the checker port's exact calls

def _recorder(path: Path, log: Path, stdout: str, code: int) -> Path:
    path.write_text(f"#!{sys.executable}\nimport json, sys\n"
                    f"open({str(log)!r}, 'a').write(json.dumps(sys.argv[1:]) + '\\n')\n"
                    f"sys.stdout.write({stdout!r})\nsys.exit({code})\n")
    path.chmod(path.stat().st_mode | stat.S_IXUSR)
    return path


@pytest.mark.parametrize("trigger", ["check-run", "backstop"])
def test_asset_checker_reads_the_release_once_and_posts_one_judgment(tmp_path, trigger):
    log = tmp_path / "calls.jsonl"
    gh = _recorder(tmp_path / "gh", log, json.dumps({"tag_name": TAG}), 0)
    chk = _recorder(tmp_path / "chk", log, "{}", 3)
    port = gw.AssetChecker({"checker_argv": [str(chk)], "release_argv": [str(gh), "api"]}, "hammond")
    cfg = gr.parse_config(doc())
    ev = event(cfg, ALL() if trigger == "check-run" else [ep("release.published")],
               ts(PUBLISHED) + 2401 if trigger == "check-run" else BACKSTOP + 1)
    req = gw.parse_request(ev, cfg)
    assert port.check(req, 1234.5)[0] == 3
    read, judged = lines(log)
    assert read == ["api", f"repos/{REPO}/releases/tags/{TAG}"]
    assert judged[:2] == ["--repo", REPO] and judged[-1] == "--post"
    assert judged[judged.index("--actor") + 1] == "hammond"
    assert judged[judged.index("--trigger") + 1] == trigger
    if trigger == "check-run":
        assert judged[judged.index("--as-of") + 1] == "2026-10-20T22:21:34Z" and "--now" not in judged
    else:
        assert judged[judged.index("--now") + 1] == "1234.5" and "--as-of" not in judged
    assert not os.path.exists(judged[judged.index("--release-json") + 1])  # temp file removed


def test_a_failed_release_read_never_runs_the_checker(tmp_path):
    log = tmp_path / "calls.jsonl"
    gh = _recorder(tmp_path / "gh", log, "", 1)
    chk = _recorder(tmp_path / "chk", log, "{}", 3)
    port = gw.AssetChecker({"checker_argv": [str(chk)], "release_argv": [str(gh), "api"]}, "hammond")
    cfg = gr.parse_config(doc())
    req = gw.parse_request(event(cfg, ALL(), ts(PUBLISHED) + 2401), cfg)
    with pytest.raises(gw.Refused):
        port.check(req, 1.0)
    assert len(lines(log)) == 1


# ---------------------------------------------------------------- only a success judges; one job per release

def at(minutes):
    return gr.iso(ts(PUBLISHED) + 60 * minutes)


@pytest.mark.parametrize("conclusion", ["failure", "cancelled", "timed_out", "skipped", "neutral", "stale",
                                        "action_required", "startup_failure"])
def test_a_check_without_success_never_judges_before_the_backstop(conclusion):
    eps = [ep("release.published"), tag_push(), trigger_run(at=at(92), conclusion=conclusion)]
    d = decide(eps, ts(PUBLISHED) + 93 * 60)[ITEM]
    assert d.verdict == gr.WAIT and d.next_check == BACKSTOP
    d = decide(eps, BACKSTOP)[ITEM]
    assert d.verdict == gr.READY and d.facts["trigger"] == "backstop"


def test_an_unfinished_check_never_judges():
    run = variant("check_run.completed", "running", {"commitSha": TAG_SHA, "occurredAt": at(5),
                                                     "githubStatus": "in_progress", "githubConclusion": "success"},
                  subject="github.CR_running", subject_props={"commitSha": TAG_SHA, "githubName": TRIGGER})
    d = decide([ep("release.published"), tag_push(), run], ts(PUBLISHED) + 600)[ITEM]
    assert d.verdict == gr.WAIT


def test_a_success_from_before_the_publication_never_judges():
    d = decide([ep("release.published"), tag_push(), trigger_run(at=at(-1))], ts(PUBLISHED) + 600)[ITEM]
    assert d.verdict == gr.WAIT and d.next_check == BACKSTOP


@pytest.mark.parametrize("reverse", [False, True])
def test_the_order_of_failure_and_success_facts_does_not_matter(reverse):
    runs = [trigger_run(at=at(92), conclusion="failure", tag="failed"), trigger_run(at=at(120), tag="ok")]
    d = decide([ep("release.published"), tag_push(), *(runs[::-1] if reverse else runs)], ts(PUBLISHED) + 7260)[ITEM]
    assert d.verdict == gr.READY and (d.facts["trigger"], d.facts["as_of"]) == ("check-run", at(120))
    # a failure after a success takes nothing back
    d = decide([ep("release.published"), tag_push(), trigger_run(at=at(20), tag="ok"),
                trigger_run(at=at(30), conclusion="failure", tag="failed")], ts(PUBLISHED) + 1860)[ITEM]
    assert d.facts["as_of"] == at(20)


def success(cfg, minutes, now=None):
    return event(cfg, [ep("release.published"), tag_push(), trigger_run(at=at(minutes), tag=f"m{minutes}")],
                 ts(PUBLISHED) + 60 * (now or minutes + 1))


def fallback(cfg):
    return event(cfg, [ep("release.published"), tag_push()], BACKSTOP + 1)


def state(ledger):
    return ledger.get(gr.request_id(ITEM))["state"]


def jobs(tmp):
    return len(lines(tmp / "items.jsonl")), len(lines(tmp / "spawns.jsonl"))


def test_a_late_success_corrects_the_open_judgment_without_a_second_job(env):
    cfg, ledger, items, spawner, tmp = env
    checker = FakeChecker(3, 0)
    assert gw.deliver(fallback(cfg), cfg, ledger, items, spawner, 1.0, checker=checker)[0] == 0
    assert state(ledger) == "dispatched" and jobs(tmp) == (1, 1)
    late = success(cfg, 200)
    code, msg = gw.deliver(late, cfg, ledger, items, spawner, 2.0, checker=checker)
    assert code == 0 and "complete after all" in msg and state(ledger) == "complete"
    for ev in (late, fallback(cfg), success(cfg, 230)):  # replays, and one more success
        assert "duplicate" in gw.deliver(ev, cfg, ledger, items, spawner, 3.0, checker=checker)[1]
    assert [c[0] for c in checker.calls] == ["backstop", "check-run"] and jobs(tmp) == (1, 1)


def test_a_late_success_that_is_still_incomplete_keeps_the_one_job(env):
    cfg, ledger, items, spawner, tmp = env
    checker = FakeChecker(3)
    late = success(cfg, 200)
    for ev in (fallback(cfg), late, late):
        assert gw.deliver(ev, cfg, ledger, items, spawner, 1.0, checker=checker)[0] == 0
    assert len(checker.calls) == 2 and jobs(tmp) == (1, 1) and state(ledger) == "dispatched"
    # the job re-ran the check once more, and now everything is there
    checker.codes = [0]
    gw.deliver(success(cfg, 240), cfg, ledger, items, spawner, 2.0, checker=checker)
    assert state(ledger) == "complete" and jobs(tmp) == (1, 1)


def test_a_success_older_than_the_backstop_judgment_adds_nothing(env):
    cfg, ledger, items, spawner, tmp = env
    checker = FakeChecker(3, 0)
    for ev in (fallback(cfg), success(cfg, 170, now=190)):  # its fact arrived late
        assert gw.deliver(ev, cfg, ledger, items, spawner, 1.0, checker=checker)[0] == 0
    assert len(checker.calls) == 1 and state(ledger) == "dispatched"


def test_success_first_then_a_delayed_backstop_judges_once(env):
    cfg, ledger, items, spawner, tmp = env
    checker = FakeChecker(0, 3)
    for ev in (success(cfg, 70), fallback(cfg)):
        assert gw.deliver(ev, cfg, ledger, items, spawner, 1.0, checker=checker)[0] == 0
    assert len(checker.calls) == 1 and state(ledger) == "complete" and jobs(tmp) == (0, 0)


@pytest.mark.parametrize("broken", [1, OSError("gh down"), gw.Refused("release read failed")])
def test_a_failed_correction_read_never_forgets_the_job(env, broken):
    cfg, ledger, items, spawner, tmp = env
    checker = FakeChecker(3, broken, 3)
    assert gw.deliver(fallback(cfg), cfg, ledger, items, spawner, 1.0, checker=checker)[0] == 0
    late = success(cfg, 200)
    assert gw.deliver(late, cfg, ledger, items, spawner, 2.0, checker=checker)[0] == gw.EX_TEMPFAIL
    assert state(ledger) == "dispatched"
    assert gw.deliver(late, cfg, ledger, items, spawner, 3.0, checker=checker)[0] == 0
    assert len(checker.calls) == 3 and jobs(tmp) == (1, 1)


def test_a_success_while_the_job_is_refused_stops_the_filing(env):
    cfg, ledger, items, spawner, tmp = env

    class Refusing:
        def spawn(self, req, work_item):
            return False, "cap"

    checker = FakeChecker(3, 0)
    first = fallback(cfg)
    assert gw.deliver(first, cfg, ledger, items, Refusing(), 1.0, checker=checker)[0] == gw.EX_TEMPFAIL
    assert gw.deliver(success(cfg, 200), cfg, ledger, items, spawner, 2.0, checker=checker)[0] == 0
    assert "duplicate" in gw.deliver(first, cfg, ledger, items, spawner, 3.0, checker=checker)[1]
    assert jobs(tmp) == (1, 0) and state(ledger) == "complete"


def test_concurrent_deliveries_correct_once(env):
    cfg, ledger, items, spawner, tmp = env
    late, inner = success(cfg, 200), []
    other = gw.Ledger(cfg.ledger)

    class Racing(FakeChecker):
        def check(self, req, now):
            if self.calls:  # the correction is running: a second delivery arrives
                inner.append(gw.deliver(late, cfg, other, items, spawner, now, checker=FakeChecker(3))[0])
            return super().check(req, now)

    checker = Racing(3, 0)
    try:
        gw.deliver(fallback(cfg), cfg, ledger, items, spawner, 1.0, checker=checker)
        assert gw.deliver(late, cfg, ledger, items, spawner, 2.0, checker=checker)[0] == 0
        assert inner == [gw.EX_TEMPFAIL]
        assert "duplicate" in gw.deliver(late, cfg, other, items, spawner, 3.0, checker=checker)[1]
    finally:
        other.close()
    assert len(checker.calls) == 2 and jobs(tmp) == (1, 1) and state(ledger) == "complete"


def test_a_request_naming_a_failed_check_is_refused(env):
    cfg, ledger, items, spawner, _ = env
    ev = success(cfg, 70)
    req = json.loads(ev["evidence"])
    req["facts"]["conclusion"] = "failure"
    with pytest.raises(gw.RequestError, match="successful check"):
        gw.deliver(dict(ev, evidence=json.dumps(req)), cfg, ledger, items, spawner, 1.0, checker=FakeChecker(3))


def older_ledger(path):
    """The requests table as the receiver before the judgment time left it."""
    conn = sqlite3.connect(path)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.executescript(gw.LEDGER_SCHEMA.replace(", judged_at REAL", ""))
    conn.execute("ALTER TABLE requests ADD COLUMN recipient TEXT")
    return conn


OLDER_WRITE = ("INSERT INTO requests (request_id,item,kind,repo,subject,revision,state,work_item,attempts,created,"
               "updated,detail) VALUES (?,?,'release-assets',?,?,?,'dispatched','job-1',0,1,1,NULL)")


def older_row(item=ITEM):
    _, repo, subject, revision = gr.parse_item(item)
    return gr.request_id(item), item, repo, subject, revision


def test_a_late_success_corrects_a_job_from_an_older_ledger(env, tmp_path):
    cfg, _, items, spawner, tmp = env
    conn = older_ledger(tmp_path / "old.db")
    conn.execute(OLDER_WRITE, older_row())
    conn.commit()
    conn.close()
    ledger = gw.Ledger(tmp_path / "old.db")
    try:
        assert ledger.get(gr.request_id(ITEM))["judged_at"] is None and state(ledger) == "dispatched"
        checker = FakeChecker(0)
        assert "duplicate" in gw.deliver(fallback(cfg), cfg, ledger, items, spawner, 1.0, checker=checker)[1]
        late = success(cfg, 200)
        assert "job-1" in gw.deliver(late, cfg, ledger, items, spawner, 2.0, checker=checker)[1]
        assert "duplicate" in gw.deliver(late, cfg, ledger, items, spawner, 3.0, checker=checker)[1]
        assert len(checker.calls) == 1 and state(ledger) == "complete" and jobs(tmp) == (0, 0)
    finally:
        ledger.close()


def test_an_older_receiver_can_use_an_upgraded_ledger(tmp_path):
    older_ledger(tmp_path / "old.db").close()
    gw.Ledger(tmp_path / "old.db").close()
    conn = sqlite3.connect(tmp_path / "old.db")
    try:
        assert {r[1]: (r[3], r[4]) for r in conn.execute("PRAGMA table_info(requests)")}["judged_at"] == (0, None)
        conn.execute(OLDER_WRITE, older_row())  # it does not know the column
        assert conn.execute("SELECT state,work_item FROM requests").fetchall() == [("dispatched", "job-1")]
    finally:
        conn.close()


def test_two_deliveries_can_upgrade_an_older_ledger_at_once(tmp_path, monkeypatch):
    path, native, raced = tmp_path / "old.db", sqlite3.connect, []
    older_ledger(path).close()

    class Slow(sqlite3.Connection):
        def execute(self, sql, *args):
            if sql.startswith(("BEGIN", "ALTER")) and not self.in_transaction and not raced:
                raced.append(True)  # this one saw the column missing, but the other delivery writes first
                gw.Ledger(path).close()
            return super().execute(sql, *args)

    monkeypatch.setattr(gw.sqlite3, "connect", lambda *a, **k: native(*a, **{**k, "factory": Slow}))
    ledger = gw.Ledger(path)
    try:
        columns = [r[1] for r in ledger.conn.execute("PRAGMA table_info(requests)")]
        assert raced and columns.count("judged_at") == 1
    finally:
        ledger.close()


def test_chaski_sends_the_late_success_as_its_own_event_once(tmp_path):
    """The real emitter: READY at the backstop, then READY again with a success."""
    import emitter as em
    cfg = gr.parse_config(doc())
    conn = em.connect(tmp_path / "emitter.db")
    e = em.Emitter(label="release", command=["true"], interval_s=60, owner="hammond", event="work",
                   from_verdict=gr.WAIT, to_verdict=gr.READY, baseline_emits=True)
    rel = [ep("release.published"), tag_push()]

    def run(eps, now):
        adapter = gr.Adapter(cfg, gr.FixtureFacts(eps, [], None))
        return em.observe(conn, e, adapter.evaluate(adapter.discover(now), now)["records"], now)

    late = rel + [trigger_run(at=at(200))]
    assert run(rel, ts(PUBLISHED) + 60) == []
    assert run(rel, BACKSTOP + 1) == [gr.request_id(ITEM)] and run(rel, BACKSTOP + 60) == []
    [sent] = run(late, ts(PUBLISHED) + 201 * 60)
    assert sent != gr.request_id(ITEM) and run(late, ts(PUBLISHED) + 202 * 60) == []
    conn.close()


# ---------------------------------------------------------------- events that an older version left in the outbox

def older_event(cfg, minutes=92, conclusion="failure", **facts):
    """What the older version queued for the FIRST completed check, whatever its
    result: the trigger is the check, but the event id is the request id."""
    ev = fallback(cfg)
    req = json.loads(ev["evidence"])
    req["facts"].update({"trigger": "check-run", "as_of": at(minutes), "head_sha": TAG_SHA,
                         "conclusion": conclusion, **facts})
    assert ev["event_id"] == req["request_id"] == gr.request_id(ITEM)
    return dict(ev, evidence=json.dumps(req))


OLDER_OPEN = OLDER_WRITE.replace("'dispatched','job-1'", "?,?")


@pytest.mark.parametrize("older_state,work_item", [(None, None), ("check-retry", None), ("too-early", None),
                                                   ("refused", "job-1"), ("filed", "job-1"), ("incomplete", None)])
@pytest.mark.parametrize("assets,end,filed", [(3, "dispatched", 1), (0, "complete", 0)])
def test_an_older_waiting_event_is_judged_at_the_backstop_once(env, tmp_path, older_state, work_item, assets, end,
                                                               filed):
    """The older version left exit 75: the read failed or the spawn was refused."""
    cfg, _, items, spawner, tmp = env
    conn = older_ledger(tmp_path / "old.db")
    if older_state:
        conn.execute(OLDER_OPEN, (*older_row(), older_state, work_item))
    conn.commit()
    conn.close()
    ledger, checker, ev = gw.Ledger(tmp_path / "old.db"), FakeChecker(assets), older_event(cfg)
    try:
        # the failed check still proves nothing: no read and no job before the time limit
        assert gw.deliver(ev, cfg, ledger, items, spawner, BACKSTOP - 1, checker=checker)[0] == gw.EX_TEMPFAIL
        assert checker.calls == [] and jobs(tmp) == (0, 0)
        for _ in range(2):
            assert gw.deliver(ev, cfg, ledger, items, spawner, BACKSTOP, checker=checker)[0] == 0
        assert checker.calls == [("backstop", gr.iso(BACKSTOP))] and state(ledger) == end
        assert jobs(tmp) == (0 if work_item else filed, filed)
    finally:
        ledger.close()


def test_an_older_judgment_is_read_again_only_until_it_is_answered(env, tmp_path):
    cfg, _, items, spawner, tmp = env

    class Refusing:
        def spawn(self, req, work_item):
            return False, "cap"

    conn = older_ledger(tmp_path / "old.db")
    conn.execute(OLDER_OPEN, (*older_row(), "refused", "job-1"))
    conn.commit()
    conn.close()
    ledger, checker, ev = gw.Ledger(tmp_path / "old.db"), FakeChecker(OSError("gh down"), 3), older_event(cfg)
    try:
        for port in (Refusing(), Refusing(), Refusing()):
            assert gw.deliver(ev, cfg, ledger, items, port, BACKSTOP, checker=checker)[0] == gw.EX_TEMPFAIL
            assert ledger.get(gr.request_id(ITEM))["work_item"] == "job-1"
        assert gw.deliver(ev, cfg, ledger, items, spawner, BACKSTOP, checker=checker)[0] == 0
        assert len(checker.calls) == 2 and jobs(tmp) == (0, 1)  # one failed read, one judgment, one job
    finally:
        ledger.close()


def test_an_older_waiting_success_judges_at_once_and_its_new_event_adds_nothing(env):
    cfg, ledger, items, spawner, tmp = env
    checker = FakeChecker(3)
    for ev in (older_event(cfg, 70, "success"), success(cfg, 70)):
        assert gw.deliver(ev, cfg, ledger, items, spawner, ts(PUBLISHED) + 4300, checker=checker)[0] == 0
    assert checker.calls == [("check-run", at(70))] and jobs(tmp) == (1, 1)


def test_an_older_success_from_before_the_publication_waits_for_the_backstop(env):
    cfg, ledger, items, spawner, tmp = env
    ev, checker = older_event(cfg, -1, "success"), FakeChecker(3)
    assert gw.deliver(ev, cfg, ledger, items, spawner, ts(PUBLISHED) + 60, checker=checker)[0] == gw.EX_TEMPFAIL
    assert gw.deliver(ev, cfg, ledger, items, spawner, BACKSTOP, checker=checker)[0] == 0
    assert checker.calls == [("backstop", gr.iso(BACKSTOP))] and jobs(tmp) == (1, 1)


@pytest.mark.parametrize("success_first", [True, False])
def test_an_older_waiting_event_and_a_new_success_start_one_job(env, success_first):
    cfg, ledger, items, spawner, tmp = env
    events = [success(cfg, 200), older_event(cfg)]
    checker = FakeChecker(3)
    for ev in (events if success_first else events[::-1]):
        assert gw.deliver(ev, cfg, ledger, items, spawner, BACKSTOP + 1800, checker=checker)[0] == 0
    assert jobs(tmp) == (1, 1) and state(ledger) == "dispatched"


@pytest.mark.parametrize("broken", [{"backstop_at": None}, {"backstop_at": "soon"}, {"published_at": None},
                                    {"as_of": "2026-10-20"}, {"tag": "v9.9.9"}])
def test_a_malformed_older_event_is_refused(env, broken):
    cfg, ledger, items, spawner, tmp = env
    with pytest.raises(gw.RequestError):
        gw.deliver(older_event(cfg, **broken), cfg, ledger, items, spawner, BACKSTOP, checker=FakeChecker(3))
    assert jobs(tmp) == (0, 0)


def test_only_the_request_id_makes_an_event_an_older_one(env):
    cfg, ledger, items, spawner, _ = env
    for eid in ("0" * 64, gr.request_id(ITEM.replace(TAG, "v9.9.9")), None):
        with pytest.raises(gw.RequestError, match="does not match"):
            gw.deliver(dict(older_event(cfg), event_id=eid), cfg, ledger, items, spawner, BACKSTOP,
                       checker=FakeChecker(3))


def test_an_upgrade_with_a_waiting_event_ends_with_one_job_and_an_empty_outbox(env):
    """The real outbox: the older version queued the failed check and got exit
    75. The backstop request has the same event id, so only that row is left."""
    import emitter as em
    cfg, ledger, items, spawner, tmp = env
    conn = em.connect(tmp / "emitter.db")
    e = em.Emitter(label="release", command=["true"], interval_s=60, owner="hammond", event="work",
                   from_verdict=gr.WAIT, to_verdict=gr.READY, baseline_emits=True)
    eps = [ep("release.published"), tag_push(), trigger_run(at=at(92), conclusion="failure")]
    checker, clock = FakeChecker(3), [ts(PUBLISHED) + 93 * 60]

    class OlderSink:
        def deliver(self, ev):
            raise ConnectionError("exited 75")

    class Sink:
        def deliver(self, ev):
            code, msg = gw.deliver(ev, cfg, ledger, items, spawner, clock[0], checker=checker)
            if code:
                raise ConnectionError(msg)

    def observe():
        adapter = gr.Adapter(cfg, gr.FixtureFacts(eps, [], None))
        return em.observe(conn, e, adapter.evaluate(adapter.discover(clock[0]), clock[0])["records"], clock[0])

    def pending():
        return conn.execute("SELECT count(*) FROM outbox WHERE delivered_at IS NULL").fetchone()[0]

    try:
        old = older_event(cfg)
        em.observe(conn, e, [{"item": ITEM, "verdict": gr.READY, "event_id": old["event_id"],
                              "evidence": old["evidence"]}], clock[0])
        assert em.deliver_pending(conn, OlderSink(), clock[0], "release") == (0, 1)
        clock[0] += 3600
        assert observe() == [] and em.deliver_pending(conn, Sink(), clock[0], "release") == (0, 1)  # still too early
        clock[0] = BACKSTOP + em.MAX_BACKOFF_S
        assert observe() == []  # the backstop request is ignored: its id is already in the outbox
        assert em.deliver_pending(conn, Sink(), clock[0], "release") == (1, 0)
        assert pending() == 0 and jobs(tmp) == (1, 1) and len(checker.calls) == 1
    finally:
        conn.close()
