"""Stale work producer: observations, conditional expiresAt facts and lapse hand-off."""
from __future__ import annotations

import argparse
import datetime as dt
import json

import pytest

import pr_lifecycle as pl
import stale_deadlines as sd

NOW = dt.datetime(2026, 12, 18, 12, 0, tzinfo=dt.UTC)
H1 = "a" * 40
CFG = pl.Config(repos=("intigraph/quipu",), verdict_logins=frozenset({"crew"}), item_prefixes=("demo",))
FJ = pl.Config(repos=("stiwi/infra",), forge="forgejo", forgejo_url="https://forge.example",
               trusted_logins=frozenset({"author"}), item_prefixes=("demo",))
ON = sd.Settings(enabled=True, consumer=("chaski-stale-work",), facts=("facts",), state="/unused")
REPO = {("github", "intigraph/quipu")}
PR7 = "http://aegis.gastown.local/ontology/forge-pr/github/intigraph/quipu/7"


def ago(**kw) -> str:
    return (NOW - dt.timedelta(**kw)).strftime("%Y-%m-%dT%H:%M:%SZ")


def pr(**kw):
    base = {"forge": "github", "repo": "intigraph/quipu", "number": 7, "draft": False, "author": "crew",
            "author_association": "OWNER", "author_is_bot": False, "head_ref": "wt/feature", "head": H1,
            "head_ref_oid": H1, "title": "fix(x): demo-ab1", "body": "", "labels": [], "labels_complete": True,
            "updated_at": ago(hours=50), "last_commit_at": ago(hours=60)}
    base.update(kw)
    return base


def branch(**kw):
    base = {"forge": "github", "repo": "intigraph/quipu", "name": "wt/old", "default": False,
            "open_pr": False, "last_commit_at": ago(days=8)}
    base.update(kw)
    return base


def observe(*prs, branches=(), cfg=CFG, settings=ON):
    return sd.observe(settings, [(cfg, p) for p in prs], [(cfg, b) for b in branches])


HOLD = [{"label": "hold", "added": True, "at": ago(hours=100)},
        {"label": "hold", "added": True, "at": ago(hours=73)}]


# ---------------------------------------------------------------- observations

CLEAR = sd.Holds(held={"prs": {}, "items": {}}, operator={"prs": {}, "items": {}})


def test_ready_pr_is_trusted_only_with_explicit_clearance():
    current, unknown = sd.observe(ON, [(CFG, pr())], [], CLEAR)
    row = current[PR7]
    assert unknown == set()
    assert row == {"kind": "pr", "subject": PR7, "forge": "github", "repo": "intigraph/quipu", "pr": 7,
                   "state": "open", "labels": [], "draft": False, "last_activity": ago(hours=50),
                   "held": False, "operator_hold": False, "trusted": True, "head": H1, "item": "demo-ab1"}
    assert current[PR7 + "/label/hold"]["applied"] is False


def test_clearance_is_omitted_without_a_snapshot_never_defaulted():
    row = observe(pr())[0][PR7]
    assert "held" not in row and "operator_hold" not in row and row["trusted"] is False and "head" not in row


@pytest.mark.parametrize("snapshot,held,operator", [
    (sd.Holds(held={"prs": {"intigraph/quipu#7": "lead"}, "items": {}}, operator={"prs": {}, "items": {}}),
     True, False),
    (sd.Holds(held={"prs": {}, "items": {"demo-ab1": "lead"}}, operator={"prs": {}, "items": {}}), True, False),
    (sd.Holds(held={"prs": {}, "items": {}}, operator={"prs": {"intigraph/quipu#7": "operator"}, "items": {}}),
     True, True),
])
def test_listed_holds_are_explicitly_held(snapshot, held, operator):
    row = sd.observe(ON, [(CFG, pr())], [], snapshot)[0][PR7]
    assert (row["held"], row["operator_hold"], row["trusted"]) == (held, operator, False)


@pytest.mark.parametrize("label", ["hold", "Parked", "decision:pending", " needs-stiwi ", "operator-hold"])
def test_veto_labels_hold_even_with_clearance(label):
    row = sd.observe(ON, [(CFG, pr(labels=[label]))], [], CLEAR)[0][PR7]
    assert row["held"] is True and row["trusted"] is False


def test_incomplete_labels_are_omitted_and_never_cleared():
    row = sd.observe(ON, [(CFG, pr(labels=["x"], labels_complete=False))], [], CLEAR)[0][PR7]
    assert "labels" not in row and "held" not in row and row["trusted"] is False


def test_hold_snapshot_must_be_fresh_complete_and_well_formed(tmp_path):
    path = tmp_path / "holds.json"
    good = {"complete": True, "observed_at": ago(minutes=1), "holds": {"prs": {}, "items": {}},
            "operator_holds": {"prs": {}, "items": {"demo-1": "operator"}}}
    path.write_text(json.dumps(good))
    assert sd.read_holds(path, NOW).operator["items"] == {"demo-1": "operator"}
    for bad in ({**good, "complete": False}, {**good, "observed_at": ago(minutes=6)},
                {**good, "observed_at": ago(minutes=-1)}, {k: v for k, v in good.items() if k != "operator_holds"},
                {**good, "holds": {"prs": {"x": ""}, "items": {}}}):
        path.write_text(json.dumps(bad))
        with pytest.raises(ValueError):
            sd.read_holds(path, NOW)


def test_draft_clock_shares_the_stale_draft_rule():
    draft = pr(draft=True, updated_at=ago(minutes=5), last_commit_at=ago(hours=49))
    row = observe(draft)[0][PR7]
    assert row["last_activity"] == ago(hours=49)  # comments and updates do not reset a draft
    assert pl.stale_draft(draft, NOW, author_ended=False, busy=False) is True


@pytest.mark.parametrize("value", [None, "yesterday", "2026-12-01T00:00:00"])
def test_unknown_timestamps_send_no_observation(value):
    current, unknown = observe(pr(draft=True, last_commit_at=value))
    assert PR7 not in current and PR7 in unknown
    current, unknown = observe(pr(updated_at=value, last_commit_at=value))
    assert PR7 not in current and PR7 in unknown
    current, unknown = observe(branches=[branch(last_commit_at=value)])
    assert current == {} and len(unknown) == 1


def test_held_pr_and_label_are_never_trusted_and_label_has_its_own_clock():
    current, _ = observe(pr(labels=["hold"], hold_events=HOLD, hold_events_complete=True, updated_at=ago(hours=1)))
    assert current[PR7]["trusted"] is False and "head" not in current[PR7]
    label = current[PR7 + "/label/hold"]
    assert label["subject"] != PR7
    assert (label["kind"], label["label"], label["applied"], label["labeled_at"], label["trusted"]) == (
        "label", "hold", True, ago(hours=73), False)
    assert current[PR7]["last_activity"] == ago(hours=1)  # ordinary updates do not move the label clock


def test_unreadable_hold_application_or_labels_is_unknown_and_untrusted():
    current, unknown = observe(pr(labels=["hold"], hold_events=HOLD, hold_events_complete=False))
    assert PR7 + "/label/hold" in unknown and current[PR7]["trusted"] is False
    current, unknown = observe(pr(labels_complete=False))
    assert {PR7 + "/label/hold", PR7 + "/label/blocked"} <= unknown and current[PR7]["trusted"] is False


def test_non_consumer_hold_label_still_blocks_recruitment():
    current, _ = observe(pr(labels=["desk"]), settings=sd.Settings(held_labels=frozenset({"desk"})))
    assert current[PR7]["trusted"] is False


def test_skipped_queued_and_bot_prs_are_out_of_scope():
    for row in (pr(author="dependabot[bot]"), pr(author="stranger", author_association="NONE"),
                pr(head_ref="release-please--main"), pr(merge_queue="QUEUED")):
        assert observe(row) == ({}, set())


def test_branch_observation_and_exclusions():
    current, _ = observe(branches=[branch()])
    (row,) = current.values()
    assert (row["kind"], row["deleted"], row["merged"], row["has_open_pr"], row["last_activity"]) == (
        "branch", False, False, False, ago(days=8))
    assert "wt/old" not in row["subject"] and row["trusted"] is False
    assert observe(branches=[branch(default=True)]) == ({}, set())
    assert observe(branches=[branch(protected=True)]) == ({}, set())
    assert observe(branches=[branch(open_pr=True)])[0].popitem()[1]["has_open_pr"] is True
    assert len(observe(branches=[branch(open_pr=None)])[1]) == 1


# ---------------------------------------------------------------- consumer contract

def test_observations_match_the_stale_work_consumer_contract():
    stale_work = pytest.importorskip("stale_work")
    cfg = {"hours": [24, 72, 168, 336], "leads": {"product": "lead-a"}, "escalation": "coordinator",
           "repositories": {"intigraph/quipu": "product"}, "recruit_enabled": True}
    held = pr(number=8, labels=["hold"], hold_events=HOLD, hold_events_complete=True)
    current, _ = sd.observe(ON, [(CFG, pr()), (CFG, held)], [(CFG, branch())], CLEAR)
    uncleared, _ = sd.observe(ON, [(CFG, pr())], [])
    for row in [*current.values(), uncleared[PR7]]:
        receipt, actions = stale_work.plan(cfg, {"type": "activity", "complete": True, "current": row}, NOW)
        assert receipt["subject"] == row["subject"] and actions == []
        if not receipt["expires_at"]:
            continue
        due = receipt["expires_at"]
        lapse = {"type": "entity.lapsed", "subject": row["subject"], "complete": True,
                 "payload": {"predicate": sd.EXPIRES_AT, "expires_at": due, "fact_tx": 5},
                 "current": {**row, "fact_tx": 5, "expires_at": due}}
        at = sd._stamp(due) + dt.timedelta(minutes=1)
        _, actions = stale_work.plan(cfg, lapse, at)
        recruited = [a for route, a in actions if route == "recruit"]
        # Only the explicitly cleared, trusted PR may become a candidate; held and labels never.
        assert bool(recruited) == (row is current[PR7])


# ---------------------------------------------------------------- fakes

class Facts:
    def __init__(self):
        self.facts, self.tx, self.writes, self.fail = {}, 10, [], False

    def read(self, subject):
        if self.fail:
            raise sd.Unknown("read failed")
        return self.facts.get(subject)

    def replace(self, subject, expires_at, if_fact_tx):
        current = self.facts.get(subject)
        if (current["fact_tx"] if current else None) != if_fact_tx:
            return False
        self.writes.append((subject, expires_at, if_fact_tx))
        if expires_at is None:
            self.facts.pop(subject, None)
        else:
            self.tx += 1
            self.facts[subject] = {"fact_tx": self.tx, "expires_at": expires_at}
        return True


class Consumer:
    """The docs/stale-work.md contract: first tier on activity, next tier on a current lapse."""

    def __init__(self, fail=False):
        self.calls, self.fail = [], fail

    def __call__(self, source):
        self.calls.append(source)
        if self.fail:
            raise sd.Unknown("consumer exited 1")
        row = source["current"]
        clock = row.get("labeled_at") or row.get("last_activity")
        active = (row.get("state", "open") == "open" and row.get("applied", True) is not False
                  and not row.get("deleted") and not row.get("has_open_pr"))
        if source["type"] == "activity":
            due = (sd._stamp(clock) + dt.timedelta(hours=24)) if active else None
            return {"subject": row["subject"], "predicate": sd.EXPIRES_AT,
                    "expires_at": sd._utc(due) if due else None}
        if not active or row["fact_tx"] != source["payload"]["fact_tx"]:
            return {"ignored": True}
        return {"subject": row["subject"], "predicate": sd.EXPIRES_AT, "if_fact_tx": row["fact_tx"],
                "expires_at": sd._utc(sd._stamp(clock) + dt.timedelta(hours=72))}


def state():
    return {"sent": {}, "pending": []}


def log_to(lines):
    return lines.append


def lapse_of(facts, subject):
    return {"type": "entity.lapsed", "subject": subject,
            "payload": {"predicate": sd.EXPIRES_AT, **facts.facts[subject]}}


def tick(facts, consumer, st, *prs, branches=(), complete=REPO, events=(), logs=None):
    current, unknown = observe(*prs, branches=branches)
    logs = [] if logs is None else logs
    sd.activity(ON, facts, consumer, current, unknown, complete, st, log_to(logs))
    return sd.lapses(ON, facts, consumer, current, unknown, complete, st, list(events), log_to(logs))


# ---------------------------------------------------------------- activity

def test_activity_publishes_once_and_only_when_the_clock_changes():
    facts, consumer, st = Facts(), Consumer(), state()
    tick(facts, consumer, st, pr())
    assert facts.facts[PR7]["expires_at"] == ago(hours=26)
    assert [w[0] for w in facts.writes] == [PR7]  # unapplied labels have no fact to retract
    calls = len(consumer.calls)
    tick(facts, consumer, st, pr(labels=["lane:ops"]))  # not a clock change
    assert len(consumer.calls) == calls and len(facts.writes) == 1
    tick(facts, consumer, st, pr(updated_at=ago(hours=1)))  # renewed
    assert facts.facts[PR7]["expires_at"] == sd._utc(NOW + dt.timedelta(hours=23))
    assert facts.writes[-1][2] == 11  # conditional on the fact read just before


def test_departed_pr_retracts_only_after_a_complete_read():
    facts, consumer, st = Facts(), Consumer(), state()
    tick(facts, consumer, st, pr())
    tick(facts, consumer, st, complete=set())  # incomplete read: UNKNOWN, keep the fact
    assert PR7 in facts.facts and PR7 in st["sent"]
    tick(facts, consumer, st)
    assert PR7 not in facts.facts and PR7 not in st["sent"]
    assert consumer.calls[-1]["current"]["state"] == "closed"


def test_label_removal_retracts_the_label_fact():
    facts, consumer, st = Facts(), Consumer(), state()
    held = pr(labels=["hold"], hold_events=HOLD, hold_events_complete=True)
    tick(facts, consumer, st, held)
    assert facts.facts[PR7 + "/label/hold"]["expires_at"] == ago(hours=49)
    tick(facts, consumer, st, pr())
    assert PR7 + "/label/hold" not in facts.facts


def test_unknown_consumer_or_fact_retries_next_tick():
    facts, st, logs = Facts(), state(), []
    tick(facts, Consumer(fail=True), st, pr(), logs=logs)
    assert facts.facts == {} and st["sent"] == {} and any("UNKNOWN" in line for line in logs)
    facts.fail = True
    tick(facts, Consumer(), st, pr())
    assert st["sent"] == {}
    facts.fail = False
    tick(facts, Consumer(), st, pr())
    assert PR7 in facts.facts


def test_concurrent_fact_change_refuses_replacement():
    facts, consumer, st = Facts(), Consumer(), state()
    original = facts.replace
    facts.replace = lambda s, e, t: original(s, e, 999)  # someone else wrote between read and replace
    logs = []
    tick(facts, consumer, st, pr(), logs=logs)
    assert PR7 not in st["sent"] and "fact changed" in logs[0]


# ---------------------------------------------------------------- lapses

def test_stale_lapse_passes_fresh_fact_and_applies_the_conditional_receipt():
    facts, consumer, st = Facts(), Consumer(), state()
    tick(facts, consumer, st, pr())
    event = lapse_of(facts, PR7)
    event["payload"] = {**event["payload"], "note": "from quipu"}
    assert tick(facts, consumer, st, pr(), events=[event]) == 1
    source = consumer.calls[-1]
    assert source["type"] == "entity.lapsed" and source["payload"]["note"] == "from quipu"
    assert source["current"]["fact_tx"] == 11 and source["current"]["expires_at"] == ago(hours=26)
    assert facts.writes[-1] == (PR7, ago(hours=-22), 11)
    assert st["pending"] == []


def test_lapse_fields_come_from_a_fresh_read_not_the_event():
    facts, consumer, st = Facts(), Consumer(), state()
    tick(facts, consumer, st, pr())
    stale = {"type": "entity.lapsed", "subject": PR7,
             "payload": {"predicate": sd.EXPIRES_AT, "fact_tx": 3, "expires_at": ago(days=9)}}
    assert tick(facts, consumer, st, pr(), events=[stale]) == 1
    assert consumer.calls[-1]["current"]["fact_tx"] == 11  # the current fact, ignored by the consumer
    assert len(facts.writes) == 1


def test_renewed_pr_lapse_is_ignored_and_acknowledged():
    facts, consumer, st = Facts(), Consumer(), state()
    tick(facts, consumer, st, pr())
    event = lapse_of(facts, PR7)
    assert tick(facts, consumer, st, pr(updated_at=ago(hours=1)), events=[event]) == 1
    assert facts.facts[PR7]["expires_at"] == sd._utc(NOW + dt.timedelta(hours=23))
    assert st["pending"] == []


def test_duplicate_push_applies_once():
    facts, consumer, st = Facts(), Consumer(), state()
    tick(facts, consumer, st, pr())
    event = lapse_of(facts, PR7)
    tick(facts, consumer, st, pr(), events=[event, event])
    assert [w for w in facts.writes if w[2] == 11] == [(PR7, ago(hours=-22), 11)]


def test_unknown_lapses_stay_pending_and_retry():
    facts, st = Facts(), state()
    tick(facts, Consumer(), st, pr())
    event = lapse_of(facts, PR7)
    tick(facts, Consumer(fail=True), st, pr(), events=[event])
    assert st["pending"] == [event]
    tick(facts, Consumer(), st, complete=set())  # state UNKNOWN this tick
    assert st["pending"] == [event]
    assert tick(facts, Consumer(), st, pr()) == 1 and st["pending"] == []


def test_lapse_for_a_closed_pr_is_ignored_and_foreign_subjects_dropped():
    facts, consumer, st = Facts(), Consumer(), state()
    tick(facts, consumer, st, pr())
    event = lapse_of(facts, PR7)
    foreign = {"type": "entity.lapsed", "subject": "https://example.org/x",
               "payload": {"predicate": sd.EXPIRES_AT, "fact_tx": 1}}
    assert tick(facts, consumer, st, events=[event, foreign]) == 1  # retracted by activity first
    assert st["pending"] == []


def test_held_label_lapse_goes_to_the_consumer_untrusted():
    facts, consumer, st = Facts(), Consumer(), state()
    held = pr(labels=["hold"], hold_events=HOLD, hold_events_complete=True)
    tick(facts, consumer, st, held)
    subject = PR7 + "/label/hold"
    tick(facts, consumer, st, held, events=[lapse_of(facts, subject)])
    assert consumer.calls[-1]["current"]["trusted"] is False
    assert consumer.calls[-1]["current"]["labeled_at"] == ago(hours=73)


# ---------------------------------------------------------------- run, settings and readers

def args(**kw):
    return argparse.Namespace(**{"plan": False, **kw})


def test_default_off_sends_and_writes_nothing(tmp_path):
    facts, consumer = Facts(), Consumer()
    assert sd.run(sd.Settings(), [(CFG, pr())], [], REPO, [], args(), facts=facts, consume=consumer) == 0
    assert consumer.calls == [] and facts.writes == []


def test_run_persists_state_atomically(tmp_path):
    path = tmp_path / "state.json"
    settings = sd.Settings(enabled=True, consumer=("x",), facts=("y",), state=str(path))
    facts = Facts()
    sd.run(settings, [(CFG, pr())], [], REPO, [], args(), facts=facts, consume=Consumer())
    doc = json.loads(path.read_text())
    assert PR7 in doc["sent"] and doc["pending"] == []
    path.write_text("{broken")
    with pytest.raises(sd.Unknown):
        sd.run(settings, [(CFG, pr())], [], REPO, [], args(), facts=facts, consume=Consumer())


def test_settings_default_off_and_validate(tmp_path):
    path = tmp_path / "s.yaml"
    path.write_text("{}")
    assert sd.load_settings(path).enabled is False
    for text in ("enabled: yes-please", "enabled: true", "surprise: 1", "ns: not-an-iri",
                 "consumer: chaski-stale-work", "state: relative.json"):
        path.write_text(text)
        with pytest.raises(pl.ConfigError):
            sd.load_settings(path)
    path.write_text("enabled: true\nconsumer: [chaski-stale-work]\nfacts: [facts]\nstate: /var/s.json\n")
    assert sd.load_settings(path).enabled is True


def test_command_ports_treat_failures_as_unknown(tmp_path):
    script = tmp_path / "port.py"
    script.write_text("import json, sys\nreq = json.load(sys.stdin)\nop = req.get('op')\n"
                      "print(json.dumps({'fact_tx': 4, 'expires_at': '2026-12-18T00:00:00Z'} if op == 'read'"
                      " else {'applied': True} if op == 'replace' else {'subject': req['current']['subject'],"
                      " 'predicate': '%s', 'expires_at': None}))\n" % sd.EXPIRES_AT)
    facts = sd.CommandFacts([pl.sys.executable, str(script)], 10)
    assert facts.read("urn:s") == {"fact_tx": 4, "expires_at": "2026-12-18T00:00:00Z"}
    assert facts.replace("urn:s", None, 4) is True
    consume = sd.CommandConsumer([pl.sys.executable, str(script)], 10)
    assert consume({"current": {"subject": "urn:s"}})["expires_at"] is None
    with pytest.raises(sd.Unknown):
        sd.CommandConsumer([pl.sys.executable, "-c", "raise SystemExit(1)"], 10)({})
    with pytest.raises(sd.Unknown):
        sd.CommandFacts([pl.sys.executable, "-c", "print('[]')"], 10).read("urn:s")


def test_github_read_normalizes_prs_branches_and_completeness(monkeypatch):
    node = {"pullRequests": {"pageInfo": {"hasNextPage": False}, "nodes": [{
        "number": 7, "isDraft": False, "updatedAt": ago(hours=50), "isCrossRepository": False,
        "headRefOid": H1, "headRefName": "wt/a", "title": "t", "body": "", "authorAssociation": "OWNER",
        "isInMergeQueue": False, "mergeQueueEntry": None, "author": {"login": "crew", "__typename": "User"},
        "labels": {"nodes": [{"name": "hold"}], "pageInfo": {"hasNextPage": False}},
        "commits": {"nodes": [{"commit": {"oid": H1, "committedDate": ago(hours=60)}}]},
        "timelineItems": {"pageInfo": {"hasPreviousPage": False},
                          "nodes": [{"createdAt": ago(hours=80), "label": {"name": "hold"}}]}}]},
        "defaultBranchRef": {"name": "main"},
        "refs": {"pageInfo": {"hasNextPage": False}, "nodes": [
            {"name": "main", "target": {"committedDate": ago(days=30)}, "associatedPullRequests": {"totalCount": 0}},
            {"name": "wt/a", "target": {"committedDate": ago(hours=60)}, "associatedPullRequests": {"totalCount": 1}},
            {"name": "wt/old", "target": {"committedDate": ago(days=8)}, "associatedPullRequests": {"totalCount": 0}}]}}
    queries = []
    monkeypatch.setattr(pl, "_graphql", lambda cfg, q: queries.append(q) or {"r0": node})
    prs, branches, complete = sd.github_read(CFG, ON)
    assert len(queries) == 1 and "direction: ASC" in queries[0]
    assert complete == REPO
    current, unknown = sd.observe(ON, [(CFG, p) for p in prs], [(CFG, b) for b in branches])
    assert unknown == set()
    assert current[PR7 + "/label/hold"]["labeled_at"] == ago(hours=80)
    assert sorted(r["kind"] for r in current.values()) == ["branch", "branch", "label", "label", "pr"]


def test_forgejo_read_uses_timeline_label_additions():
    pages = {
        "repos/stiwi/infra/pulls?state=open": [{"number": 3, "draft": False, "updated_at": ago(hours=1),
                                                 "head": {"sha": H1, "ref": "wt/b",
                                                          "repo": {"full_name": "stiwi/infra"}},
                                                 "title": "t", "body": "", "user": {"login": "author"},
                                                 "labels": [{"name": "hold"}]}],
        "repos/stiwi/infra/issues/3/timeline": [
            {"type": "label", "body": "1", "label": {"name": "hold"}, "created_at": ago(hours=90)},
            {"type": "label", "body": "", "label": {"name": "hold"}, "created_at": ago(hours=85)},
            {"type": "label", "body": "1", "label": {"name": "hold"}, "created_at": ago(hours=74)},
            {"type": "comment", "body": "hi", "created_at": ago(hours=1)}],
        "repos/stiwi/infra/branches": [
            {"name": "main", "commit": {"timestamp": ago(days=40)}, "protected": True},
            {"name": "wt/b", "commit": {"timestamp": ago(days=9)}},
            {"name": "wt/gone", "commit": {"timestamp": ago(days=9)}}],
    }

    def get(cfg, path):
        if path == "repos/stiwi/infra":
            return {"default_branch": "main"}
        for name, rows in pages.items():
            if path.startswith(name + ("&" if "?" in name else "?")):
                return rows if path.endswith("&page=1") else []
        raise AssertionError(f"unexpected read {path}")

    prs, branches, complete = sd.forgejo_read(FJ, ON, get)
    assert complete == {("forgejo", "stiwi/infra")}
    current, _ = sd.observe(ON, [(FJ, p) for p in prs], [(FJ, b) for b in branches])
    base = "http://aegis.gastown.local/ontology/forge-pr/forgejo/stiwi/infra/3"
    assert current[base + "/label/hold"]["labeled_at"] == ago(hours=74)
    assert current[base]["trusted"] is False
    gone = sd.subject_iri(ON, "forgejo", "stiwi/infra", branch="wt/gone")
    assert current[gone]["has_open_pr"] is False
    assert current[sd.subject_iri(ON, "forgejo", "stiwi/infra", branch="wt/b")]["has_open_pr"] is True


def test_cli_fixture_plan(tmp_path, capsys):
    settings = tmp_path / "s.yaml"
    settings.write_text("enabled: false\n")
    config = tmp_path / "c.yaml"
    config.write_text("repos: [intigraph/quipu]\nverdict_logins: [crew]\n")
    fixture = tmp_path / "f.json"
    fixture.write_text(json.dumps({"prs": [pr()], "branches": [branch()], "complete": ["intigraph/quipu"]}))
    assert sd.main(["--settings", str(settings), "--config", str(config), "--fixture", str(fixture),
                    "--plan"]) == 0
    assert len(capsys.readouterr().out.splitlines()) == 4  # pr, two label subjects, branch
    assert sd.main(["--settings", str(settings), "--config", str(config), "--fixture", str(fixture)]) == 0
    assert capsys.readouterr().out == ""
