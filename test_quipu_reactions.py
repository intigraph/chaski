"""Quipu-held Reactions: digest pin, default off, damping, start, recruit."""
import subprocess

import pytest

import quipu_reactions as qr

GRAPH = "urn:graph:reactions"
R = "urn:x:reaction-review"
PR = "https://example.test/pr/7"
HEAD = "a" * 40
WF_DIGEST = "b" * 64
FIELDS = {"label": "review", "triggerKind": "event", "condition": "SELECT ?focus ?focusVersion WHERE {}",
          "eventTypes": "github", "schedule": "", "owner": "operator",
          "workflow": "st-ephemeral-review-v1", "workflowVersion": "2",
          "workflowDigest": WF_DIGEST, "job": "review"}


def rows_for(fields=FIELDS, enabled=None, shadow=None, extra=()):
    rows = [{"r": R, "k": k, "v": v} for k, v in fields.items() if v]
    if enabled is not None:
        rows.append({"r": R, "k": "enabled", "v": enabled})
    if shadow is not None:
        rows.append({"r": R, "k": "shadow", "v": shadow})
    return rows + list(extra)


def pin():
    return {"review": qr.reaction_digest(FIELDS)}


def load(rows, pins=None):
    return qr.load_reactions(lambda q: rows, GRAPH, pin() if pins is None else pins)


def test_default_off_without_enabled_fact():
    [r] = load(rows_for())
    assert r.mode == "off" and "default off" in r.reason


def test_enabled_and_pinned_is_active():
    [r] = load(rows_for(enabled="true"))
    assert r.mode == "active" and r.digest == pin()["review"]


def test_unpinned_reaction_stays_off_even_when_enabled():
    [r] = load(rows_for(enabled="true"), pins={})
    assert r.mode == "off"


def test_changed_fields_are_refused_against_the_pin():
    changed = {**FIELDS, "condition": "SELECT ?focus WHERE { ?focus ?p ?o }"}
    [r] = load(rows_for(changed, enabled="true"))
    assert r.mode == "refused" and "pinned digest" in r.reason


def test_ambiguous_enabled_stays_off():
    [r] = load(rows_for(enabled="true", extra=[{"r": R, "k": "enabled", "v": "false"}]))
    assert r.mode == "off"


def test_ambiguous_digest_field_is_refused():
    [r] = load(rows_for(enabled="true", extra=[{"r": R, "k": "condition", "v": "SELECT ?focus {}"}]))
    assert r.mode == "refused"


def test_shadow_when_disabled():
    [r] = load(rows_for(enabled="false", shadow="true"))
    assert r.mode == "shadow"


def test_unpinned_workflow_is_refused():
    fields = {**FIELDS, "workflowDigest": ""}
    [r] = load(rows_for(fields, enabled="true"), pins={"review": qr.reaction_digest(fields)})
    assert r.mode == "refused" and "workflow" in r.reason


def test_failed_or_truncated_read_is_unknown():
    def boom(q):
        raise TimeoutError
    with pytest.raises(qr.Unknown):
        qr.load_reactions(boom, GRAPH, {})
    with pytest.raises(qr.Unknown):
        qr.load_reactions(lambda q: [{"r": R, "k": "label", "v": "x"}] * 2001, GRAPH, {})


def test_load_query_is_scoped_to_the_named_graph():
    seen = []
    qr.load_reactions(lambda q: seen.append(q) or [], GRAPH, {})
    assert f"GRAPH <{GRAPH}>" in seen[0]


def test_damper_depth_dedupe_and_cooldown(tmp_path):
    d = qr.Damper(tmp_path / "s.db")
    assert not d.decide(R, PR, HEAD, 4, 0).admit
    assert d.decide(R, PR, HEAD, 3, 0).admit
    assert not d.decide(R, PR, HEAD, None, 0).admit
    d.record(R, PR, HEAD, 1000)
    assert "duplicate" in d.decide(R, PR, HEAD, 1, 5000).reason
    assert "cooldown" in d.decide(R, PR, "c" * 40, 1, 1000 + 599).reason
    assert d.decide(R, PR, "c" * 40, 1, 1000 + 600).admit
    # State survives a restart.
    assert "duplicate" in qr.Damper(tmp_path / "s.db").decide(R, PR, HEAD, 1, 9999).reason


def test_causal_depth():
    assert qr.causal_depth(lambda q: [{}], PR) == 1
    assert qr.causal_depth(lambda q: [{"depth": "2"}], PR) == 3
    assert qr.causal_depth(lambda q: [{"depth": '"3"^^<http://www.w3.org/2001/XMLSchema#integer>'}], PR) == 4

    def boom(q):
        raise TimeoutError
    assert qr.causal_depth(boom, PR) is None


class Fake:
    def __init__(self, depth=None, shuttle_rc=0, st_rc=0, shuttle_out=""):
        self.depth, self.shuttle_rc, self.st_rc, self.shuttle_out = depth, shuttle_rc, st_rc, shuttle_out
        self.writes, self.calls = [], []

    def query(self, q):
        if "MAX(?d)" in q:
            return [{"depth": self.depth}] if self.depth is not None else [{}]
        return [{"focus": PR, "focusVersion": HEAD}]

    def write(self, turtle, snapshot):
        self.writes.append((snapshot, turtle))

    def run(self, argv, **kw):
        self.calls.append(argv)
        rc = self.shuttle_rc if argv[0] == "shuttle" else self.st_rc
        out = self.shuttle_out if argv[0] == "shuttle" else ""
        return subprocess.CompletedProcess(argv, rc, out, "")


def pipeline(fake, tmp_path):
    return qr.Pipeline(fake.query, fake.write, qr.Damper(tmp_path / "d.db"), "urn:x:",
                       run=fake.run)


def active():
    [r] = load(rows_for(enabled="true"))
    return r


def test_firing_starts_the_pinned_run_then_recruits(tmp_path):
    fake = Fake()
    [res] = pipeline(fake, tmp_path).tick([active()], now=100)
    assert res["outcome"] == "recruited"
    run_id = qr.run_id_for(R, PR, HEAD)
    run_iri = "urn:shuttle:run:" + run_id
    assert fake.calls == [
        ["shuttle", "start", "--agent", "chaski", "--version", "2", "--digest", WF_DIGEST,
         "--with", f"focus={PR}", "st-ephemeral-review-v1", run_id],
        ["st", "agent", "spawn", "--ephemeral", "--job", "review", "--workflow-run", run_iri],
    ]
    firing, link = fake.writes
    assert "ReactionFiring" in firing[1] and f'"{HEAD}"' in firing[1] and "causalDepth> 1" in firing[1]
    assert link[1].startswith(f"<{run_iri}> <{qr.CORE}firedBy> <urn:x:firing-")
    # Same head again: deduped and the refusal is a fact.
    [again] = pipeline(fake, tmp_path).tick([active()], now=200)
    assert again["outcome"] == "refused" and "duplicate" in again["reason"]
    assert "ReactionRefusal" in fake.writes[-1][1] and len(fake.calls) == 2


def test_depth_over_budget_is_refused_as_a_fact(tmp_path):
    fake = Fake(depth=3)
    [res] = pipeline(fake, tmp_path).tick([active()], now=100)
    assert res["outcome"] == "refused" and res["depth"] == 4 and fake.calls == []
    assert "exceeds 3" in fake.writes[-1][1]


def test_shadow_writes_would_recruit_only(tmp_path):
    [r] = load(rows_for(enabled="false", shadow="true"))
    fake = Fake()
    [res] = pipeline(fake, tmp_path).tick([r], now=100)
    assert res["outcome"] == "would-recruit" and fake.calls == []
    assert "wouldRecruit" in fake.writes[0][1]


def test_off_reactions_do_not_evaluate(tmp_path):
    [r] = load(rows_for())
    fake = Fake()
    assert pipeline(fake, tmp_path).tick([r]) == [] and fake.writes == []


def test_failed_start_is_retried_next_tick(tmp_path):
    fake = Fake(shuttle_rc=1)
    p = pipeline(fake, tmp_path)
    [res] = p.tick([active()], now=100)
    assert res["outcome"] == "start-failed" and len(fake.calls) == 1
    fake.shuttle_rc = 0
    [res] = p.tick([active()], now=101)
    assert res["outcome"] == "recruited"


def test_existing_run_resumes(tmp_path):
    run_id = qr.run_id_for(R, PR, HEAD)
    fake = Fake(shuttle_rc=2, shuttle_out=f"shuttle: run '{run_id}' already exists")
    [res] = pipeline(fake, tmp_path).tick([active()], now=100)
    assert res["outcome"] == "recruited"


def test_st_refusal_leaves_the_run_waiting_and_records_a_fact(tmp_path):
    fake = Fake(st_rc=1)
    [res] = pipeline(fake, tmp_path).tick([active()], now=100)
    assert res["outcome"] == "recruit-refused"
    assert "ReactionRefusal" in fake.writes[-1][1] and "st exited 1" in fake.writes[-1][1]


def test_condition_failure_is_unknown(tmp_path):
    def boom(q):
        raise TimeoutError
    p = qr.Pipeline(boom, lambda *a: None, qr.Damper(tmp_path / "d.db"), "urn:x:")
    assert p.tick([active()]) == [{"reaction": "review", "outcome": "unknown"}]
