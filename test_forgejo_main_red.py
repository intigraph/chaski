"""Forgejo ActionPayload contract fixtures; no webhook authentication is simulated."""
import copy
import json

import pytest

import forgejo_main_red as fj
import github_routes as gr
import github_work as gw
from test_github_work import cfg_doc, lines

REPO = "owner/infra"
ORIGIN = "https://forge.example"
SHA = "a" * 40
STOPPED = "2026-12-01T12:00:00Z"


def completion():
    # Native Forgejo 15 ActionPayload / ActionRun field names. This is a
    # structural fixture, not a recorded authenticated production delivery.
    return {"event": "action_run_failure", "payload": {"action": "failure", "prior_status": "running",
            "run": {"id": 123, "index_in_repo": 42, "repository": {
                "full_name": REPO, "default_branch": "main"}, "workflow_id": "ci.yml",
                "prettyref": "main", "commit_sha": SHA, "event": "push", "status": "failure",
                "is_fork_pull_request": False, "stopped": STOPPED,
                "html_url": f"{ORIGIN}/{REPO}/actions/runs/42"}}}


def config(tmp_path, **rules):
    return gr.parse_config(cfg_doc(tmp_path, repos={REPO: {
        "required_checks": ["ci.yml", "lint.yml"], **rules}}))


def records(cfg, delivery=None, **kwargs):
    return fj.records(cfg, completion() if delivery is None else delivery,
                      origin=ORIGIN, repos=(REPO,), **kwargs)


def test_native_completion_uses_shared_github_main_red_contract(tmp_path):
    cfg = config(tmp_path)
    rec, = records(cfg)
    request = json.loads(rec["evidence"])
    assert request["forge"] == "forgejo" and request["kind"] == "triage"
    assert request["repo"] == REPO and request["revision"] == SHA
    assert request["facts"]["branch"] == "main"
    assert request["facts"]["failed"] == [{"name": "ci.yml", "type": "ForgejoWorkflowRun",
        "conclusion": "failure", "at": STOPPED, "url": f"{ORIGIN}/{REPO}/actions/runs/42",
        "attempt": None, "run_id": 123}]
    github = gr.triage_decision(cfg.repos[REPO], SHA, [{**request["facts"]["failed"][0],
                                                      "type": "GitHubWorkflowRun"}])
    gh_record = gr.record_for(cfg, github)
    assert set(json.loads(gh_record["evidence"])) | {"forge"} == set(request)
    assert gh_record["event_id"] != rec["event_id"]


@pytest.mark.parametrize("field,value", [
    ("prettyref", "feature"), ("prettyref", "refs/tags/main"), ("workflow_id", "optional.yml"),
    ("status", "success"), ("status", "running"), ("status", "waiting"), ("status", "cancelled"),
    ("status", "skipped"), ("event", "pull_request"), ("is_fork_pull_request", True)])
def test_nonqualifying_completion_emits_nothing(tmp_path, field, value):
    delivery = completion()
    delivery["payload"]["run"][field] = value
    assert records(config(tmp_path), delivery) == []


def test_disabled_empty_rules_and_foreign_repository_emit_nothing(tmp_path):
    assert records(config(tmp_path, required_checks=[])) == []
    assert records(config(tmp_path, triage={"enabled": False})) == []
    assert records(config(tmp_path, enabled_kinds=["review"])) == []
    delivery = completion()
    delivery["payload"]["run"]["repository"]["full_name"] = "foreign/infra"
    assert records(config(tmp_path), delivery) == []


@pytest.mark.parametrize("field,value", [
    ("commit_sha", "main"), ("commit_sha", None), ("stopped", "unknown"),
    ("stopped", "2026-12-01T12:00:00"), ("id", True), ("index_in_repo", 0),
    ("html_url", f"{ORIGIN}/other/repo/actions/runs/42"),
    ("html_url", "https://evil.example/owner/infra/actions/runs/42")])
def test_incomplete_or_cross_origin_completion_is_unknown(tmp_path, field, value):
    delivery = completion()
    delivery["payload"]["run"][field] = value
    with pytest.raises(ValueError):
        records(config(tmp_path), delivery)


def test_default_branch_metadata_must_match_reviewed_rules(tmp_path):
    delivery = completion()
    delivery["payload"]["run"]["repository"]["default_branch"] = "other"
    with pytest.raises(ValueError, match="default branch"):
        records(config(tmp_path), delivery)


def test_explicit_timeout_and_branch_prefix(tmp_path):
    delivery = completion()
    delivery["payload"]["run"].update(status="timed_out", prettyref="refs/heads/main")
    rec, = records(config(tmp_path), delivery)
    assert json.loads(rec["evidence"])["facts"]["failed"][0]["conclusion"] == "timed_out"


def test_replays_and_second_workflow_produce_one_pinned_task(tmp_path, monkeypatch):
    cfg = config(tmp_path, triage={"forgejo_url": ORIGIN})
    reads = []

    def read(reader, path):
        assert reader.forgejo_url == ORIGIN
        reads.append(path)
        if "/git/commits/" in path:
            return {"sha": SHA, "parents": [{"sha": "b" * 40}]}
        if "/branches/" in path:
            return {"name": "main", "commit": {"id": SHA}}
        return {"number": 19, "merged": True, "merge_commit_sha": SHA, "state": "closed",
                "title": "Release", "merged_at": "2026-12-01T11:59:00Z",
                "base": {"ref": "main", "repo": {"full_name": REPO}}}

    monkeypatch.setattr(gw.pl, "_forgejo_get", read)
    ledger = gw.Ledger(cfg.ledger)
    items, spawner = gw.make_ports(cfg)
    second = completion()
    second["payload"]["run"].update(workflow_id="lint.yml", id=124)
    try:
        for delivery in (completion(), completion(), second):
            rec, = records(cfg, delivery)
            assert gw.deliver(rec, cfg, ledger, items, spawner, gr.epoch(STOPPED) + 60)[0] == 0
        assert len(lines(tmp_path / "items.jsonl")) == 1
        calls = lines(tmp_path / "spawns.jsonl")
        assert len(calls) == 1 and calls[0]["argv"][-2:] == ["--head", SHA]
        req = lines(tmp_path / "items.jsonl")[0]["request"]
        assert reads == [f"repos/{REPO}/commits/{SHA}/pull", f"repos/{REPO}/git/commits/{SHA}",
                         f"repos/{REPO}/branches/main"]
        assert req["facts"]["merge"]["first_parent"] == "b" * 40
        assert req["facts"]["merge"]["url"] == f"{ORIGIN}/{REPO}/pulls/19"
        assert "Never automatically revert a revert" in gw.item_body(req)
        assert "Forgejo routing rules" in gw.item_body(req)
        assert "forgejo routing" in gw.item_title(req)
        tampered = copy.deepcopy(rec)
        request = json.loads(tampered["evidence"])
        request["forge"] = "github"
        tampered["evidence"] = json.dumps(request)
        with pytest.raises(gw.RequestError, match="forge discriminator"):
            gw.parse_request(tampered, cfg)
    finally:
        ledger.close()


def test_cli_is_bounded_offline_event_input(tmp_path, capsys):
    import yaml
    cfg = cfg_doc(tmp_path, repos={REPO: {"required_checks": ["ci.yml"]}})
    rules, payload = tmp_path / "rules.yaml", tmp_path / "delivery.json"
    rules.write_text(yaml.safe_dump(cfg))
    payload.write_text(json.dumps(completion()))
    argv = ["--config", str(rules), "--origin", ORIGIN, "--repo", REPO, "--input", str(payload)]
    assert fj.main(argv) == 0
    assert len(json.loads(capsys.readouterr().out)) == 1
    payload.write_text(" " * (fj.MAX_BYTES + 1))
    assert fj.main(argv) == 2
    result = capsys.readouterr()
    assert result.out == "" and "UNKNOWN" in result.err


def test_triage_requires_configured_forge_run_and_spawn_route(tmp_path):
    cfg = config(tmp_path, triage={"forgejo_url": ORIGIN})
    event, = records(cfg)
    with pytest.raises(gw.RequestError, match="forge differs"):
        gw.parse_request(event, config(tmp_path))
    with pytest.raises(gw.RequestError, match="disabled"):
        gw.parse_request(event, config(tmp_path, triage={"enabled": False, "forgejo_url": ORIGIN}))
    req = json.loads(event["evidence"])
    with pytest.raises(gw.RequestError, match="ephemeral task"):
        gw.parse_request({**event, "evidence": json.dumps({**req, "route": "administrator"})}, cfg)
    req["facts"]["failed"][0]["url"] = f"{ORIGIN}/other/repo/actions/runs/42"
    with pytest.raises(gw.RequestError, match="run URL"):
        gw.parse_request({**event, "evidence": json.dumps(req)}, cfg)


def test_forgejo_unknown_merge_read_is_retryable(tmp_path, monkeypatch):
    cfg = config(tmp_path, triage={"forgejo_url": ORIGIN})

    def unavailable(reader, path):
        raise RuntimeError("unavailable")

    monkeypatch.setattr(gw.pl, "_forgejo_get", unavailable)
    event, = records(cfg)
    ledger = gw.Ledger(cfg.ledger)
    try:
        code, _ = gw.deliver(event, cfg, ledger, *gw.make_ports(cfg), gr.epoch(STOPPED) + 60)
        assert code == gw.EX_TEMPFAIL
        assert ledger.get(event["event_id"])["state"] == "retry"
        assert not lines(tmp_path / "items.jsonl")
        assert not lines(tmp_path / "spawns.jsonl")
    finally:
        ledger.close()
