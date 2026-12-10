"""Map one authenticated Forgejo completion delivery to the existing triage record.

Arming: library/event-input only. No listener, polling, graph write or spawn.
The upstream receiver must authenticate the raw delivery before invoking this
command. Source configuration does not establish that such a receiver is live.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
from urllib.parse import urlsplit

import github_routes as gr
from chaski_version import add_version_argument

MAX_BYTES = 64 * 1024


def records(cfg: gr.Config, delivery: dict, *, origin: str, repos: tuple[str, ...]) -> list[dict]:
    """Forgejo 15 ActionPayload: action plus run (not GitHub workflow_run).

    Forgejo's action=failure also covers cancelled/skipped runs. Judge the
    run's actual status, never the coarse action name. A timeout represented
    by status=failure stays failure; do not invent a distinct timeout fact.
    """
    parsed_origin = urlsplit(origin)
    if (parsed_origin.scheme not in {"http", "https"} or not parsed_origin.netloc
            or parsed_origin.username or parsed_origin.password or parsed_origin.path not in {"", "/"}
            or parsed_origin.query or parsed_origin.fragment):
        raise ValueError("Forgejo origin must be a credential-free HTTP(S) origin")
    if not repos or any(not isinstance(repo, str) or not gr.REPO.fullmatch(repo) for repo in repos):
        raise ValueError("explicit Forgejo repository membership is required")
    if not isinstance(delivery, dict) or set(delivery) != {"event", "payload"}:
        raise ValueError("delivery needs event and payload")
    if delivery["event"] != "action_run_failure":
        return []
    payload = delivery["payload"]
    if not isinstance(payload, dict) or not isinstance(payload.get("run"), dict):
        raise ValueError("completion has no run")
    run = payload["run"]
    # Forgejo 15 uses failure for all unsuccessful action completions. Only
    # actual failed runs qualify. Also accept an explicit timeout conclusion
    # from an authenticated normalizer, without inferring it from a duration.
    conclusion = {"failure": "failure", "timed_out": "timed_out"}.get(run.get("status"))
    if conclusion is None:
        return []
    if payload.get("action") != "failure":
        raise ValueError("failure event contradicts action")
    repository = run.get("repository")
    if not isinstance(repository, dict):
        raise ValueError("completion has no repository")
    repo = repository.get("full_name")
    if repo not in repos or repo not in cfg.repos:
        return []
    rules = cfg.repos[repo]
    if repository.get("default_branch") != rules.default_branch:
        raise ValueError("default branch differs from reviewed rules")
    if run.get("prettyref") not in {rules.default_branch, f"refs/heads/{rules.default_branch}"}:
        return []
    if run.get("event") != "push" or run.get("is_fork_pull_request") is not False:
        return []
    sha, workflow, completed = run.get("commit_sha"), run.get("workflow_id"), run.get("stopped")
    if not isinstance(sha, str) or not gr.SHA.fullmatch(sha):
        raise ValueError("completion needs an exact commit")
    if not isinstance(workflow, str) or not workflow or len(workflow) > 256:
        raise ValueError("completion needs its workflow identifier")
    if not isinstance(completed, str) or gr.epoch(completed) is None:
        raise ValueError("completion needs a timezone-bearing completion time")
    if type(run.get("id")) is not int or run["id"] <= 0:
        raise ValueError("completion needs a positive run identity")
    index = run.get("index_in_repo")
    if type(index) is not int or index <= 0:
        raise ValueError("completion needs a positive repository run index")
    url = run.get("html_url")
    expected = origin.rstrip("/") + f"/{repo}/actions/runs/{index}"
    if url != expected:
        raise ValueError("run URL does not bind configured origin, repository and run")
    failed = {"name": workflow, "type": "ForgejoWorkflowRun", "conclusion": conclusion,
              "at": completed, "url": url, "attempt": None, "run_id": run["id"]}
    decision = gr.triage_decision(rules, sha, [failed], forge="forgejo")
    return [] if decision is None else [gr.record_for(cfg, decision)]


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    add_version_argument(parser, "chaski-forgejo-main-red")
    parser.add_argument("--config", required=True, help="the shared github_routes required_checks rules")
    parser.add_argument("--origin", required=True)
    parser.add_argument("--repo", action="append", required=True, help="explicit Forgejo stack member")
    parser.add_argument("--input", default="-", help="one authenticated delivery JSON, stdin by default")
    args = parser.parse_args(argv)
    try:
        cfg = gr.load_config(args.config)
        if args.input == "-":
            raw = sys.stdin.buffer.read(MAX_BYTES + 1)
        else:
            with Path(args.input).open("rb") as stream:
                raw = stream.read(MAX_BYTES + 1)
        if len(raw) > MAX_BYTES:
            raise ValueError("delivery exceeds input bound")
        out = records(cfg, json.loads(raw), origin=args.origin, repos=tuple(args.repo))
    except (ValueError, OSError, TypeError, KeyError):
        print("Forgejo completion UNKNOWN: invalid rules or delivery", file=sys.stderr)
        return 2
    print(json.dumps(out, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
