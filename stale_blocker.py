"""Emit one task per stale work blocker, regardless of dependent count."""
import argparse
import datetime as dt
import hashlib
import json
import subprocess
import sys

import yaml

from adapter_stderr import stderr_diagnostic
from chaski_version import add_version_argument
from pr_lifecycle import REPO_RE, complete_tracker_page, successful_read_span
from ready_work import EXCLUDED, ITEM_RE, BoardReadError, Config, load_config, read_board, report_repeats

SKIP = EXCLUDED | {"external", "needs-stiwi", "desk", "desk-card", "decision-needed", "gate", "human"}
LIMIT = 512


class UnverifiedRead(ValueError):
    """A read that proves neither its rows nor their absence.

    `reason` is safe to log. The full text can quote tracker output, which can name an item.
    """

    def __init__(self, reason: str, output: str = ""):
        super().__init__(f"{reason}: {output}" if output else reason)
        self.reason = reason


def _unverified(doc, graph: str, operation: str) -> list[str]:
    """The envelope fields that do not prove a complete read. Names only, never their values."""
    if not isinstance(doc, dict):
        return ["not an object"]
    want = dict(schema="tracker-result/v1", ok=True, graph=graph, operation=operation, error=None,
                exit_code=0, mutation_outcome="NOT_APPLICABLE")
    wrong = [k for k, v in want.items() if k not in doc or type(doc[k]) is not type(v) or doc[k] != v]
    wrong += [k for k in ("partial", "truncated") if doc.get(k)]
    if doc.get("phase") not in ("READ", "PREPARE"):
        wrong.append("phase")
    if "data" not in doc:
        wrong.append("data")
    return wrong


def read(cfg: Config, *args: str):
    cmd = [*cfg.sd, "--quipu", cfg.quipu, "--graph", cfg.graph, *args, "--result-json"]
    # Some sd versions omit the refusal reason with --result-json. The read then fails at once as "other".
    try:
        result, tries = read_board(cfg, cmd)
    except subprocess.TimeoutExpired:
        raise UnverifiedRead(f"unverified {args[0]} read: timed out") from None
    # A read of a second or more prints one timing line. It says nothing about completeness.
    if result.stderr.strip() and not successful_read_span(result.stderr, args[0]):
        raise UnverifiedRead(f"unverified {args[0]} read: diagnostics",
                             " ".join(stderr_diagnostic(result.stderr, tail=100, head=200).split()))
    try:
        doc = json.loads(result.stdout)
    except ValueError:
        raise UnverifiedRead(f"unverified {args[0]} read: not JSON") from None
    wrong = _unverified(doc, cfg.graph, args[0])
    if wrong:
        raise UnverifiedRead(f"unverified {args[0]} read: envelope: {', '.join(wrong)}")
    report_repeats(args[0], tries)
    return doc["data"]


def item_id(value):
    if not ITEM_RE.fullmatch(value) or value.startswith("-"):
        raise ValueError("invalid item")
    return value


def snapshot(cfg):
    page = read(cfg, "blocked", "--limit", str(LIMIT))
    try:
        rows = complete_tracker_page(page, LIMIT)
    except (ValueError, KeyError, TypeError):
        raise UnverifiedRead("unverified blocked read: incomplete page") from None
    edges = {}
    for row in rows:
        subject, ids = item_id(row["id"]), row["blocked_by"]
        if not isinstance(ids, list) or len(ids) != row["blocked_by_count"] or subject in edges:
            raise ValueError("invalid blocker list")
        work = {item_id(i) for i in ids if not i.startswith(("gate:", "external:"))}
        edges[subject] = work if row["status"] in ("open", "blocked") else set()
    targets = sorted(set().union(*edges.values()))
    if len(targets) > LIMIT:
        raise ValueError("too many blockers")
    details = {}
    for start in range(0, len(targets), 32):
        batch = targets[start:start + 32]
        items = read(cfg, "show", "--comments-limit", "1", *batch)
        if not isinstance(items, list) or len(items) != len(batch) or {r["id"] for r in items} != set(batch):
            raise UnverifiedRead("unverified show read: incomplete blocker details")
        details.update((r["id"], r) for r in items)
    return edges, details


def timestamp(value):
    stamp = dt.datetime.fromisoformat(value)
    if stamp.tzinfo is None:
        raise ValueError("missing timezone")
    return stamp


def eligible(row, now):
    if row["status"] != "open" or row["issue_type"] not in {"task", "bug", "feature", "chore"}:
        return False
    labels = row["labels"]
    if not isinstance(labels, list) or not all(isinstance(v, str) and v.strip() for v in labels):
        raise ValueError("invalid labels")
    if any(v.strip().lower().split(":")[0] in SKIP for v in labels):
        return False
    if row["title"].strip().lower().startswith("ask stiwi") or row["lane"] in ("later", "icebox") or row["defer_until"]:
        return False
    for field, key in (("gates", "gates"), ("external_blockers", "blockers")):
        if row[field]["status"] != "exact" or row[field][key] != []:
            return False
    deps = row["dependencies"]
    if not isinstance(deps, list) or len(deps) != row["dependency_count"]:
        raise ValueError("incomplete dependencies")
    if any(d["dependency_type"] == "blocks" and d["status"] != "closed" for d in deps):
        return False
    comments = row["comments"]
    total = row["comments_total"]
    if type(total) is not int or total < 0 or not isinstance(comments, list) or len(comments) != min(total, 1):
        raise ValueError("missing latest comment")
    activity = [timestamp(row["updated_at"])] + [timestamp(c["created_at"]) for c in comments]
    return now - max(activity) > dt.timedelta(hours=24)


def records(edges, details, now):
    out = []
    for item, row in sorted(details.items()):
        parents = sorted(k for k, ids in edges.items() if item in ids and k != item)
        if not parents or not eligible(row, now):
            continue
        revision = row["revision"]
        if type(revision) is not int or revision < 1:
            raise ValueError("invalid revision")
        eid = hashlib.sha256(f"chaski.stale-blocker/v1\n{item}|{revision}|task".encode()).hexdigest()
        repos = [v.split(":", 1)[1] for v in row["labels"] if v.startswith(("repo:", "project:"))]
        repo = repos[0] if len(repos) == 1 and REPO_RE.fullmatch(repos[0]) else None
        action = dict(event_id=eid, item=item, revision=revision, dependent=parents[0], repo=repo, pr=None,
                      job="task", reason="stale-blocker",
                      observed_at=now.astimezone(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ"))
        out.append(dict(item=f"{item}@{revision}:task", verdict="READY", event_id=eid,
                        work_kind="task", evidence="stale-blocker", action=action))
    return out


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    add_version_argument(parser, "chaski-stale-blocker")
    parser.add_argument("--config", required=True)
    parser.add_argument("--emitter", action="store_true")
    args = parser.parse_args(argv)
    try:
        out = records(*snapshot(load_config(args.config)), dt.datetime.now(dt.UTC))
    except UnverifiedRead as exc:
        print(f"stale-blocker: UNKNOWN: {exc.reason}", file=sys.stderr)
        if not args.emitter:
            return 1  # Action lines cannot say UNKNOWN. An empty success would claim no work.
        # An empty scope keeps every verdict and counts the run as unknown, not as a census.
        print(json.dumps(dict(records=[], scope=[])))
        return 0
    except BoardReadError as exc:
        print(f"stale-blocker: tracker read failed: {exc}", file=sys.stderr)
        return 1
    except (OSError, ValueError, KeyError, TypeError, AttributeError,
            subprocess.SubprocessError, yaml.YAMLError) as exc:
        print(f"stale-blocker: {type(exc).__name__}: snapshot unavailable", file=sys.stderr)
        return 1
    if args.emitter:
        print(json.dumps(out, sort_keys=True))
    else:
        for record in out:
            print(json.dumps(record["action"], sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
