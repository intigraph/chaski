"""Emit a task event for each open, ready revision in a focus epic.

Set hauls: true in the configuration to request bound groups from the
tracker. Only the first member selects focus. All members and the haul
must pass admission before the ordered revisions travel in one action.
"""
import argparse
import datetime as dt
import hashlib
import json
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

import yaml

from chaski_version import add_version_argument
from pr_lifecycle import REPO_RE

ITEM_RE = re.compile(r"[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+)*")
READY_INFO = re.compile(
    rb"sd read-stream: phase_span side=client category=ready "
    rb"connect_ms=\d+ connect_to_reply_ms=\d+ observed_ms=\d+ failed=false"
    # Seeds admits typed links through 300 seconds inclusive and prints unsigned decimal ages.
    rb"|sd: ready: typed operator Directive links are from a cached side-read "
    rb"(?:0|[1-9][0-9]?|[12][0-9]{2}|300) s old"
    rb"|sd: push read source tx \d+, local tx \d+, freshness bound <= \d+ ms"
)
EXCLUDED = {"hold", "held", "blocked", "parked", "decision"}


@dataclass(frozen=True)
class Config:
    quipu: str
    graph: str
    focus_epics: tuple[str, ...]
    sd: tuple[str, ...] = ("sd",)
    timeout_s: int = 60
    stopped_crew_command: tuple[str, ...] = ()
    hauls: bool = False


def load_config(path: Path | str) -> Config:
    doc = yaml.safe_load(Path(path).read_text())
    if not isinstance(doc, dict):
        raise ValueError("expected a configuration mapping")
    quipu = doc.get("quipu", doc.get("quipu_url"))
    graph = doc.get("graph")
    if not all(isinstance(s, str) and s.strip() for s in (quipu, graph)):
        raise ValueError("quipu and graph are required")
    sd = doc.get("sd", ["sd"])
    if isinstance(sd, str):
        sd = [sd]
    if not isinstance(sd, list) or not sd or not all(isinstance(s, str) and s.strip() for s in sd):
        raise ValueError("sd must be a command or argv list")
    epics = doc.get("focus_epics")
    if not isinstance(epics, list) or not all(isinstance(e, str) and ITEM_RE.fullmatch(e) for e in epics):
        raise ValueError("focus_epics must be a list of item IDs")
    timeout = doc.get("timeout_s", 60)
    if type(timeout) is not int or not 1 <= timeout <= 600:
        raise ValueError("timeout_s must be an integer 1..600")
    command = doc.get("stopped_crew_command", [])
    if not isinstance(command, list) or not all(isinstance(s, str) and s.strip() for s in command):
        raise ValueError("stopped_crew_command must be an argv list")
    hauls = doc.get("hauls", False)
    if type(hauls) is not bool:
        raise ValueError("hauls must be a boolean")
    return Config(quipu, graph, tuple(epics), tuple(sd), timeout, tuple(command), hauls)


def read_stopped(cfg: Config) -> frozenset[str]:
    """Only positive local evidence can release an assigned item."""
    try:
        result = subprocess.run(cfg.stopped_crew_command, capture_output=True, timeout=min(10, cfg.timeout_s),
                                check=True)
        names = json.loads(result.stdout)
        if result.stderr or not isinstance(names, list) or not all(
                isinstance(name, str) and name and name == name.strip() for name in names):
            raise ValueError("invalid stopped roster")
        return frozenset(names)
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        print(f"ready-work: {type(exc).__name__}: skipping assigned items", file=sys.stderr)
        return frozenset()


def read_ready(cfg: Config) -> list[dict]:
    cmd = [*cfg.sd, "--quipu", cfg.quipu, "--graph", cfg.graph, "ready"]
    if cfg.hauls:
        cmd.append("--hauls")
    cmd.append("--json")
    result = subprocess.run(cmd, capture_output=True, timeout=cfg.timeout_s, check=True)
    if any(line and not READY_INFO.fullmatch(line) for line in result.stderr.splitlines()):
        raise ValueError("ready returned diagnostics, completeness unknown")
    return json.loads(result.stdout)


def report_verdicts(cfg: Config, candidates: list[dict]) -> list[str]:
    """Ask the drain environment once, requiring a verdict for every revision."""
    unknown = ["unknown"] * len(candidates)
    if not cfg.stopped_crew_command:
        return unknown
    try:
        result = subprocess.run([*cfg.stopped_crew_command, "--reports"], input=json.dumps(candidates).encode(),
                                capture_output=True, timeout=cfg.timeout_s, check=True)
        verdicts = json.loads(result.stdout)
        if result.stderr or not isinstance(verdicts, list) or len(verdicts) != len(candidates):
            return unknown
        return verdicts
    except (OSError, ValueError, subprocess.SubprocessError):
        return unknown


def event_id(item: str, revision: int) -> str:
    return hashlib.sha256(f"chaski.ready-work/v1\n{item}|{revision}|task".encode()).hexdigest()


def validate_row(row: dict, *, grouped: bool) -> None:
    if not isinstance(row, dict):
        raise ValueError("expected an item")
    item, revision, status = row["id"], row["revision"], row["status"]
    labels, parent = row["labels"], row.get("parent")
    if not ITEM_RE.fullmatch(item) or type(revision) is not int or revision < 1:
        raise ValueError("invalid item or revision")
    if not isinstance(status, str) or not status.strip() or (parent is not None and not ITEM_RE.fullmatch(parent)):
        raise ValueError("invalid status or parent")
    if not isinstance(labels, list) or not all(isinstance(s, str) and s.strip() for s in labels):
        raise ValueError("invalid labels")
    if any(type(row.get(k, False)) is not bool for k in EXCLUDED):
        raise ValueError("invalid item flag")
    if grouped:
        if any(type(row.get(k, False)) is not bool for k in ("partial", "truncated")):
            raise ValueError("invalid completeness flag")
        if type(row.get("unreadable_deps", 0)) is not int or not isinstance(row.get("open_blockers", []), list):
            raise ValueError("invalid dependency state")
        for key in ("assignee", "blocker_kind", "issue_type"):
            if row.get(key) is not None and not isinstance(row[key], str):
                raise ValueError(f"invalid {key}")
    if (row.get("unreadable_deps", 0) or row.get("partial") or row.get("truncated")
            or "directive_ordering" in row):
        raise ValueError("incomplete ready item")


def route(row: dict, stopped_crew: frozenset[str]) -> str | None:
    if row["status"] != "open":
        return None
    labels = row["labels"]
    if any(row.get(k) for k in EXCLUDED) or row.get("open_blockers") or row.get("blocker_kind"):
        return None
    if any(s.strip().lower().split(":")[0] in EXCLUDED for s in labels):
        return None
    repos = [s.split(":", 1)[1] for s in labels if s.startswith(("repo:", "project:"))]
    if len(repos) != 1 or not REPO_RE.fullmatch(repos[0]):
        return None
    repo = repos[0]
    assignee = row.get("assignee")
    if assignee is not None and not isinstance(assignee, str):
        return None
    owner = (assignee or "").strip()
    if owner and owner not in stopped_crew:
        return None
    return repo


def ready_groups(cfg: Config, rows: list[dict]):
    """Reserve identities even for groups that later fail admission."""
    seen = {}
    for row in rows:
        validate_row(row, grouped=cfg.hauls)
        item = row["id"]
        haul = row.get("issue_type") == "haul"
        if haul != ("bound_members" in row) or (haul and not cfg.hauls):
            raise ValueError("unexpected haul or missing binding")
        members = row.get("bound_members", [])
        if haul:
            if not isinstance(members, list) or len(members) < 2:
                raise ValueError("invalid bound members")
            for member in members:
                validate_row(member, grouped=True)
                if member.get("issue_type") == "haul" or "bound_members" in member:
                    raise ValueError("nested haul")
            head = members[0]
            if row.get("rank") is not None and not isinstance(row["rank"], str):
                raise ValueError("invalid haul rank")
            if (type(row["priority"]) is not int or type(head["priority"]) is not int
                    or row["priority"] != head["priority"] or row.get("rank") != head.get("rank")):
                raise ValueError("haul ordering differs from head")
        if cfg.hauls:
            if item in seen and seen[item] == row:
                continue
            if item in seen:
                raise ValueError("conflicting ready item")
            seen[item] = row
            for member in members:
                if member["id"] in seen:
                    raise ValueError("conflicting membership")
                seen[member["id"]] = None
        yield row, members


def haul_event_id(item: str, revision: int, members: list[dict]) -> str:
    pairs = ",".join(f"{member['id']}:{member['revision']}" for member in members)
    return hashlib.sha256(f"chaski.ready-haul/v1\n{item}|{revision}|{pairs}".encode()).hexdigest()


def records(cfg: Config, rows: list[dict], now: dt.datetime, *,
            stopped_crew: frozenset[str] | None = None, offline: bool = False) -> list[dict]:
    """Validate the entire snapshot before the caller writes any records."""
    if not isinstance(rows, list):
        raise ValueError("expected a ready list")
    groups = list(ready_groups(cfg, rows))
    if stopped_crew is None:
        stopped_crew = frozenset()
        if not offline and cfg.stopped_crew_command and any(
                part.get("assignee") for row, members in groups for part in (row, *members)):
            stopped_crew = read_stopped(cfg)
    observed = now.astimezone(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    candidates = []
    out = {}
    for row, members in groups:
        focus = members[0] if members else row
        if not any(focus["id"].startswith(e + ".") or focus.get("parent") == e for e in cfg.focus_epics):
            continue
        repo = route(row, stopped_crew)
        if not repo or any(route(member, stopped_crew) != repo for member in members):
            continue
        item, revision = row["id"], row["revision"]
        eid = haul_event_id(item, revision, members) if members else event_id(item, revision)
        for part in (row, *members):
            candidates.append({"id": part["id"], "updated_at": part.get("updated_at"), "event_id": eid,
                               "labels": [s for s in part["labels"] if s.lower().startswith("retry-after:")],
                               "repo": repo})
        action = {"event_id": eid, "item": item, "revision": revision, "repo": repo, "pr": None,
                  "job": "task", "reason": "ready-work", "observed_at": observed}
        if members:
            action["bound_members"] = [{"id": m["id"], "revision": m["revision"]} for m in members]
            if len(json.dumps(action)) > 4096:
                raise ValueError("haul exceeds emitter action limit")
        out[eid] = {"item": f"{item}@{revision}:task", "verdict": "READY", "event_id": eid,
                    "work_kind": "task", "evidence": "ready-work", "action": action}
    if offline or not candidates:
        return list(out.values())
    verdicts = report_verdicts(cfg, candidates)
    unknown = 0
    for candidate, verdict in zip(candidates, verdicts, strict=True):
        if verdict != "clear":
            unknown += verdict not in ("blocked-reported", "done-reported")
            out.pop(candidate["event_id"], None)
    if unknown:
        print(f"ready-work: report_state_unknown={unknown}", file=sys.stderr)
    return list(out.values())


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="chaski-ready-work", description=__doc__)
    add_version_argument(ap, "chaski-ready-work")
    ap.add_argument("--config", required=True)
    ap.add_argument("--fixture", type=Path, help="read a ready JSON list offline")
    ap.add_argument("--emitter", action="store_true", help="return a Chaski verdict array instead of JSONL")
    args = ap.parse_args(argv)
    try:
        cfg = load_config(args.config)
        rows = json.loads(args.fixture.read_text()) if args.fixture else read_ready(cfg)
        out = records(cfg, rows, dt.datetime.now(dt.UTC), offline=bool(args.fixture))
    except subprocess.CalledProcessError:
        print("ready-work: tracker read failed, check graph and reader credentials", file=sys.stderr)
        return 1
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError, yaml.YAMLError) as exc:
        print(f"ready-work: {type(exc).__name__}: ready snapshot unavailable", file=sys.stderr)
        return 1
    if args.emitter:
        print(json.dumps(out, sort_keys=True))
    else:
        for record in out:
            print(json.dumps(record["action"], sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
