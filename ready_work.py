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
import time
from dataclasses import asdict, dataclass, replace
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
# The refusal codes of the tracker's push reader. Only these words are ever printed.
REFUSAL_REASONS = frozenset({
    "freshness_unknown", "proof_budget", "binding_mismatch", "transport_unavailable", "protocol_invalid",
    "replica_unavailable", "read_refused", "source_moved", "new_copy_needed",
})
REFUSED_EXIT = 5
MAX_TRIES = 3
RETRY_PAUSE_S = 2


@dataclass(frozen=True)
class Config:
    quipu: str
    graph: str
    focus_epics: tuple[str, ...]
    sd: tuple[str, ...] = ("sd",)
    timeout_s: int = 60
    stopped_crew_command: tuple[str, ...] = ()
    hauls: bool = False


class DecisionLoader(yaml.SafeLoader):
    def construct_mapping(self, node, deep=False):
        mapping = super().construct_mapping(node, deep)
        if len(mapping) != len(node.value):
            raise ValueError("ambiguous configuration")
        return mapping


def load_config(path: Path | str, *, strict: bool = False) -> Config:
    doc = yaml.load(Path(path).read_text(), Loader=DecisionLoader if strict else yaml.SafeLoader)
    if not isinstance(doc, dict):
        raise ValueError("expected a configuration mapping")
    quipu = doc.get("quipu", doc.get("quipu_url"))
    if strict and doc.get("quipu_url", quipu) != quipu:
        raise ValueError("ambiguous server")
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


def read_stopped(cfg: Config, *, strict: bool = False) -> frozenset[str]:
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
        if strict:
            raise
        print(f"ready-work: {type(exc).__name__}: skipping assigned items", file=sys.stderr)
        return frozenset()


class BoardReadError(subprocess.CalledProcessError):
    """A failed board read. Its text holds no command line, tracker output or credentials."""

    def __init__(self, exc: subprocess.CalledProcessError, reason: str, tries: int):
        super().__init__(exc.returncode, exc.cmd, exc.output, exc.stderr)
        self.reason, self.tries = reason, tries

    def __str__(self):
        text = f"exit {self.returncode} reason={self.reason}, {self.tries} {'try' if self.tries == 1 else 'tries'}"
        return text + ("; check graph and reader credentials" if self.reason == "other" else "")


def refusal_reason(stderr: bytes | None) -> str:
    """The one known reason word that stderr names, else "other"."""
    words = {word.decode() for word in re.findall(rb"\breason=(\w+)", stderr or b"")}
    return words.pop() if len(words) == 1 and words <= REFUSAL_REASONS else "other"


def read_board(cfg: Config, cmd: list[str]) -> tuple[subprocess.CompletedProcess, int]:
    """Run one board read and return it with the number of tries.

    Only a read refused for its proof budget is repeated: the reader answers it
    seconds later. All tries and pauses share one timeout_s.
    """
    deadline = time.monotonic() + cfg.timeout_s
    timeout = cfg.timeout_s
    tries = 1
    while True:
        try:
            return subprocess.run(cmd, capture_output=True, timeout=timeout, check=True), tries
        except subprocess.CalledProcessError as exc:
            failure = BoardReadError(exc, refusal_reason(exc.stderr), tries)
        except subprocess.TimeoutExpired:
            if tries > 1:
                print(f"board-read: no answer in time on try {tries}, after reason=proof_budget", file=sys.stderr)
            raise
        if (failure.returncode != REFUSED_EXIT or failure.reason != "proof_budget" or tries == MAX_TRIES
                or deadline - time.monotonic() <= RETRY_PAUSE_S):
            raise failure
        time.sleep(RETRY_PAUSE_S)
        timeout = deadline - time.monotonic()
        if timeout <= 0:
            raise failure
        tries += 1


def report_repeats(operation: str, tries: int):
    """Keep slow reads visible. Call only after the answer is verified."""
    if tries > 1:
        print(f"board-read: {operation} succeeded after {tries} tries, reason=proof_budget", file=sys.stderr)


def unique_object(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate JSON key")
    return result


def invalid_constant(value):
    raise ValueError("invalid JSON number")


def read_ready(cfg: Config, *, once: bool = False) -> list[dict]:
    cmd = [*cfg.sd, "--quipu", cfg.quipu, "--graph", cfg.graph, "ready"]
    if cfg.hauls:
        cmd.append("--hauls")
    cmd.append("--json")
    if once:
        result = subprocess.run(cmd, capture_output=True, timeout=cfg.timeout_s, check=True)
        tries = 1
    else:
        result, tries = read_board(cfg, cmd)
    if any(line and not READY_INFO.fullmatch(line) for line in result.stderr.splitlines()):
        raise ValueError("ready returned diagnostics, completeness unknown")
    if once:
        receipts = re.findall(rb"sd: push read source tx (\d+), local tx (\d+),", result.stderr)
        if len(receipts) > 1 or any(source != local for source, local in receipts):
            raise ValueError("ambiguous or outdated replica")
        rows = json.loads(result.stdout, object_pairs_hook=unique_object, parse_constant=invalid_constant)
    else:
        rows = json.loads(result.stdout)
    report_repeats("ready", tries)
    return rows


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


def group_route(cfg: Config, row: dict, members: list[dict], stopped: frozenset[str]) -> str | None:
    focus = members[0] if members else row
    if not any(focus["id"].startswith(e + ".") or focus.get("parent") == e for e in cfg.focus_epics):
        return None
    repo = route(row, stopped)
    if not repo or any(route(member, stopped) != repo for member in members):
        return None
    return repo


def report_candidate(row: dict, eid: str, repo: str) -> dict:
    return {"id": row["id"], "updated_at": row.get("updated_at"), "event_id": eid,
            "labels": [s for s in row["labels"] if s.lower().startswith("retry-after:")], "repo": repo}


def report_status(verdict: str) -> str:
    if verdict == "clear":
        return "eligible"
    if verdict in ("blocked-reported", "done-reported"):
        return "ineligible"
    return "UNKNOWN"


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
        repo = group_route(cfg, row, members, stopped_crew)
        if not repo:
            continue
        item, revision = row["id"], row["revision"]
        eid = haul_event_id(item, revision, members) if members else event_id(item, revision)
        candidates.extend(report_candidate(part, eid, repo) for part in (row, *members))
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
        status = report_status(verdict)
        if status != "eligible":
            unknown += status == "UNKNOWN"
            out.pop(candidate["event_id"], None)
    if unknown:
        print(f"ready-work: report_state_unknown={unknown}", file=sys.stderr)
    return list(out.values())


DECISION_SCHEMA = "chaski.ready-work-decision/v1"
REQUEST_KEYS = {"schema", "nonce", "graph", "item", "revision", "job", "repo"}


def parse_request(raw: str) -> dict:
    request = json.loads(raw, object_pairs_hook=unique_object)
    if (not isinstance(request, dict) or request.keys() != REQUEST_KEYS or request["schema"] != DECISION_SCHEMA
            or not ITEM_RE.fullmatch(request["nonce"]) or not ITEM_RE.fullmatch(request["item"])
            or not REPO_RE.fullmatch(request["repo"]) or type(request["revision"]) is not int
            or request["revision"] < 1 or not isinstance(request["graph"], str) or not request["graph"].strip()
            or not isinstance(request["job"], str) or not request["job"].strip()):
        raise ValueError("invalid decision request")
    return request


def remaining(cfg: Config, deadline: float) -> Config:
    seconds = deadline - time.monotonic()
    if seconds <= 0:
        raise TimeoutError
    return replace(cfg, timeout_s=seconds)


def check_task(cfg: Config, request: dict, answer: dict, deadline: float) -> tuple[str, str]:
    if request["graph"] != cfg.graph:
        return "ineligible", "wrong_graph"
    if request["job"] != "task":
        return "ineligible", "wrong_job"
    rows = read_ready(cfg, once=True)
    if not isinstance(rows, list):
        return "UNKNOWN", "invalid_snapshot"
    seen = set()
    # Emission coalesces equal rows, including ones where False compares equal to 0.
    for row in rows:
        if not isinstance(row, dict) or not isinstance(row.get("bound_members", []), list):
            return "UNKNOWN", "invalid_snapshot"
        members = row.get("bound_members", [])
        for part in (row, *members):
            validate_row(part, grouped=True)
            if (part["id"] in seen or part.get("stale", False) is not False
                    or part.get("graph", cfg.graph) != cfg.graph):
                return "UNKNOWN", "invalid_snapshot"
            seen.add(part["id"])
    target = None
    for row, members in ready_groups(cfg, rows):
        if row["id"] == request["item"]:
            target = row, members
    if target is None:
        return "UNKNOWN", "missing_task"
    row, members = target
    answer["revision"] = row["revision"]
    if members:
        return "ineligible", "haul"
    if row["revision"] != request["revision"]:
        return "ineligible", "revision_changed"
    if "assignee" not in row or (row["assignee"] is not None and not row["assignee"].strip()):
        return "UNKNOWN", "missing_owner_state"
    stopped = frozenset()
    if row.get("assignee") and cfg.stopped_crew_command:
        stopped = read_stopped(remaining(cfg, deadline), strict=True)
    repo = group_route(cfg, row, members, stopped)
    answer["repo"] = repo
    if not repo:
        return "ineligible", "no_route"
    if repo != request["repo"]:
        return "ineligible", "repo_changed"
    candidate = report_candidate(row, event_id(row["id"], row["revision"]), repo)
    verdict, = report_verdicts(remaining(cfg, deadline), [candidate])
    status = report_status(verdict)
    return status, "report_unknown" if status == "UNKNOWN" else verdict


def decision(path: str, raw: str) -> dict:
    answer = dict(schema=DECISION_SCHEMA, request=None, revision=None, repo=None, policy=None,
                  observed_at=dt.datetime.now(dt.UTC).isoformat(), decision="UNKNOWN", reason="invalid_request")
    try:
        request = parse_request(raw)
        answer.update(request=request, reason="invalid_config")
        cfg = load_config(path, strict=True)
        deadline = time.monotonic() + cfg.timeout_s
        policy = json.dumps([DECISION_SCHEMA, asdict(cfg)], sort_keys=True, separators=(",", ":"))
        answer.update(policy=hashlib.sha256(policy.encode()).hexdigest(), reason="read_failed")
        result, reason = check_task(cfg, request, answer, deadline)
        if load_config(path, strict=True) != cfg:
            return dict(answer, reason="policy_changed")
        if time.monotonic() >= deadline:
            return dict(answer, reason="stale_observation")
        answer.update(decision=result, reason=reason)
    except (OSError, ValueError, KeyError, TypeError, RecursionError, subprocess.SubprocessError, yaml.YAMLError):
        # Keep raw diagnostics and configuration out of the wire response.
        pass
    return answer


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="chaski-ready-work", description=__doc__)
    add_version_argument(ap, "chaski-ready-work")
    ap.add_argument("--config", required=True)
    ap.add_argument("--fixture", type=Path, help="read a ready JSON list offline")
    ap.add_argument("--emitter", action="store_true", help="return a Chaski verdict array instead of JSONL")
    ap.add_argument("--decide", metavar="JSON", help="check one current task without emitting")
    args = ap.parse_args(argv)
    if args.decide is not None:
        if args.fixture or args.emitter:
            ap.error("--decide requires live reads and cannot emit")
        answer = decision(args.config, args.decide)
        print(json.dumps(answer, sort_keys=True))
        return int(answer["decision"] == "UNKNOWN")
    try:
        cfg = load_config(args.config)
        rows = json.loads(args.fixture.read_text()) if args.fixture else read_ready(cfg)
        out = records(cfg, rows, dt.datetime.now(dt.UTC), offline=bool(args.fixture))
    except BoardReadError as exc:
        print(f"ready-work: tracker read failed: {exc}", file=sys.stderr)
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
