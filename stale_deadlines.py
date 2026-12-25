"""Project GitHub PR deadlines and deliver fresh observations to chaski-stale-work.

The authenticated fact port verifies the protected identity before use.
See docs/stale-deadlines.md for the adapter contract. Disabled by default.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
from dataclasses import dataclass, field
from pathlib import Path

import yaml

import graph_sink
from operator_settings import SETTINGS
import pr_lifecycle as pl
from forge_providers import supports_deadlines
from chaski_version import add_version_argument

EXPIRES_AT = "https://quipu.dev/ontology/expiresAt"
LAPSE_TYPE = "entity.lapsed"
PR_CLASS = graph_sink.NS + "GitHubPullRequest"
SUBJECT_PREFIX = graph_sink.NS + "github."
# Label names that veto recruitment in the consumer contract (case and ":suffix" ignored).
VETO_LABELS = frozenset({"hold", "held", "blocked", "parked", "decision", "desk",
                         "operator-hold"}) | SETTINGS.hold_labels
HOLDS_MAX_AGE = dt.timedelta(minutes=5)
MAX_PENDING = 500


class Unknown(RuntimeError):
    """A fact, consumer answer or state file that cannot be trusted this tick."""


@dataclass(frozen=True)
class Settings:
    enabled: bool = False
    consumer: tuple[str, ...] = ()
    facts: tuple[str, ...] = ()
    state: str | None = None
    timeout_s: int = 30
    held_labels: frozenset[str] = field(default_factory=frozenset)


def load_settings(path: Path | str) -> Settings:
    doc = yaml.safe_load(Path(path).read_text()) or {}
    if not isinstance(doc, dict):
        raise pl.ConfigError("settings must be a mapping")
    known = {"enabled", "consumer", "facts", "state", "timeout_s", "held_labels"}
    if set(doc) - known:
        raise pl.ConfigError(f"unknown settings: {sorted(set(doc) - known)}")
    enabled = doc.get("enabled", False)
    if type(enabled) is not bool:
        raise pl.ConfigError("enabled must be true or false")
    argvs = {}
    for key in ("consumer", "facts"):
        v = doc.get(key, [])
        if not isinstance(v, list) or not all(isinstance(a, str) and a for a in v):
            raise pl.ConfigError(f"{key} must be an argv list")
        argvs[key] = tuple(v)
    state = doc.get("state")
    if state is not None and (not isinstance(state, str) or not Path(state).is_absolute()):
        raise pl.ConfigError("state must be an absolute path")
    if enabled and (not argvs["consumer"] or not argvs["facts"] or state is None):
        raise pl.ConfigError("enabled requires consumer, facts and state")
    labels = doc.get("held_labels", [])
    if not isinstance(labels, list) or not all(isinstance(s, str) and s.strip() for s in labels):
        raise pl.ConfigError("held_labels must be a list of non-empty strings")

    def bounded(key, default, hi):
        v = doc.get(key, default)
        if type(v) is not int or not 1 <= v <= hi:
            raise pl.ConfigError(f"{key} must be an integer 1..{hi}")
        return v

    return Settings(enabled=enabled, consumer=argvs["consumer"], facts=argvs["facts"], state=state,
                    timeout_s=bounded("timeout_s", 30, 120),
                    held_labels=frozenset(labels))


# ---------------------------------------------------------------- observations

def _stamp(value) -> dt.datetime | None:
    """A timezone-aware instant, or None (UNKNOWN). Never a guess."""
    if not isinstance(value, str):
        return None
    try:
        at = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return at if at.tzinfo is not None else None


def _utc(at: dt.datetime) -> str:
    return at.astimezone(dt.UTC).replace(microsecond=0).strftime("%Y-%m-%dT%H:%M:%SZ")


def subject_iri(node_id: str) -> str:
    """Mirror Camayoc github_ingress.node_name, including legacy base64 IDs."""
    if not isinstance(node_id, str) or not re.fullmatch(r"[A-Za-z0-9_+/-]+={0,2}", node_id):
        raise Unknown("missing or invalid GitHub node ID")
    if re.fullmatch(r"[A-Za-z0-9_-]+", node_id):
        return SUBJECT_PREFIX + node_id
    return SUBJECT_PREFIX + "b" + hashlib.sha256(node_id.encode()).hexdigest()[:32]


def mapping(row: dict) -> dict:
    return {key: row[key] for key in ("subject", "node_id", "forge", "kind", "repo", "pr")}


def _veto(label: str) -> bool:
    return label.partition(":")[0].strip().casefold() in VETO_LABELS


def hold_names(cfg: pl.Config, settings: Settings, pr: dict) -> list[str] | None:
    """Current hold labels; None when labels are unreadable (held, details UNKNOWN)."""
    if pr.get("labels_complete") is not True:
        return None
    names = cfg.hold_labels | settings.held_labels
    return sorted({n for n in pr.get("labels") or () if isinstance(n, str) and (n in names or _veto(n))})


@dataclass(frozen=True)
class Holds:
    """A fresh, complete hold snapshot: the only source of an explicit clearance."""
    held: dict
    operator: dict

    @staticmethod
    def _table(doc, key) -> dict:
        table = doc.get(key)
        if not isinstance(table, dict) or set(table) != {"prs", "items"}:
            raise ValueError(f"{key} needs prs and items")
        for name in ("prs", "items"):
            rows = table[name]
            if not isinstance(rows, dict) or not all(
                    isinstance(k, str) and k and isinstance(v, str) and v.strip() for k, v in rows.items()):
                raise ValueError(f"{key}.{name} must map names to a holder")
        return table


def read_holds(path: Path, now: dt.datetime) -> Holds:
    doc = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(doc, dict) or doc.get("complete") is not True:
        raise ValueError("hold snapshot incomplete")
    observed = _stamp(doc.get("observed_at"))
    if observed is None or not dt.timedelta() <= now - observed <= HOLDS_MAX_AGE:
        raise ValueError("hold snapshot stale or undated")
    return Holds(held=Holds._table(doc, "holds"), operator=Holds._table(doc, "operator_holds"))


def _listed(table: dict | None, key: str, item: str | None) -> bool:
    return bool(table) and (key in table["prs"] or (item is not None and item in table["items"]))


def pr_observations(cfg: pl.Config, settings: Settings, pr: dict,
                    snapshot: Holds | None = None) -> tuple[dict[str, dict], set[str]]:
    """(subject -> current observation, UNKNOWN subjects) for one open PR.

    ``held`` and ``operator_hold`` are true when a hold is known. They are
    false only when complete labels and a fresh, complete hold snapshot both
    confirm clearance. Otherwise they are omitted. Clearance is never inferred.
    """
    repo, number = pr.get("repo"), pr.get("number")
    if (not cfg.provider.supports_deadlines or not supports_deadlines(pr.get("forge")) or repo not in cfg.repos
            or type(number) is not int or number < 1):
        raise Unknown("invalid GitHub PR scope")
    subject = subject_iri(pr.get("node_id"))
    if (pr.get("author_is_bot") or (pr.get("author") or "").endswith("[bot]")
            or pl.skipped(cfg, {**pr, "draft": False}) or pl.queued(pr)):
        return {}, {subject}
    out, unknown = {}, set()
    holds = hold_names(cfg, settings, pr)
    head = pr.get("head")
    base = {"forge": "github", "node_id": pr["node_id"], "repo": repo, "pr": number, "state": "open"}
    if holds is not None and isinstance(pr.get("labels"), list) and all(
            isinstance(n, str) and n.strip() for n in pr["labels"]):
        base["labels"] = list(pr["labels"])  # only a complete list; unknown labels are omitted
    key = f"{repo}#{number}"
    item = pl.seed_item(cfg, pr)
    clearance = {}
    if snapshot is not None:
        clearance["operator_hold"] = _listed(snapshot.operator, key, item)
    if holds or clearance.get("operator_hold") or (snapshot is not None and _listed(snapshot.held, key, item)):
        clearance["held"] = True
    elif holds == [] and "labels" in base and snapshot is not None:
        clearance["held"] = False
    if pr.get("draft") is True:
        clock = _stamp(pr.get("last_commit_at"))  # the stale-draft rule: comments do not reset age
    else:
        stamps = [_stamp(pr.get(k)) for k in ("updated_at", "last_commit_at") if pr.get(k) is not None]
        clock = max(stamps) if stamps and None not in stamps else None
    # Only an explicitly cleared PR is offered for recruitment.
    trusted = bool(clearance.get("held") is False and clearance.get("operator_hold") is False
                   and isinstance(head, str) and pl.SHA_RE.fullmatch(head)
                   and pl.trusted(cfg, pr.get("author"), pr.get("author_association")))
    if clock is None:
        unknown.add(subject)
    else:
        row = {**base, **clearance, "kind": "pr", "subject": subject, "draft": pr.get("draft") is True,
               "last_activity": _utc(clock), "trusted": trusted}
        if trusted:
            row["head"] = head
            if item:
                row["item"] = item
        out[subject] = row
    return out, unknown


def observe(settings, prs, snapshot=None):
    current, unknown, seen = {}, set(), set()
    for cfg, pr in prs:
        rows, missing = pr_observations(cfg, settings, pr, snapshot)
        key = (pr["repo"], pr["number"])
        if key in seen or (rows.keys() | missing) & (current.keys() | unknown):
            raise Unknown("ambiguous PR identity")
        seen.add(key)
        current.update(rows)
        unknown.update(missing)
    return current, unknown, seen


def admitted(facts, row):
    """Require independent, explicit class and exact identity evidence."""
    expected = mapping(row)
    proof = facts.resolve(row["subject"])
    if (not isinstance(proof, dict) or type(proof.get("pr")) is not int
            or proof != {**expected, "class": PR_CLASS}):
        raise Unknown("unverified GitHub PR mapping")
    return expected


def fingerprint(row: dict) -> str:
    """Only the clock and scope. Changes to labels and head must not reset tiers."""
    clock = [row.get("last_activity"), row["state"]]
    return hashlib.sha256(json.dumps(clock, separators=(",", ":")).encode()).hexdigest()


# ---------------------------------------------------------------- facts and consumer

class CommandFacts:
    """Authenticated identity and conditional deadline port."""

    def __init__(self, argv, timeout_s):
        self.argv, self.timeout_s = list(argv), timeout_s

    def _call(self, request: dict):
        try:
            proc = subprocess.run(self.argv, input=json.dumps(request), capture_output=True, text=True,
                                  timeout=self.timeout_s, check=False)
        except (OSError, subprocess.SubprocessError) as exc:
            raise Unknown(f"facts {request['op']} failed: {type(exc).__name__}") from exc
        if proc.returncode != 0:
            raise Unknown(f"facts {request['op']} exited {proc.returncode}")
        try:
            return json.loads(proc.stdout)
        except ValueError as exc:
            raise Unknown(f"facts {request['op']} answer unreadable") from exc

    def resolve(self, subject: str):
        return self._call({"op": "resolve", "subject": subject})

    def read(self, subject: str) -> dict | None:
        out = self._call({"op": "read", "subject": subject, "predicate": EXPIRES_AT})
        if out is None:
            return None
        if (not isinstance(out, dict) or type(out.get("fact_tx")) is not int or out["fact_tx"] < 1
                or _stamp(out.get("expires_at")) is None):
            raise Unknown("facts read answer invalid")
        return {"fact_tx": out["fact_tx"], "expires_at": out["expires_at"]}

    def replace(self, identity: dict, expires_at: str | None, if_fact_tx: int | None) -> bool:
        out = self._call({"op": "replace", "subject": identity["subject"], "mapping": identity, "predicate": EXPIRES_AT,
                          "expires_at": expires_at, "if_fact_tx": if_fact_tx})
        if not isinstance(out, dict) or type(out.get("applied")) is not bool:
            raise Unknown("facts replace answer invalid")
        return out["applied"]


class CommandConsumer:
    """``chaski-stale-work`` on stdin; a nonzero exit is UNKNOWN."""

    def __init__(self, argv, timeout_s):
        self.argv, self.timeout_s = list(argv), timeout_s

    def __call__(self, source: dict) -> dict:
        try:
            proc = subprocess.run(self.argv, input=json.dumps(source), capture_output=True, text=True,
                                  timeout=self.timeout_s, check=False)
        except (OSError, subprocess.SubprocessError) as exc:
            raise Unknown(f"consumer failed: {type(exc).__name__}") from exc
        if proc.returncode != 0:
            raise Unknown(f"consumer exited {proc.returncode}: {proc.stderr.strip()[:200]}")
        try:
            out = json.loads(proc.stdout)
        except ValueError as exc:
            raise Unknown("consumer answer unreadable") from exc
        if not isinstance(out, dict):
            raise Unknown("consumer answer invalid")
        return out


def _deadline(answer: dict, subject: str) -> str | None:
    if answer.get("subject") != subject or answer.get("predicate") != EXPIRES_AT:
        raise Unknown("consumer answered for another subject")
    if "expires_at" not in answer:
        raise Unknown("missing deadline")
    value = answer["expires_at"]
    if value is not None and _stamp(value) is None:
        raise Unknown("consumer deadline invalid")
    return value


# ---------------------------------------------------------------- state

def read_state(path: Path) -> dict:
    try:
        doc = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {"sent": {}, "pending": []}
    except (OSError, ValueError) as exc:
        raise Unknown("producer state unreadable") from exc
    if (not isinstance(doc, dict) or not isinstance(doc.get("sent"), dict)
            or not isinstance(doc.get("pending"), list)):
        raise Unknown("producer state invalid")
    return doc


def write_state(path: Path, doc: dict) -> None:
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=".stale-deadlines-")
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        json.dump(doc, fh, sort_keys=True)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)


# ---------------------------------------------------------------- tick

def include_departures(current, unknown, seen, complete, state):
    for subject, entry in state["sent"].items():
        if subject in current or subject in unknown or not subject.startswith(SUBJECT_PREFIX):
            continue
        old = entry["row"]
        repo, number = old.get("repo"), old.get("pr")
        if (old.get("kind") == "pr" and supports_deadlines(old.get("forge"))
                and ("github", repo) in complete and type(number) is int and number > 0
                and (repo, number) not in seen and subject == old.get("subject") == subject_iri(old.get("node_id"))):
            current[subject] = {**mapping(old), "state": "closed", "trusted": False}


def activity(facts, consume, current, state, log):
    sent = state["sent"]
    for subject, row in current.items():
        mark = fingerprint(row)
        if sent.get(subject, {}).get("fingerprint") == mark:
            continue
        try:
            identity = admitted(facts, row)
            fact = facts.read(subject)
            deadline = _deadline(consume({"type": "activity", "complete": True, "current": row}), subject)
            if not (deadline is None and fact is None):
                if not facts.replace(identity, deadline, fact["fact_tx"] if fact else None):
                    raise Unknown("fact changed before replacement")
        except Unknown as exc:
            log(f"activity {subject}: UNKNOWN ({exc}); retried next tick")
            continue
        if row["state"] == "open":
            sent[subject] = {"fingerprint": mark, "row": identity}
        else:
            sent.pop(subject, None)


def lapse_subject(event) -> str | None:
    if not isinstance(event, dict) or event.get("type") != LAPSE_TYPE:
        return None
    subject, payload = event.get("subject"), event.get("payload")
    if not isinstance(subject, str) or not isinstance(payload, dict) or payload.get("predicate") != EXPIRES_AT:
        return None
    return subject


def lapses(facts, consume, current, state, events, log) -> int:
    """Pass each lapse to the consumer with fresh facts; acknowledge only after the receipt applies."""
    pending = [e for e in state["pending"] + list(events) if lapse_subject(e)]
    keep, acked = [], 0
    for event in pending:
        subject = lapse_subject(event)
        if not subject.startswith(SUBJECT_PREFIX) or not re.fullmatch(r"[A-Za-z0-9_-]+", subject[len(SUBJECT_PREFIX):]):
            continue
        row = current.get(subject)
        if row is None:
            keep.append(event)  # UNKNOWN current state: retry, never guess
            continue
        try:
            identity = admitted(facts, row)
            fact = facts.read(subject)
            if fact is None:
                acked += 1  # the fact was retracted: confirmed supersession
                continue
            source = {"type": LAPSE_TYPE, "subject": subject, "payload": event["payload"], "complete": True,
                      "current": {**row, "fact_tx": fact["fact_tx"], "expires_at": fact["expires_at"]}}
            receipt = consume(source)
            if receipt.get("ignored") is True:
                acked += 1
                continue
            if receipt.get("if_fact_tx") != fact["fact_tx"]:
                raise Unknown("receipt does not name the current fact")
            deadline = _deadline(receipt, subject)
            if not facts.replace(identity, deadline, receipt["if_fact_tx"]) and facts.read(subject) == fact:
                raise Unknown("conditional replacement refused")
            # A refused replacement over a changed fact is a confirmed supersession.
        except (Unknown, KeyError, TypeError) as exc:
            log(f"lapse {subject}: UNKNOWN ({exc}); retried next tick")
            keep.append(event)
            continue
        acked += 1
    state["pending"] = keep[-MAX_PENDING:]
    return acked


def run(settings: Settings, prs, complete, events, args, *, facts=None, consume=None,
        out=None, snapshot: Holds | None = None) -> int:
    out = out or sys.stdout

    def log(message):
        print(f"stale-deadlines: {message}"[:500], file=sys.stderr)

    current, unknown, seen = observe(settings, prs, snapshot)
    if args.plan:
        for subject in sorted(current):
            print(json.dumps(current[subject], sort_keys=True), file=out)
        log(f"observations={len(current)} unknown={len(unknown)}")
        return 0
    if not settings.enabled:
        log("disabled; nothing sent or written")
        return 0
    facts = facts or CommandFacts(settings.facts, settings.timeout_s)
    consume = consume or CommandConsumer(settings.consumer, settings.timeout_s)
    path = Path(settings.state)
    state = read_state(path)
    include_departures(current, unknown, seen, complete, state)
    activity(facts, consume, current, state, log)
    acked = lapses(facts, consume, current, state, events, log)
    write_state(path, state)
    log(f"observations={len(current)} unknown={len(unknown)} lapses_acked={acked} "
        f"lapses_pending={len(state['pending'])}")
    return 0


def read_events(path: Path) -> list:
    rows = []
    for n, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        if line.strip():
            try:
                rows.append(json.loads(line))
            except ValueError as exc:
                raise ValueError(f"lapse line {n} unreadable") from exc
    return rows


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="chaski-stale-deadlines", description=__doc__.splitlines()[0])
    add_version_argument(ap, "chaski-stale-deadlines")
    ap.add_argument("--settings", required=True, help="producer settings YAML (enabled, consumer, facts, state)")
    ap.add_argument("--config", required=True, help="GitHub lifecycle config")
    ap.add_argument("--fixture", help="offline JSON {prs}, plan only")
    ap.add_argument("--lapsed", help="JSONL of delivered entity.lapsed pushes for this tick")
    ap.add_argument("--holds", help="fresh complete hold snapshot JSON; without it clearance is omitted")
    ap.add_argument("--plan", action="store_true", help="print current observations; send and write nothing")
    args = ap.parse_args(argv)
    try:
        settings = load_settings(args.settings)
        cfg = pl.load_config(args.config)
        if not cfg.provider.supports_deadlines:
            raise pl.ConfigError("GitHub only")
        if args.fixture:
            if not args.plan:
                raise pl.ConfigError("fixtures require --plan")
            prs, complete = json.loads(Path(args.fixture).read_text())["prs"], set()
        else:
            prs, complete = github_read(cfg)
        events = read_events(Path(args.lapsed)) if args.lapsed else []
        snapshot = None
        if args.holds:
            try:
                snapshot = read_holds(Path(args.holds), dt.datetime.now(dt.UTC))
            except (OSError, ValueError) as exc:
                print(f"stale-deadlines: hold snapshot UNKNOWN ({exc}); clearance omitted"[:500], file=sys.stderr)
        return run(settings, [(cfg, p) for p in prs], complete, events, args, snapshot=snapshot)
    except (pl.ConfigError, Unknown, RuntimeError, OSError, ValueError, KeyError, TypeError,
            subprocess.SubprocessError, yaml.YAMLError) as exc:
        print(f"stale-deadlines: UNKNOWN ({type(exc).__name__}: {exc})"[:500], file=sys.stderr)
        return 1


# ---------------------------------------------------------------- read (lifecycle reads, no new poller)

_GH_PRS = """
nameWithOwner
pullRequests(states: OPEN, first: %d, orderBy: {field: UPDATED_AT, direction: ASC}) {
  pageInfo { hasNextPage }
  nodes {
    id number isDraft updatedAt isCrossRepository headRefOid headRefName title body
    authorAssociation isInMergeQueue mergeQueueEntry { state } author { login __typename }
    labels(first: 20) { nodes { name } pageInfo { hasNextPage } }
    commits(last: 1) { nodes { commit { oid committedDate } } }
  }
}
"""


def github_read(cfg: pl.Config):
    parts = []
    for i, repo in enumerate(cfg.repos):
        owner, name = pl._split(repo)
        parts.append(f"r{i}: repository(owner: {owner}, name: {name}) {{ {_GH_PRS % cfg.max_prs_per_repo} }}")
    data = pl._graphql(cfg, "query { " + " ".join(parts) + " }")
    prs, complete = [], set()
    for i, repo in enumerate(cfg.repos):
        node = data.get(f"r{i}") or {}
        pulls = node.get("pullRequests") or {}
        if node.get("nameWithOwner") != repo or not isinstance(pulls.get("nodes"), list):
            continue
        if (pulls.get("pageInfo") or {}).get("hasNextPage") is False:
            complete.add(("github", repo))
        for p in pulls["nodes"]:
            try:
                subject_iri(p.get("id"))
            except Unknown:
                complete.discard(("github", repo))
                print(f"stale-deadlines: {repo}: unknown PR identity", file=sys.stderr)
                continue
            author, labels = p.get("author") or {}, p.get("labels") or {}
            commits = (p.get("commits") or {}).get("nodes") or []
            commit = commits[0].get("commit") or {} if commits else {}
            prs.append({"forge": "github", "repo": repo, "number": p["number"], "node_id": p.get("id"),
                        "draft": bool(p["isDraft"]),
                        "updated_at": p.get("updatedAt"), "cross_repository": p.get("isCrossRepository"),
                        "head_ref_oid": p.get("headRefOid"), "head_ref": p.get("headRefName"),
                        "head": p.get("headRefOid"), "title": p.get("title") or "", "body": p.get("body") or "",
                        "author": author.get("login"), "author_association": p.get("authorAssociation"),
                        "author_is_bot": author.get("__typename") == "Bot",
                        "labels": [n.get("name") for n in (labels or {}).get("nodes") or []],
                        "labels_complete": (isinstance(labels.get("nodes"), list) and
                                            (labels.get("pageInfo") or {}).get("hasNextPage") is False),
                        "merge_queue": pl._queue_state(p),
                        "last_commit_at": (commit.get("committedDate")
                                           if commit.get("oid") == p.get("headRefOid") else None)})
    return prs, complete


if __name__ == "__main__":
    raise SystemExit(main())
