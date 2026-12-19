"""Stale work producer: feed current forge observations to chaski-stale-work.

This is the producer half of docs/stale-work.md. It owns no tiers, routing,
alerts, recruitment or receipts table: ``chaski-stale-work`` (the consumer)
owns all of those. On the PR lifecycle emitter's schedule (no new poller) it
reads GitHub and Forgejo through the lifecycle configs and builds complete,
current observations for three subject kinds:

    pr      an open PR. Ready PRs use their latest activity; drafts use the
            head commit, as the stale-draft rule does (comments do not reset it).
    label   one subject per applied ``hold`` or ``blocked`` label, distinct from
            the PR, on the latest application's ``labeled_at`` clock.
    branch  a branch with explicit deleted, merged and has_open_pr booleans.

Held PRs and labels are never offered for recruitment (``trusted: false``).
An unreadable fact makes the observation UNKNOWN and it is not sent.

Activity: when a subject's clock changes or it leaves scope, the observation
goes to the consumer, and the returned ``expires_at`` replaces (null retracts)
the subject's ROOT ``https://quipu.dev/ontology/expiresAt`` fact, conditional
on the fact read just before. Lapse: each delivered ``entity.lapsed`` push is
passed through with this tick's fresh observation and a fresh read of the
current fact's fact_tx and expires_at, never copied from the event. A returned
receipt is applied only if the fact still matches ``if_fact_tx`` and the
observation is unchanged; then the push is acknowledged. A nonzero consumer
exit, an unreadable fact or a failed conditional write is UNKNOWN: the push
stays pending and is retried next tick.

Fact reads and writes go through a deployment-supplied ``facts`` command
(see docs/stale-deadlines.md); this module makes no Quipu write of its own.
Disabled by default.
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
import pr_lifecycle as pl
from chaski_version import add_version_argument

EXPIRES_AT = "https://quipu.dev/ontology/expiresAt"
LAPSE_TYPE = "entity.lapsed"
CONSUMER_LABELS = ("hold", "blocked")  # the only label subjects chaski-stale-work accepts
# Label names that veto recruitment in the consumer contract (case and ":suffix" ignored).
VETO_LABELS = frozenset({"hold", "held", "blocked", "parked", "decision", "desk", "needs-stiwi",
                         "operator-hold"})
HOLDS_MAX_AGE = dt.timedelta(minutes=5)
MAX_PENDING = 500


class Unknown(RuntimeError):
    """A fact, consumer answer or state file that cannot be trusted this tick."""


@dataclass(frozen=True)
class Settings:
    enabled: bool = False
    ns: str = graph_sink.NS
    consumer: tuple[str, ...] = ()
    facts: tuple[str, ...] = ()
    state: str | None = None
    timeout_s: int = 30
    max_branches_per_repo: int = 100
    held_labels: frozenset[str] = field(default_factory=frozenset)


def load_settings(path: Path | str) -> Settings:
    doc = yaml.safe_load(Path(path).read_text()) or {}
    if not isinstance(doc, dict):
        raise pl.ConfigError("settings must be a mapping")
    known = {"enabled", "ns", "consumer", "facts", "state", "timeout_s", "max_branches_per_repo",
             "held_labels"}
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
    ns = doc.get("ns", graph_sink.NS)
    if not isinstance(ns, str) or not re.fullmatch(r"https?://[^\s<>\"{}|^`\\]+[/#]", ns):
        raise pl.ConfigError("ns must be an absolute http(s) IRI ending in / or #")
    labels = doc.get("held_labels", [])
    if not isinstance(labels, list) or not all(isinstance(s, str) and s.strip() for s in labels):
        raise pl.ConfigError("held_labels must be a list of non-empty strings")

    def bounded(key, default, hi):
        v = doc.get(key, default)
        if type(v) is not int or not 1 <= v <= hi:
            raise pl.ConfigError(f"{key} must be an integer 1..{hi}")
        return v

    return Settings(enabled=enabled, ns=ns, consumer=argvs["consumer"], facts=argvs["facts"], state=state,
                    timeout_s=bounded("timeout_s", 30, 120),
                    max_branches_per_repo=bounded("max_branches_per_repo", 100, 100),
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


def subject_iri(settings: Settings, forge: str, repo: str, *, pr: int | None = None,
                label: str | None = None, branch: str | None = None) -> str:
    """Stable subject IRIs. Branch names are hashed: they are not IRI-safe."""
    if forge not in ("github", "forgejo") or not pl.REPO_RE.fullmatch(repo):
        raise ValueError("invalid forge repository")
    if branch is not None:
        return f"{settings.ns}forge-branch/{forge}/{repo}/{hashlib.sha256(branch.encode()).hexdigest()[:32]}"
    base = f"{settings.ns}forge-pr/{forge}/{repo}/{int(pr)}"
    return base if label is None else f"{base}/label/{label}"


def _veto(label: str) -> bool:
    return label.partition(":")[0].strip().casefold() in VETO_LABELS


def hold_names(cfg: pl.Config, settings: Settings, pr: dict) -> list[str] | None:
    """Current hold labels; None when labels are unreadable (held, details UNKNOWN)."""
    if pr.get("labels_complete") is False:
        return None
    names = cfg.hold_labels | settings.held_labels | set(CONSUMER_LABELS)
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


def labeled_at(events, label: str, complete: bool) -> dt.datetime | None:
    """The latest application of ``label``, or None (UNKNOWN). Truncated is UNKNOWN."""
    if not complete or not isinstance(events, list):
        return None
    latest = None
    for row in events:
        if not isinstance(row, dict) or row.get("label") != label or row.get("added") is not True:
            continue
        at = _stamp(row.get("at"))
        if at is None:
            return None
        latest = at if latest is None or at > latest else latest
    return latest


def pr_observations(cfg: pl.Config, settings: Settings, pr: dict,
                    snapshot: Holds | None = None) -> tuple[dict[str, dict], set[str]]:
    """(subject -> current observation, UNKNOWN subjects) for one open PR.

    ``held`` and ``operator_hold`` are true when a hold is known. They are
    false only when complete labels and a fresh, complete hold snapshot both
    confirm clearance. Otherwise they are omitted. Clearance is never inferred.
    """
    forge, repo, number = pr.get("forge", "github"), pr["repo"], pr["number"]
    subject = subject_iri(settings, forge, repo, pr=number)
    if (pr.get("author_is_bot") or (pr.get("author") or "").endswith("[bot]")
            or pl.skipped(cfg, {**pr, "draft": False}) or pl.queued(pr)):
        return {}, set()
    out, unknown = {}, set()
    holds = hold_names(cfg, settings, pr)
    head = pr.get("head")
    base = {"forge": forge, "repo": repo, "pr": number, "state": "open"}
    if holds is not None and isinstance(pr.get("labels"), list) and all(
            isinstance(n, str) and n.strip() for n in pr["labels"]):
        base["labels"] = list(pr["labels"])  # only a complete list; unknown labels are omitted
    key = f"{repo if forge == 'github' else f'{forge}:{repo}'}#{number}"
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
    if holds is None:
        unknown.update(subject_iri(settings, forge, repo, pr=number, label=n) for n in CONSUMER_LABELS)
        return out, unknown
    complete = pr.get("hold_events_complete") is True
    for name in CONSUMER_LABELS:
        label_subject = subject_iri(settings, forge, repo, pr=number, label=name)
        if name not in holds:
            out[label_subject] = {**base, "kind": "label", "subject": label_subject, "label": name,
                                  "applied": False, "trusted": False}
            continue
        at = labeled_at(pr.get("hold_events"), name, complete)
        if at is None:
            unknown.add(label_subject)
            continue
        out[label_subject] = {**base, "kind": "label", "subject": label_subject, "label": name,
                              "applied": True, "labeled_at": _utc(at), "trusted": False, "held": True}
    return out, unknown


def branch_observation(cfg: pl.Config, settings: Settings, branch: dict) -> tuple[dict | None, bool]:
    """(observation or None when out of scope, UNKNOWN)."""
    name = branch["name"]
    if (branch.get("default") or branch.get("protected") is True
            or any(name.startswith(p) for p in cfg.skip_branch_prefixes)):
        return None, False
    open_pr, at = branch.get("open_pr"), _stamp(branch.get("last_commit_at"))
    if type(open_pr) is not bool or (not open_pr and at is None):
        return None, True
    forge = branch.get("forge", "github")
    row = {"kind": "branch", "subject": subject_iri(settings, forge, branch["repo"], branch=name),
           "forge": forge, "repo": branch["repo"], "branch": name, "deleted": False, "merged": False,
           "has_open_pr": open_pr, "labels": [], "trusted": False}
    if at is not None:
        row["last_activity"] = _utc(at)
    return row, False


def observe(settings: Settings, prs, branches, snapshot: Holds | None = None) -> tuple[dict[str, dict], set[str]]:
    current, unknown = {}, set()
    for cfg, pr in prs:
        rows, missing = pr_observations(cfg, settings, pr, snapshot)
        current.update(rows)
        unknown |= missing
    for cfg, branch in branches:
        row, missing = branch_observation(cfg, settings, branch)
        if row:
            current[row["subject"]] = row
        elif missing:
            unknown.add(subject_iri(settings, branch.get("forge", "github"), branch["repo"],
                                    branch=branch["name"]))
    return current, unknown


def departed(row: dict) -> dict:
    """The out-of-scope observation for a subject absent from a complete read."""
    if row["kind"] == "branch":
        return {**row, "deleted": True}
    return {**row, "state": "closed"}


def origin(settings: Settings, subject: str) -> tuple[str, str] | None:
    for kind in ("forge-pr/", "forge-branch/"):
        prefix = settings.ns + kind
        if subject.startswith(prefix):
            parts = subject[len(prefix):].split("/")
            if len(parts) >= 4 and parts[0] in ("github", "forgejo"):
                return parts[0], f"{parts[1]}/{parts[2]}"
    return None


def fingerprint(row: dict) -> str:
    """Only the clock and scope: other changes (labels, head) must not reset tiers."""
    clock = [row.get(k) for k in ("kind", "last_activity", "labeled_at", "applied", "state",
                                  "has_open_pr", "deleted", "merged")]
    return hashlib.sha256(json.dumps(clock, separators=(",", ":")).encode()).hexdigest()


# ---------------------------------------------------------------- facts and consumer

class CommandFacts:
    """The deployment's authenticated ROOT fact port, one JSON request per call.

    ``{"op":"read","subject","predicate"}`` -> ``{"fact_tx":int,"expires_at":str}`` or null.
    ``{"op":"replace","subject","predicate","expires_at":str|null,"if_fact_tx":int|null}``
    -> ``{"applied":bool}``; false means the current fact did not match.
    """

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

    def read(self, subject: str) -> dict | None:
        out = self._call({"op": "read", "subject": subject, "predicate": EXPIRES_AT})
        if out is None:
            return None
        if (not isinstance(out, dict) or type(out.get("fact_tx")) is not int or out["fact_tx"] < 1
                or _stamp(out.get("expires_at")) is None):
            raise Unknown("facts read answer invalid")
        return {"fact_tx": out["fact_tx"], "expires_at": out["expires_at"]}

    def replace(self, subject: str, expires_at: str | None, if_fact_tx: int | None) -> bool:
        out = self._call({"op": "replace", "subject": subject, "predicate": EXPIRES_AT,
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
    value = answer.get("expires_at")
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

def activity(settings, facts, consume, current, unknown, complete, state, log) -> None:
    """Send changed or departed subjects; conditionally replace or retract their fact."""
    sent = state["sent"]
    for subject in sorted(set(current) | set(sent)):
        if subject in unknown:
            continue
        row = current.get(subject)
        if row is None:
            if origin(settings, subject) not in complete:
                continue  # absent from an incomplete read is UNKNOWN, not departed
            row = departed(sent[subject]["row"])
        mark = fingerprint(row)
        if sent.get(subject, {}).get("fingerprint") == mark:
            continue
        try:
            fact = facts.read(subject)
            deadline = _deadline(consume({"type": "activity", "complete": True, "current": row}), subject)
            if not (deadline is None and fact is None):
                if not facts.replace(subject, deadline, fact["fact_tx"] if fact else None):
                    raise Unknown("fact changed before replacement")
        except Unknown as exc:
            log(f"activity {subject}: UNKNOWN ({exc}); retried next tick")
            continue
        if subject in current:
            sent[subject] = {"fingerprint": mark, "row": row}
        else:
            sent.pop(subject, None)


def lapse_subject(event) -> str | None:
    if not isinstance(event, dict) or event.get("type") != LAPSE_TYPE:
        return None
    subject, payload = event.get("subject"), event.get("payload")
    if not isinstance(subject, str) or not isinstance(payload, dict) or payload.get("predicate") != EXPIRES_AT:
        return None
    return subject


def lapses(settings, facts, consume, current, unknown, complete, state, events, log) -> int:
    """Pass each lapse to the consumer with fresh facts; acknowledge only after the receipt applies."""
    pending = [e for e in state["pending"] + list(events) if lapse_subject(e)]
    keep, acked = [], 0
    for event in pending:
        subject = lapse_subject(event)
        if origin(settings, subject) is None:
            continue  # another producer's subject
        row = current.get(subject)
        absent = row is None and subject not in unknown and origin(settings, subject) in complete
        if absent and subject in state["sent"]:
            row = departed(state["sent"][subject]["row"])
        if row is None and not absent:
            keep.append(event)  # UNKNOWN current state: retry, never guess
            continue
        try:
            fact = facts.read(subject)
            if fact is None:
                acked += 1  # the fact was retracted: confirmed supersession
                continue
            if row is None:
                raise Unknown("out of scope with a live fact; activity retracts it first")
            source = {"type": LAPSE_TYPE, "subject": subject, "payload": event["payload"], "complete": True,
                      "current": {**row, "fact_tx": fact["fact_tx"], "expires_at": fact["expires_at"]}}
            receipt = consume(source)
            if receipt.get("ignored") is True:
                acked += 1
                continue
            if receipt.get("if_fact_tx") != fact["fact_tx"]:
                raise Unknown("receipt does not name the current fact")
            deadline = _deadline(receipt, subject)
            if not facts.replace(subject, deadline, receipt["if_fact_tx"]) and facts.read(subject) == fact:
                raise Unknown("conditional replacement refused")
            # A refused replacement over a changed fact is a confirmed supersession.
        except (Unknown, KeyError, TypeError) as exc:
            log(f"lapse {subject}: UNKNOWN ({exc}); retried next tick")
            keep.append(event)
            continue
        acked += 1
    state["pending"] = keep[-MAX_PENDING:]
    return acked


def run(settings: Settings, prs, branches, complete, events, args, *, facts=None, consume=None,
        out=None, snapshot: Holds | None = None) -> int:
    out = out or sys.stdout

    def log(message):
        print(f"stale-deadlines: {message}"[:500], file=sys.stderr)

    current, unknown = observe(settings, prs, branches, snapshot)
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
    activity(settings, facts, consume, current, unknown, complete, state, log)
    acked = lapses(settings, facts, consume, current, unknown, complete, state, events, log)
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
    ap.add_argument("--config", action="append", required=True,
                    help="a chaski-pr-lifecycle config; repeat for GitHub and Forgejo")
    ap.add_argument("--fixture", help="JSON {prs, branches, complete}; no network")
    ap.add_argument("--lapsed", help="JSONL of delivered entity.lapsed pushes for this tick")
    ap.add_argument("--holds", help="fresh complete hold snapshot JSON; without it clearance is omitted")
    ap.add_argument("--plan", action="store_true", help="print current observations; send and write nothing")
    args = ap.parse_args(argv)
    try:
        settings = load_settings(args.settings)
        configs = [pl.load_config(c) for c in args.config]
        if len({c.forge for c in configs}) != len(configs):
            raise pl.ConfigError("one config per forge")
        if args.fixture:
            by_forge = {c.forge: c for c in configs}
            doc = json.loads(Path(args.fixture).read_text())
            prs = [(by_forge[p.get("forge", "github")], p) for p in doc.get("prs", [])]
            branches = [(by_forge[b.get("forge", "github")], b) for b in doc.get("branches", [])]
            complete = {tuple(c.split(":", 1)) if ":" in c else ("github", c) for c in doc.get("complete", [])}
        else:
            prs, branches, complete = read_all(configs, settings)
        events = read_events(Path(args.lapsed)) if args.lapsed else []
        snapshot = None
        if args.holds:
            try:
                snapshot = read_holds(Path(args.holds), dt.datetime.now(dt.UTC))
            except (OSError, ValueError) as exc:
                print(f"stale-deadlines: hold snapshot UNKNOWN ({exc}); clearance omitted"[:500], file=sys.stderr)
        return run(settings, prs, branches, complete, events, args, snapshot=snapshot)
    except (pl.ConfigError, Unknown, RuntimeError, OSError, ValueError, KeyError, TypeError,
            subprocess.SubprocessError, yaml.YAMLError) as exc:
        print(f"stale-deadlines: UNKNOWN ({type(exc).__name__}: {exc})"[:500], file=sys.stderr)
        return 1


# ---------------------------------------------------------------- read (lifecycle reads, no new poller)

_GH_PRS = ("pullRequests(states: OPEN, first: %(n)d, orderBy: {field: UPDATED_AT, direction: ASC}) "
           "{ pageInfo { hasNextPage } nodes { number isDraft updatedAt isCrossRepository headRefOid "
           "headRefName title body authorAssociation isInMergeQueue mergeQueueEntry { state } "
           "author { login __typename } labels(first: 20) { nodes { name } pageInfo { hasNextPage } } "
           "commits(last: 1) { nodes { commit { oid committedDate } } } "
           "timelineItems(itemTypes: [LABELED_EVENT], last: 50) { pageInfo { hasPreviousPage } "
           "nodes { ... on LabeledEvent { createdAt label { name } } } } } } "
           "defaultBranchRef { name } "
           "refs(refPrefix: \"refs/heads/\", first: %(b)d) { pageInfo { hasNextPage } nodes { name "
           "target { ... on Commit { committedDate } } associatedPullRequests(states: OPEN, first: 1) "
           "{ totalCount } } }")


def github_read(cfg: pl.Config, settings: Settings) -> tuple[list[dict], list[dict], set]:
    """Open PRs (least recently updated first) and branches, plus complete repos."""
    parts = []
    for i, repo in enumerate(cfg.repos):
        owner, name = pl._split(repo)
        parts.append(f"r{i}: repository(owner: {owner}, name: {name}) {{ "
                     f"{_GH_PRS % {'n': cfg.max_prs_per_repo, 'b': settings.max_branches_per_repo}} }}")
    data = pl._graphql(cfg, "query { " + " ".join(parts) + " }")
    prs, branches, complete = [], [], set()
    for i, repo in enumerate(cfg.repos):
        node = data.get(f"r{i}")
        if not isinstance(node, dict):
            print(f"stale-deadlines: {repo}: unreadable (unknown)", file=sys.stderr)
            continue
        pulls, refs = node.get("pullRequests") or {}, node.get("refs") or {}
        if not (pulls.get("pageInfo") or {}).get("hasNextPage") and not (refs.get("pageInfo") or {}).get("hasNextPage"):
            complete.add(("github", repo))
        for p in pulls.get("nodes") or []:
            author, labels = p.get("author") or {}, p.get("labels")
            commits = (p.get("commits") or {}).get("nodes") or []
            commit = commits[0].get("commit") or {} if commits else {}
            timeline = p.get("timelineItems") or {}
            prs.append({"forge": "github", "repo": repo, "number": p["number"], "draft": bool(p["isDraft"]),
                        "updated_at": p.get("updatedAt"), "cross_repository": p.get("isCrossRepository"),
                        "head_ref_oid": p.get("headRefOid"), "head_ref": p.get("headRefName"),
                        "head": p.get("headRefOid"), "title": p.get("title") or "", "body": p.get("body") or "",
                        "author": author.get("login"), "author_association": p.get("authorAssociation"),
                        "author_is_bot": author.get("__typename") == "Bot",
                        "labels": [n.get("name") for n in (labels or {}).get("nodes") or []],
                        "labels_complete": bool(isinstance(labels, dict) and not
                                                (labels.get("pageInfo") or {}).get("hasNextPage")),
                        "merge_queue": pl._queue_state(p),
                        "last_commit_at": (commit.get("committedDate")
                                           if commit.get("oid") == p.get("headRefOid") else None),
                        "hold_events": [{"label": (n.get("label") or {}).get("name"), "added": True,
                                         "at": n.get("createdAt")} for n in timeline.get("nodes") or []],
                        "hold_events_complete": isinstance(timeline, dict) and
                        (timeline.get("pageInfo") or {}).get("hasPreviousPage") is False})
        default = (node.get("defaultBranchRef") or {}).get("name")
        for ref in refs.get("nodes") or []:
            count = (ref.get("associatedPullRequests") or {}).get("totalCount")
            branches.append({"forge": "github", "repo": repo, "name": ref["name"],
                             "default": ref["name"] == default,
                             "last_commit_at": (ref.get("target") or {}).get("committedDate"),
                             "open_pr": None if type(count) is not int else count > 0})
    return prs, branches, complete


def forgejo_read(cfg: pl.Config, settings: Settings, get=pl._forgejo_get) -> tuple[list[dict], list[dict], set]:
    prs, branches, complete = [], [], set()
    for repo in cfg.repos:
        root = f"repos/{repo}"
        pulls = pl._forgejo_pages(cfg, root + "/pulls?state=open", get)
        heads = set()
        for p in pulls:
            head = p.get("head") or {}
            if not isinstance(head.get("ref"), str):
                raise ValueError("Forgejo PR head unreadable")
            source = (head.get("repo") or {}).get("full_name")
            if source in (None, repo):
                heads.add(head["ref"])  # an unknown source repository keeps the branch active
            labels = pl._rest_labels(p)
            row = {"forge": "forgejo", "repo": repo, "number": p["number"], "draft": p.get("draft", False),
                   "updated_at": p.get("updated_at"), "head": head.get("sha"), "head_ref_oid": head.get("sha"),
                   "head_ref": head["ref"], "title": p.get("title") or "", "body": p.get("body") or "",
                   "author": (p.get("user") or {}).get("login"),
                   "author_is_bot": (p.get("user") or {}).get("type") == "bot",
                   "labels": labels or [], "labels_complete": labels is not None}
            if pl.skipped(cfg, {**row, "draft": False}):
                prs.append(row)
                continue
            if row["draft"]:
                commit = get(cfg, f"{root}/git/commits/{row['head']}")
                row["last_commit_at"] = ((commit.get("commit") or {}).get("committer") or {}).get("date") \
                    if isinstance(commit, dict) else None
            if hold_names(cfg, settings, row) != []:
                timeline = pl._forgejo_pages(cfg, f"{root}/issues/{p['number']}/timeline", get)
                row["hold_events"] = [{"label": (t.get("label") or {}).get("name"), "added": t.get("body") == "1",
                                       "at": t.get("created_at")} for t in timeline if t.get("type") == "label"]
                row["hold_events_complete"] = True
            prs.append(row)
        listed = pl._forgejo_pages(cfg, root + "/branches", get)
        info = get(cfg, root)
        default = info.get("default_branch") if isinstance(info, dict) else None
        if not isinstance(default, str):
            raise ValueError("Forgejo default branch unreadable")
        for b in listed[:settings.max_branches_per_repo]:
            branches.append({"forge": "forgejo", "repo": repo, "name": b["name"], "default": b["name"] == default,
                             "protected": b.get("protected"), "open_pr": b["name"] in heads,
                             "last_commit_at": (b.get("commit") or {}).get("timestamp")})
        if len(listed) <= settings.max_branches_per_repo:  # bounded pages raise rather than truncate
            complete.add(("forgejo", repo))
    return prs, branches, complete


def read_all(configs: list[pl.Config], settings: Settings):
    prs, branches, complete = [], [], set()
    for cfg in configs:
        p, b, c = forgejo_read(cfg, settings) if cfg.forge == "forgejo" else github_read(cfg, settings)
        prs += [(cfg, x) for x in p]
        branches += [(cfg, x) for x in b]
        complete |= c
    return prs, branches, complete




if __name__ == "__main__":
    raise SystemExit(main())
