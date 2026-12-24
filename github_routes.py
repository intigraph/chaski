#!/usr/bin/env python3
"""GitHub routing rules: GitHub activity facts in Quipu -> work requests.

An incremental verdict adapter (`trigger: changes`, docs/github-routing.md).
It reads the append-only `aegis:GitHubActivity` records that camayoc's GitHub
ingress writes into ONE `github` graph (camayoc docs/design/github-ingress.md),
plus agent review verdict records, and decides per work item:

    WAIT   not yet (CI pending, review timer running, merge lane busy)
    READY  emit ONE work request for this (repo, subject, revision, kind)

The rules, all declared in one YAML file (github-routing.example.yaml):

  review   PR open, not draft, CI green on its head, and no non-author review
           of that head for `review_after_minutes`.
  merge    An approving verdict from an agent other than the PR's author agent
           and CI green, both on the SAME head. Goes through ONE serialized
           merge lane per repository: one merge in flight, `spacing_minutes`
           between merges, head-of-line by approval time.
  outside-contribution
           The same condition when the PR author is not a declared member.
           Never a merge job: routed to the administrator.
  triage   The latest run of a workflow on the default branch is red.
  install / announce
           A release was published (per-repo job list).
  release-assets
           OFF unless listed in a repo's enabled_kinds. ONE judgment request
           per published release: READY on the first completion of the
           repo's `release_assets.trigger_check_run` on the release tag's
           commit (tag push fact refs/tags/<tag> -> after sha), else at
           published + `backstop_minutes`, the only time arm. The check run
           and the backstop share one item key, so they never both file.

Idempotency: the item key names (kind, repo, subject, revision) and the event
id is a hash of the key, so one request exists per (repo, PR, head sha, kind)
whatever the replays. The adapter is stateless and writes nothing: it reads
Quipu and, read-only, the work ledger's merge-lane table.

A failed or truncated read raises, so chaski records UNKNOWN and keeps every
previous verdict. "Could not look" never rounds to "nothing to do".
"""
from __future__ import annotations

import argparse
from chaski_version import add_version_argument
import hashlib
import json
import os
import re
import sqlite3
import sys
import tempfile
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

import yaml

from forge_providers import provider_for

AEGIS = "http://aegis.gastown.local/ontology/"

# Read-only ownership crosswalk a389be53; unmapped GitHub terms stay explicit
# historical read references pending the vocabulary-owner child. No writer uses it.
_READ_TERMS = {'Verdict': 'https://w3id.org/intigraph/quipu/ns#Verdict',
 'commitSha': 'https://w3id.org/intigraph/camayoc/delivery/ns#commitSha',
 'evidenceHash': 'https://w3id.org/intigraph/camayoc/core/ns#evidenceHash',
 'occurredAt': 'https://w3id.org/intigraph/camayoc/delivery/ns#occurredAt',
 'outcome': 'https://w3id.org/intigraph/camayoc/core/ns#outcome',
 'predicateId': 'https://w3id.org/intigraph/camayoc/core/ns#predicateId',
 'reviewState': 'https://w3id.org/intigraph/camayoc/delivery/ns#reviewState',
 'signature': 'https://w3id.org/intigraph/camayoc/core/ns#signature',
 'targetRef': 'https://w3id.org/intigraph/camayoc/core/ns#targetRef',
 'tier': 'https://w3id.org/intigraph/camayoc/core/ns#tier',
 'verifier': 'https://w3id.org/intigraph/camayoc/core/ns#verifier'}


def _read_pattern(subject, name, obj):
    legacy = AEGIS + name
    canonical = _READ_TERMS.get(name)
    if canonical is None:
        return f"{subject} <{legacy}> {obj} . "
    return (f"{{ {{ {subject} <{canonical}> {obj} }} UNION "
            f"{{ {subject} <{legacy}> {obj} }} }} ")


def _read_class(subject, name):
    canonical = _READ_TERMS.get(name)
    legacy = f"{subject} a <{AEGIS + name}> . "
    return (f"{{ {{ {subject} a <{canonical}> }} UNION {{ {legacy} }} }} "
            if canonical is not None else legacy)
SCHEMA = "chaski.github.work-request/v1"
WAIT, READY = "WAIT", "READY"
KINDS = ("review", "merge", "outside-contribution", "triage", "install", "announce", "conflict", "merge-stalled",
         "release-assets")
# Kinds a repo gets when it does not list enabled_kinds. release-assets is
# opt-in only (aegis-7zkl): it must be named explicitly to run anywhere.
OPT_IN_KINDS = ("release-assets",)
DEFAULT_KINDS = tuple(k for k in KINDS if k not in OPT_IN_KINDS)
RELEASE_JOBS = ("install", "announce")
GREEN = {"success", "skipped", "neutral"}
RED = {"failure", "timed_out", "startup_failure", "cancelled_by_failure"}
TERMINAL_RUN = "completed"
REPO = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")
LOGIN = re.compile(r"^[A-Za-z0-9_.\[\]-]{1,64}$")
IRI = re.compile(r"^https?://[^<>\s\"{}|\\^`]+$")
SHA = re.compile(r"^[0-9a-f]{40}$")
# Review verdicts are quipu SIGNED verdicts (aegis:Verdict): predicate, target,
# outcome, evidence hash, tier and verifier are sealed by aegis:signature and
# checked by quipu's /verdict/verify against the verifier registry. Only
# `trusted` counts; an unsigned or untrusted record is no verdict at all.
REVIEW_PREDICATE = "chaski:github:pr-review/v1"
VERDICT_OUTCOMES = {"satisfied": "approve", "unsatisfied": "changes"}
TARGET = re.compile(r"^github:pr:([A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+)#([1-9][0-9]*)@([0-9a-f]{40})$")
AMBIGUOUS = object()  # a PR with two declared author agents: unknown, never a fallback
LANE_RECHECK_S = 300
# Quipu read bounds. The client deadline stays well below the server's 15 s
# query deadline, so a slow read fails here first and the emitter backs off.
QUIPU_TIMEOUT_S = 5.0
QUIPU_SERVER_DEADLINE_S = 15.0
ACTIVITY_LIMIT = 10000   # activities per repository snapshot; more is UNKNOWN
SLICE_TARGET = 2000      # activities one slice is planned to hold
SLICE_LIMIT = 4000       # rows one slice may return; more is truncation, so UNKNOWN
KEYED_LIMIT = 1000       # rows per exact-key lookup (verdicts, authors, repositories)
VALUES_MAX = 50          # exact keys per lookup; larger sets are read in chunks
# Kinds whose rules read PR state, signed verdicts and author agents. A repo
# with none of them (e.g. triage only) never issues the verdict/author reads.
PR_KINDS = ("review", "merge", "outside-contribution", "conflict", "merge-stalled")
# The only subject types the triage rule reads.
TRIAGE_TYPES = ("GitHubWorkflowRun", "GitHubCheckRun")
PR_CHECK_TYPES = (*TRIAGE_TYPES, "GitHubPullRequest")
# Every type camayoc's GitHub shapes declare. An activity about any other type is
# counted but not read, so the read ends as incomplete until the type is added.
GITHUB_TYPES = ("GitHubActivity", "GitHubBranch", "GitHubCheckRun", "GitHubCheckSuite", "GitHubComment",
                "GitHubDiscussion", "GitHubIssue", "GitHubLabel", "GitHubPullRequest", "GitHubPush",
                "GitHubRelease", "GitHubRepository", "GitHubReview", "GitHubWorkflowRun")


class ConfigError(ValueError):
    pass


class FactsUnknown(RuntimeError):
    """The facts could not be read completely. The caller reports UNKNOWN."""


# --------------------------------------------------------------------------- config

DEFAULTS = {
    "enabled_kinds": list(DEFAULT_KINDS),
    "default_branch": "main",
    "review_after_minutes": 15,
    "required_checks": [],
    "approval_sources": ["verdict"],
    "merge": {"enabled": True, "spacing_minutes": 10, "lease_minutes": 75},
    "triage": {"enabled": True, "forgejo_url": None},
    "stale_prs": {"enabled": False, "approved_after_minutes": 120},
    "release": {"jobs": list(RELEASE_JOBS), "include_prereleases": False, "window_hours": 24},
    "release_assets": {"trigger_check_run": None, "backstop_minutes": 180},
}


@dataclass
class RepoConfig:
    name: str
    default_branch: str
    review_after_s: int
    required_checks: tuple[str, ...]
    approval_sources: tuple[str, ...]
    merge_enabled: bool
    spacing_s: int
    lease_s: int
    triage_enabled: bool
    release_jobs: tuple[str, ...]
    include_prereleases: bool
    release_window_s: int
    enabled_kinds: tuple[str, ...] = DEFAULT_KINDS
    stale_prs_enabled: bool = False
    approved_after_s: int = 7200
    asset_trigger: str | None = None
    asset_backstop_s: int = 10800
    forgejo_url: str | None = None


@dataclass
class Config:
    graph: str
    administrator: str
    members: frozenset[str]
    ledger: Path | None
    window_days: int
    repos: dict[str, RepoConfig]
    raw: dict = field(default_factory=dict)
    review_predicate: str = REVIEW_PREDICATE

    def is_member(self, login: str | None) -> bool:
        return bool(login) and login.lower() in self.members


def _section(base: dict, override: dict | None, key: str) -> dict:
    if override is None:
        return dict(base)
    if not isinstance(override, dict):
        raise ConfigError(f"{key} must be a mapping")
    unknown = set(override) - set(base)
    if unknown:
        raise ConfigError(f"{key}: unknown field(s) {sorted(unknown)}")
    return {**base, **override}


def _int(value, key, low, high):
    if type(value) is not int or not low <= value <= high:
        raise ConfigError(f"{key} must be an integer in [{low}, {high}]")
    return value


def load_config(path: Path | str) -> Config:
    doc = yaml.safe_load(Path(path).read_text()) or {}
    return parse_config(doc)


def render_reviewers(doc: dict, roster: dict) -> dict:
    """Render an enabled crew_reviews block from a local crew snapshot."""
    if (not isinstance(roster, dict) or roster.get("version") != 1
            or roster.get("scope") != "local" or roster.get("complete") is not True
            or not isinstance(roster.get("agents"), list)):
        raise ConfigError("complete local crew registry required")
    roles = {}
    for row in roster["agents"]:
        name = row.get("name") if isinstance(row, dict) else None
        if not isinstance(name, str) or name.lower() in roles:
            raise ConfigError("invalid or ambiguous crew identity")
        roles[name.lower()] = (name, row.get("tree_role"))
    crew = doc.get("crew_reviews") if isinstance(doc, dict) else None
    if not isinstance(crew, dict) or crew.get("enabled") is not True:
        raise ConfigError("rendering requires enabled crew reviews")
    candidates = crew.get("reviewers")
    _validate_reviewers(candidates)
    # The routing observation matches registry names exactly.
    kept = {}
    for candidate in candidates:
        name, role = roles.get(candidate.lower(), (candidate, None))
        if role != "lead":
            kept[name] = role
    rendered = dict(crew, reviewers=list(kept), reviewer_roles=kept)
    parse_config(dict(doc, crew_reviews=rendered))
    return rendered


def _validate_reviewers(reviewers):
    if (not isinstance(reviewers, list) or not reviewers or len(reviewers) > 64
            or any(not isinstance(r, str) or not LOGIN.fullmatch(r) for r in reviewers)
            or len({r.lower() for r in reviewers}) != len(reviewers)):
        raise ConfigError("crew reviews require an explicitly admitted reviewer pool")


def parse_config(doc: dict) -> Config:
    if not isinstance(doc, dict) or doc.get("version") != 1:
        raise ConfigError("config needs version: 1")
    crew = doc.get("crew_reviews") or {}
    if (not isinstance(crew, dict) or set(crew) - {"enabled", "sdk_sha256", "st_bin", "reviewers", "reviewer_roles"}
            or type(crew.get("enabled", False)) is not bool):
        raise ConfigError("crew_reviews requires an explicit boolean enabled flag")
    if crew.get("enabled") and not re.fullmatch(r"[0-9a-f]{64}", str(crew.get("sdk_sha256", ""))):
        raise ConfigError("crew reviews require an admitted routing SDK digest")
    if crew.get("enabled"):
        reviewers = crew.get("reviewers")
        _validate_reviewers(reviewers)
        roles = crew.get("reviewer_roles")
        if (not isinstance(roles, dict) or set(roles) != set(reviewers)
                or any(role not in ("worker", "administrator") for role in roles.values())):
            raise ConfigError("crew reviews require a known non-lead tree role for each reviewer")
    if "st_bin" in crew and (not isinstance(crew["st_bin"], str) or not crew["st_bin"]
                             or any(c in crew["st_bin"] for c in ('\0', '\n', '\r'))):
        raise ConfigError("crew review st_bin must name one executable")
    known = {"version", "graph", "administrator", "members", "ledger", "window_days", "defaults", "repos",
             "work_items", "spawner", "review_predicate", "crew_reviews", "release_assets"}
    if set(doc) - known:
        raise ConfigError(f"unknown top-level field(s) {sorted(set(doc) - known)}")
    graph = doc.get("graph")
    if not isinstance(graph, str) or not IRI.match(graph):
        raise ConfigError("graph must be the github graph IRI")
    admin = doc.get("administrator")
    if not isinstance(admin, str) or not LOGIN.match(admin):
        raise ConfigError("administrator must name the administrator agent")
    members = doc.get("members")
    if not isinstance(members, list) or not members or any(
            not isinstance(m, str) or not LOGIN.match(m) for m in members):
        raise ConfigError("members must list the GitHub logins whose PRs may be merged by the lane;"
                          " every other author is an outside contribution")
    defaults = doc.get("defaults") or {}
    if not isinstance(defaults, dict):
        raise ConfigError("defaults must be a mapping")
    base = {k: (_section(v, defaults.get(k), f"defaults.{k}") if isinstance(v, dict) else defaults.get(k, v))
            for k, v in DEFAULTS.items()}
    if set(defaults) - set(DEFAULTS):
        raise ConfigError(f"defaults: unknown field(s) {sorted(set(defaults) - set(DEFAULTS))}")
    repos_doc = doc.get("repos")
    if not isinstance(repos_doc, dict) or not repos_doc:
        raise ConfigError("repos must name at least one owner/name")
    repos = {}
    for name, override in repos_doc.items():
        if not isinstance(name, str) or not REPO.match(name):
            raise ConfigError(f"repo {name!r} is not owner/name")
        override = override or {}
        if not isinstance(override, dict) or set(override) - set(DEFAULTS):
            raise ConfigError(f"repos.{name}: unknown field(s)")
        merged = {k: (_section(base[k], override.get(k), f"repos.{name}.{k}") if isinstance(base[k], dict)
                      else override.get(k, base[k])) for k in DEFAULTS}
        repos[name] = _repo_config(name, merged)
    checker = doc.get("release_assets")
    if checker is not None or any("release-assets" in r.enabled_kinds for r in repos.values()):
        _checker_config(checker)
    ledger = doc.get("ledger")
    if ledger is not None and not isinstance(ledger, str):
        raise ConfigError("ledger must be a path")
    predicate = doc.get("review_predicate", REVIEW_PREDICATE)
    if not isinstance(predicate, str) or not re.fullmatch(r"[A-Za-z0-9_.:/#-]{1,200}", predicate):
        raise ConfigError("review_predicate must be the predicate id review verdicts are signed for")
    return Config(graph=graph, administrator=admin, members=frozenset(m.lower() for m in members),
                  ledger=Path(ledger).expanduser() if ledger else None,
                  window_days=_int(doc.get("window_days", 30), "window_days", 1, 365),
                  repos=repos, raw=doc, review_predicate=predicate)


def _argv(value, key: str) -> list[str]:
    if (not isinstance(value, list) or not value
            or any(not isinstance(a, str) or not a or any(c in a for c in ("\0", "\n", "\r")) for a in value)):
        raise ConfigError(f"{key} must be a non-empty argv list")
    return value


def _checker_config(doc) -> dict:
    """The receiver's release asset checker (camayoc release_asset_check.py)."""
    if not isinstance(doc, dict) or set(doc) - {"checker_argv", "release_argv", "actor", "timeout_s"}:
        raise ConfigError("release_assets needs checker_argv and release_argv (and optional actor, timeout_s)")
    _argv(doc.get("checker_argv"), "release_assets.checker_argv")
    _argv(doc.get("release_argv"), "release_assets.release_argv")
    if "actor" in doc and (not isinstance(doc["actor"], str) or not LOGIN.match(doc["actor"])):
        raise ConfigError("release_assets.actor must be an agent login")
    if "timeout_s" in doc:
        _int(doc["timeout_s"], "release_assets.timeout_s", 1, 900)
    return doc


def _repo_config(name: str, d: dict) -> RepoConfig:
    key = f"repos.{name}"
    kinds = d["enabled_kinds"]
    if (not isinstance(kinds, list)
            or any(not isinstance(k, str) or k not in KINDS for k in kinds)
            or len(set(kinds)) != len(kinds)):
        raise ConfigError(f"{key}.enabled_kinds must be a duplicate-free subset of {list(KINDS)}")
    branch = d["default_branch"]
    if not isinstance(branch, str) or not branch:
        raise ConfigError(f"{key}.default_branch must be a branch name")
    checks = d["required_checks"]
    if not isinstance(checks, list) or any(not isinstance(c, str) or not c for c in checks):
        raise ConfigError(f"{key}.required_checks must be a list of check or workflow names")
    sources = d["approval_sources"]
    if (not isinstance(sources, list) or not sources
            or any(s not in ("verdict", "github_review") for s in sources)):
        raise ConfigError(f"{key}.approval_sources must be a non-empty subset of [verdict, github_review]")
    jobs = d["release"]["jobs"]
    if not isinstance(jobs, list) or any(j not in RELEASE_JOBS for j in jobs):
        raise ConfigError(f"{key}.release.jobs must be a subset of {list(RELEASE_JOBS)}")
    for flag, value in (("merge.enabled", d["merge"]["enabled"]), ("triage.enabled", d["triage"]["enabled"]),
                        ("stale_prs.enabled", d["stale_prs"]["enabled"]),
                        ("release.include_prereleases", d["release"]["include_prereleases"])):
        if type(value) is not bool:
            raise ConfigError(f"{key}.{flag} must be true or false")
    trigger = d["release_assets"]["trigger_check_run"]
    if trigger is not None and (not isinstance(trigger, str) or not trigger.strip()):
        raise ConfigError(f"{key}.release_assets.trigger_check_run must name a check run")
    if "release-assets" in kinds and trigger is None:
        raise ConfigError(f"{key}: release-assets needs release_assets.trigger_check_run")
    backstop = _int(d["release_assets"]["backstop_minutes"], f"{key}.release_assets.backstop_minutes", 1, 10080)
    window_h = _int(d["release"]["window_hours"], f"{key}.release.window_hours", 1, 720)
    if "release-assets" in kinds and 60 * backstop >= 3600 * window_h:
        # A release older than the window is no longer a candidate, so a
        # backstop at or past it would let an unjudged release age out silently.
        raise ConfigError(f"{key}.release_assets.backstop_minutes must be shorter than release.window_hours")
    spacing = _int(d["merge"]["spacing_minutes"], f"{key}.merge.spacing_minutes", 0, 1440)
    lease = _int(d["merge"]["lease_minutes"], f"{key}.merge.lease_minutes", 1, 1440)
    origin = d["triage"]["forgejo_url"]
    if origin is not None and (not isinstance(origin, str) or not re.fullmatch(
            r"https://[A-Za-z0-9.-]+(?::[0-9]{1,5})?", origin)):
        raise ConfigError(f"{key}.triage.forgejo_url must be an HTTPS origin without credentials")
    return RepoConfig(
        forgejo_url=origin,
        name=name, default_branch=branch, enabled_kinds=tuple(kinds),
        review_after_s=60 * _int(d["review_after_minutes"], f"{key}.review_after_minutes", 0, 10080),
        required_checks=tuple(checks), approval_sources=tuple(sources),
        merge_enabled=d["merge"]["enabled"], spacing_s=60 * spacing, lease_s=60 * lease,
        triage_enabled=d["triage"]["enabled"], release_jobs=tuple(jobs),
        include_prereleases=d["release"]["include_prereleases"],
        release_window_s=3600 * _int(d["release"]["window_hours"], f"{key}.release.window_hours", 1, 720),
        stale_prs_enabled=d["stale_prs"]["enabled"],
        approved_after_s=60 * _int(d["stale_prs"]["approved_after_minutes"],
                                   f"{key}.stale_prs.approved_after_minutes", 1, 10080),
        asset_trigger=trigger, asset_backstop_s=60 * backstop)


# --------------------------------------------------------------------------- keys

def item_key(kind: str, repo: str, subject: str, revision: str, forge: str = "github") -> str:
    if kind not in KINDS:
        raise ValueError(f"unknown work kind {kind!r}")
    if not provider_for(forge).supports_work(kind):
        raise ValueError("Forgejo work requests support only default-branch triage")
    return f"{forge}:{kind}:{repo}:{subject}:{revision}"


def parse_item(item: str) -> tuple[str, str, str, str]:
    parts = item.split(":")
    if (len(parts) != 5 or parts[1] not in KINDS
            or not REPO.match(parts[2]) or not provider_for(parts[0]).supports_work(parts[1])):
        raise ValueError(f"not a github work item key: {item!r}")
    return parts[1], parts[2], parts[3], parts[4]


def request_id(item: str) -> str:
    """Deterministic from the key alone: replays and restarts reproduce it."""
    return hashlib.sha256(f"{SCHEMA}\n{item}".encode()).hexdigest()


# --------------------------------------------------------------------------- facts

def epoch(text: str | None) -> float | None:
    if not text:
        return None
    try:
        dt = datetime.fromisoformat(str(text).replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        return None
    return dt.timestamp()


def iso(ts: float | None) -> str | None:
    return None if ts is None else datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def expand_ref(value):
    """Canonicalize Quipu's known compact IRIs before comparisons or keys.

    Match graph_sink's legacy aegis prefix aliases. Unknown compact prefixes
    cannot be interpreted safely: an incomplete snapshot must remain UNKNOWN.
    Full HTTP(S)/URN references and unqualified fixture values are unchanged.
    """
    if not isinstance(value, str):
        return value
    for prefix in ("aegis:", "a:"):
        if value.startswith(prefix):
            return AEGIS + value[len(prefix):]
    if ":" in value and not value.startswith(("http://", "https://", "urn:")):
        raise FactsUnknown("unknown compact IRI prefix")
    return value


def local(value) -> str | None:
    """The local name of a known compact/full IRI (or the literal itself)."""
    value = expand_ref(value)
    if value is None:
        return None
    text = str(value)
    for sep in ("#", "/"):
        if sep in text and text.startswith("http"):
            text = text.rsplit(sep, 1)[1]
    return text or None


def _bool(value):
    if isinstance(value, bool) or value is None:
        return value
    text = str(value).strip().lower()
    return True if text == "true" else False if text == "false" else None


def _intv(value):
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(str(value))
    except ValueError:
        return None


ROW_FIELDS = ("a", "kind", "at", "actor", "sha", "state", "merged", "draft", "base", "status", "conclusion",
              "attempt", "review", "pre", "e", "etype", "num", "author", "name", "tag", "url", "thread", "tnum",
              "mergeable", "mergeable_state", "base_sha", "created", "ref", "merge_sha",
              "app", "workflow", "event", "prs", "started", "run_created")


def normalize_row(raw: dict) -> dict:
    """One activity joined with the entity it is about, typed."""
    row = {k: raw.get(k) for k in ROW_FIELDS}
    for k in ("merged", "draft", "pre", "mergeable"):
        row[k] = _bool(row[k])
    for k in ("attempt", "num", "tnum", "app", "workflow"):
        row[k] = _intv(row[k])
    row["etype"] = local(row["etype"])
    for k in ("a", "e", "thread"):
        row[k] = None if row[k] is None else str(expand_ref(row[k]))
    for k in ("kind", "at", "actor", "sha", "state", "base", "status", "conclusion", "review", "author", "name",
              "tag", "url", "mergeable_state", "base_sha", "created", "ref", "merge_sha", "event", "prs",
              "started", "run_created"):
        row[k] = None if row[k] is None else str(row[k])
    if row["review"]:
        row["review"] = row["review"].lower()
    row["ts"] = epoch(row["at"])
    return row


def review_target(repo: str, number: int, sha: str) -> str:
    """The signed target of a review verdict: binds repo, PR AND exact head."""
    return f"github:pr:{repo}#{number}@{sha}"


def normalize_verdict(raw: dict, repo: str) -> dict | None:
    """A TRUSTED verdict for this repo, or None. `at` is the instant quipu
    recorded the signature (verify's as_of), which the signer cannot choose."""
    m = TARGET.match(str(raw.get("target") or ""))
    verdict = VERDICT_OUTCOMES.get(str(raw.get("outcome") or "").strip().lower())
    ts = epoch(raw.get("at"))
    by = local(raw.get("verifier"))
    if raw.get("trusted") is not True or m is None or m.group(1) != repo or verdict is None or ts is None or not by:
        return None  # unsigned, untrusted or malformed records never count, either way
    return {"v": str(raw.get("v") or ""), "number": int(m.group(2)), "sha": m.group(3), "verdict": verdict,
            "by": by.lower(), "ts": ts, "at": raw.get("at")}


@dataclass
class Snapshot:
    """Everything one repository's rules read, for one evaluation."""
    rows: list[dict]
    verdicts: list[dict] = field(default_factory=list)
    authors: dict = field(default_factory=dict)  # PR IRI -> author agent (declared fact) or AMBIGUOUS


def _q(text: str) -> str:
    return json.dumps(text)  # a SPARQL string literal; inputs are validated first


def _limit(limit: int) -> str:
    if type(limit) is not int or limit < 1:
        raise ValueError("limit must be a positive integer")
    return f" LIMIT {limit + 1}"  # one extra row tells a complete answer from a truncated one


def _activity_scope(graph: str, repo: str, since: str, until: str | None,
                    etypes: tuple[str, ...] | None) -> tuple[str, str]:
    """The patterns every activity read shares: (which activities, their kind and subject).

    For speed. Quipu reads a group in the written order, so the repository comes
    first: with the class first it lists the activities of every repository. The
    braces make the time filter run before anything else is read, not after it.
    Times are compared as text on both sides, so neighbouring slices share no
    activity and leave none out."""
    if not IRI.match(graph) or not REPO.match(repo):
        raise ValueError("invalid graph or repo")
    if etypes is not None and (not etypes or any(not re.fullmatch(r"GitHub[A-Za-z]{1,64}", t) for t in etypes)):
        raise ValueError("invalid subject types")
    which = ("{ " + _read_pattern("?repo", "githubFullName", _q(repo))
             + _read_pattern("?a", "inGitHubRepository", "?repo")
             + _read_class("?a", "GitHubActivity")
             + _read_pattern("?a", "occurredAt", "?at")
             + "FILTER(STR(?at) >= "+_q(since)+") "
             + ("" if until is None else "FILTER(STR(?at) < "+_q(until)+") ") + "} ")
    return which, (_read_pattern("?a", "githubEventKind", "?kind")
                   + _read_pattern("?a", "aboutGitHubEntity", "?e"))


def _subject_type(etypes: tuple[str, ...]) -> str:
    """One branch for each type. Quipu does not finish a VALUES list of types over
    about 9,000 activities, and a filter on the type gets slower with the graph."""
    return "{ " + " UNION ".join(f"{{ ?e a <{AEGIS + t}> . BIND(<{AEGIS + t}> AS ?etype) }}" for t in etypes) + " } "


def activity_hours_query(graph: str, repo: str, since: str, etypes: tuple[str, ...] | None = None,
                         limit: int = ACTIVITY_LIMIT) -> str:
    """How many activities each hour holds: what the slices are cut from.

    Without `etypes` it counts every aegis:GitHub* type, also one that
    GITHUB_TYPES does not name, so a slice that leaves one out falls short."""
    which, about = _activity_scope(graph, repo, since, None, etypes)
    typed = (_subject_type(etypes) if etypes else
             "?e a ?etype . FILTER(STRSTARTS(STR(?etype), "+_q(AEGIS+"GitHub")+")) ")
    return ("SELECT ?hour (COUNT(DISTINCT ?a) AS ?n) WHERE { GRAPH <"+graph+"> { " + which + about
            + typed + "} BIND(SUBSTR(STR(?at), 1, 13) AS ?hour) } GROUP BY ?hour" + _limit(limit))


def activity_slices(hours: dict[str, int], since: str, target: int = SLICE_TARGET):
    """(since, until, activities) for each slice, newest first.

    A slice is whole hours, and as many as fit `target`; one busy hour is a slice
    of its own. The newest slice has no end and the oldest starts at `since`, so
    together they cover exactly what one read of the whole window covers."""
    slices, until, start, count = [], None, None, 0
    for hour in sorted(hours, reverse=True):
        if count and count + hours[hour] > target:
            slices.append((start, until, count))
            until, count = start, 0
        start, count = hour, count + hours[hour]
    if count:
        slices.append((since, until, count))
    return slices


def activity_query(graph: str, repo: str, since: str, etypes: tuple[str, ...] | None = None,
                   limit: int = ACTIVITY_LIMIT, until: str | None = None) -> str:
    """One repository's activity from `since`, and before `until` if given, in
    the ONE github graph.

    `etypes` (local names) keys the subject type to exact IRIs; without it
    every type in GITHUB_TYPES is read (the PR rules need them all)."""
    which, about = _activity_scope(graph, repo, since, until, etypes)
    typed = _subject_type(etypes or GITHUB_TYPES)
    activity = [("commitSha", "sha"), ("githubBaseRef", "base"), ("githubStatus", "status"),
                ("githubConclusion", "conclusion"), ("githubRunAttempt", "attempt"),
                ("githubRunStartedAt", "started"), ("githubRunPullRequests", "prs"),
                ("githubCreatedAt", "run_created")]
    entity = [("githubName", "name"), ("githubUrl", "url"), ("githubAppId", "app"),
              ("githubWorkflowId", "workflow"), ("githubRunEvent", "event")]
    if etypes != TRIAGE_TYPES:
        activity.append(("githubState", "state"))
        entity.append(("githubNumber", "num"))
    thread = ""
    if etypes not in (TRIAGE_TYPES, PR_CHECK_TYPES):
        activity.extend([("githubActorLogin", "actor"), ("githubMergeCommitSha", "merge_sha"),
                         ("githubMerged", "merged"), ("githubDraft", "draft"), ("reviewState", "review"),
                         ("githubPrerelease", "pre"), ("githubMergeable", "mergeable"),
                         ("githubMergeableState", "mergeable_state"), ("githubBaseSha", "base_sha")])
        entity.extend([("githubAuthorLogin", "author"), ("githubTagName", "tag"),
                       ("githubCreatedAt", "created"), ("githubRef", "ref")])
        thread = (" OPTIONAL { "+_read_pattern("?e", "onGitHubThread", "?thread")
                  + _read_pattern("?thread", "githubNumber", "?tnum")+" }")
    fields = [(subject, p, v) for subject, pairs in (("?a", activity), ("?e", entity)) for p, v in pairs]
    projection = " ".join("?" + v for _, _, v in fields)
    opt = "".join(" OPTIONAL { " + _read_pattern(subject, p, "?"+v) + "}" for subject, p, v in fields)
    return ("SELECT ?a ?kind ?at ?e ?etype " + projection + (" ?thread ?tnum" if thread else "")
            + " WHERE { GRAPH <"+graph+"> { "
            + which + about + typed + opt + thread + " } }" + _limit(limit))


def verdict_query(graph: str, repo: str, targets, predicate: str = REVIEW_PREDICATE, limit: int = KEYED_LIMIT) -> str:
    """Candidates only; every row still requires native signature verification.

    Keyed by the exact signed targets (repo, PR and head) of the open heads,
    never a prefix scan over every graph's verdicts."""
    targets = sorted(set(targets))
    if not IRI.match(graph) or not REPO.match(repo) or not targets or len(targets) > VALUES_MAX:
        raise ValueError("invalid repo or targets")
    for t in targets:
        m = TARGET.match(t)
        if m is None or m.group(1) != repo:
            raise ValueError("invalid target")
    fields = (("predicateId", "pred"), ("outcome", "outcome"),
              ("evidenceHash", "hash"), ("verifier", "verifier"), ("signature", "sig"))
    return ("SELECT ?v ?target ?outcome ?hash ?tier ?verifier ?sig WHERE { GRAPH <"+graph+"> { "
            + "VALUES ?target { " + " ".join(_q(t) for t in targets) + " } "
            + _read_pattern("?v", "targetRef", "?target")
            + _read_class("?v", "Verdict")
            + "".join(_read_pattern("?v", name, "?"+variable) for name, variable in fields)
            + "OPTIONAL { "+_read_pattern("?v", "tier", "?tier")+" } "
            + "FILTER(STR(?pred) = "+_q(predicate)+") } }" + _limit(limit))


def author_query(graph: str, prs, limit: int = KEYED_LIMIT) -> str:
    """The declared author agents of exact PR IRIs (from the github graph)."""
    prs = sorted(set(prs))
    if not IRI.match(graph) or not prs or len(prs) > VALUES_MAX or any(not IRI.match(p) for p in prs):
        raise ValueError("invalid PR IRIs")
    return ("SELECT ?pr ?agent WHERE { GRAPH <"+graph+"> { VALUES ?pr { " + " ".join(f"<{p}>" for p in prs) + " } "
            + _read_pattern("?pr", "authoredByAgent", "?agent")+"} }" + _limit(limit))


def repos_query(graph: str, iris, limit: int = KEYED_LIMIT) -> str:
    """Repository names of exact activity/subject/repository IRIs."""
    iris = sorted(set(iris))
    if not IRI.match(graph) or not iris or len(iris) > VALUES_MAX or any(not IRI.match(i) for i in iris):
        raise ValueError("invalid graph or IRIs")
    return ("PREFIX aegis: <%s> SELECT ?name WHERE { GRAPH <%s> { VALUES ?x { %s } "
            "{ ?x aegis:githubFullName ?name } UNION { ?x aegis:inGitHubRepository ?r . "
            "?r aegis:githubFullName ?name } } }" % (AEGIS, graph, " ".join(f"<{i}>" for i in iris))
            + _limit(limit))


def _chunks(values, size: int = VALUES_MAX):
    values = sorted(set(values))
    return [values[i:i + size] for i in range(0, len(values), size)]


def operation_label(cfg: "Config") -> str:
    """X-Quipu-Operation for this adapter's reads: the deployed default-branch
    triage consumer is attributed as github-main-red."""
    if all(set(rc.enabled_kinds) <= {"triage"} for rc in cfg.repos.values()):
        return "github-main-red"
    return "github-routes"


class QuipuFacts:
    """Reads over Quipu's public POST /query only."""

    def __init__(self, base: str, graph: str, window_days: int, timeout: float = QUIPU_TIMEOUT_S,
                 predicate: str = REVIEW_PREDICATE, operation: str | None = None):
        if not IRI.match(base):
            raise ValueError("quipu base must be an http(s) URL")
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or not (
                0 < timeout < QUIPU_SERVER_DEADLINE_S):
            raise ValueError("timeout must be positive and below the server's query deadline")
        # The standalone check trigger calls snapshot(repo, now) without kinds.
        # Keep its narrow read independent of user-supplied telemetry labels.
        self.check_trigger = bool(sys.argv and Path(sys.argv[0]).name == "pr-check-failure-trigger.py")
        if operation is None:
            operation = "github-pr-check-red" if self.check_trigger else "github-routes"
        if not re.fullmatch(r"[a-z][a-z0-9-]{0,63}", operation):
            raise ValueError("operation must be a short lowercase label")
        self.base, self.graph, self.window_days, self.timeout = base.rstrip("/"), graph, window_days, timeout
        self.predicate, self.operation = predicate, operation

    def _send(self, path: str, body: dict | None) -> dict:
        req = urllib.request.Request(
            self.base + path, data=None if body is None else json.dumps(body).encode(),
            method="GET" if body is None else "POST",
            headers={"Content-Type": "application/json", "User-Agent": "chaski-github-routes/1",
                     "X-Quipu-Client": "chaski", "X-Quipu-Operation": self.operation})
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                return json.load(resp)
        except Exception as exc:  # noqa: BLE001 — every failure is UNKNOWN
            raise FactsUnknown(f"quipu {path.partition('?')[0]} failed: {exc}") from exc

    def _post(self, path: str, body: dict) -> dict:
        return self._send(path, body)

    def _head(self) -> int:
        """The newest committed transaction. Asking for changes after the largest
        number returns no history."""
        out = self._send("/changes?since=9223372036854775807&limit=1", None)
        tx = out.get("watermark_tx") if isinstance(out, dict) else None
        if type(tx) is not int or tx < 1:
            raise FactsUnknown("quipu /changes names no newest transaction")
        return tx

    def verify(self, row: dict) -> dict | None:
        """quipu's signed-verdict check, as of when the store recorded the
        signature. Returns the as_of instant when TRUSTED, else None."""
        body = {"predicate_id": self.predicate, "target_ref": str(row["target"]), "outcome": str(row["outcome"]),
                "evidence_hash": str(row["hash"]), "verifier": str(row["verifier"]),
                "signature": str(row["sig"]), "verdict": str(row["v"])}
        if row.get("tier"):
            body["tier"] = str(row["tier"])
        out = self._post("/verdict/verify", body)
        if not isinstance(out, dict) or "error" in out:
            return None  # quipu refused this record (e.g. no recorded signature): it does not count
        if out.get("trusted") is not True or (out.get("as_of") or {}).get("basis") != "recorded":
            return None
        return out["as_of"]

    def _rows(self, sparql: str, limit: int = KEYED_LIMIT, tx: int | None = None) -> list[dict]:
        out = self._post("/query", {"query": sparql} if tx is None else {"query": sparql, "tx": tx})
        if not isinstance(out, dict) or "error" in out or out.get("truncated") or not isinstance(out.get("rows"), list):
            raise FactsUnknown(f"quipu /query incomplete: {str(out)[:200]}")
        if len(out["rows"]) > limit:
            raise FactsUnknown(f"quipu /query reached its declared LIMIT {limit}: truncated")
        return out["rows"]

    def _activity(self, repo: str, since: str, etypes: tuple[str, ...] | None) -> list[dict]:
        """The repository's activity since `since`, all of it or FactsUnknown.

        One read of a busy repository can pass the deadline, so it is read in
        slices, newest first, each with its own row limit and deadline. All reads
        name one transaction: a write between two slices cannot show a later
        success without the failure before it. The first slice that fails, is cut
        short or holds fewer activities than counted ends the read, and no row of
        it is used."""
        tx = self._head()
        hours: dict[str, int] = {}
        for row in self._rows(activity_hours_query(self.graph, repo, since, etypes), ACTIVITY_LIMIT, tx):
            hour, n = row.get("hour"), _intv(row.get("n"))
            if not isinstance(hour, str) or not hour or n is None or n < 1 or hour in hours:
                raise FactsUnknown("quipu /query returned an unreadable activity count")
            hours[hour] = n
        if sum(hours.values()) > ACTIVITY_LIMIT:
            raise FactsUnknown(f"more than LIMIT {ACTIVITY_LIMIT} activities in the window")
        rows: list[dict] = []
        slices = activity_slices(hours, since)
        for i, (start, until, count) in enumerate(slices, 1):
            try:
                part = self._rows(activity_query(self.graph, repo, start, etypes, SLICE_LIMIT, until), SLICE_LIMIT, tx)
                found = len({(r.get("a"), str(r.get("at"))[:13]) for r in part})
                if found < count:
                    raise FactsUnknown(f"{found} of {count} activities returned")
            except FactsUnknown as exc:
                raise FactsUnknown(f"incomplete: activity slice {i} of {len(slices)}: {exc}") from exc
            rows += part
        return rows

    def snapshot(self, repo: str, now: float, kinds=None) -> Snapshot:
        """`kinds` are the repo's enabled kinds; None reads everything (brief).
        Without a PR kind only workflow/check runs are read, and no verdict or
        author lookup is issued at all."""
        since = iso(now - 86400 * self.window_days)
        pr_rules = kinds is None or bool(set(kinds) & set(PR_KINDS))
        etypes = None if kinds is None or pr_rules or set(kinds) - {"triage"} else TRIAGE_TYPES
        if self.check_trigger and kinds is None:
            etypes, pr_rules = PR_CHECK_TYPES, False
        rows = [normalize_row(r) for r in self._activity(repo, since, etypes)]
        if not pr_rules:
            return Snapshot(rows)
        open_prs = [p for p in _prs(rows).values() if p["state"] == "open"]
        heads = {(p["number"], p["head"]) for p in open_prs}
        verdicts = []
        for chunk in _chunks(review_target(repo, n, h) for n, h in heads):
            for r in self._rows(verdict_query(self.graph, repo, chunk, self.predicate)):
                m = TARGET.match(str(r.get("target") or ""))
                if not r.get("sig") or m is None or (int(m.group(2)), m.group(3)) not in heads:
                    continue  # unsigned, or about a head no rule reads: not verified, not counted
                as_of = self.verify(r)
                if as_of is None:
                    continue
                v = normalize_verdict({**r, "trusted": True, "at": as_of.get("at")}, repo)
                if v:
                    verdicts.append(v)
        authors: dict[str, set] = {}
        for chunk in _chunks(p["iri"] for p in open_prs if IRI.match(p["iri"])):
            for r in self._rows(author_query(self.graph, chunk)):
                agent = local(r.get("agent"))
                if r.get("pr") and agent:
                    authors.setdefault(str(expand_ref(r["pr"])), set()).add(agent.lower())
        # Two declared author agents is ambiguous: the PR has NO author agent
        # (never "whichever one a verdict names"), so it is never approved.
        return Snapshot(rows, verdicts, {pr: next(iter(a)) if len(a) == 1 else AMBIGUOUS
                                         for pr, a in authors.items()})

    def repos_of(self, iris: set[str]) -> set[str]:
        names = set()
        for chunk in _chunks(i for i in iris if IRI.match(i)):
            names |= {str(r["name"]) for r in self._rows(repos_query(self.graph, chunk)) if r.get("name")}
        return names


def rows_from_episodes(episodes: list[dict]) -> list[dict]:
    """Flatten camayoc /episode bodies (the facts Quipu stores) into rows.

    The fixture path: the same row shape QuipuFacts reads, built from the
    recorded GitHub deliveries mapped by camayoc's own mapper."""
    out = []
    for body in episodes:
        nodes = {n["name"]: n for n in body["nodes"]}
        edges = {}
        for e in body["edges"]:
            edges.setdefault((e["source"], e["relation"]), e["target"])
        for n in body["nodes"]:
            if n["type"] != "GitHubActivity":
                continue
            p = n["properties"]
            subject = nodes[edges[(n["name"], "aboutGitHubEntity")]]
            sp = subject.get("properties", {})
            thread_name = edges.get((subject["name"], "onGitHubThread"))
            thread = nodes.get(thread_name) if thread_name else None
            out.append(normalize_row({
                "a": AEGIS + n["name"], "kind": p.get("githubEventKind"), "at": p.get("occurredAt"),
                "actor": p.get("githubActorLogin"), "sha": p.get("commitSha"), "state": p.get("githubState"),
                "merge_sha": p.get("githubMergeCommitSha"),
                "merged": p.get("githubMerged"), "draft": p.get("githubDraft"), "base": p.get("githubBaseRef"),
                "mergeable": p.get("githubMergeable"), "mergeable_state": p.get("githubMergeableState"),
                "base_sha": p.get("githubBaseSha"), "created": sp.get("githubCreatedAt"),
                "status": p.get("githubStatus"), "conclusion": p.get("githubConclusion"),
                "attempt": p.get("githubRunAttempt"), "review": p.get("reviewState"),
                "pre": p.get("githubPrerelease"), "e": AEGIS + subject["name"], "etype": AEGIS + subject["type"],
                "num": sp.get("githubNumber"), "author": sp.get("githubAuthorLogin"), "name": sp.get("githubName"),
                "tag": sp.get("githubTagName"), "url": sp.get("githubUrl"), "ref": sp.get("githubRef"),
                "thread": AEGIS + thread["name"] if thread else None,
                "tnum": (thread or {}).get("properties", {}).get("githubNumber"),
                "app": sp.get("githubAppId"), "workflow": sp.get("githubWorkflowId"),
                "event": sp.get("githubRunEvent"), "prs": p.get("githubRunPullRequests"),
                "started": p.get("githubRunStartedAt"), "run_created": p.get("githubCreatedAt")}))
    return out


# --------------------------------------------------------------------------- lane

@dataclass
class LaneRow:
    request_id: str
    pr: int
    head: str
    acquired_at: float
    lease_until: float
    released_at: float | None
    outcome: str | None


def read_lane(ledger: Path | None, repo: str) -> list[LaneRow]:
    """The merge lane's rows for one repo, READ-ONLY. No ledger = empty lane."""
    if ledger is None or not Path(ledger).exists():
        return []
    try:
        conn = sqlite3.connect(f"file:{Path(ledger).resolve()}?mode=ro", uri=True)
    except sqlite3.Error as exc:
        raise FactsUnknown(f"merge lane unreadable: {exc}") from exc
    try:
        rows = conn.execute("SELECT request_id, pr, head, acquired_at, lease_until, released_at, outcome "
                            "FROM lane WHERE repo=?", (repo,)).fetchall()
    except sqlite3.OperationalError as exc:
        if "no such table" in str(exc):
            return []
        raise FactsUnknown(f"merge lane unreadable: {exc}") from exc
    finally:
        conn.close()
    return [LaneRow(*r) for r in rows]


# --------------------------------------------------------------------------- rules

@dataclass
class Decision:
    item: str
    kind: str
    verdict: str
    next_check: float | None
    facts: dict


def triage_decision(repo_cfg: RepoConfig, sha: str, failed: list[dict], forge: str = "github") -> Decision | None:
    """One shared required-workflow/main-red contract for both event sources."""
    if not repo_cfg.triage_enabled or "triage" not in repo_cfg.enabled_kinds:
        return None
    if not isinstance(sha, str) or not SHA.fullmatch(sha):
        raise ValueError("triage needs an exact commit")
    etype = provider_for(forge).workflow_type
    qualifying = [r for r in failed if r.get("type") == etype
                  and r.get("name") in repo_cfg.required_checks
                  and r.get("conclusion") in {"failure", "timed_out"}]
    if not qualifying:
        return None
    item = item_key("triage", repo_cfg.name, f"branch/{repo_cfg.default_branch}", sha, forge)
    return Decision(item, "triage", READY, None, {
        "repo": repo_cfg.name, "branch": repo_cfg.default_branch, "head_sha": sha,
        "required_checks": list(repo_cfg.required_checks),
        "failed": sorted(qualifying, key=lambda r: r["name"])})


def _latest(rows: list[dict], key=None) -> dict | None:
    key = key or (lambda r: (r["ts"] or 0, r["a"] or ""))
    return max(rows, key=key) if rows else None


RUN_TYPES = ("GitHubWorkflowRun", "GitHubCheckRun")
ACTIONS_APP_ID = 15368
RUN_URL = re.compile(re.escape(provider_for("github").origin(None))
                     + r"/([A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+)/actions/runs/([1-9][0-9]*)(/job/[1-9][0-9]*)?"
                     r"(?:/attempts/[1-9][0-9]*)?")


def _ended(run: dict, conclusions) -> bool:
    return run["status"] == TERMINAL_RUN and run["conclusion"] in conclusions


def _clears(run: dict) -> bool:
    """Only a pass or a newer failure ends an earlier result. A skipped,
    cancelled or unfinished run proves nothing about it."""
    return _ended(run, {"success"}) or _ended(run, RED)


def _run_entity(acts: list[dict], repo: str | None) -> dict:
    """The latest state of one run, with the identity its facts prove.

    `known`: the run is identified well enough to act on its failure.
    `conflict`: its facts contradict each other, so it proves nothing."""
    # At one instant a completion follows its request, and a failure is kept.
    last = max(acts, key=lambda r: (r["attempt"] or 0, r["ts"] or 0, r["status"] == TERMINAL_RUN,
                                    r["conclusion"] not in GREEN, r["conclusion"] in RED, r["a"] or ""))
    seen = {k: {r[k] for r in acts if r[k] is not None}
            for k in ("sha", "name", "url", "app", "workflow", "event", "base", "prs")}
    facts = {k: next(iter(v)) if len(v) == 1 else None for k, v in seen.items()}
    # The PR list holds every open PR of the head and changes over time. Only
    # one number, never another, says which PR the run belongs to.
    facts["prs"] = facts["prs"] if (facts["prs"] or "").isdigit() else None
    conflict = any(len(v) > 1 for k, v in seen.items() if k != "prs")
    m = RUN_URL.fullmatch(facts["url"] or "")
    job = last["etype"] == "GitHubCheckRun"
    run_id = m and (m.group(1), m.group(2)) if m and bool(m.group(3)) == job else None
    if run_id and repo is not None and run_id[0] != repo:
        run_id = None
    if job and facts["app"] not in (None, ACTIONS_APP_ID):
        run_id = None
    # A later attempt can report a later creation: a run held for approval gets
    # a new time when it starts. The earliest one seen is only a latest bound,
    # and it is the creation when the first attempt reported it.
    created = [(epoch(r["run_created"]), r["attempt"] == 1) for r in acts if epoch(r["run_created"]) is not None]
    return {**last, **facts, "created_ts": min((t for t, _ in created), default=None),
            "created_known": any(first for _, first in created), "run_id": run_id, "conflict": conflict,
            "acts": acts, "known": bool(run_id and not conflict and facts["name"] and (
                job or facts["workflow"] and facts["event"]))}


def _newer_runs(runs: list[dict], across_commits: bool) -> list[dict]:
    """Workflow runs that no newer run of the same workflow replaces."""
    groups: dict[tuple, list[dict]] = {}
    for r in runs:
        pull = (r["event"] or "").startswith("pull_request")
        if r["known"] and r["base"] and r["created_ts"] is not None and (r["prs"] or not pull):
            groups.setdefault((r["workflow"], r["event"], r["base"], r["prs"] if pull else None,
                               None if across_commits else r["sha"]), []).append(r)
    replaced = set()
    for group in groups.values():
        # Creation orders runs. A stale run that finishes late stays older.
        newest = max((r["created_ts"] for r in group if r["created_known"] and _clears(r)), default=None)
        replaced |= {r["e"] for r in group if newest is not None and r["created_ts"] < newest}
    return [r for r in runs if r["e"] not in replaced]


def _attempt_range(ts: float, acts: list[dict]) -> tuple[int, int]:
    """The first and last attempt of a run a job that ended at `ts` can belong to.

    Attempt n+1 begins after attempt n has ended. Times have whole seconds, so
    a job at the very second of a change belongs to either side, unless the end
    and the start are both known and differ."""
    ends: dict[int, set] = {}
    starts: dict[int, set] = {}
    for a in acts:
        if a["status"] == TERMINAL_RUN and a["ts"] is not None:
            ends.setdefault(a["attempt"], set()).add(a["ts"])
        if a["attempt"] > 1 and epoch(a["started"]) is not None:
            starts.setdefault(a["attempt"] - 1, set()).add(epoch(a["started"]))
    # A job later than every known attempt gets an empty range: it proves nothing.
    first, last = 1, max((a["attempt"] for a in acts), default=0)
    for n in ends.keys() | starts.keys():
        end, start = ends.get(n, set()), starts.get(n, set())
        apart = end and start and max(end) < min(start)
        if ts > max(end | start) or apart and ts >= max(start):
            first = max(first, n + 1)
        elif ts < min(end | start) or apart and ts <= min(end):
            last = min(last, n)
    return first, last


def _newer_jobs(jobs: list[dict], runs: list[dict]) -> list[dict]:
    """Job results that no later attempt of the same run replaces.

    A rerun keeps the run ID but not the check run. Two jobs of one attempt may
    share a name, so a result is replaced only when one proven later attempt
    passed as many jobs of that name as any attempt ran. A second job may be
    missing from the facts, so the run itself must also have ended in success,
    in that attempt or a later one."""
    parents: dict[tuple, list[dict]] = {}
    for r in runs:
        if r["run_id"]:
            parents.setdefault(r["run_id"], []).append(r)
    groups: dict[tuple, list[tuple]] = {}
    for j in jobs:
        parent = parents.get(j["run_id"], [])
        if j["known"] and j["ts"] is not None and len(parent) == 1 and not parent[0]["conflict"] \
                and parent[0]["sha"] == j["sha"]:
            acts = [a for a in parent[0]["acts"] if a["attempt"] is not None]
            groups.setdefault((j["run_id"], j["name"]), []).append((j, *_attempt_range(j["ts"], acts)))
    replaced = set()
    for (run_id, _), group in groups.items():
        def possible(n):
            return [j for j, first, last in group if first <= n <= last]

        succeeded = max((a["attempt"] for a in parents[run_id][0]["acts"]
                         if a["attempt"] is not None and _ended(a, {"success"})), default=0)

        most = max(len(possible(n)) for _, n, _ in group)
        # The newest attempt that provably passed every job of the name.
        complete = max((n for _, n, _ in group if n <= succeeded
                        and all(_ended(j, {"success"}) for j in possible(n))
                        and sum(f == x == n for _, f, x in group) >= most), default=0)
        replaced |= {j["e"] for j, _, last in group if last < complete}
    return [j for j in jobs if j["e"] not in replaced]


def current_runs(rows: list[dict], repo: str | None = None, across_commits: bool = False) -> list[dict]:
    """The workflow runs and check runs that still describe these rows' commits.

    An earlier result is replaced only by a proven newer one of the same
    workflow, event and branch or PR, or of the same job of the same run.
    An equal name proves nothing: whatever is not proven stays in the list."""
    entities: dict[str, list[dict]] = {}
    for r in rows:
        if r["etype"] in RUN_TYPES and (r["kind"] or "").startswith(("workflow_run.", "check_run.")):
            entities.setdefault(r["e"], []).append(r)
    found = [_run_entity(acts, repo) for acts in entities.values()]
    runs = [r for r in found if r["etype"] == "GitHubWorkflowRun"]
    ids = [r["run_id"] for r in runs if r["run_id"]]
    for r in runs:
        if ids.count(r["run_id"]) > 1:  # two records claim one run ID
            r.update(conflict=True, known=False)
    jobs = [r for r in found if r["etype"] == "GitHubCheckRun"]
    return _newer_runs(runs, across_commits) + _newer_jobs(jobs, runs)


def branch_health(repo_cfg: RepoConfig, rows: list[dict]) -> dict:
    """Required workflows on the default branch: `failed` may start a repair,
    `unknown` holds failures whose workflow or event the facts do not show."""
    # A pull request run names the PR's own branch, and a fork's may be "main".
    runs = current_runs([r for r in rows if r["etype"] == "GitHubWorkflowRun"
                         and r["base"] == repo_cfg.default_branch], repo_cfg.name, across_commits=True)
    red = [r for r in runs if r["name"] in repo_cfg.required_checks and _ended(r, {"failure", "timed_out"})
           and not (r["event"] or "").startswith("pull_request")
           and isinstance(r["sha"], str) and SHA.fullmatch(r["sha"])]
    return {"failed": [r for r in red if r["known"]], "unknown": [r for r in red if not r["known"]]}


def ci_state(rows: list[dict], sha: str, required: tuple[str, ...], branch: str | None = None,
             repo: str | None = None) -> dict:
    """green / pending / red / unknown / none for one commit.

    `unknown`: a failure, or contradicting facts, that cannot be tied to a
    run. It is never green."""
    current = current_runs([r for r in rows if r["sha"] == sha and (branch is None or r["base"] == branch)], repo)
    checks = sorted(current, key=lambda r: (r["etype"], r["name"] or "", r["ts"] or 0, r["e"]))
    detail = [{"name": r["name"], "type": r["etype"], "status": r["status"], "conclusion": r["conclusion"],
               "at": r["at"], "url": r["url"], "identity": "known" if r["known"] else "unknown"} for r in checks]
    names = {r["name"] for r in checks}
    if not checks:
        return {"state": "none", "checks": detail, "green_at": None}
    if any(r["known"] and _ended(r, RED) for r in checks):
        return {"state": "red", "checks": detail, "green_at": None}
    if any(r["conflict"] or _ended(r, RED) for r in checks):
        return {"state": "unknown", "checks": detail, "green_at": None}
    if any(r["status"] != TERMINAL_RUN or (r["conclusion"] or "") not in GREEN for r in checks):
        return {"state": "pending", "checks": detail, "green_at": None}
    missing = [c for c in required if c not in names]
    if missing:
        return {"state": "pending", "checks": detail, "green_at": None, "missing": missing}
    return {"state": "green", "checks": detail, "green_at": max(r["ts"] for r in checks)}


def _prs(rows: list[dict]) -> dict[str, dict]:
    by_pr: dict[str, list[dict]] = {}
    for r in rows:
        if r["etype"] == "GitHubPullRequest" and (r["kind"] or "").startswith("pull_request."):
            by_pr.setdefault(r["e"], []).append(r)
    out = {}
    for iri, acts in by_pr.items():
        last = _latest(acts)
        if last is None or last["num"] is None or last["sha"] is None or last["ts"] is None:
            continue  # incomplete facts: not a candidate, never guessed
        head = last["sha"]
        draft = last["draft"]
        if draft is None:  # poller events drop draft: take the latest activity that carried it
            carried = [a for a in acts if a["draft"] is not None]
            draft = _latest(carried)["draft"] if carried else False
        head_since = min(a["ts"] for a in acts if a["sha"] == head)
        out[iri] = {"iri": iri, "number": last["num"], "author": last["author"], "url": last["url"],
                    "state": last["state"], "merged": bool(last["merged"]), "draft": bool(draft), "head": head,
                    "base": last["base"], "head_since": head_since, "last_at": last["ts"], "last_kind": last["kind"],
                    "mergeable": last["mergeable"], "mergeable_state": last["mergeable_state"],
                    "base_sha": last["base_sha"], "activity": last["a"], "created_at": epoch(last["created"])}
    return out


def _github_reviews(rows: list[dict]) -> dict[int, list[dict]]:
    by_review: dict[str, list[dict]] = {}
    for r in rows:
        if r["etype"] == "GitHubReview" and (r["kind"] or "").startswith("pull_request_review."):
            by_review.setdefault(r["e"], []).append(r)
    out: dict[int, list[dict]] = {}
    for acts in by_review.values():
        last = _latest(acts)
        if last["kind"] == "pull_request_review.dismissed" or last["tnum"] is None:
            continue
        state = (last["review"] or "").lower()
        verdict = ("approve" if state == "approved" else "changes" if state == "changes_requested"
                   else "comment")
        out.setdefault(last["tnum"], []).append({"by": (last["actor"] or last["author"] or "").lower(),
                                                 "sha": last["sha"], "verdict": verdict, "ts": last["ts"],
                                                 "at": last["at"], "source": "github_review", "v": last["e"]})
    return out


def approval(pr: dict, snap: Snapshot, gh_reviews: list[dict], sources: tuple[str, ...]) -> dict:
    """Approval state of the PR's CURRENT head.

    verdict source: quipu signed review verdicts that /verdict/verify calls
    trusted. The verifier must be a different AGENT from the PR's author
    agent: every PR and review comes from one shared GitHub account, so logins
    cannot tell author from reviewer. The author agent is ONLY the declared
    `authoredByAgent` fact; absent or ambiguous means not approved. A verdict
    never says who the author is.
    github_review source: GitHub reviews by a login other than the PR author.
    The latest word of each reviewer on this head counts; a later CHANGES
    from anyone but the author blocks."""
    head = pr["head"]
    declared = snap.authors.get(pr["iri"])
    author_agent = None if declared is AMBIGUOUS else declared
    author_login = (pr["author"] or "").lower()
    words: dict[tuple, dict] = {}
    reviewed = []
    unknown_author = False
    # A verdict record always counts as a review for the review rule, so a
    # reviewed head never gets a second review job; it approves only when the
    # verdict source is enabled.
    for v in snap.verdicts:
        if v["number"] != pr["number"] or v["sha"] != head:
            continue
        if author_agent is None:
            unknown_author = True
            reviewed.append(v)  # someone reviewed; who wrote the PR is unknown or ambiguous
            continue
        if v["by"] == author_agent:
            continue  # self-review never counts
        reviewed.append(v)
        if "verdict" in sources:
            k = ("verdict", v["by"])
            if k not in words or (v["ts"], v["v"]) > (words[k]["ts"], words[k]["v"]):
                words[k] = {**v, "source": "verdict"}
    for g in gh_reviews:
        if g["sha"] != head or not g["by"] or g["by"] == author_login:
            continue
        reviewed.append(g)
        if "github_review" in sources and g["verdict"] in ("approve", "changes"):
            k = ("github_review", g["by"])
            if k not in words or (g["ts"], g["v"]) > (words[k]["ts"], words[k]["v"]):
                words[k] = g
    approvals = [w for w in words.values() if w["verdict"] == "approve"]
    blocking = [w for w in words.values() if w["verdict"] == "changes"]
    approved = bool(approvals) and not blocking
    first_review_at = min((w["ts"] for w in reviewed
                           if author_agent is not None and w["ts"] >= pr["head_since"]), default=None)
    return {"approved": approved, "reviewed": bool(reviewed), "first_review_at": first_review_at,
            "approved_at": max((w["ts"] for w in approvals), default=None) if approved else None,
            "approvals": [{"by": w["by"], "source": w["source"], "at": w["at"], "record": w["v"]} for w in approvals],
            "blocking": [{"by": w["by"], "source": w["source"], "at": w["at"], "record": w["v"]} for w in blocking],
            "author_agent": author_agent, "author_agent_unknown": unknown_author,
            "author_agent_ambiguous": declared is AMBIGUOUS}


def _pr_facts(repo: str, pr: dict, ci: dict, appr: dict | None = None) -> dict:
    facts = {"repo": repo, "pr": pr["number"], "url": pr["url"], "head_sha": pr["head"], "base_ref": pr["base"],
             "author": pr["author"], "draft": pr["draft"], "ci": {"state": ci["state"], "green_at": iso(ci["green_at"]),
                                                                   "checks": ci["checks"]}}
    if appr is not None:
        facts["approval"] = {k: appr[k] for k in ("approvals", "blocking", "author_agent")}
        facts["approval"]["approved_at"] = iso(appr["approved_at"])
    return facts


def pr_flow(pr: dict, ci: dict, appr: dict, now: float) -> dict:
    """One read-time state judgment shared by deadlines and the brief."""
    state, since, who = "pending", pr["head_since"], None
    if pr["draft"]:
        state, since, who = "draft", pr["last_at"], appr["author_agent"]
    elif pr["mergeable"] is False and pr["mergeable_state"] == "dirty":
        state, since, who = "conflicting", pr["last_at"], appr["author_agent"]
    elif ci["state"] == "red":
        state, who = "red", appr["author_agent"]
        since = min((epoch(c["at"]) for c in ci["checks"]
                     if c["conclusion"] in RED and epoch(c["at"]) is not None), default=since)
    elif appr["approved"] and ci["state"] == "green":
        state, since, who = "approved", max(pr["head_since"], ci["green_at"], appr["approved_at"]), "queue-owner"
    elif not appr["reviewed"] and ci["state"] == "green":
        state, since, who = "needs-review", max(ci["green_at"], pr["head_since"]), "non-author-reviewer"
    elif appr["blocking"]:
        state, who = "changes-requested", appr["author_agent"]
    elif ci["state"] in ("none", "unknown"):
        state = "UNKNOWN"
    return {"state": state, "since": iso(since), "age_seconds": max(0, now - since),
            "first_review_at": iso(appr["first_review_at"]),
            "observed_head_to_first_review_seconds": (
                appr["first_review_at"] - pr["head_since"] if appr["first_review_at"] is not None else None),
            "who_must_act": who, "author_agent": appr["author_agent"],
            "source_activity": pr["activity"], "source_observed_at": iso(pr["last_at"]),
            "mergeable": pr["mergeable"], "mergeable_state": pr["mergeable_state"],
            "base_sha": pr["base_sha"]}


def flow_summary(cfg: Config, snapshots: dict[str, Snapshot], now: float) -> dict:
    """Bounded observed PR states, not a second workflow engine or a live census."""
    records, counts, unknown, branches = [], {}, [], []
    for repo in sorted(cfg.repos):
        snap = snapshots.get(repo)
        if snap is None or not _prs(snap.rows):
            unknown.append(repo)
            continue
        reviews = _github_reviews(snap.rows)
        health = branch_health(cfg.repos[repo], snap.rows)
        branches.append({"repo": repo, "branch": cfg.repos[repo].default_branch, **{
            k: sorted(({"name": r["name"], "head": r["sha"], "url": r["url"]} for r in runs),
                      key=lambda r: (r["name"], r["head"], r["url"] or "")) for k, runs in health.items()}})
        for pr in _prs(snap.rows).values():
            if pr["state"] != "open":
                continue
            ci = ci_state(snap.rows, pr["head"], cfg.repos[repo].required_checks, repo=repo)
            appr = approval(pr, snap, reviews.get(pr["number"], []), cfg.repos[repo].approval_sources)
            flow = pr_flow(pr, ci, appr, now)
            counts[flow["state"]] = counts.get(flow["state"], 0) + 1
            records.append({"repo": repo, "pr": pr["number"], "head": pr["head"], "url": pr["url"], **flow})
    return {"schema": "chaski.github.pr-flow/v1", "checked_at": iso(now), "graph": cfg.graph,
            "scope": {"repos": sorted(cfg.repos), "window_days": cfg.window_days,
                      "basis": "observed activity window, not a complete current-PR census"},
            "state": "UNKNOWN" if unknown else "observed", "unknown_repos": unknown,
            "counts": counts if not unknown else None,
            "oldest_age_seconds": max((r["age_seconds"] for r in records), default=None),
            "records": records, "default_branches": branches,
            "metrics": {"main_only_repushes": None, "time_to_first_review_seconds": None,
                        "reason": ("requires complete historical review and verified "
                                   "unchanged-proposal refresh evidence")}}


def evaluate_repo(cfg: Config, repo_cfg: RepoConfig, snap: Snapshot, lane: list[LaneRow],
                  now: float) -> dict[str, Decision]:
    """Every current candidate item of one repo with its verdict. Pure."""
    repo = repo_cfg.name
    rows = snap.rows
    out: dict[str, Decision] = {}
    prs = _prs(rows)
    gh = _github_reviews(rows)
    open_prs = [p for p in prs.values() if p["state"] == "open" and not p["draft"]]

    def put(kind, subject, revision, verdict, next_check, facts):
        if kind not in repo_cfg.enabled_kinds:
            return
        item = item_key(kind, repo, subject, revision)
        out[item] = Decision(item, kind, verdict, next_check, facts)

    merge_candidates = []
    for pr in open_prs:
        ci = ci_state(rows, pr["head"], repo_cfg.required_checks, repo=repo)
        appr = approval(pr, snap, gh.get(pr["number"], []), repo_cfg.approval_sources)
        subject = f"pr/{pr['number']}"
        flow = pr_flow(pr, ci, appr, now)
        if repo_cfg.stale_prs_enabled:
            if flow["state"] == "conflicting":
                facts = {**_pr_facts(repo, pr, ci, appr), "flow": flow}
                put("conflict", subject, pr["head"], READY if flow["author_agent"] else WAIT, None, facts)
            # An approved, green head lands through the PR lifecycle (merge
            # lane or auto-merge). It is never a lead item, so no
            # merge-stalled request is emitted; --brief still shows the state.
        if repo_cfg.stale_prs_enabled and flow["state"] == "conflicting":
            continue  # never schedule review/merge work for a known conflict
        # (a) review
        if not appr["reviewed"]:
            facts = _pr_facts(repo, pr, ci, appr)
            if ci["state"] == "green":
                start = max(ci["green_at"], pr["head_since"])
                due = start + repo_cfg.review_after_s
                facts["unreviewed_since"] = iso(start)
                put("review", subject, pr["head"], READY if now >= due else WAIT, None if now >= due else due, facts)
            else:
                put("review", subject, pr["head"], WAIT, None, facts)
        # (b) merge / outside contribution
        if appr["approved"]:
            facts = _pr_facts(repo, pr, ci, appr)
            if not cfg.is_member(pr["author"]):
                facts["outside"] = True
                put("outside-contribution", subject, pr["head"], READY if ci["state"] == "green" else WAIT, None,
                    facts)
            elif repo_cfg.merge_enabled:
                merge_candidates.append((pr, ci, appr, facts))

    if merge_candidates:
        _merge_lane(cfg, repo_cfg, prs, merge_candidates, lane, rows, now, put)

    # (c) triage: a required workflow is red on the default branch
    if repo_cfg.triage_enabled:
        red: dict[str, list[dict]] = {}
        for r in branch_health(repo_cfg, rows)["failed"]:
            red.setdefault(r["sha"], []).append(r)
        for sha, failed in red.items():
            decision = triage_decision(repo_cfg, sha, [
                {"name": r["name"], "type": r["etype"], "conclusion": r["conclusion"], "at": r["at"],
                 "url": r["url"], "attempt": r["attempt"]} for r in failed])
            if decision is not None:
                out[decision.item] = decision

    # (d) release published -> install / announce
    for r in rows:
        if r["etype"] != "GitHubRelease" or r["kind"] not in ("release.published", "release.released"):
            continue
        if r["pre"] and not repo_cfg.include_prereleases:
            continue
        if r["ts"] is None or now - r["ts"] > repo_cfg.release_window_s or not r["tag"]:
            continue
        for job in repo_cfg.release_jobs:
            put(job, f"release/{r['tag']}", local(r["e"]), READY, None, {
                "repo": repo, "tag": r["tag"], "release": local(r["e"]), "url": r["url"],
                "prerelease": bool(r["pre"]), "published_at": r["at"]})

    # (e) release-assets: one judgment request per release (opt-in)
    if "release-assets" in repo_cfg.enabled_kinds:
        for subject, revision, verdict, next_check, facts in release_asset_requests(repo_cfg, rows, now):
            put("release-assets", subject, revision, verdict, next_check, facts)
    return out


def release_asset_requests(repo_cfg: RepoConfig, rows: list[dict], now: float):
    """(subject, revision, verdict, next_check, facts) per published release.

    The item key is (release-assets, repo, release/<tag>, release node), with
    no trigger in it, so the trigger check run, the backstop and any replay
    are ONE request and at most one judgment is dispatched per release. The
    first observed trigger wins and is recorded in the facts. Later judgments
    (a re-run after a late upload) belong to the fix job, not to a second
    request.
    """
    releases: dict[str, dict] = {}
    for r in rows:
        if r["etype"] != "GitHubRelease" or r["kind"] not in ("release.published", "release.released"):
            continue
        if r["pre"] and not repo_cfg.include_prereleases:
            continue
        if r["ts"] is None or not r["tag"] or not r["e"]:
            continue
        prev = releases.get(r["e"])
        if prev is None or (r["ts"], r["a"] or "") < (prev["ts"], prev["a"] or ""):
            releases[r["e"]] = r
    for e, rel in sorted(releases.items()):
        if now - rel["ts"] > repo_cfg.release_window_s:
            continue  # bounded: enabling the kind never re-judges old releases
        tag = rel["tag"]
        shas = {r["sha"] for r in rows if r["etype"] == "GitHubPush" and r["ref"] == f"refs/tags/{tag}"
                and r["sha"] and SHA.match(r["sha"])}
        runs = [r for r in rows if r["etype"] == "GitHubCheckRun" and (r["kind"] or "").startswith("check_run.")
                and r["name"] == repo_cfg.asset_trigger and r["status"] == TERMINAL_RUN
                and r["conclusion"] and r["sha"] in shas and r["ts"] is not None]
        deadline = rel["ts"] + repo_cfg.asset_backstop_s
        facts = {"repo": repo_cfg.name, "tag": tag, "release": local(e), "url": rel["url"],
                 "published_at": rel["at"], "check_run": repo_cfg.asset_trigger, "backstop_at": iso(deadline)}
        if runs:
            run = min(runs, key=lambda r: (r["ts"], r["a"] or ""))
            yield (f"release/{tag}", local(e), READY, None,
                   {**facts, "trigger": "check-run", "as_of": run["at"], "head_sha": run["sha"],
                    "conclusion": run["conclusion"]})
        elif now >= deadline:
            yield f"release/{tag}", local(e), READY, None, {**facts, "trigger": "backstop", "as_of": iso(deadline)}
        else:
            yield f"release/{tag}", local(e), WAIT, deadline, {**facts, "trigger": None}


def _merge_lane(cfg, repo_cfg, prs, candidates, lane, rows, now, put):
    """ONE serialized lane per repo: at most one merge in flight, spacing
    between merges, head-of-line by approval time then PR number."""
    by_number = {p["number"]: p for p in prs.values()}
    completed, inflight, terminal = [], [], set()
    for row in lane:
        if row.released_at is not None:
            if row.outcome != "merged":
                terminal.add((row.pr, row.head))
            continue
        pr = by_number.get(row.pr)
        if pr is not None and pr["state"] == "closed":
            closed_at = pr["last_at"]
            completed.append({"request_id": row.request_id, "pr": row.pr, "head": row.head,
                              "outcome": "merged" if pr["merged"] else "closed", "at": iso(closed_at),
                              "ts": closed_at})
        elif row.lease_until <= now:
            terminal.add((row.pr, row.head))  # lease expired: the job ended without a merge fact
        else:
            inflight.append(row)
    merged_times = [p["last_at"] for p in prs.values() if p["state"] == "closed" and p["merged"]]
    merged_times += [c["ts"] for c in completed if c["outcome"] == "merged"]
    merged_times += [r.released_at for r in lane if r.released_at is not None and r.outcome == "merged"]
    last_merge = max(merged_times, default=None)
    spacing_end = (last_merge + repo_cfg.spacing_s) if last_merge is not None else None
    eligible = sorted(
        [c for c in candidates if c[1]["state"] == "green" and (c[0]["number"], c[0]["head"]) not in terminal],
        key=lambda c: (c[2]["approved_at"], c[0]["number"]))
    head_of_line = eligible[0][0]["number"] if eligible else None
    for pr, ci, appr, facts in candidates:
        if (pr["number"], pr["head"]) in terminal:
            continue  # this head already had its merge job; the administrator has the result
        lane_facts = {"spacing_minutes": repo_cfg.spacing_s // 60, "lease_minutes": repo_cfg.lease_s // 60,
                      "last_merge_at": iso(last_merge),
                      "completed": [{k: v for k, v in c.items() if k != "ts"} for c in completed],
                      "in_flight": [{"request_id": r.request_id, "pr": r.pr, "head": r.head} for r in inflight],
                      "position": next((i for i, c in enumerate(eligible) if c[0]["number"] == pr["number"]), None)}
        facts = {**facts, "lane": lane_facts}
        subject, rev = f"pr/{pr['number']}", pr["head"]
        mine = [r for r in inflight if r.pr == pr["number"] and r.head == pr["head"]]
        if ci["state"] != "green":
            put("merge", subject, rev, WAIT, None, facts)
        elif mine:
            put("merge", subject, rev, READY, None, facts)  # already dispatched: stays READY, same id
        elif inflight:
            nxt = min(r.lease_until for r in inflight)
            put("merge", subject, rev, WAIT, min(nxt, now + LANE_RECHECK_S), facts)
        elif pr["number"] != head_of_line:
            put("merge", subject, rev, WAIT, now + LANE_RECHECK_S, facts)
        elif spacing_end is not None and now < spacing_end:
            put("merge", subject, rev, WAIT, spacing_end, facts)
        else:
            put("merge", subject, rev, READY, None, facts)


# --------------------------------------------------------------------------- adapter protocol

def record_for(cfg: Config, d: Decision) -> dict:
    rid = request_id(d.item)
    kind, repo, subject, revision = parse_item(d.item)
    direct = kind in ("outside-contribution", "conflict", "merge-stalled")
    # Only a decision (an outside contribution) names the administrator, and a
    # conflict names its declared author. Lifecycle work (review, merge, triage,
    # release jobs) has no person as recipient: its receiver dispatches it.
    assignee = (d.facts.get("flow", {}).get("author_agent") if kind == "conflict"
                else cfg.administrator if kind == "outside-contribution" else None)
    request = {"schema": SCHEMA, "request_id": rid, "item": d.item, "kind": kind, "repo": repo,
               "subject": subject, "revision": revision,
               "route": ("crew" if kind == "review" and (cfg.raw.get("crew_reviews") or {}).get("enabled")
                         else "administrator" if direct else "spawn"),
               "administrator": cfg.administrator, "facts": d.facts}
    if kind == "conflict":
        request["assignee"] = assignee
    request.update(provider_for(d.item.partition(":")[0]).action_fields)
    rec = {"item": d.item, "verdict": d.verdict, "work_kind": kind, "assignee": assignee,
           "evidence": json.dumps(request, sort_keys=True, separators=(",", ":"))}
    if d.verdict == READY:
        rec["event_id"] = rid
    return rec


class Adapter:
    def __init__(self, cfg: Config, facts):
        self.cfg, self.facts = cfg, facts
        self._cache: dict[str, dict[str, Decision]] = {}

    def describe(self) -> dict:
        return {"version": 1, "graphs": [self.cfg.graph], "types": [AEGIS + "GitHubActivity"],
                "attributes": [AEGIS + "inGitHubRepository", AEGIS + "githubEventKind"]}

    def decisions(self, repo: str, now: float) -> dict[str, Decision]:
        if repo not in self._cache:
            rc = self.cfg.repos[repo]
            snap = self.facts.snapshot(repo, now, rc.enabled_kinds)
            self._cache[repo] = evaluate_repo(self.cfg, rc, snap, read_lane(self.cfg.ledger, repo), now)
        return self._cache[repo]

    def discover(self, now: float, repos=None) -> list[str]:
        items = set()
        for repo in sorted(repos if repos is not None else self.cfg.repos):
            items |= set(self.decisions(repo, now))
        return sorted(items)

    def route(self, changes: list[dict], now: float) -> list[str]:
        refs, subjects = set(), set()
        for c in changes:
            if not isinstance(c, dict):
                continue
            for k in ("value", "old_value"):
                v = c.get(k)
                if c.get("attribute") == AEGIS + "inGitHubRepository" and isinstance(v, dict) and v.get("ref"):
                    refs.add(str(v["ref"]))
            if c.get("entity"):
                subjects.add(str(c["entity"]))
        names = self.facts.repos_of(refs | subjects)
        return self.discover(now, [n for n in names if n in self.cfg.repos])

    def evaluate(self, items: list[str], now: float) -> dict:
        records, next_checks = [], {}
        for item in items:
            _, repo, _, _ = parse_item(item)
            if repo not in self.cfg.repos:
                continue  # a repo removed from config: untracked, never guessed
            d = self.decisions(repo, now).get(item)
            if d is None:
                continue  # no longer a candidate: chaski untracks it
            records.append(record_for(self.cfg, d))
            nc = d.next_check
            next_checks[item] = None if nc is None else (nc if nc > now else now + 1)
        return {"version": 1, "scope": list(items), "records": records, "next_checks": next_checks}

    def handle(self, request: dict) -> dict:
        now = float(request.get("now"))
        if request.get("discover"):
            return {"version": 1, "items": self.discover(now)}
        if "route" in request:
            return {"version": 1, "items": self.route(request["route"], now)}
        if isinstance(request.get("items"), list):
            return self.evaluate(request["items"], now)
        raise ValueError("request needs discover, route or items")


class FixtureFacts:
    """Facts from recorded episodes (tests, offline dry runs)."""

    def __init__(self, episodes: list[dict], verdicts: list[dict] | None = None,
                 authors: dict[str, str] | None = None):
        self.rows = rows_from_episodes(episodes)
        # Fixture verdicts state `trusted` (the result /verdict/verify would give).
        self.raw_verdicts = list(verdicts or [])
        self.authors = {k: (AMBIGUOUS if isinstance(v, (list, tuple)) and len(set(v)) > 1
                            else (v[0] if isinstance(v, (list, tuple)) else v).lower())
                        for k, v in (authors or {}).items()}
        self.repo_iris = {}
        for body in episodes:
            for n in body["nodes"]:
                if n["type"] == "GitHubRepository":
                    self.repo_iris[AEGIS + n["name"]] = n["properties"]["githubFullName"]
        self.activity_repo = {}
        for body in episodes:
            for e in body["edges"]:
                if e["relation"] == "inGitHubRepository":
                    self.activity_repo[AEGIS + e["source"]] = self.repo_iris.get(AEGIS + e["target"])

    def snapshot(self, repo: str, now: float, kinds=None) -> Snapshot:
        iris = {i for i, n in self.repo_iris.items() if n == repo}
        mine = [r for r in self.rows if self.activity_repo.get(r["a"]) in (repo,) or r["e"] in iris]
        verdicts = [v for v in (normalize_verdict(r, repo) for r in self.raw_verdicts) if v]
        return Snapshot(mine, verdicts, dict(self.authors))

    def repos_of(self, iris: set[str]) -> set[str]:
        out = set()
        for i in iris:
            if i in self.repo_iris:
                out.add(self.repo_iris[i])
            elif self.activity_repo.get(i):
                out.add(self.activity_repo[i])
        return out


def write_brief(path: Path, body: dict):
    """Atomic local projection for an admitted static reader; no graph write."""
    if path.is_symlink() or path.parent.is_symlink():
        raise ValueError("brief projection path is a symlink")
    if path.exists() and path.stat().st_uid != os.getuid():
        raise ValueError("brief projection owner changed")
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    fd, name = tempfile.mkstemp(prefix='.pr-flow-', dir=path.parent)
    try:
        with os.fdopen(fd, 'w') as stream:
            json.dump(body, stream, sort_keys=True)
            stream.write('\n')
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(name, path)
    finally:
        if os.path.exists(name):
            os.unlink(name)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="chaski GitHub routing adapter (incremental protocol v1)")
    add_version_argument(ap, "chaski-github-routes")
    source = ap.add_mutually_exclusive_group(required=True)
    source.add_argument("--config", type=Path)
    source.add_argument("--config-json", help="resolved routing policy from the reactor")
    ap.add_argument("--quipu", help="quipu base URL (live reads)")
    ap.add_argument("--fixture", type=Path, help="episodes JSON instead of quipu (offline dry run)")
    ap.add_argument("--brief-output", type=Path, help="atomically project --brief to an owned local file")
    ap.add_argument("--quipu-timeout", type=float, default=QUIPU_TIMEOUT_S,
                    help=f"client deadline per Quipu read, below the server's {QUIPU_SERVER_DEADLINE_S:g} s")
    ap.add_argument("--operation", help="X-Quipu-Operation label (default: github-main-red for a"
                    " triage-only config, else github-routes)")
    mode = ap.add_mutually_exclusive_group(required=True)
    mode.add_argument("--describe", action="store_true")
    mode.add_argument("--changes", action="store_true", help="read one request as JSON on stdin")
    mode.add_argument("--brief", action="store_true", help="read-only observed PR-state summary")
    mode.add_argument("--render-reviewers", action="store_true",
                      help="render crew_reviews using local crew JSON on stdin")
    args = ap.parse_args(argv)
    if args.brief_output and not args.brief:
        ap.error("--brief-output requires --brief")
    if args.config:
        print("WARNING: file routing configuration is deprecated", file=sys.stderr)
    try:
        doc = (yaml.safe_load(args.config.read_text()) or {}) if args.config else json.loads(args.config_json)
        if args.render_reviewers:
            crew = render_reviewers(doc, json.load(sys.stdin))
            yaml.safe_dump({"crew_reviews": crew}, sys.stdout)
            return 0
        cfg = parse_config(doc)
    except (ConfigError, json.JSONDecodeError, yaml.YAMLError) as exc:
        ap.error(str(exc))
    if args.fixture:
        doc = json.loads(args.fixture.read_text())
        facts = FixtureFacts([e["episode"] for e in doc.get("episodes", [])], doc.get("verdicts"), doc.get("authors"))
    elif args.quipu:
        try:
            facts = QuipuFacts(args.quipu, cfg.graph, cfg.window_days, timeout=args.quipu_timeout,
                               predicate=cfg.review_predicate, operation=args.operation or operation_label(cfg))
        except ValueError as exc:
            ap.error(str(exc))
    else:
        ap.error("--quipu or --fixture is required")
    adapter = Adapter(cfg, facts)
    if args.describe:
        out = adapter.describe()
    elif args.brief:
        try:
            now = datetime.now(timezone.utc).timestamp()
            out = flow_summary(cfg, {repo: facts.snapshot(repo, now) for repo in cfg.repos}, now)
            if args.brief_output:
                write_brief(args.brief_output, out)
        except FactsUnknown as exc:
            print(f"UNKNOWN: {exc}", file=sys.stderr)
            return 3
    else:
        try:
            out = adapter.handle(json.load(sys.stdin))
        except FactsUnknown as exc:
            print(f"UNKNOWN: {exc}", file=sys.stderr)
            return 3
    json.dump(out, sys.stdout, sort_keys=True)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
