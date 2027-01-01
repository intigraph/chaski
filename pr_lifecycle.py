"""PR lifecycle verdict adapter (docs/pr-lifecycle.md).

Chaski recruits the next PR step from PR state, so no crew member has to
notice it. Each run reads the open PRs of the configured repos from GitHub
GraphQL (default) or Forgejo REST and prints one emitter record per
action the current head needs:

    review  open, non-draft PR whose current head has no review verdict
    task    the latest verdict on the head is REQUEST CHANGES, or the head's
            required checks are red (fix and push to the PR branch)
    auto-merge  review gate satisfied (including review_mode=none); st enables
                GitHub auto-merge at that head while required checks may run
    merge   Forgejo only (no native auto-merge): every reported check on the
            head is green and review is satisfied; reason `ci-green`
            recruits the deterministic pr-risk merge lane, never an agent

Off by default, `held_reviews` also asks once for the review of a held PR
whose job has finished (reason `held-unreviewed`). The hold stays.

Each record carries the fixed event-contract line as `action`; an emitter
with `sink: {jsonl: {path: ..., project: action}}` writes exactly that line:

    {"event_id": sha256("repo|pr|head|job"), "repo", "pr", "head", "job",
     "item", "reason", "observed_at"}

The emitter item key is `repo#pr@head:job`, so a pair is one event ever and a
new head re-arms every job. Unknown never emits: a PR whose head, checks or
reviews could not be read completely produces no record for the step that
needed them, and a failed run exits non-zero (UNKNOWN for every item).

Only trusted input recruits: a PR is judged only when its author is trusted,
and a GitHub review counts only from a trusted reviewer. Trusted = GitHub
authorAssociation in `trusted_associations` (default OWNER, MEMBER,
COLLABORATOR) or a login in `trusted_logins` / `verdict_logins`. A missing
association is untrusted. The GitHub Actions release exception below grants
PR author trust only for a verified release head. A drive-by review or an outside author's PR on a
public repo therefore recruits nothing.

A verdict is a GitHub review (APPROVED / CHANGES_REQUESTED) by a trusted login
other than the PR author on the head commit, or a crew verdict comment from a
configured `verdict_logins` login whose first line is
`APPROVE at head <40-hex>` or `REQUEST CHANGES at head <40-hex>`. Crew share
one operator login, so the comment form is how crew reviews are recorded;
the st auto-merge consumer re-verifies independence and the current head.
On GitHub, trusted_logins can also request changes using this format.

Main moving does not re-arm review: a verdict on an earlier PR commit still
counts for the head when every commit from it to the head is a merge commit
that only brings in base-branch commits ("Update branch"). That is judged
from the PR's complete commit list. A REQUEST CHANGES carries on that shape
alone (carrying a block is the safe direction). An APPROVE carries only
across a merge proved clean: its tree equals `git merge-tree --write-tree` of
its two parents with no conflict, so a conflict resolution or any extra edit
in the merge is new code and needs a review. A truncated list, a rebase, a
real commit after the verdict or an unprovable merge needs a fresh review.

Review policy comes from Quipu: the stored query
`repo_review_mode`, the same one st's merge gate reads, is asked once per run
per repo. For an ordinary PR whose repo mode is "none", a ready non-draft
head emits `auto-merge` with reason `review-satisfied`; GitHub waits for CI.
On GitHub this exemption requires a complete changed-file inventory proving
that the head does not change .github/. Workflow changes need an exact-head
review for the attended landing lane, regardless of the repo exemption.
Unknown inventories and renames (whose old paths GraphQL omits) keep review
required; this adapter only recruits, and the consumer still verifies admission.
The st consumer re-applies the policy. A red head or a standing
REQUEST CHANGES gets a fix task. Any other answer, or an unreadable one, keeps
the review-required behaviour.
"""
from __future__ import annotations

import argparse
import datetime as dt
import fcntl
import functools
import hashlib
import http.client
import json
import os
import re
import shlex
import stat
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
import urllib.parse
from dataclasses import dataclass, field, replace
from pathlib import Path

import yaml

import code_change_routes as ccr
from forge_providers import provider_for

from chaski_version import add_version_argument

REPO_RE = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")
SHA_RE = re.compile(r"[0-9a-f]{40}")
VERDICT_LINE = re.compile(r"\s*(APPROVE|REQUEST[ _-]CHANGES)\s+at\s+head\s+([0-9a-f]{40})\b", re.I)
PASS = {"SUCCESS", "NEUTRAL", "SKIPPED"}
# CANCELLED and STALE are neither: a superseded or abandoned run never recruits
# a fix job and never counts as green.
FAIL = {"FAILURE", "ERROR", "TIMED_OUT", "ACTION_REQUIRED", "STARTUP_FAILURE"}
JOBS = ("review", "task", "auto-merge", "lead")
# Forgejo has no auto-merge: a completely green head recruits the pr-risk merge lane.
FORGEJO_JOBS = ("review", "task", "merge", "lead")
TRUSTED_ASSOCIATIONS = ("OWNER", "MEMBER", "COLLABORATOR")
ASSOCIATIONS = {"OWNER", "MEMBER", "COLLABORATOR", "CONTRIBUTOR", "FIRST_TIME_CONTRIBUTOR",
                "FIRST_TIMER", "MANNEQUIN", "NONE"}
MAX_BATCH = 20
REVIEW_MODE_QUERY = "repo_review_mode"
REVIEW_MODE_LIMIT = 8
URL_RE = re.compile(r"https?://[^\s]+")


class ConfigError(ValueError):
    pass


@dataclass(frozen=True)
class Config:
    repos: tuple[str, ...]
    verdict_logins: frozenset[str] = frozenset()
    trusted_associations: frozenset[str] = frozenset(TRUSTED_ASSOCIATIONS)
    trusted_logins: frozenset[str] = frozenset()
    item_prefixes: tuple[str, ...] = ("aegis",)
    skip_authors: frozenset[str] = frozenset()
    skip_branch_prefixes: tuple[str, ...] = ("release-please--",)
    hold_labels: frozenset[str] = frozenset({"hold"})
    no_touch_labels: frozenset[str] = frozenset()
    keep_open_labels: frozenset[str] = frozenset()  # on the item, not on the PR
    max_prs_per_repo: int = 30
    gh: tuple[str, ...] = ("gh",)
    timeout_s: int = 60
    carry_verdicts_over_base_merges: bool = True
    quipu_url: str | None = None
    git_cache: str | None = None
    git: tuple[str, ...] = ("git",)
    forge: str = "github"
    forgejo_url: str | None = None
    forgejo_token_env: str = "FORGEJO_TOKEN"
    stale_drafts: bool = False
    draft_jobs: str | None = None
    held_reviews: dict[str, dt.datetime] = field(default_factory=dict)  # repo -> switched on at
    held_review_metrics: str | None = None
    hold_gates: frozenset[str] = frozenset({"hold-gate", "hold-dequeue"})
    max_per_tick: int = 2
    max_per_hour: int = 6
    repo_lanes: dict[str, str] = field(default_factory=dict)
    lane_leads: dict[str, str] = field(default_factory=dict)
    churn_bot_logins: frozenset[str] = frozenset()
    unbound_hours: int = 48
    unbound_triage: bool = False
    publication_dir: str | None = None
    merge_inbox: str | None = None
    merge_metrics: str | None = None
    merge_budget_s: int = 30
    tick_budget_s: int | None = None
    # Set per run and never configured. Deadlines are monotonic.
    tick_deadline: float | None = None
    read_deadline: float | None = None
    resume: dict | None = field(default=None, repr=False, compare=False)
    graph: str | None = None
    sd: tuple[str, ...] = ("sd",)
    code_change: ccr.Settings | None = None
    item_re: re.Pattern = field(init=False, repr=False, compare=False)

    @property
    def provider(self):
        try:
            return provider_for(self.forge)
        except ValueError as exc:
            raise ConfigError(str(exc)) from exc

    def __post_init__(self):
        prefixes = "|".join(re.escape(p) for p in self.item_prefixes)
        object.__setattr__(self, "item_re",
                           re.compile(rf"(?<![A-Za-z0-9_-])((?:{prefixes})-[a-z0-9]{{2,12}}(?:\.[0-9]+)*)(?![A-Za-z0-9_])"))


def _held_reviews(doc: dict, repos: list[str], snapshot) -> dict[str, dt.datetime]:
    """{repo: when it was switched on}. A repo without an entry is off."""
    raw = doc.get("held_reviews")
    if raw is None:
        return {}
    if not isinstance(raw, dict) or not set(raw) <= set(repos):
        raise ConfigError("held_reviews must map configured repos to the time they were switched on")
    if raw and (not isinstance(snapshot, str) or not snapshot.startswith("/")):
        raise ConfigError("held_reviews requires an absolute draft_jobs path")
    out = {}
    for repo, value in raw.items():
        try:
            at = value if isinstance(value, dt.datetime) else timestamp(value)
        except ValueError:
            at = None
        if at is None or at.tzinfo is None:
            raise ConfigError(f"held_reviews: {repo} needs a time with a timezone")
        out[repo] = at
    return out


def load_config(path: Path | str) -> Config:
    doc = yaml.safe_load(Path(path).read_text()) or {}
    repos = doc.get("repos")
    if not isinstance(repos, list) or not repos or not all(isinstance(r, str) and REPO_RE.fullmatch(r) for r in repos):
        raise ConfigError("repos must be a non-empty list of owner/name")
    if len(set(repos)) != len(repos):
        raise ConfigError("repos lists a repo twice")

    def strings(key, default=()):
        v = doc.get(key, list(default))
        if not isinstance(v, list) or not all(isinstance(s, str) and s for s in v):
            raise ConfigError(f"{key} must be a list of non-empty strings")
        return v

    n = doc.get("max_prs_per_repo", 30)
    if type(n) is not int or not 1 <= n <= 100:
        raise ConfigError("max_prs_per_repo must be an integer 1..100")
    t = doc.get("timeout_s", 60)
    if type(t) is not int or not 1 <= t <= 600:
        raise ConfigError("timeout_s must be an integer 1..600")
    prefixes = strings("item_prefixes", ("aegis",))
    if not prefixes or not all(re.fullmatch(r"[a-z][a-z0-9]{0,15}", p) for p in prefixes):
        raise ConfigError("item_prefixes must be lowercase seed prefixes")
    assoc = strings("trusted_associations", TRUSTED_ASSOCIATIONS)
    if not all(a in ASSOCIATIONS for a in assoc):
        raise ConfigError(f"trusted_associations must be GitHub author associations: {sorted(ASSOCIATIONS)}")
    carry = doc.get("carry_verdicts_over_base_merges", True)
    if type(carry) is not bool:
        raise ConfigError("carry_verdicts_over_base_merges must be true or false")

    hours = doc.get("unbound_hours", 48)
    triage = doc.get("unbound_triage", False)
    if type(hours) is not int or hours < 1:
        raise ConfigError("unbound_hours must be a positive integer")
    if type(triage) is not bool:
        raise ConfigError("unbound_triage must be true or false")
    publications = doc.get("publication_dir")
    if publications is not None and (not isinstance(publications, str) or not Path(publications).is_absolute()):
        raise ConfigError("publication_dir must be an absolute path")
    drafts = doc.get("stale_drafts", False)
    snapshot = doc.get("draft_jobs")
    if type(drafts) is not bool:
        raise ConfigError("stale_drafts must be true or false")
    if drafts and (not isinstance(snapshot, str) or not snapshot.startswith("/")):
        raise ConfigError("stale_drafts requires an absolute draft_jobs path")
    tick, hour = doc.get("max_per_tick", 2), doc.get("max_per_hour", 6)
    if drafts and (type(tick) is not int or type(hour) is not int or tick < 1 or hour < 1):
        raise ConfigError("draft recruitment caps must be positive integers")
    held_reviews = _held_reviews(doc, repos, snapshot)
    held_metrics = doc.get("held_review_metrics")
    if held_metrics is not None and (not held_reviews or not isinstance(held_metrics, str)
                                     or not Path(held_metrics).is_absolute() or not held_metrics.endswith(".prom")):
        raise ConfigError("held_review_metrics requires held_reviews and an absolute .prom path")

    def command(key, default):
        v = doc.get(key, [default])
        v = [v] if isinstance(v, str) else v
        if not isinstance(v, list) or not v or not all(isinstance(s, str) and s for s in v):
            raise ConfigError(f"{key} must be a command (string or argv list)")
        return tuple(v)

    gh, git = command("gh", "gh"), command("git", "git")
    quipu = doc.get("quipu_url")
    if quipu is not None and not (isinstance(quipu, str) and URL_RE.fullmatch(quipu)):
        raise ConfigError("quipu_url must be an http(s) URL")
    forge = doc.get("forge", "github")
    try:
        provider = provider_for(forge)
    except ValueError as exc:
        raise ConfigError(str(exc)) from exc
    forgejo_url = doc.get("forgejo_url")
    if provider.requires_origin:
        if not isinstance(forgejo_url, str):
            raise ConfigError("forgejo_url must be an http(s) origin without credentials")
        parsed = urllib.parse.urlsplit(forgejo_url or "")
        if (parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.username
                or parsed.password or parsed.query or parsed.fragment or parsed.path not in ("", "/")):
            raise ConfigError("forgejo_url must be an http(s) origin without credentials")
    token_env = doc.get("forgejo_token_env", "FORGEJO_TOKEN")
    if not isinstance(token_env, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", token_env):
        raise ConfigError("forgejo_token_env must be an environment variable name")
    cache = doc.get("git_cache")
    if cache is not None and not (isinstance(cache, str) and cache.startswith("/")):
        raise ConfigError("git_cache must be an absolute directory path")
    def routes(key, sources=None):
        mapping = doc.get(key, {})

        def valid(name):
            return isinstance(name, str) and re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}", name)

        if not isinstance(mapping, dict) or any(
                not (k in sources if sources else valid(k)) or not valid(v) for k, v in mapping.items()):
            raise ConfigError(f"invalid {key} routing map")
        return mapping

    inbox = doc.get("merge_inbox")
    graph = doc.get("graph")
    if inbox is not None and (not isinstance(inbox, str) or not Path(inbox).is_absolute()
                              or not quipu or not isinstance(graph, str) or not graph.strip()):
        raise ConfigError("merge_inbox requires an absolute directory, quipu_url and graph")
    metrics = doc.get("merge_metrics")
    if metrics is not None and (inbox is None or not isinstance(metrics, str)
                                or not Path(metrics).is_absolute() or not metrics.endswith(".prom")):
        raise ConfigError("merge_metrics requires merge_inbox and an absolute .prom path")
    budget = doc.get("merge_budget_s", 30)
    if type(budget) is not int or not 1 <= budget <= 600:
        raise ConfigError("merge_budget_s must be an integer 1..600")
    tick_budget = doc.get("tick_budget_s", provider.tick_budget_s if inbox is not None else None)
    if "tick_budget_s" in doc and (provider.tick_budget_s is None or inbox is None
                                   or type(tick_budget) is not int or not 10 <= tick_budget <= 600):
        raise ConfigError("tick_budget_s must be an integer 10..600 and needs a Forgejo source with merge_inbox")
    try:
        code_change = ccr.parse_settings(doc.get("code_change"))
    except ValueError as exc:
        raise ConfigError(str(exc)) from None
    return Config(code_change=code_change,
                  publication_dir=publications, merge_inbox=inbox, merge_metrics=metrics,
                  merge_budget_s=budget, tick_budget_s=tick_budget, graph=graph, sd=command("sd", "sd"),
                  unbound_hours=hours, unbound_triage=triage,
                  repo_lanes=routes("repo_lanes", repos), lane_leads=routes("lane_leads"),
                  churn_bot_logins=frozenset(strings("churn_bot_logins")),
                  repos=tuple(repos), verdict_logins=frozenset(strings("verdict_logins")),
                  trusted_associations=frozenset(assoc), trusted_logins=frozenset(strings("trusted_logins")),
                  item_prefixes=tuple(prefixes), skip_authors=frozenset(strings("skip_authors")),
                  skip_branch_prefixes=tuple(strings("skip_branch_prefixes", ("release-please--",))),
                  hold_labels=frozenset(strings("hold_labels", ("hold",))),
                  no_touch_labels=frozenset(strings("no_touch_labels")),
                  keep_open_labels=frozenset(strings("keep_open_labels")),
                  held_reviews=held_reviews, held_review_metrics=held_metrics,
                  hold_gates=frozenset(strings("hold_gates", sorted(Config.hold_gates))),
                  stale_drafts=drafts, draft_jobs=snapshot, max_per_tick=tick, max_per_hour=hour,
                  max_prs_per_repo=n, gh=gh, timeout_s=t,
                  carry_verdicts_over_base_merges=carry, quipu_url=quipu, git_cache=cache, git=git,
                  forge=forge, forgejo_url=forgejo_url, forgejo_token_env=token_env)


# ---------------------------------------------------------------- judgement

def event_id(repo: str, pr: int, head: str, job: str) -> str:
    return hashlib.sha256(f"{repo}|{pr}|{head}|{job}".encode()).hexdigest()


def explicit_item(cfg: Config, pr: dict) -> str | None:
    """The seed id from the PR title, then branch, then body, or None."""
    for text in (pr.get("title"), pr.get("head_ref"), (pr.get("body") or "")[:_BODY_LIMIT]):
        m = cfg.item_re.search(text or "")
        if m:
            return m.group(1)
    return None


def _unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("duplicate publication field")
    return fields


# A plain name, `raptor-3f9a1c`, is one of Shantytown's fixed words and 6 hex. It
# does not say the kind of job: the controller's own publication file does.
_PLAIN_JOB = (r"(?:rex|raptor|trike|brachio|dilo|galli|compy|para|stego|ptera|spino|pachy"
              r"|ankylo|cory|cerato|mamen|edmo|apato)-[0-9a-f]{6}")
_JOB = re.compile(rf"{_PLAIN_JOB}|eph-task-(?:[0-9a-f]{{6}}|[a-z][a-z0-9]{{1,15}}(?:-[0-9]{{1,20}})?)")
_JOB_BRANCH = re.compile(rf"wt/(?:eph-task-.*|{_PLAIN_JOB})", re.S)
_MAX_TARGETS = 5
_BODY_LIMIT = 20_000
_TOO_MANY = "too many items"
_TOO_LONG = "text too long"


def _references(cfg, branch, body):
    refs = "\n".join((branch, body[:_BODY_LIMIT]))
    items = tuple(dict.fromkeys(cfg.item_re.findall(refs)))
    if not items and not _JOB_BRANCH.fullmatch(branch):
        return None
    if len(body) >= _BODY_LIMIT:
        return items, _TOO_LONG
    return items, _TOO_MANY if len(items) > _MAX_TARGETS else None


def _read_publication(directory, name):
    """Pin each path component and select the legacy file only on sidecar ENOENT."""
    flags = os.O_RDONLY | os.O_NOFOLLOW
    root, *parts = Path(directory).parts
    parent = os.open(root, flags | os.O_DIRECTORY)
    try:
        for part in parts:
            try:
                child = os.open(part, flags | os.O_DIRECTORY, dir_fd=parent)
            except FileNotFoundError:
                raise UnmatchedMerge("the publication folder does not exist") from None
            os.close(parent)
            parent = child
        info = os.fstat(parent)
        if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700:
            raise ValueError("unsafe publication directory")
        try:
            fd = os.open(f"{name}.binding-v1.json", flags | os.O_NONBLOCK, dir_fd=parent)
            sidecar = True
        except FileNotFoundError:
            fd = os.open(f"{name}.json", flags | os.O_NONBLOCK, dir_fd=parent)
            sidecar = False
    finally:
        os.close(parent)
    limit = 1024 * 1024
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or stat.S_IMODE(info.st_mode) != 0o600
                or info.st_uid != os.geteuid() or info.st_size > limit):
            raise ValueError("unsafe publication file")
        data = stream.read(limit + 1)
    if len(data) != info.st_size:
        raise ValueError("publication size changed")
    return sidecar, json.loads(data.decode("utf-8"), object_pairs_hook=_unique_fields)


class UnmatchedMerge(RuntimeError):
    """A job branch merged, but nothing names its items yet. Later passes look again."""


class NoRecord(UnmatchedMerge):
    """This host has no record of the job. Another host may have run it."""


_NO_MATCH = "the publication record is not final or does not agree with this pull request"


def _check_record(cfg, row, repo, number, branch):
    """Return the items, head and publisher of a final binding-v1 record of this PR.

    The one check for a record, whether it stands in a file or on the board."""
    mismatch = UnmatchedMerge(_NO_MATCH)
    if not isinstance(row, dict):
        raise mismatch
    head, publisher, items = row.get("head"), row.get("publisher_job"), row.get("items")
    if (type(row.get("version")) is not int or type(row.get("pr")) is not int
            or row.get("verified") is not True or row.get("final") is not True
            or not isinstance(head, str) or not SHA_RE.fullmatch(head)
            or not isinstance(publisher, str) or not _JOB.fullmatch(publisher)
            or not isinstance(items, list) or not 1 <= len(items) <= _MAX_TARGETS
            or not all(isinstance(item, str) and cfg.item_re.fullmatch(item) for item in items)
            or len(set(items)) != len(items)):
        raise mismatch
    expected = dict(version=1, forge="github", repo=repo, pr=number, branch=branch, head=head,
                    owner_job=branch.removeprefix("wt/"), publisher_job=publisher, items=items,
                    verified=True, final=True)
    if row != expected:
        raise mismatch
    return tuple(items), head, publisher


def _published(cfg, repo, number, branch):
    """Return the ordered items and the head of the controller's final record for this PR."""
    name = branch.removeprefix("wt/")
    if not branch.startswith("wt/") or not _JOB.fullmatch(name):
        raise UnmatchedMerge("the branch does not name a job")
    try:
        sidecar, row = _read_publication(cfg.publication_dir, name)
    except FileNotFoundError:
        raise NoRecord("the job has no publication record") from None
    except (OSError, ValueError, RecursionError):
        raise UnmatchedMerge("the publication record is unreadable") from None
    if sidecar:
        return _check_record(cfg, row, repo, number, branch)[:2]

    mismatch = UnmatchedMerge(_NO_MATCH)
    if not isinstance(row, dict):
        raise mismatch
    receipt = row.get("publication")
    binding = row.get("publication_binding")
    outcome = row.get("end_publication")
    item = row.get("item")
    if row.get("publication_refusal"):
        raise UnmatchedMerge("the publication was refused")
    head = outcome.get("head") if isinstance(outcome, dict) else None
    if (row.get("name") != name or row.get("job") != "task" or row.get("state") != "done"
            or row.get("forge") != cfg.forge or row.get("repo") != repo
            or not isinstance(head, str) or not SHA_RE.fullmatch(head)
            or not isinstance(item, str) or not cfg.item_re.fullmatch(item)
            or not all(isinstance(r, dict) and type(r.get("pr")) is int and r["pr"] == number
                       for r in (row, receipt, binding, outcome))
            or any(r.get("head") != head for r in (receipt, binding, outcome))
            or any(r.get("branch") != branch or r.get("repo") != repo for r in (receipt, binding))
            or receipt.get("verified") is not True or receipt.get("final") is not True
            or outcome.get("state") != "published" or outcome.get("final") is not True):
        raise mismatch
    return (item,), head


def _publication(cfg, repo, number, branch, head):
    """Return the recorded items of an open PR only when this exact head was published."""
    if not cfg.publication_dir or not cfg.provider.supports_publications:
        return None
    try:
        items, published = _published(cfg, repo, number, branch)
    except UnmatchedMerge:
        return None
    return items if published == head else None


def seed_item(cfg: Config, pr: dict, *, lookup=None) -> str | None:
    """Explicit references win. A job branch only selects a private receipt."""
    item = explicit_item(cfg, pr)
    if item or not cfg.publication_dir or not cfg.provider.supports_publications:
        return item
    repo, number = pr.get("repo"), pr.get("number")
    head, branch = pr.get("head_ref_oid"), pr.get("head_ref")
    if (repo not in cfg.repos or type(number) is not int or number < 1
            or not isinstance(head, str) or not SHA_RE.fullmatch(head) or pr.get("head", head) != head
            or not isinstance(branch, str) or pr.get("cross_repository") is not False
            or skipped(cfg, {**pr, "draft": False})):
        return None
    items = _publication(cfg, repo, number, branch, head) if lookup is None else lookup(repo, number, branch, head)
    return items[0] if items else None


def trusted(cfg: Config, login: str | None, association: str | None) -> bool:
    """A login whose GitHub input may recruit a job: a configured login, or a
    trusted repo association. Missing association is untrusted. The GitHub Actions release exception below grants
PR author trust only for a verified release head."""
    if not login:
        return False
    return (login in cfg.trusted_logins or login in cfg.verdict_logins
            or association in cfg.trusted_associations)


RELEASE_FILES = frozenset({
    ".release-please-manifest.json", "CHANGELOG.md", "VERSION", "VERSION.txt",
    "Cargo.toml", "Cargo.lock", "pyproject.toml", "uv.lock", "poetry.lock",
    "package.json", "package-lock.json", "pnpm-lock.yaml", "yarn.lock",
})


RELEASE_BRANCHES = ("release-please--", "release-plz-", "release-plz/")


def release_candidate(cfg: Config, pr: dict) -> bool:
    """Permit a detail read only. The listed branch cannot prove the diff."""
    branch = pr.get("head_ref") or ""
    return (cfg.provider.supports_release_bot and pr.get("author_is_bot") is True
            and pr.get("author") in {"github-actions", "github-actions[bot]", "app/github-actions"}
            and pr.get("cross_repository") is False
            and not pr.get("draft") and pr["author"] not in cfg.skip_authors
            and branch.startswith(RELEASE_BRANCHES)
            and not any(branch.startswith(prefix) for prefix in cfg.skip_branch_prefixes
                        if prefix != "release-please--"))


def skipped(cfg: Config, pr: dict) -> bool:
    author = pr.get("author") or ""
    if pr.get("author_is_bot") or author.endswith("[bot]"):
        return not (release_candidate(cfg, pr) and pr.get("release_head")
                    and pr["release_head"] == pr.get("head") == pr.get("head_ref_oid"))
    return bool(pr.get("draft") or author in cfg.skip_authors
                or not trusted(cfg, author, pr.get("author_association"))
                or any((pr.get("head_ref") or "").startswith(p) for p in cfg.skip_branch_prefixes))


def held(cfg: Config, pr: dict) -> bool:
    """True when a hold label parks the PR, or its labels could not be read in
    full. A PR dict without a `labels` key (a source that does not read labels)
    is not held. A held PR recruits no `ci-red` fix: a hold gate fails its own
    check by design, so red there is the hold working, not a fault to fix. It
    also makes no landing request: a head has only one, and spending it on a PR
    that must not land leaves nothing to send when the label is removed."""
    if pr.get("labels_complete") is False:
        return True
    return any(name in cfg.hold_labels for name in pr.get("labels") or ())


def held_target(cfg: Config, pr: dict) -> bool:
    """True for a PR that `held_reviews` covers. Labels that could not be read prove no hold."""
    return (pr.get("repo") in cfg.held_reviews and pr.get("labels_complete") is not False
            and any(name in cfg.hold_labels for name in pr.get("labels") or ()))


def considered(cfg: Config, pr: dict, *, keep_drafts: bool = False) -> bool:
    """Whether the details of this PR are needed. A held draft can wait for its review too."""
    return not skipped(cfg, {**pr, "draft": False} if keep_drafts or held_target(cfg, pr) else pr)


def base_merges(cfg: Config, pr: dict) -> list[tuple[str, list[str]]]:
    """The merge commits on the head's first-parent line, newest first, that
    only bring base-branch commits in: [(merge, parents)].

    Needs the PR's complete commit list (`commits`, oldest first, each with
    `oid` and `parents`; `commits_complete`). A merge parent outside that list
    is on the base branch, because GitHub lists every commit reachable from the
    head and not from the base. A merge parent inside the list (another branch
    merged into the PR) is new code and stops the walk, as does any ordinary
    commit, a list that does not end at the head, or a truncated list.
    """
    head = pr["head"]
    commits = pr.get("commits")
    if (not cfg.carry_verdicts_over_base_merges or not pr.get("commits_complete")
            or not isinstance(commits, list) or not commits or commits[-1].get("oid") != head):
        return []
    parents = {c.get("oid"): c.get("parents") for c in commits}
    out, cur, seen = [], head, set()
    while cur not in seen:
        seen.add(cur)
        ps = parents.get(cur)
        if not isinstance(ps, list) or len(ps) < 2:
            break  # an ordinary commit (or unknown parents): the PR changed here
        first, others = ps[0], ps[1:]
        if first not in parents or any(o in parents for o in others):
            break  # not a base-only merge on the PR's first-parent line
        out.append((cur, list(ps)))
        cur = first
    return out


def verdict_commits(cfg: Config, pr: dict, *, proven: bool = True) -> frozenset[str]:
    """The commits whose verdicts count for the head: the head, plus each
    earlier PR commit reached from it through base-only merges (base_merges).

    proven=True (what an APPROVE needs) also requires each merge on the way to
    be proved clean (`pr["clean_merges"][merge] is True`, see merge_is_clean):
    a merge whose tree is not the clean automatic merge of its parents carries
    a conflict resolution or an extra edit, which nobody reviewed. proven=False
    (what a REQUEST CHANGES needs: carrying a block is fail-safe) takes the
    commit-list shape alone.
    """
    proofs = pr.get("clean_merges") or {}
    out = {pr["head"]}
    if proven and pr.get("workflow_change") is True:
        return frozenset(out)  # attended workflow approval is bound to one head
    for merge, ps in base_merges(cfg, pr):
        if proven and proofs.get(merge) is not True:
            break
        out.add(ps[0])
    return frozenset(out)


def comment_verdict(cfg: Config, comment: dict) -> tuple[str, str] | None:
    login = comment.get("author")
    match = VERDICT_LINE.match(comment.get("body") or "")
    if not match or not login:
        return None
    word = "approve" if match[1].upper() == "APPROVE" else "changes"
    if login in cfg.verdict_logins or (
            cfg.provider.trusts_change_comments and word == "changes" and login in cfg.trusted_logins):
        return word, match[2].lower()
    return None


def head_verdicts(cfg: Config, pr: dict) -> list[str] | None:
    """Chronological verdicts ('approve'/'changes') that count for the current
    head (see verdict_commits), or None when the review/comment lists were
    truncated (unknown)."""
    if not pr.get("reviews_complete") or not pr.get("comments_complete"):
        return None
    author = pr.get("author")
    counted = {"approve": verdict_commits(cfg, pr), "changes": verdict_commits(cfg, pr, proven=False)}
    timed = []
    for r in pr.get("reviews", []):
        state = r.get("state")
        word = {"APPROVED": "approve", "CHANGES_REQUESTED": "changes"}.get(state)
        if (word and r.get("commit") in counted[word] and r.get("author") and r["author"] != author
                and trusted(cfg, r["author"], r.get("association"))):
            timed.append((r.get("at") or "", word))
    for c in pr.get("comments", []):
        verdict = comment_verdict(cfg, c)
        if verdict and verdict[1] in counted[verdict[0]]:
            timed.append((c.get("at") or "", verdict[0]))
    return [v for _, v in sorted(timed, key=lambda t: t[0])]


def check_state(pr: dict) -> str:
    """'green' | 'red' | 'pending' | 'unknown' for the head's required checks.

    Required = contexts GitHub marks required for this PR. A repo with no
    required checks falls back to every reported check. No checks at all, or a
    truncated list that shows no failure, is unknown.
    """
    contexts = pr.get("checks")
    if contexts is None:
        return "unknown"
    required = [c for c in contexts if c.get("required")]
    pool = required or contexts
    states = [c.get("state") for c in pool]
    if any(s in FAIL for s in states):
        return "red"
    if not pr.get("checks_complete") or not pool:
        return "unknown"
    if all(s in PASS for s in states):
        return "green"
    return "pending"


# A merge-queue entry in one of these states is GitHub's to land or eject. Every
# job recruited for it could only refuse to move the enqueued head, so nothing
# is emitted; an ejected (UNMERGEABLE) or absent entry is ordinary work again.
QUEUED = frozenset({"QUEUED", "AWAITING_CHECKS", "MERGEABLE", "LOCKED"})


def queued(pr: dict) -> str | None:
    """The merge-queue state that parks this head, or None.

    A source that does not read the queue (no `merge_queue` key) is not
    queued. An unreadable queue state ("unknown") parks the head: unknown
    recruits nothing, as everywhere in this adapter.
    """
    state = pr.get("merge_queue")
    return state if state in QUEUED or state == "unknown" else None


def churn_counts(cfg: Config, pr: dict) -> tuple[int, int] | None:
    """Distinct visible entries give a lower bound even on a truncated GitHub thread."""
    if pr.get("repo") not in cfg.repo_lanes or pr.get("draft"):
        return None
    if cfg.provider.requires_complete_thread and not (pr.get("reviews_complete") and pr.get("comments_complete")):
        return None

    def distinct(rows):
        seen = set()
        for row in rows:
            key = row.get("id") or (row.get("author"), row.get("at"), row.get("commit"), row.get("body"))
            if key not in seen:
                seen.add(key)
                yield row

    rounds = sum(1 for r in distinct(pr.get("reviews", []))
                 if r.get("state") == "CHANGES_REQUESTED" and r.get("author") != pr.get("author")
                 and trusted(cfg, r.get("author"), r.get("association"))
                 and SHA_RE.fullmatch(r.get("commit") or ""))
    comments = 0
    for c in distinct(pr.get("comments", [])):
        login = c.get("author")
        if trusted(cfg, login, c.get("association")) or login in cfg.churn_bot_logins:
            comments += 1
        verdict = comment_verdict(cfg, c)
        if verdict and verdict[0] == "changes":
            rounds += 1
    return (rounds, comments) if rounds >= 3 or comments >= 6 else None


def review_satisfied(cfg: Config, pr: dict, verdicts: list[str] | None) -> bool:
    """Only readable history and either an effective approval or a proven exemption."""
    if verdicts is None:
        return False
    if verdicts:
        return verdicts[-1] == "approve"
    return pr.get("review_mode") == "none" and (
        not cfg.provider.requires_workflow_proof or pr.get("workflow_change") is False)


def active_churn(cfg: Config, pr: dict, verdicts: list[str] | None) -> bool:
    # A held thread still needs intervention. Only a superseding verdict
    # resolves repeated requests, never a policy exemption alone.
    if verdicts and verdicts[-1] == "approve" and not held(cfg, pr):
        return False
    return churn_counts(cfg, pr) is not None


def judge(cfg: Config, pr: dict, *, triage: bool = False) -> list[tuple[str, str]]:
    """[(job, reason)] the current head needs; [] when nothing or unknown."""
    head = pr.get("head")
    if skipped(cfg, pr) or not isinstance(head, str) or not SHA_RE.fullmatch(head):
        return []
    if queued(pr):
        return []
    if pr.get("head_ref_oid") and pr["head_ref_oid"] != head:
        return []  # head moved between reads: next run decides
    if pr.get("merged", False) is not False or pr.get("state", "OPEN") not in ("OPEN", "open"):
        return []
    verdicts = head_verdicts(cfg, pr)
    if active_churn(cfg, pr, verdicts):
        if cfg.repo_lanes[pr["repo"]] not in cfg.lane_leads:
            print(f"pr-lifecycle: {pr['repo']}#{pr['number']}: churn lane has no lead", file=sys.stderr)
            return []
        return [("lead", "review-churn")]
    if verdicts is None and pr["repo"] in cfg.repo_lanes:
        return []  # Hidden history may contain a veto or enough churn to require a lead.
    checks = check_state(pr)
    out: list[tuple[str, str]] = []
    if verdicts is not None and verdicts and verdicts[-1] == "changes":
        out.append(("task", "changes-requested"))
    elif checks == "red":
        if not held(cfg, pr):
            out.append(("task", "ci-red"))
    elif triage and verdicts is not None and not held(cfg, pr):
        out.append(("task", "unbound-triage"))
    elif review_satisfied(cfg, pr, verdicts):
        out.append(("auto-merge", "review-satisfied"))
    elif verdicts == []:
        out.append(("review", "new-head-unreviewed"))
    if held(cfg, pr):
        out = [j for j in out if j[0] != "auto-merge"]  # kept for the first read after the hold
    return cfg.provider.landing(cfg, pr, verdicts, checks, out, forgejo_landing)


def forgejo_landing(cfg: Config, pr: dict, verdicts: list[str] | None, checks: str,
                    out: list[tuple[str, str]]) -> list[tuple[str, str]]:
    """Forgejo has no auto-merge to hand a head to, so `auto-merge` is never
    emitted there. A completely green head instead recruits `merge` with
    reason `ci-green`: the deterministic pr-risk lane, which decides the tier
    and refuses anything not ready at that exact head. Red, a standing
    REQUEST CHANGES, a hold label, pending, unknown checks or unreadable
    verdicts recruit no merge. An unreviewed head still recruits its review."""
    if ("auto-merge", "review-satisfied") not in out:
        return out
    if (checks == "green" and verdicts is not None and not (verdicts and verdicts[-1] == "changes")
            and not held(cfg, pr)):
        return [("merge", "ci-green")]
    return []


DRAFT_IDLE = dt.timedelta(hours=48)
FINISH_TASK = ("Decide whether this draft is still wanted or superseded. If wanted, finish it and "
               "mark ready for normal review and auto-merge. If superseded, close with a one-line reason.")


def timestamp(value) -> dt.datetime:
    if isinstance(value, str):
        at = dt.datetime.fromisoformat(value)
        if at.tzinfo is not None:
            return at
    raise ValueError("expected a timestamp with timezone")


def stale_draft(pr: dict, now: dt.datetime, *, author_ended: bool, busy: bool) -> bool:
    """Shared lifecycle and alert predicate. A busy item always wins over age."""
    if pr.get("draft") is not True or busy:
        return False
    if author_ended:
        return True
    try:
        return now - timestamp(pr.get("last_commit_at")) > DRAFT_IDLE
    except ValueError:
        return False


@dataclass
class DraftJobs:
    remaining: int
    offered: set[str]
    busy_prs: set = field(default_factory=set)
    busy_items: set = field(default_factory=set)
    unplaced_items: set = field(default_factory=set)  # of jobs that name no PR on this forge
    ended: set = field(default_factory=set)

    @classmethod
    def read(cls, cfg: Config, now: dt.datetime):
        doc = json.loads(Path(cfg.draft_jobs).read_bytes())
        if not isinstance(doc, dict) or doc.get("complete") is not True or not isinstance(doc.get("jobs"), list):
            raise ValueError("incomplete draft job snapshot")
        if not dt.timedelta() <= now - timestamp(doc.get("observed_at")) <= dt.timedelta(minutes=5):
            raise ValueError("stale draft job snapshot")
        recent, offered = doc.get("recruits_last_hour"), doc.get("offered")
        if type(recent) is not int or recent < 0 or not isinstance(offered, list) or not all(
                isinstance(e, str) and re.fullmatch("[0-9a-f]{64}", e) for e in offered):
            raise ValueError("invalid draft recruitment history")
        jobs = cls(min(cfg.max_per_tick, cfg.max_per_hour - recent), set(offered))
        for row in doc["jobs"]:
            if not isinstance(row, dict):
                raise ValueError("invalid job")
            repo, number, item = row.get("repo"), row.get("pr"), row.get("item")
            if item is not None and (not isinstance(item, str) or not item or item.strip() != item):
                raise ValueError("invalid job item")
            if repo is not None or number is not None:
                if not isinstance(repo, str) or not REPO_RE.fullmatch(repo) or type(number) is not int or number < 1:
                    raise ValueError("invalid job PR")
            if row.get("state") == "author-ended":
                head = row.get("head")
                if not repo or not isinstance(head, str) or not SHA_RE.fullmatch(head):
                    raise ValueError("invalid ended author head")
                jobs.ended.add((repo, number, head))
            elif row.get("state") in ("live", "queued") and (repo or item):
                if repo:
                    jobs.busy_prs.add((repo, number))
                if item:
                    jobs.busy_items.add(item)
                    if not repo:
                        jobs.unplaced_items.add(item)
            else:
                raise ValueError("unknown job state or target")
        return jobs

    def admit(self, cfg: Config, pr: dict, now: dt.datetime, eid: str, item: str | None) -> bool:
        key = pr["repo"], pr["number"]
        if not stale_draft(pr, now, author_ended=(*key, pr["head"]) in self.ended,
                           busy=key in self.busy_prs or item in self.busy_items):
            return False
        if eid not in self.offered:
            if self.remaining <= 0:
                return False
            self.remaining -= 1
        self.busy_prs.add(key)
        if item:
            self.busy_items.add(item)
        return True


HELD_REVIEW = "held-unreviewed"
# Held, finished and without a verdict. The second one was held before the switch-on.
HELD_WAITING = frozenset({"request", "before"})
# This rule has no opinion on these, so the ordinary judgement stands.
_HELD_ORDINARY = frozenset({"excluded", "not-finished", "before"})
_NO_REVIEW_YET = re.compile(r"[*_`]*no review yet[.!]?[*_`]*", re.I)


def no_review_yet(cfg: Config, pr: dict) -> bool:
    """A line of its own in the description, or the first line of a trusted comment."""
    lines = (pr.get("body") or "").splitlines()
    for c in pr.get("comments", []):
        if trusted(cfg, c.get("author"), c.get("association")):
            lines += (c.get("body") or "").splitlines()[:1]
    return any(_NO_REVIEW_YET.fullmatch(line.strip()) for line in lines)


def _checks_beside_gate(cfg: Config, pr: dict) -> str:
    """'red' | 'unknown' | 'ok' for the required checks, without the hold's own gate."""
    contexts = pr.get("checks")
    if contexts is None:
        return "ok"  # nothing reported on this head
    unknown = not pr.get("checks_complete")
    for c in [c for c in contexts if c.get("required")] or contexts:
        name = cfg.provider.check_job(c.get("name") or "", cfg.hold_gates)
        if name in cfg.hold_gates:
            continue
        if c.get("state") in FAIL:
            if name is not None:
                return "red"
            unknown = True  # it may be the gate
    return "unknown" if unknown else "ok"


def held_state(cfg: Config, pr: dict, item: str | None, jobs: DraftJobs | None) -> str:
    """`request` when this held head needs its one review request, else the reason why not."""
    head, key = pr.get("head"), (pr["repo"], pr["number"])
    if (skipped(cfg, {**pr, "draft": False})
            or (pr.get("head_ref") or "").startswith(RELEASE_BRANCHES)):
        return "excluded"
    if (not isinstance(head, str) or not SHA_RE.fullmatch(head) or pr.get("head_ref_oid", head) != head
            or queued(pr) or pr.get("merged", False) is not False
            or pr.get("state", "OPEN") not in ("OPEN", "open")):
        return "changed"
    verdicts = head_verdicts(cfg, pr)
    if verdicts is None:
        return "unreadable"
    if verdicts:
        return "verdict"
    if no_review_yet(cfg, pr):
        return "no-review-yet"
    if jobs is None:
        return "jobs-unknown"
    if key in jobs.busy_prs or item in jobs.unplaced_items:
        return "busy"
    # A merge that only brought the base in leaves the finished work as it was.
    if not any((*key, oid) in jobs.ended for oid in verdict_commits(cfg, pr, proven=False)):
        return "not-finished"
    checks = _checks_beside_gate(cfg, pr)
    if checks != "ok":
        return f"checks-{checks}"
    try:
        # A push, a label or a comment after the switch-on counts as its event.
        return "before" if timestamp(pr.get("updated_at")) < cfg.held_reviews[pr["repo"]] else "request"
    except ValueError:
        return "unreadable"


def held_actions(state: str, actions: list[tuple[str, str]]) -> list[tuple[str, str]]:
    """Put the review request of a held head in its place.

    An ordinary `review` uses the same event ID. Sent too early, it would spend
    the only request of this head."""
    others = [a for a in actions if a[0] != "review"]
    if state == "request" and not others:
        return [("review", HELD_REVIEW)]
    return actions if state in _HELD_ORDINARY else others


def unbound_attention(cfg: Config, inventory: list[dict], now: dt.datetime, *, lookup=None) -> list[dict]:
    """Keep inventory observations separate from the projected action stream."""
    rows = []
    if not cfg.provider.supports_publications:
        return rows
    for pr in inventory:
        if (pr.get("state", "OPEN") not in ("OPEN", "open") or pr.get("merged")
                or pr.get("cross_repository") or release_candidate(cfg, pr)
                or skipped(cfg, {**pr, "draft": False}) or seed_item(cfg, pr, lookup=lookup)):
            continue
        try:
            idle = (now - timestamp(pr.get("updated_at"))).total_seconds()
        except ValueError:
            idle = None
        due = idle is not None and idle >= cfg.unbound_hours * 3600
        rows.append({"item": f"{pr['repo']}#{pr['number']}:unbound", "verdict": "WAIT",
                     "work_kind": "triage" if due else "attention",
                     "evidence": "unbound-triage-due" if due else "unbound-pr"})
    return rows


def records(cfg: Config, prs: list[dict], now: dt.datetime, *,
            inventory: list[dict] | None = None, runs: dict | None = None,
            census: list | None = None) -> list[dict]:
    """Emitter records. `runs` (run name -> code_change_routes.Run) routes a
    PR by its signed code-change transition; None is the state-based
    judgement alone (code_change off, or its status UNKNOWN). `census` collects
    (PR, held_state) for every held PR of `held_reviews`."""
    observed = now.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    out = []
    lookup = functools.cache(functools.partial(_publication, cfg))
    attention = unbound_attention(cfg, prs if inventory is None else inventory, now, lookup=lookup)
    attention = list({row["item"]: row for row in attention}.values())
    due = {row["item"] for row in attention if row["work_kind"] == "triage"}
    emitted = set()
    drafts = snapshot = None
    finishing = cfg.stale_drafts and any(p.get("draft") for p in prs)
    if finishing or any(held_target(cfg, p) for p in prs):
        try:
            snapshot = DraftJobs.read(cfg, now)
            drafts = snapshot if finishing else None
        except (OSError, TypeError, ValueError) as exc:
            print(f"pr-lifecycle: draft jobs unknown: {exc}", file=sys.stderr)
    planned = []
    for pr in prs:
        if queued(pr) and not skipped(cfg, pr):
            print(f"pr-lifecycle: {pr['repo']}#{pr['number']}@{str(pr.get('head'))[:8]}: "
                  f"skipped, in merge queue ({queued(pr)})", file=sys.stderr)
        item = seed_item(cfg, pr, lookup=lookup)
        triage = (cfg.unbound_triage and not item and pr.get("cross_repository") is False
                  and f"{pr['repo']}#{pr['number']}:unbound" in due)
        actions = judge(cfg, pr, triage=triage)
        if drafts and pr.get("draft") is True and not held(cfg, pr) and not queued(pr):
            head = pr.get("head")
            if (isinstance(head, str) and SHA_RE.fullmatch(head) and pr.get("head_ref_oid", head) == head
                    and not skipped(cfg, {**pr, "draft": False})):
                actions = [("task", "stale-draft")]
        elif runs is not None:
            run = runs.get(ccr.run_id(pr["repo"], pr["number"], cfg.provider.name))
            routed = ccr.route(sys.modules[__name__], cfg, pr, run, actions)
            if routed is not None:
                actions = routed
        if held_target(cfg, pr):
            state = held_state(cfg, pr, item, snapshot)
            actions = held_actions(state, actions)
            if census is not None:
                census.append((pr, state))
        planned.append((pr, item, actions))
    lane_rows = []
    if runs is not None:
        waiting, lane_rows = ccr.serialize(cfg, [(p, a) for p, _, a in planned])
        planned = [(p, i, [] if (p["repo"], p["number"]) in waiting else a) for p, i, a in planned]
    for pr, item, actions in planned:
        for job, reason in actions:
            identity = cfg.provider.identity(pr["repo"])
            # Marking ready can expose a CI fix task at the very same head.
            kind = reason if reason in ("stale-draft", "unbound-triage") else job
            # Intervention belongs to the PR, even after a push or another verdict.
            event_head = "" if job == "lead" else pr["head"]
            scope = f"@{event_head}" if event_head else ""
            eid = event_id(identity, pr["number"], event_head, kind)
            if eid in emitted:
                continue
            if reason == "stale-draft" and not drafts.admit(cfg, pr, now, eid, item):
                continue
            emitted.add(eid)
            action = {"event_id": eid, "repo": pr["repo"], "pr": pr["number"], "head": pr["head"],
                      "job": job, "item": item, "reason": reason, "observed_at": observed}
            if reason == "stale-draft":
                action["task"] = FINISH_TASK
            if reason == "unbound-triage":
                action["task"] = ("Check for an existing private work item and route this PR for binding. "
                                  "Respect holds. Do not publish private identifiers or merge.")
            if job == "lead":
                lane = cfg.repo_lanes[pr["repo"]]
                rounds, comments = churn_counts(cfg, pr)
                verdicts = head_verdicts(cfg, pr)
                action.update(lane=lane, lead=cfg.lane_leads[lane], change_rounds=rounds,
                              trusted_comments=comments, held=held(cfg, pr),
                              changes_requested=verdicts is None or bool(verdicts and verdicts[-1] == "changes"),
                              task="Diagnose the repeated reviews or comments and coordinate correction. "
                                   "Respect holds and vetoes. Do not request another review or merge.")
            action.update(cfg.provider.action_fields)
            out.append({"item": f"{identity}#{pr['number']}{scope}:{kind}", "verdict": "READY",
                        "event_id": eid, "work_kind": job, "evidence": reason, "action": action})
    if runs is not None:
        open_prs = {(p["repo"], p["number"]) for p in (prs if inventory is None else inventory)}
        out += lane_rows + ccr.run_rows(cfg, runs, open_prs)
    return out + attention


LANDING_JOBS = frozenset({"auto-merge", "merge"})


def landing_open(cfg: Config, pr: dict, fresh: dict | None) -> bool:
    """True when a fresh read proves the judged head may still be landed.
    A missing read is UNKNOWN, and nothing lands on UNKNOWN."""
    return bool(fresh and fresh["head_ref_oid"] == pr["head"] and fresh["state"] in ("OPEN", "open")
                and fresh["draft"] is False and fresh["labels_complete"] is True and not held(cfg, fresh))


def reread(cfg: Config, prs: list[dict]) -> dict[tuple[str, int], dict]:
    """{(repo, number): labels, state, draft and head as they are now}. A PR
    whose answer is missing or malformed has no entry."""
    facts = {}
    for start in range(0, len(prs), MAX_BATCH):
        try:
            facts.update(cfg.provider.landing_facts(cfg, prs[start:start + MAX_BATCH],
                                                    _github_landing_facts, _forgejo_landing_facts))
        except (RuntimeError, OSError, ValueError, KeyError, TypeError, AttributeError,
                subprocess.SubprocessError) as exc:
            print(f"pr-lifecycle: landing re-read UNKNOWN ({type(exc).__name__})", file=sys.stderr)
    return facts


def confirm_landings(cfg: Config, prs: list[dict], rows: list[dict]) -> list[dict]:
    """Drop each landing request that a last read does not prove.

    The labels were read before the checks, reviews, policy and merge proofs,
    so a hold can arrive in between. A dropped request was never written, so a
    later run can still make it."""
    wanted = {(r["action"]["repo"], r["action"]["pr"]) for r in rows if r["work_kind"] in LANDING_JOBS}
    pulls = {key: p for p in prs if (key := (p["repo"], p["number"])) in wanted}
    if not pulls:
        return rows
    facts = reread(cfg, list(pulls.values()))
    out = []
    for r in rows:
        if r["work_kind"] in LANDING_JOBS:
            key = r["action"]["repo"], r["action"]["pr"]
            if not landing_open(cfg, pulls[key], facts.get(key)):
                print(f"pr-lifecycle: {key[0]}#{key[1]}: held, changed or unreadable just before the "
                      "landing request; not sent", file=sys.stderr)
                continue
        out.append(r)
    return out


# ---------------------------------------------------------------- review policy

def review_mode_from_rows(rows) -> str:
    """st's rule (shantytown ephemeral.review_mode_from_rows): only a single,
    unanimous "none" waives review; no row, an unknown value or conflicting
    rows mean "non-author"."""
    if not isinstance(rows, list):
        return "non-author"
    modes = set()
    for row in rows:
        value = row.get("mode") if isinstance(row, dict) else None
        if isinstance(value, dict):
            value = value.get("value")
        modes.add(str(value).rsplit("/", 1)[-1].rsplit("#", 1)[-1] if value else "")
    return "none" if modes == {"none"} else "non-author"


class ReadDeadline(RuntimeError):
    """This run has no read time left. The next run continues."""


def _time_left(cfg: Config, limit):
    """The timeout for one read, cut to the deadline of the current phase."""
    if cfg.read_deadline is None:
        return limit
    left = cfg.read_deadline - time.monotonic()
    if left <= 0:
        raise ReadDeadline("no read time left in this run")
    return min(limit, left)


def _ask(cfg: Config, name: str, params: dict) -> list:
    req = urllib.request.Request(
        cfg.quipu_url.rstrip("/") + "/ask", data=json.dumps({"name": name, "params": params}).encode(),
        method="POST", headers={"Content-Type": "application/json", "User-Agent": "chaski-pr-lifecycle/1",
                                "X-Quipu-Client": "chaski"})
    with urllib.request.urlopen(req, timeout=_time_left(cfg, min(cfg.timeout_s, 10))) as resp:
        result = json.loads(resp.read(1_000_001))
    if (not isinstance(result, dict) or result.get("error") or result.get("truncated") is not False
            or not isinstance(result.get("rows"), list) or type(result.get("count")) is not int
            or result["count"] != len(result["rows"]) or result["count"] >= REVIEW_MODE_LIMIT):
        raise ValueError("named query completeness UNKNOWN")
    return result["rows"]


def review_modes(cfg: Config, repos, ask=_ask) -> dict[str, str | None]:
    """{repo: "none" | "non-author" | None}, one Quipu read per repo. None is
    unreadable (no quipu_url, timeout, refusal, truncation): review stays
    required, as it is for "non-author"."""
    out: dict[str, str | None] = {}
    for repo in sorted(set(repos)):
        if not cfg.quipu_url:
            out[repo] = None
            continue
        try:
            out[repo] = review_mode_from_rows(ask(cfg, REVIEW_MODE_QUERY, {"repo": repo}))
        except Exception as exc:  # noqa: BLE001 - unreadable is UNKNOWN, never "none"
            print(f"pr-lifecycle: {repo}: review mode unreadable ({type(exc).__name__}); "
                  "review required", file=sys.stderr)
            out[repo] = None
    return out


# ---------------------------------------------------------------- merge proofs

def _git(cfg: Config, gitdir: Path | None, *args: str) -> subprocess.CompletedProcess:
    helper = "!" + shlex.join([*cfg.gh, "auth", "git-credential"])
    pre = [*cfg.git, "-c", "credential.helper=", "-c", f"credential.helper={helper}"]
    if gitdir is not None:
        pre += ["--git-dir", str(gitdir)]
    return subprocess.run([*pre, *args], capture_output=True, text=True, timeout=cfg.timeout_s,
                          check=False, env={**os.environ, "GIT_TERMINAL_PROMPT": "0"})


def merge_is_clean(cfg: Config, gitdir: Path, merge: str, parents: list[str]) -> bool:
    """True only when `merge` has exactly these two parents and its tree is the
    clean automatic merge of them (`git merge-tree --write-tree`, no conflict).
    Anything else (an evil merge, a conflict resolution, an octopus, a git
    failure) is False: the approval does not carry."""
    if len(parents) != 2 or not all(SHA_RE.fullmatch(x or "") for x in [merge, *parents]):
        return False
    got = _git(cfg, gitdir, "rev-list", "--parents", "-n", "1", merge)
    if got.returncode != 0 or got.stdout.split() != [merge, *parents]:
        return False
    tree = _git(cfg, gitdir, "rev-parse", "--verify", f"{merge}^{{tree}}")
    clean = _git(cfg, gitdir, "merge-tree", "--write-tree", "--no-messages", *parents)
    lines = clean.stdout.split()
    return (tree.returncode == 0 and clean.returncode == 0 and len(lines) >= 1
            and SHA_RE.fullmatch(lines[0]) is not None and lines[0] == tree.stdout.strip())


def _repo_git(cfg: Config, repo: str, oids: list[str]) -> Path:
    """A blobless bare mirror of `repo` under git_cache holding `oids`
    (fetched only when missing). Raises on any failure."""
    gitdir = Path(cfg.git_cache) / (repo.replace("/", "__") + ".git")
    url = f"https://github.com/{repo}.git"
    if not (gitdir / "HEAD").exists():
        gitdir.parent.mkdir(parents=True, exist_ok=True)
        r = _git(cfg, None, "clone", "--bare", "--quiet", "--filter=blob:none", "--no-tags", url, str(gitdir))
        if r.returncode != 0:
            raise RuntimeError(f"git clone {repo} failed: {r.stderr[:200]}")
    missing = [o for o in oids if _git(cfg, gitdir, "cat-file", "-e", f"{o}^{{commit}}").returncode != 0]
    if missing:
        r = _git(cfg, gitdir, "fetch", "--quiet", "--no-tags", "origin", *missing)
        if r.returncode != 0:
            raise RuntimeError(f"git fetch {repo} failed: {r.stderr[:200]}")
    return gitdir


def _verdict_targets(cfg: Config, pr: dict) -> set[str]:
    """Commits an APPROVE names (trusted review or crew comment), unfiltered by
    head; used only to decide whether a merge proof is worth running."""
    out = {r.get("commit") for r in pr.get("reviews", []) if r.get("state") == "APPROVED"}
    for c in pr.get("comments", []):
        verdict = comment_verdict(cfg, c)
        if verdict and verdict[0] == "approve":
            out.add(verdict[1])
    return {o for o in out if o}


def add_merge_proofs(cfg: Config, prs: list[dict], prove=None) -> list[dict]:
    """Set pr["clean_merges"] = {merge: bool} for the base-only merges an
    APPROVE would have to carry across, newest first, stopping at the first
    merge that is not clean. Only PRs whose APPROVE sits on an earlier commit
    of that line are proved, so a tick with no main sync runs no git at all.
    No git_cache means no proof, so an APPROVE does not carry."""
    for pr in prs:
        if "clean_merges" in pr or not considered(cfg, pr) or not SHA_RE.fullmatch(pr.get("head") or ""):
            continue
        chain = base_merges(cfg, pr)
        targets = _verdict_targets(cfg, pr)
        reach = [i for i, (_, ps) in enumerate(chain) if ps[0] in targets]
        if not reach:
            continue
        chain = chain[:reach[-1] + 1]
        proofs: dict[str, bool] = {}
        if cfg.git_cache or prove:
            try:
                if prove is None:
                    gitdir = _repo_git(cfg, pr["repo"], [m for m, _ in chain])
                    check = lambda m, ps: merge_is_clean(cfg, gitdir, m, ps)  # noqa: E731
                else:
                    check = prove
                for merge, ps in chain:
                    proofs[merge] = bool(check(merge, ps))
                    if not proofs[merge]:
                        print(f"pr-lifecycle: {pr['repo']}#{pr['number']}: merge {merge[:12]} is not a "
                              "clean merge of its parents; approval does not carry", file=sys.stderr)
                        break
            except Exception as exc:  # noqa: BLE001 - unproved is not clean
                print(f"pr-lifecycle: {pr['repo']}#{pr['number']}: merge proof unknown "
                      f"({type(exc).__name__}: {str(exc)[:200]}); approval does not carry", file=sys.stderr)
        pr["clean_merges"] = proofs
    return prs


def add_review_modes(cfg: Config, prs: list[dict], ask=_ask) -> list[dict]:
    judged = [p for p in prs if not skipped(cfg, p) and "review_mode" not in p]
    modes = review_modes(cfg, [p["repo"] for p in judged], ask=ask) if judged else {}
    for p in judged:
        p["review_mode"] = modes.get(p["repo"])
    return prs


# ---------------------------------------------------------------- GitHub read

_CONNECTION_FAULT = re.compile(r"TLS handshake timeout|connection reset", re.IGNORECASE)
_GRAPHQL_PAUSE_S = 1


def _graphql_once(cfg: Config, query: str, timeout: float):
    proc = subprocess.run([*cfg.gh, "api", "graphql", "-f", f"query={query}"], capture_output=True,
                          text=True, timeout=timeout, check=False)
    try:
        return proc, json.loads(proc.stdout or "null")
    except ValueError:
        return proc, None


def _graphql(cfg: Config, query: str) -> dict:
    """Read from GitHub. Repeat a query once after a connection fault, never a mutation.

    Both tries share one timeout_s.
    """
    deadline = time.monotonic() + cfg.timeout_s
    proc, doc = _graphql_once(cfg, query, cfg.timeout_s)
    if (doc is None and proc.returncode and _CONNECTION_FAULT.search(proc.stderr or "")
            and re.match(r"\s*query\b", query) and deadline - time.monotonic() > _GRAPHQL_PAUSE_S):
        time.sleep(_GRAPHQL_PAUSE_S)
        timeout = deadline - time.monotonic()
        if timeout > 0:
            proc, doc = _graphql_once(cfg, query, timeout)
            if isinstance(doc, dict) and isinstance(doc.get("data"), dict):
                print("github-query: succeeded after 2 tries, connection fault", file=sys.stderr)
    if not isinstance(doc, dict) or not isinstance(doc.get("data"), dict):
        raise RuntimeError(f"github graphql failed ({proc.returncode}): {(proc.stderr or proc.stdout)[:300]}")
    return doc["data"]


def _split(repo: str) -> tuple[str, str]:
    owner, name = repo.split("/", 1)
    return json.dumps(owner), json.dumps(name)


def _queue_state(node: dict) -> str | None:
    """None when the head is not queued, its entry state, or "unknown"."""
    flag = node.get("isInMergeQueue")
    if flag is False:
        return None
    state = (node.get("mergeQueueEntry") or {}).get("state")
    return state if flag is True and isinstance(state, str) and state else "unknown"


def _labels(node: dict) -> dict:
    """Label names, complete only when every one was read."""
    labels = node.get("labels")
    rows = labels.get("nodes") if isinstance(labels, dict) else None
    names = [n.get("name") for n in rows or [] if isinstance(n, dict)]
    return {"labels": names,
            "labels_complete": bool(isinstance(rows, list) and len(names) == len(rows)
                                    and all(isinstance(n, str) and n for n in names)
                                    and (labels.get("pageInfo") or {}).get("hasNextPage") is False)}


def _github_landing_facts(cfg: Config, prs: list[dict]) -> dict:
    parts = []
    for i, p in enumerate(prs):
        owner, name = _split(p["repo"])
        parts.append(f"p{i}: repository(owner: {owner}, name: {name}) "
                     f"{{ pullRequest(number: {int(p['number'])}) {{ state isDraft headRefOid "
                     "labels(first: 20) { nodes { name } pageInfo { hasNextPage } } } }")
    data = _graphql(cfg, "query { " + " ".join(parts) + " }")
    out = {}
    for i, p in enumerate(prs):
        node = (data.get(f"p{i}") or {}).get("pullRequest")
        if node:
            out[p["repo"], p["number"]] = {"state": node.get("state"), "draft": node.get("isDraft"),
                                           "head_ref_oid": node.get("headRefOid"), **_labels(node)}
    return out


def list_open(cfg: Config, *, incomplete=None) -> list[dict]:
    parts = []
    for i, repo in enumerate(cfg.repos):
        owner, name = _split(repo)
        parts.append(f"r{i}: repository(owner: {owner}, name: {name}) {{ pullRequests(states: OPEN, "
                     f"first: {cfg.max_prs_per_repo}, orderBy: {{field: UPDATED_AT, direction: DESC}}) "
                     "{ nodes { number isDraft updatedAt isCrossRepository headRefOid headRefName title body "
                     "authorAssociation isInMergeQueue mergeQueueEntry { state } "
                     "author { login __typename } labels(first: 20) { nodes { name } "
                     "pageInfo { hasNextPage } } } pageInfo { hasNextPage } } }")
    data = _graphql(cfg, "query { " + " ".join(parts) + " }")
    prs = []
    for i, repo in enumerate(cfg.repos):
        node = data.get(f"r{i}")
        if incomplete is not None:
            pulls = node.get("pullRequests") if isinstance(node, dict) else None
            if not isinstance(pulls, dict) or not isinstance(pulls.get("nodes"), list):
                incomplete.append(f"{repo}: open inventory unreadable")
                continue
            page = pulls.get("pageInfo")
            if not isinstance(page, dict) or page.get("hasNextPage") is not False:
                incomplete.append(f"{repo}: open inventory truncated or incomplete")
        if not isinstance(node, dict):
            print(f"pr-lifecycle: {repo}: unreadable, skipped (unknown)", file=sys.stderr)
            continue
        if incomplete is None and node["pullRequests"].get("pageInfo", {}).get("hasNextPage"):
            print(f"pr-lifecycle: {repo}: more than {cfg.max_prs_per_repo} open PRs; least recently "
                  "updated ones not read this run (truncated)", file=sys.stderr)
        for p in node["pullRequests"]["nodes"]:
            if incomplete is not None:
                if not isinstance(p, dict) or type(p.get("number")) is not int or p["number"] < 1:
                    incomplete.append(f"{repo}: unreadable open PR number")
                    continue
                if (type(p.get("isDraft")) is not bool or not p.get("headRefOid")
                        or not isinstance(p.get("headRefName"), str)):
                    incomplete.append(f"{repo}#{p['number']}: incomplete inventory row")
                    prs.append({"repo": repo, "number": p["number"], "_list_reason": "incomplete-inventory"})
                    continue
            author = p.get("author") or {}
            prs.append({"repo": repo, "number": p["number"], "draft": bool(p["isDraft"]),
                        "updated_at": p.get("updatedAt"), "cross_repository": p.get("isCrossRepository"),
                        "head_ref_oid": p["headRefOid"], "head_ref": p["headRefName"],
                        "title": p.get("title") or "", "body": p.get("body") or "",
                        "author": author.get("login"),
                        "author_association": p.get("authorAssociation"),
                        "author_is_bot": author.get("__typename") == "Bot",
                        **_labels(p),
                        "merge_queue": _queue_state(p)})
    return prs


_DETAIL = """
 state isDraft updatedAt headRefOid headRefName isCrossRepository
 files(first: 100) { totalCount pageInfo { hasNextPage } nodes { path changeType } }
 commits(last: 1) { nodes { commit { oid committedDate statusCheckRollup { contexts(first: 100) {
   pageInfo { hasNextPage }
   nodes { __typename
     ... on CheckRun { name status conclusion startedAt isRequired(pullRequestNumber: %(n)d) }
     ... on StatusContext { context state createdAt isRequired(pullRequestNumber: %(n)d) } } } } } } }
 chain: commits(last: 100) { pageInfo { hasPreviousPage }
   nodes { commit { oid parents(first: 5) { totalCount nodes { oid } } } } }
 reviews(last: 100) { pageInfo { hasPreviousPage }
   nodes { id state submittedAt authorAssociation author { login } commit { oid } } }
 comments(last: 100) { pageInfo { hasPreviousPage }
   nodes { id authorAssociation createdAt author { login } body } }
"""


def _context(c: dict) -> dict:
    if c.get("__typename") == "CheckRun":
        state = c.get("conclusion") if c.get("status") == "COMPLETED" else "PENDING"
        return {"kind": "CheckRun", "name": c.get("name"), "state": state or "PENDING",
                "required": bool(c.get("isRequired")), "at": c.get("startedAt")}
    return {"kind": "StatusContext", "name": c.get("context"), "state": c.get("state") or "PENDING",
            "required": bool(c.get("isRequired")), "at": c.get("createdAt")}


def latest_per_name(contexts: list[dict]) -> list[dict]:
    """The newest run of each check name, as the GitHub checks view shows it: a
    re-run or superseded run must not leave an old CANCELLED or FAILURE behind.
    A run not yet started counts as the newest. A status and a
    check run with the same name are independent required checks."""
    best: dict[tuple[str, str], dict] = {}
    for c in contexts:
        key = (c.get("kind") or "", c.get("name") or "")
        prior = best.get(key)
        if prior is None or (c.get("at") or "9999") >= (prior.get("at") or "9999"):
            best[key] = {**c, "required": c.get("required") or bool(prior and prior.get("required"))}
        elif c.get("required"):
            prior["required"] = True
    return list(best.values())


def _chain(chain: dict | None) -> dict:
    """The PR's commit list, oldest first, for verdict_commits. Incomplete when
    GitHub truncated it or a commit's parent list was cut off."""
    if not isinstance(chain, dict):
        return {"commits": None, "commits_complete": False}
    commits, complete = [], not chain["pageInfo"]["hasPreviousPage"]
    for n in chain["nodes"]:
        c = n.get("commit") or {}
        ps = c.get("parents") or {}
        oids = [p.get("oid") for p in ps.get("nodes") or []]
        if ps.get("totalCount") != len(oids):
            complete = False
        commits.append({"oid": c.get("oid"), "parents": oids})
    return {"commits": commits, "commits_complete": complete}


def workflow_change(files: dict | None) -> bool | None:
    """Whether the bounded inventory touches .github/; None cannot waive review.

    GitHub omits a renamed file's previous path from GraphQL. Even a complete
    list of current paths cannot disprove a workflow rename-out, so retain
    review for renames. A positive path is useful even in a truncated list.
    """
    if not isinstance(files, dict) or not isinstance(files.get("nodes"), list):
        return None
    nodes = files["nodes"]
    paths = []
    for node in nodes:
        path = node.get("path") if isinstance(node, dict) else None
        if (not isinstance(path, str) or not path or path.startswith("/")
                or any(part in {"", ".", ".."} for part in path.split("/"))):
            return None
        paths.append(path)
    if any(path.startswith(".github/") for path in paths):
        return True
    count = files.get("totalCount")
    page = files.get("pageInfo")
    if (not isinstance(page, dict) or type(count) is not int or count <= 0 or count != len(nodes)
            or page.get("hasNextPage") is not False
            or len(set(paths)) != len(paths)
            or any(node.get("changeType") not in {
                "ADDED", "CHANGED", "COPIED", "DELETED", "MODIFIED", "UNCHANGED"
            } for node in nodes)):
        return None
    return False


def release_head(cfg: Config, pr: dict, node: dict) -> str | None:
    """Bind a complete, release-only inventory to the same open branch and head."""
    if (not release_candidate(cfg, pr) or node.get("state") != "OPEN"
            or node.get("isDraft") is not False or node.get("isCrossRepository") is not False
            or node.get("headRefName") != pr["head_ref"]
            or node.get("headRefOid") != pr.get("head_ref_oid")
            or workflow_change(node.get("files")) is not False):
        return None
    for file in node["files"]["nodes"]:
        if (file["changeType"] not in {"ADDED", "MODIFIED", "CHANGED"}
                or file["path"].rsplit("/", 1)[-1] not in RELEASE_FILES):
            return None
    return node.get("headRefOid")


def add_details(cfg: Config, prs: list[dict], *, keep_drafts: bool = False, observed=None) -> list[dict]:
    keep_drafts = keep_drafts or cfg.stale_drafts
    todo = [p for p in prs if release_candidate(cfg, p) or considered(cfg, p, keep_drafts=keep_drafts)]
    out = []
    for start in range(0, len(todo), MAX_BATCH):
        batch = todo[start:start + MAX_BATCH]
        parts = []
        for i, p in enumerate(batch):
            owner, name = _split(p["repo"])
            parts.append(f"p{i}: repository(owner: {owner}, name: {name}) "
                         f"{{ pullRequest(number: {int(p['number'])}) {{ {_DETAIL % {'n': int(p['number'])}} }} }}")
        data = _graphql(cfg, "query { " + " ".join(parts) + " }")
        for i, p in enumerate(batch):
            node = ((data.get(f"p{i}") or {}).get("pullRequest")) or None
            if observed is not None:
                observed[p["repo"], p["number"]] = node
            if not node:
                continue  # unreadable PR: unknown, no record
            if (cfg.publication_dir and _JOB_BRANCH.fullmatch(p.get("head_ref", ""))
                    and not explicit_item(cfg, p) and (node.get("headRefName") != p["head_ref"]
                    or node.get("headRefOid") != p.get("head_ref_oid")
                    or node.get("isCrossRepository") is not p.get("cross_repository"))):
                continue  # The inventory identity no longer proves the detailed PR.
            if cfg.unbound_triage and not explicit_item(cfg, p) and (
                    node.get("state") != "OPEN" or node.get("isDraft") != p["draft"]
                    or node.get("updatedAt") != p.get("updated_at")):
                continue  # Activity between inventory and detail reads invalidates the idle interval.
            if cfg.stale_drafts and p.get("draft") and (node.get("isDraft") is not True or node.get("state") != "OPEN"):
                continue
            if (p["repo"] in cfg.repo_lanes or held_target(cfg, p)) and (
                    node.get("state") != "OPEN" or node.get("isDraft") != p["draft"]):
                continue
            commits = node["commits"]["nodes"]
            commit = commits[0]["commit"] if commits else {}
            rollup = commit.get("statusCheckRollup")
            checks, complete = None, False
            if rollup is not None:
                ctx = rollup["contexts"]
                checks = latest_per_name([_context(c) for c in ctx["nodes"]])
                complete = not ctx["pageInfo"]["hasNextPage"]
            if node["reviews"]["pageInfo"]["hasPreviousPage"] or node["comments"]["pageInfo"]["hasPreviousPage"]:
                print(f"pr-lifecycle: {p['repo']}#{p['number']}: more than 100 reviews or comments; "
                      "verdicts unknown", file=sys.stderr)
            out.append({**p, "head": commit.get("oid"), "last_commit_at": commit.get("committedDate"),
                        "checks": checks, "checks_complete": complete,
                        "workflow_change": workflow_change(node.get("files")),
                        "release_head": release_head(cfg, p, node),
                        "reviews": [{"id": r.get("id"), "state": r["state"], "at": r.get("submittedAt"),
                                     "author": (r.get("author") or {}).get("login"),
                                     "association": r.get("authorAssociation"),
                                     "commit": (r.get("commit") or {}).get("oid")}
                                    for r in node["reviews"]["nodes"]],
                        "reviews_complete": not node["reviews"]["pageInfo"]["hasPreviousPage"],
                        "comments": [{"id": c.get("id"), "association": c.get("authorAssociation"),
                                      "author": (c.get("author") or {}).get("login"), "at": c.get("createdAt"),
                                      "body": (c.get("body") or "")[:400],
                                      **({"hold_line": c["body"].partition("\n")[0].rstrip("\r")}
                                         if (c.get("body") or "").startswith("hold-v1") else {})}
                                     for c in node["comments"]["nodes"]],
                        "comments_complete": not node["comments"]["pageInfo"]["hasPreviousPage"],
                        **_chain(node.get("chain"))})
    return out


# ---------------------------------------------------------------- Forgejo read

class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise RuntimeError("Forgejo redirect refused")


def _within(seconds, call):
    """Bound the whole call. A socket timeout only bounds each wait of a slow answer."""
    result = []

    def run():
        try:
            result.append((call(), None))
        except Exception as exc:  # noqa: BLE001 - handed to the caller below
            result.append((None, exc))

    # A daemon thread cannot keep the process alive after its deadline.
    worker = threading.Thread(target=run, daemon=True)
    worker.start()
    worker.join(seconds)
    if not result:
        raise TimeoutError("no complete answer in time")
    value, exc = result[0]
    if exc is not None:
        raise exc
    return value


def _forgejo_fetch(cfg: Config, path: str, timeout):
    headers = {"Accept": "application/json", "User-Agent": "chaski-pr-lifecycle/1"}
    token = os.environ.get(cfg.forgejo_token_env)
    if token:
        headers["Authorization"] = f"token {token}"
    req = urllib.request.Request(cfg.forgejo_url.rstrip("/") + "/api/v1/" + path, headers=headers)
    with urllib.request.build_opener(_NoRedirect()).open(req, timeout=timeout) as resp:
        raw = resp.read(4_000_001)
    if len(raw) > 4_000_000:
        raise ValueError("response too large")
    return json.loads(raw)


def _forgejo_get(cfg: Config, path: str):
    """Read only the configured origin; never forward the token on redirects."""
    timeout = _time_left(cfg, cfg.timeout_s)
    try:
        if cfg.read_deadline is None:
            return _forgejo_fetch(cfg, path, timeout)
        return _within(timeout, lambda: _forgejo_fetch(cfg, path, timeout))
    except Exception as exc:
        if cfg.read_deadline is not None and time.monotonic() >= cfg.read_deadline:
            raise ReadDeadline("no read time left in this run") from None
        # HTTP error bodies and URLs are not safe diagnostics for credentials.
        raise RuntimeError(f"Forgejo read failed ({type(exc).__name__}); no events") from None


class IncompleteInventory(RuntimeError):
    """A bounded Forgejo list could not be reconciled."""


def _unique_rows(rows, key):
    seen = {}
    for row in rows:
        value = row.get(key)
        if value is None and key == "id":
            # Never collapse distinct verdicts by text when IDs are absent.
            yield row
            continue
        if type(value) is not int or value < 1:
            raise ValueError(f"invalid Forgejo {key}")
        if value in seen:
            if key != "number" and seen[value] != row:
                raise IncompleteInventory(f"conflicting Forgejo {key} {value}")
            continue
        seen[value] = row
        yield row


def _forgejo_pages(cfg: Config, path: str, get, *, key="id", stable=False, observed=None) -> list[dict]:
    """Bounded pagination, including an empty terminal page. A cap is UNKNOWN.

    `stable` is for a path whose order cannot shift between pages: a repeated
    row then proves that another row was missed."""
    rows = []
    sep = "&" if "?" in path else "?"
    for page in range(1, 12):
        batch = get(cfg, f"{path}{sep}limit=50&page={page}")
        if observed is not None and isinstance(batch, list):
            observed.extend(row for row in batch if isinstance(row, dict))
        if not isinstance(batch, list) or not all(isinstance(r, dict) for r in batch):
            raise ValueError("Forgejo list unreadable")
        if not batch:
            unique = list(_unique_rows(rows, key))
            if stable and len(unique) != len(rows):
                raise IncompleteInventory("Forgejo list repeated a row between pages")
            return unique
        rows.extend(batch)
    raise IncompleteInventory("Forgejo pagination bound reached")


def _rest_labels(p: dict) -> list[str] | None:
    labels = p.get("labels")
    if not isinstance(labels, list) or not all(
            isinstance(lb, dict) and isinstance(lb.get("name"), str) and lb["name"].strip()
            for lb in labels):
        return None
    return [lb["name"] for lb in labels]


def _forgejo_landing_facts(cfg: Config, prs: list[dict]) -> dict:
    """One read per PR. A failed one, or the end of the run, keeps the facts of the others."""
    out = {}
    for p in prs:
        key, reason = (p["repo"], p["number"]), "landing-unreadable"
        try:
            node = _forgejo_get(cfg, f"repos/{p['repo']}/pulls/{p['number']}")
            labels = _rest_labels(node)
            out[key] = {"state": node.get("state"), "draft": node.get("draft", False),
                        "head_ref_oid": node["head"]["sha"], "labels": labels or [],
                        "labels_complete": labels is not None}
            continue
        except ReadDeadline:
            reason = "landing-postponed"
        except (RuntimeError, ValueError, KeyError, TypeError, AttributeError) as exc:
            print(f"pr-lifecycle: {key[0]}#{key[1]}: landing re-read UNKNOWN ({type(exc).__name__})",
                  file=sys.stderr)
        if cfg.resume is not None:
            cfg.resume["unsettled"][key] = reason
    return out


def _forgejo_pr(cfg: Config, repo: str, number: int, get, keep_drafts: bool, *, observed=None) -> dict | None:
    """One normalized PR, or None when it recruits nothing or changed while it was read."""
    root = f"repos/{repo}"
    path = f"{root}/pulls/{number}"
    p = get(cfg, path)
    if observed is not None:
        observed["initial"] = p
    head = p["head"]["sha"]
    if not isinstance(head, str) or not SHA_RE.fullmatch(head):
        raise ValueError("invalid Forgejo head")
    if p.get("state") != "open" or p.get("merged") is not False:
        return None
    labels = _rest_labels(p)
    normalized = {"forge": cfg.forge, "repo": repo, "number": number, "head": head,
                  "head_ref_oid": head, "head_ref": p["head"]["ref"],
                  "cross_repository": (p["head"].get("repo") or {}).get("full_name") != repo,
                  "draft": p.get("draft", False), "title": p.get("title") or "",
                  "body": p.get("body") or "", "author": p["user"]["login"],
                  "author_is_bot": p["user"].get("type") == "bot",
                  "labels": labels or [], "labels_complete": labels is not None,
                  "mergeable": p.get("mergeable")}
    if observed is not None:
        observed["normalized"] = normalized
    if not considered(cfg, normalized, keep_drafts=keep_drafts):
        return None
    if cfg.stale_drafts and normalized["draft"] or held_target(cfg, normalized):
        commit = get(cfg, f"{root}/git/commits/{head}")
        normalized["last_commit_at"] = ((commit.get("commit") or {}).get("committer") or {}).get("date")
    try:
        reviews = _forgejo_pages(cfg, path + "/reviews", get)
        # Issue comments support since/before only. Page parameters repeat
        # the entire thread, so read it once under the response size cap.
        comments = get(cfg, f"{root}/issues/{number}/comments")
        if not isinstance(comments, list) or not all(isinstance(c, dict) for c in comments):
            raise ValueError("Forgejo comments unreadable")
        # Forgejo's default order is not stable between pages.
        # `highestindex` is its name for oldest first.
        statuses = _forgejo_pages(cfg, f"{root}/statuses/{head}?sort=highestindex", get,
                                  stable=True)
        comments = list(_unique_rows(comments, "id"))
    except IncompleteInventory as exc:
        print(f"pr-lifecycle: {repo}#{number}: {exc}", file=sys.stderr)
        return None
    # API status IDs are monotonic. Collapse reruns before judging.
    statuses.sort(key=lambda c: c["id"])
    normalized.update(
        reviews=[{"id": r.get("id"),
                  "state": {"REQUEST_CHANGES": "CHANGES_REQUESTED"}.get(r["state"], r["state"]),
                  "author": r["user"]["login"], "commit": r["commit_id"],
                  "at": r["submitted_at"]} for r in reviews if not r.get("dismissed")],
        comments=[{"id": c.get("id"), "author": c["user"]["login"], "body": c["body"],
                   "at": c["created_at"]} for c in comments],
        checks=list({c["context"]: {"name": c["context"], "state": c["status"].upper(),
                                    "required": False} for c in statuses}.values()),
        reviews_complete=True, comments_complete=True, checks_complete=True,
        commits_complete=False)
    final = get(cfg, path)
    if observed is not None:
        observed["final"] = final
    if (final["head"]["sha"] != head or final.get("state") != "open"
            or final.get("merged") is not False or final.get("draft", False) != normalized["draft"]):
        return None
    if final.get("updated_at") == p.get("updated_at"):
        normalized["updated_at"] = p.get("updated_at")
    if _rest_labels(final) != labels:
        normalized["labels_complete"] = False
    return normalized


def _open_window(cfg: Config, repo: str, pulls: list[dict], tick: int | None) -> list[dict]:
    """The pull requests of this run, at most max_prs_per_repo of the full inventory."""
    pulls.sort(key=lambda row: row["number"])
    limit = cfg.max_prs_per_repo
    if cfg.resume is not None:
        # Continue after the last one an earlier run finished, then wrap around.
        after = cfg.resume["after"].get(repo, 0)
        return sorted(pulls, key=lambda row: row["number"] <= after)[:limit]
    # Rotate the detail budget over the complete inventory on the two-minute schedule.
    if tick is None:
        tick = int(dt.datetime.now(dt.timezone.utc).timestamp()) // 120
    windows = (len(pulls) + limit - 1) // limit
    start = (tick % windows) * limit
    return pulls[start:start + limit]


def forgejo_prs(cfg: Config, get=_forgejo_get, *, keep_drafts: bool = False, tick: int | None = None) -> list[dict]:
    """Normalize Forgejo REST PRs to the shared judge's input contract.

    Forgejo has no GitHub authorAssociation: only explicit trusted/verdict
    logins count. No commit-chain proof is attempted, so approvals never carry
    across a changed head. Any failed detail read aborts the run before output.
    A run that can resume names that PR and goes on instead. When it reaches its
    deadline it returns the PRs it read completely, and the next run continues
    with the first one it did not.
    keep_drafts returns trusted drafts too, with checks and verdicts; the judge
    still skips them.
    """
    keep_drafts = keep_drafts or cfg.stale_drafts
    out, done, number = [], {}, None
    read, failed = 0, 0
    if cfg.resume is not None:
        cfg.resume.update(done={}, unsettled={})
    for repo in _run_order(cfg):
        number, modes = None, {}
        try:
            pulls = _forgejo_pages(cfg, f"repos/{repo}/pulls?state=open&sort=oldest", get, key="number")
            if not pulls:
                continue
            for listed in _open_window(cfg, repo, pulls, tick):
                number = listed["number"]
                try:
                    pr = _forgejo_pr(cfg, repo, number, get, keep_drafts)
                    if pr is not None and cfg.resume is not None:
                        # Read the policy here, so that a slow answer cannot use up the end of the run.
                        modes = modes or _review_mode_in_time(cfg, repo)
                        pr["review_mode"] = modes[repo]
                except ReadDeadline:
                    raise
                except Exception as exc:
                    failed += 1
                    if cfg.resume is None or (failed == MAX_FAILED_READS and not read):
                        raise
                    print(f"pr-lifecycle: {repo}#{number}: unreadable, the others go on: {_failure(exc)}",
                          file=sys.stderr)
                    cfg.resume["unsettled"][repo, number] = "pull-unreadable"
                    pr = None
                else:
                    read += 1
                done.setdefault(repo, []).append(number)
                if pr is not None:
                    out.append(pr)
                if failed == MAX_FAILED_READS:
                    print(f"pr-lifecycle: {repo}: {failed} failed reads, the next run continues", file=sys.stderr)
                    cfg.resume["done"] = done
                    return out
        except IncompleteInventory as exc:
            print(f"pr-lifecycle: {repo}: {exc}", file=sys.stderr)
        except ReadDeadline:
            if not done:
                # Not even one PR fits. Say so, and do not let it block the others.
                _step_over(cfg, repo, number)
                raise RuntimeError("no open pull request could be read within the tick budget") from None
            print(f"pr-lifecycle: {repo}: tick budget reached after {len(out)} open pull requests, "
                  "the next run continues", file=sys.stderr)
            break
        except Exception:
            _step_over(cfg, repo, number)
            raise
    if cfg.resume is not None:
        cfg.resume["done"] = done
        if failed and not read:
            for repo, numbers in done.items():
                _step_over(cfg, repo, numbers[-1])
            raise RuntimeError("no open pull request could be read")
    return out


def _review_mode_in_time(cfg: Config, repo: str) -> dict[str, str | None]:
    """An unreadable mode means that review is required. No time to ask is not an answer."""
    modes = review_modes(cfg, [repo])
    if modes[repo] is None:
        _time_left(cfg, 1)
    return modes


# ---------------------------------------------------------------- place of the next run

def _run_order(cfg: Config) -> tuple[str, ...]:
    """Start each run with another repository, so a slow one cannot starve the rest."""
    first = cfg.resume["turn"] % len(cfg.repos) if cfg.resume is not None else 0
    return cfg.repos[first:] + cfg.repos[:first]


def _step_over(cfg: Config, repo: str, number: int | None):
    """Start the next run after a PR that failed. Its turn comes again in the next round."""
    if cfg.resume is not None and number is not None:
        cfg.resume["after"][repo] = number


def _load_resume(cfg: Config) -> dict:
    # done: the PRs read, in order. unsettled: why a PR has no final answer in this run.
    resume = {"turn": 0, "after": {}, "done": None, "unsettled": {}}
    try:
        state = json.loads((Path(cfg.merge_inbox) / ".open-pulls").read_bytes())
        turn, after = state["turn"], state["after"]
        if type(turn) is not int or turn < 0 or not all(type(n) is int for n in after.values()):
            raise ValueError("invalid place")
        resume.update(turn=turn, after={repo: n for repo, n in after.items() if repo in cfg.repos})
    except FileNotFoundError:
        pass
    except (OSError, ValueError, TypeError, KeyError, AttributeError) as exc:
        # Every open PR is read again in a full round, so a restart loses nothing.
        print(f"pr-lifecycle: place of the last run unreadable ({type(exc).__name__}), starting over",
              file=sys.stderr)
    return resume


def _finished(cfg: Config) -> dict[str, int]:
    """The last finished PR per repository. One that waits for its landing read is not finished."""
    postponed = {key for key, reason in cfg.resume["unsettled"].items() if reason == "landing-postponed"}
    out = {}
    for repo, numbers in cfg.resume["done"].items():
        for number in numbers:
            if (repo, number) in postponed:
                break
            out[repo] = number
    return out


def _unsettled_rows(cfg: Config) -> list[dict]:
    """A visible WAIT record for each PR that this run could not settle."""
    if cfg.resume is None:
        return []
    unsettled = cfg.resume["unsettled"]
    postponed = [key for key, reason in unsettled.items() if reason == "landing-postponed"]
    if postponed:
        print(f"pr-lifecycle: {len(postponed)} landing requests not confirmed in time, "
              "the next run reads them again", file=sys.stderr)
        if not _finished(cfg):
            # Not even one fits. Say so, and do not let it block the others.
            _step_over(cfg, *postponed[0])
            raise RuntimeError("no landing request could be confirmed within the tick budget")
    return [{"item": f"{cfg.provider.identity(repo)}#{number}:read", "verdict": "WAIT",
             "work_kind": "read", "evidence": reason} for (repo, number), reason in unsettled.items()]


def _save_resume(cfg: Config, *, printed: bool):
    """Only records that were printed count as done."""
    if cfg.resume is None or cfg.resume["done"] is None:
        return  # The run stopped before the open pull requests, perhaps for a wrong inbox.
    after = {**cfg.resume["after"], **(_finished(cfg) if printed else {})}
    try:
        _publish_json(Path(cfg.merge_inbox) / ".open-pulls", {"turn": cfg.resume["turn"] + 1, "after": after})
    except OSError as exc:
        print(f"pr-lifecycle: place of this run not saved ({type(exc).__name__})", file=sys.stderr)


def _merge_get(cfg: Config, path: str):
    return cfg.provider.merge_read(cfg, path, _github_merge_get, _forgejo_get)


def _github_merge_get(cfg: Config, path: str):
    timeout = _time_left(cfg, cfg.timeout_s)
    try:
        result = subprocess.run([*cfg.gh, "api", "--hostname", "github.com", path],
                                capture_output=True, timeout=timeout, check=False)
    except subprocess.TimeoutExpired:
        raise RuntimeError("GitHub merge read timed out") from None
    if result.returncode or len(result.stdout) > 4_000_000:
        raise RuntimeError("GitHub merge read failed")
    return json.loads(result.stdout)


def _publish_json(path: Path, value: dict, *, exclusive=False):
    # Temporary files must never match the delivery glob.
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        temp = Path(stream.name)
        try:
            stream.write(json.dumps(value).encode())
            stream.flush()
            os.fsync(stream.fileno())
            if exclusive:
                os.link(temp, path)
            else:
                temp.replace(path)
        finally:
            temp.unlink(missing_ok=True)
    _sync_dir(path.parent)


def _sync_dir(directory: Path):
    fd = os.open(directory, os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class ScanPaused(RuntimeError):
    """A verified part of the scan is done. The next run reads the rest."""


# A forge writes the two times one after the other, so a merge can be a little later than its last
# update. Below the two-minute overlap of the scans, so a merge at the edge is still seen.
MERGE_SKEW = dt.timedelta(seconds=60)
# So many failed detail reads in one pass mean that the forge has a problem, not a single PR.
MAX_FAILED_READS = 3


def _time_or_none(value):
    try:
        return timestamp(value)
    except ValueError:
        return None


def _merged_rows(cfg: Config, repo: str, since: dt.datetime, until: dt.datetime, known=frozenset()):
    """Yield each listed PR that merged in the window, or whose times do not say.

    A row is never a reason to stop. A doubt about the list as a whole is raised
    at the end, so the rows are delivered and the window is read again."""
    previous, doubt, seen, details = None, None, set(), 0
    for page in range(1, 12):
        rows = _merge_get(cfg, f"repos/{repo}/pulls?state=closed&{cfg.provider.closed_sort}&page={page}")
        if not isinstance(rows, list) or len(rows) > 50 or not all(isinstance(row, dict) for row in rows):
            raise ValueError("invalid closed PR page")
        for row in rows:
            number, updated = row.get("number"), _time_or_none(row.get("updated_at"))
            if type(number) is not int or number < 1:
                doubt = "closed PR without a valid number"
                continue
            repeated = number in seen
            if repeated or (previous and updated and updated > previous):
                doubt = "closed PR list changed while it was read"
            previous = updated or previous
            seen.add(number)
            merged_at = row.get("merged_at", "")  # null is not merged, absent is unknown
            if repeated or number in known or merged_at is None:
                continue
            merged = _time_or_none(merged_at)
            if merged and (merged < since or until < merged <= (updated or until) + MERGE_SKEW):
                continue
            details += 1
            if details > cfg.max_prs_per_repo:
                raise ScanPaused("merge detail bound reached")
            yield row
        if not rows or (previous and previous + MERGE_SKEW < since):
            break
    else:
        doubt = "closed PR page bound reached, older merges need a manual review"
    if doubt:
        raise ScanPaused(doubt)


def _merge_event(cfg: Config, repo: str, number: int, row: dict | None):
    """The delivery for one merged PR, proved by a detail read. `row` is its list entry, if there is one."""
    pr = _merge_get(cfg, f"repos/{repo}/pulls/{number}")
    row = row or pr
    merged = timestamp(pr["merged_at"])
    if (pr["number"] != number or pr["merged"] is not True or pr["state"] != "closed"
            or timestamp(row["merged_at"]) != merged or pr["base"]["repo"]["full_name"] != repo
            or pr["head"]["sha"] != row["head"]["sha"] or _rest_labels(pr) is None
            or row.get("merge_commit_sha") not in (None, pr["merge_commit_sha"])):
        raise ValueError("inconsistent merge detail")
    late = merged - timestamp(pr["updated_at"])
    if late > MERGE_SKEW:
        raise ValueError(f"merged {late.total_seconds():.0f}s later than its last update, "
                         f"at most {MERGE_SKEW.total_seconds():.0f}s is normal")
    # Keep the private delivery small and omit unrelated forge metadata.
    payload = {k: pr[k] for k in ("state", "merged", "number", "merge_commit_sha", "merged_at", "labels")}
    payload.update(user={"login": pr["user"]["login"], "type": pr["user"].get("type", "")},
                   author_association=pr.get("author_association"), draft=pr.get("draft", False),
                   base={"repo": {"full_name": repo}},
                   head={"sha": pr["head"]["sha"], "ref": pr["head"]["ref"],
                         "repo": {"full_name": (pr["head"]["repo"] or {}).get("full_name")}},
                   body=(pr["body"] or "")[:_BODY_LIMIT])
    if cfg.publication_dir and cfg.item_re.search(pr.get("title") or ""):
        payload["title_has_item"] = True
    return {"action": "closed", "repository": {"full_name": repo}, "pull_request": payload}


def _verified_merges(cfg: Config, repo: str, rows, unresolved: dict, now: dt.datetime):
    """Yield (number, event or None) for each (number, list entry) that a detail read proves.

    One that fails is named, joins the end of `unresolved` and does not stop the others."""
    failed = 0
    for number, row in rows:
        try:
            # An overlap scan can recognize a settled head without a second detail read.
            listed_head = (row or {}).get("head") or {}
            if (isinstance(listed_head, dict) and listed_head.get("sha")
                    and _settlement(cfg, repo, number, listed_head["sha"]).exists()):
                unresolved.pop(str(number), None)
                yield number, None
                continue
            event = _merge_event(cfg, repo, number, row)
            wanted = (merge_references(cfg, event) is not None
                      and not _settlement(cfg, repo, number, event["pull_request"]["head"]["sha"]).exists())
        except ReadDeadline:
            raise
        except _MERGE_ERRORS as exc:
            merged = _time_or_none((row or {}).get("merged_at")) or now
            unresolved[str(number)] = unresolved.pop(str(number), min(merged, now).isoformat())
            print(f"pr-lifecycle: unresolved merge {repo}#{number}: {_failure(exc)}", file=sys.stderr)
            failed += isinstance(exc, (OSError, RuntimeError))
            if failed == MAX_FAILED_READS:
                raise ScanPaused("detail reads keep failing") from None
            continue
        unresolved.pop(str(number), None)
        yield number, event if wanted else None


def observe_merges(cfg: Config, now: dt.datetime):
    """Commit each repository watermark only after a complete scan and durable delivery.

    A scan that reaches its detail bound or deadline delivers what it verified and
    keeps the watermark. `delivered` names those merges, so each run gets further.
    `unresolved` names the merges that could not be verified. They do not hold the
    watermark, and every run tries a few of them again.

    `first_seen` says when each of those failed first. Its delivery keeps that time.

    Returns the new deliveries, and for each unresolved merge or unfinished scan
    since when it waits and when it was first seen.
    """
    inbox = Path(cfg.merge_inbox)
    # Never publish into an inbox bound to a different forge or graph.
    check_merge_route(cfg, required=False)
    fresh, behind = {}, {}
    for repo in _run_order(cfg):
        source = [cfg.forge, cfg.provider.cursor_host(cfg), cfg.graph, repo]
        key = hashlib.sha256(json.dumps(source).encode()).hexdigest()
        cursor = inbox / f".{key}.cursor"
        unresolved, first_seen, position, complete = {}, {}, None, False
        try:
            if not cursor.exists():
                _publish_json(cursor, {"start": now.isoformat(), "through": now.isoformat()})
                continue
            state = json.loads(cursor.read_bytes())
            start, through = timestamp(state["start"]), timestamp(state["through"])
            if not start <= through <= now:
                raise ValueError("invalid merge cursor")
            position = state["through"]
            since = max(start + dt.timedelta(microseconds=1), through - dt.timedelta(minutes=2))
            delivered = set(state.get("delivered", ()))
            unresolved = {str(int(n)): timestamp(at).isoformat() for n, at in state.get("unresolved", {}).items()}
            # A cursor from an earlier version has only the time of the merge.
            first_seen = {**unresolved, **state.get("first_seen", {})}
            again = [(int(n), None) for n in list(unresolved)[:MAX_FAILED_READS]]
            known = delivered | {int(n) for n in unresolved}
            listed = ((row["number"], row) for row in _merged_rows(cfg, repo, since, now, known))
            deliveries, paused = [], []
            for rows in (listed, again):
                try:
                    for number, event in _verified_merges(cfg, repo, rows, unresolved, now):
                        if event:
                            event["first_seen"] = first_seen.get(str(number), now.isoformat())
                            deliveries.append((inbox / f"{key}-{number}.json", event))
                        delivered.add(number)
                except (ScanPaused, ReadDeadline) as exc:
                    if rows is listed:  # the others only wait for their next turn
                        paused.append(exc)
            for path, event in deliveries:
                if not path.exists():
                    _publish_json(path, event)
                    # Exclude overlap scans and pre-existing inbox deliveries.
                    if timestamp(event["pull_request"]["merged_at"]) > through:
                        fresh[path] = hashlib.sha256(json.dumps(event).encode()).digest()
            place = {"start": start.isoformat(), "through": now.isoformat()}
            if paused:
                place.update(through=through.isoformat(), delivered=sorted(delivered))
                print(f"pr-lifecycle: merge scan {repo} continues in the next run: {paused[0]}", file=sys.stderr)
            first_seen = {n: first_seen.get(n, now.isoformat()) for n in unresolved}
            if unresolved:
                place.update(unresolved=unresolved, first_seen=first_seen)
            _publish_json(cursor, place)
            complete = not paused
        except _MERGE_ERRORS as exc:
            print(f"pr-lifecycle: unresolved merge scan {repo}: {_failure(exc)}", file=sys.stderr)
        if not complete:
            # It hides merges that nobody has seen, so it is new for as long as it lasts.
            behind[f"merge scan {repo}"] = _merged_time(cursor, position), now.timestamp()
        behind.update({f"{repo}#{n}": (_merged_time(cursor, at), _merged_time(cursor, first_seen.get(n, at)))
                       for n, at in unresolved.items()})
    return fresh, behind


POST_MERGE = re.compile(
    r"^\s*(?:[-*#]+\s*)?(?:acceptance(?: criteria)?|after|post[- ]merge|deploy(?:ment)?|watch)\s*:"
    r"|^\s*(?:proof|done)\s*:[^\n]*\b(?:watch|deploy(?:ment)?|receipt)\b"
    r"|\b(?:after (?:the )?merge|post[- ]merge|natural receipt|watch for|deploy(?:ment)? required)\b",
    re.I | re.M,
)


def merge_references(cfg: Config, event: dict):
    """Return the items a merge names in its branch and body, or None if it owes no work.

    Empty means a job branch without references.
    This makes no external read.
    """
    result = _merge_references(cfg, event)
    return result[0] if result is not None else None


def _merge_references(cfg, event):
    if event.get("action") != "closed" or "pull_request" not in event:
        return None
    pr = event["pull_request"]
    repo = event["repository"]["full_name"]
    if repo not in cfg.repos or pr.get("merged") is not True or pr.get("state") != "closed":
        return None
    number, head, merge = pr["number"], pr["head"]["sha"], pr["merge_commit_sha"]
    if (type(number) is not int or number <= 0 or not SHA_RE.fullmatch(head)
            or not SHA_RE.fullmatch(merge) or pr["base"]["repo"]["full_name"] != repo):
        raise ValueError("invalid merged PR identity")
    author, branch = pr["user"], pr["head"]["ref"]
    if skipped(cfg, {"author": author["login"], "head_ref": branch,
                     "author_is_bot": author.get("type", "").lower() == "bot",
                     "author_association": cfg.provider.association(pr)}):
        return None
    labels = _rest_labels(pr)
    if (labels is None or held(cfg, {"labels": labels}) or pr.get("draft")
            or (pr["head"].get("repo") or {}).get("full_name") != repo):
        return None
    return _references(cfg, branch, pr.get("body") or "")


_RECORD_LIMIT = 20
# A merge without a match is searched at once and after each of these hours. Then it only stays visible.
_SEARCH_PAUSES = 1, 6, 24


def _board_record(cfg: Config, repo: str, number: int, branch: str):
    """Return the items and head of the newest record of this PR in the notes of the board's items."""
    key = f"binding-v1 github:{repo}#{number};"
    try:
        page = tracker(cfg, "list", "--all", "--notes-contains", key, "--limit", str(_RECORD_LIMIT))
        # The key can also stand elsewhere in a text. Only a first line that is the key makes a record.
        rows = [row for row in complete_tracker_page(page, _RECORD_LIMIT, reject_full=True)
                if (row["notes"] or "").splitlines()[:1] == [key]]
    except _MERGE_ERRORS as exc:
        raise UnmatchedMerge(f"the board cannot be read: {_failure(exc)}") from None
    if not rows:
        raise UnmatchedMerge("the job has no publication record here or on the board")
    records = []
    for row in rows:
        if row.get("status") != "closed":
            raise UnmatchedMerge("the result item is not closed")
        try:
            _, line = row["notes"].splitlines()
            record = json.loads(line, object_pairs_hook=_unique_fields)
            at = timestamp(row["created_at"])
        except (ValueError, KeyError, RecursionError):
            raise UnmatchedMerge("a record on the board is unreadable") from None
        items, head, publisher = _check_record(cfg, record, repo, number, branch)
        if row.get("created_by") != publisher:
            raise UnmatchedMerge("a record on the board was not written by its publisher")
        records.append((at, items, head))
    if len({items for _, items, _ in records}) > 1:
        raise UnmatchedMerge("the records on the board name different items")
    # A repair job publishes a newer head. An older record never counts, also when it would fit the merge.
    newest = max(at for at, _, _ in records)
    heads = {head for at, _, head in records if at == newest}
    if len(heads) > 1:
        raise UnmatchedMerge("the newest records on the board name different heads")
    return items, heads.pop()


_MATCHED = "publication matched, retry next pass"
_RECHECKED = "publication matched again, retry hourly"


def _search_state(state, now):
    """Only scheduling information survives a pass. Discard damaged or older formats."""
    if not isinstance(state, dict) or set(state) != {"count", "at", "reason"}:
        return None
    count, reason = state["count"], state["reason"]
    if type(count) is not int or not isinstance(reason, str) or not reason.strip():
        return None
    matched = reason in (_MATCHED, _RECHECKED)
    if not (0 <= count <= len(_SEARCH_PAUSES) if matched else 1 <= count <= len(_SEARCH_PAUSES) + 1):
        return None
    try:
        if timestamp(state["at"]) <= now:
            return state
    except ValueError:
        pass
    return None


def _next_search(state: dict):
    """When the board may be searched again, or None for never."""
    if state["reason"] == _MATCHED:
        return timestamp(state["at"])
    if state["count"] > len(_SEARCH_PAUSES):
        return None
    hours = 1 if state["reason"] == _RECHECKED else _SEARCH_PAUSES[state["count"] - 1]
    return timestamp(state["at"]) + dt.timedelta(hours=hours)


def _board_items(cfg: Config, event: dict, job, head: str):
    """Authorize closure only from the newest publication read during this pass."""
    now = dt.datetime.now(dt.timezone.utc)
    state = _search_state(event.get("record_search"), now)
    after = _next_search(state) if state else now
    if after and now >= after:
        if cfg.read_deadline is not None and time.monotonic() >= cfg.read_deadline:
            raise UnmatchedMerge("no read time left in this pass")
        failures = state["count"] if state else 0
        try:
            items = _contained_items(cfg, job[0], head, *_board_record(cfg, *job))
        except UnmatchedMerge as exc:
            state = dict(count=failures + 1, at=now.isoformat(), reason=str(exc))
            event["record_search"] = state
            after = _next_search(state)
        else:
            retry = state and state["reason"] in (_MATCHED, _RECHECKED)
            event["record_search"] = dict(count=failures, at=now.isoformat(),
                                          reason=_RECHECKED if retry else _MATCHED)
            return items
    wait = f"next board search after {after:%Y-%m-%dT%H:%MZ}" if after else "no more board searches"
    raise UnmatchedMerge(f"{state['reason']} ({wait})")


def _recorded_items(cfg: Config, event: dict):
    """The items of the job record when the merged head contains the published one."""
    pr, repo = event["pull_request"], event["repository"]["full_name"]
    if not cfg.publication_dir or not cfg.provider.supports_publications:
        raise UnmatchedMerge("the branch and body name no item, and there are no publication records")
    # A title alone cannot authorize closure or be displaced by a private item.
    if pr.get("title_has_item") or cfg.item_re.search(pr.get("title") or ""):
        raise UnmatchedMerge("only the title names an item")
    head = pr["head"]["sha"]
    job = repo, pr["number"], pr["head"]["ref"]
    try:
        items, published = _published(cfg, *job)
    except NoRecord:
        return _board_items(cfg, event, job, head)
    return _contained_items(cfg, repo, head, items, published)


def _contained_items(cfg: Config, repo: str, head: str, items, published: str):
    """The items, when the merged head is the published one or has it as an ancestor."""
    if published == head:
        return items
    try:
        found = _merge_get(cfg, f"repos/{repo}/compare/{published}...{head}?per_page=1")
        status, base = found["status"], found["merge_base_commit"]["sha"]
        if status not in ("ahead", "identical", "behind", "diverged") or not SHA_RE.fullmatch(base):
            raise ValueError("invalid comparison")
    except _MERGE_ERRORS:
        raise UnmatchedMerge(f"cannot compare the merged head with the published head {published}") from None
    if status not in ("ahead", "identical") or base != published:
        raise UnmatchedMerge(f"the merged head does not contain the published head {published}")
    return items


def merge_targets(cfg: Config, event: dict):
    """Consume authenticated pull_request deliveries from the configured forge.

    Raises UnmatchedMerge for a job branch whose items cannot be established.
    """
    items = merge_references(cfg, event)
    if items is None:
        return
    pr, repo = event["pull_request"], event["repository"]["full_name"]
    number, head, merge = pr["number"], pr["head"]["sha"], pr["merge_commit_sha"]
    for item in items or _recorded_items(cfg, event):
        key = event_id(repo, number, head, f"{cfg.forge}:merged:{item}")
        yield item, key, f"{cfg.forge} {repo}#{number} head {head} -> merged {merge}"


# Slow push reads emit one client span directly to stderr, outside the result envelope.
_READ_SPAN = re.compile(
    rb"sd read-stream: phase_span side=client category=(show|list|blocked) "
    rb"connect_ms=\d+ connect_to_reply_ms=\d+ observed_ms=\d+ failed=false\n?"
)


def successful_read_span(stderr, operation):
    span = _READ_SPAN.fullmatch(stderr) if isinstance(stderr, bytes) else None
    return bool(span and span[1] == operation.encode())


class TrackerReadError(RuntimeError):
    """Safe to display without forwarding tracker output or credentials."""


class TrackerNotFound(TrackerReadError):
    """The tracker answered, and it has no such item."""


def _proves_absence(cfg, result, item):
    """Only a complete tracker answer proves absence. Any other failure is unknown."""
    try:
        doc = json.loads(result.stdout)
        error = doc["error"]
        return (doc["schema"] == "tracker-result/v1" and doc["ok"] is False and doc["graph"] == cfg.graph
                and doc["operation"] == "show" and doc["tasks"] == [item] and doc["data"] is None
                and doc["mutation_outcome"] == "NOT_APPLICABLE" and doc["exit_code"] == result.returncode == 3
                and error["category"] == error["code"] == "NOT_FOUND" and error["http_status"] is None
                and not doc.get("partial") and not doc.get("truncated"))
    except (ValueError, TypeError, KeyError, AttributeError):
        return False


def tracker(cfg: Config, *args):
    command = [*cfg.sd, "--quipu", cfg.quipu_url, "--graph", cfg.graph, *args, "--result-json"]
    timeout = cfg.timeout_s
    if cfg.read_deadline is not None and args[0] in ("show", "list", "search"):
        # Reads stop early. A write goes on, since cutting it makes its outcome uncertain.
        timeout = min(timeout, cfg.read_deadline - time.monotonic())
        if timeout <= 0:
            raise TrackerReadError("no read time left in this pass")
    elif cfg.tick_deadline is not None:
        # The caller would kill the run soon after this, mid-write and without a log line.
        timeout = max(1, min(timeout, cfg.tick_deadline - time.monotonic()))
    result = subprocess.run(command, capture_output=True, timeout=timeout, check=False)
    if result.returncode:
        if args[0] == "show" and _proves_absence(cfg, result, args[1]):
            raise TrackerNotFound("not in the tracker")
        if args[0] in ("show", "list", "search"):
            raise TrackerReadError(f"tracker {args[0]} failed, check reader credentials and query support")
        raise RuntimeError(f"tracker {args[0]} failed")
    if result.stderr.strip():
        if not successful_read_span(result.stderr, args[0]):
            raise RuntimeError(f"tracker {args[0]} returned diagnostics")
    doc = json.loads(result.stdout)
    op = " ".join(args[:2]) if args[0] == "comments" else args[0]
    write = op in ("close", "comments add")
    # Seeds 0.44.3 can finish a read before recording a more specific phase.
    if not write and op not in ("show", "list", "search"):
        raise RuntimeError("unsupported tracker operation")
    phases = ("WRITE",) if write else ("READ", "PREPARE")
    item = args[2] if op == "comments add" else args[1]
    if (doc["schema"] != "tracker-result/v1" or doc["ok"] is not True or doc["graph"] != cfg.graph
            or doc["operation"] != op or doc["error"] is not None or doc["exit_code"] != 0
            or doc["phase"] not in phases
            or doc["mutation_outcome"] != ("COMMITTED" if write else "NOT_APPLICABLE")
            or doc["tasks"] != ([item] if write or op == "show" else [])
            or doc.get("partial") or doc.get("truncated")):
        raise RuntimeError("unverified tracker result")
    data = doc["data"]
    if op == "close" and _single_issue(data, item)["status"] != "closed":
        raise RuntimeError("unverified close")
    if op == "comments add" and (data["issue_id"] != item or data["text"] != args[3]):
        raise RuntimeError("unverified comment")
    return data


def _single_issue(rows, item):
    if not isinstance(rows, list) or len(rows) != 1 or rows[0]["id"] != item:
        raise ValueError("unverified merge target")
    return rows[0]


def _count(value):
    if type(value) is not int or value < 0:
        raise ValueError("invalid tracker count")
    return value


def complete_tracker_page(page, limit, *, reject_full=False):
    """Verify a complete sd page. A requested limit of zero means unlimited."""
    rows = page["issues"]
    if (not isinstance(rows, list) or page["has_more"] is not False or _count(page["offset"]) != 0
            or _count(page["limit"]) != limit or _count(page["total"]) != len(rows) or (limit and len(rows) > limit)
            or (reject_full and len(rows) == limit) or page.get("error") is not None
            or page.get("ok", True) is not True
            or page.get("partial") or page.get("truncated")
            or any(r.get("partial") or r.get("truncated") for r in rows if isinstance(r, dict))
            or len({r["id"] for r in rows}) != len(rows)):
        raise ValueError("incomplete tracker page")
    return rows


def _active(row):
    if not isinstance(row["id"], str) or not row["id"].strip() or row["status"] not in (
            "open", "hooked", "in_progress", "in_review", "awaiting_acceptance", "blocked", "deferred", "closed"):
        raise ValueError("unknown tracker issue")
    return row["status"] != "closed"


# Every dependency type the tracker can write. `blocks` holds the dependent and
# `parent-child` holds the parent. The others only link or group, at both ends.
_DEP_TYPES = frozenset({"blocks", "parent-child", "related", "discovered-from", "in-haul"})


def _open_relation(cfg, row):
    """Name the open child or blocker that keeps an item open, or None."""
    item = row["id"]
    deps, dependents = row["dependencies"], row["dependents"]
    if not isinstance(deps, list) or not isinstance(dependents, list) or _count(row["dependency_count"]) != len(deps):
        raise ValueError("incomplete dependencies")
    kinds = {edge["dependency_type"] for edge in (*deps, *dependents)}
    if not all(isinstance(kind, str) for kind in kinds):
        raise ValueError("invalid dependency")
    if kinds - _DEP_TYPES:  # It may block, so it settles nothing.
        raise ValueError("unknown dependency type " + ", ".join(sorted(kinds - _DEP_TYPES)))
    for edges, blocking_type, relation in ((deps, "blocks", "blocker"), (dependents, "parent-child", "child")):
        seen = set()
        for edge in edges:
            kind = edge["dependency_type"]
            identity = (edge["id"], kind)
            if identity in seen:
                raise ValueError("invalid dependency")
            seen.add(identity)
            if _active(edge) and kind == blocking_type:
                return f"{relation} {edge['id']} is open"

    # Check reverse-edge coverage against the exact target, including closed dependents.
    page = tracker(cfg, "list", "--id", item, "--deferred", "--limit", "1")
    target = _single_issue(complete_tracker_page(page, 1), item)
    if (_count(target["dependent_count"]) != len(dependents)
            or _count(target["revision"]) != _count(row["revision"])
            or target["status"] != row["status"]):
        raise ValueError("inconsistent target snapshot")

    # Imported dotted descendants can lack a parent edge. Full search includes IDs.
    prefix = item + "."
    page = tracker(cfg, "search", item, "--full", "--deferred", "--limit", "100")
    _count(page["hidden_closed_count"])
    for child in complete_tracker_page(page, 100, reject_full=True):
        if not _active(child) or (child["parent"] is not None and not isinstance(child["parent"], str)):
            raise ValueError("invalid active issue")
        if child["parent"] == item or child["id"].startswith(prefix):
            return f"child {child['id']} is open"
    return None


def _external_pr(cfg: Config, ref):
    if ref is None:
        return None
    if not isinstance(ref, str):
        raise ValueError("unreadable external reference")
    try:
        url = urllib.parse.urlsplit(ref.strip())
    except ValueError:
        return None
    if url.scheme not in ("http", "https"):
        return None
    for forge, host, route in cfg.provider.references(cfg):
        if url.netloc.lower() != host:
            continue
        match = re.fullmatch(rf"/({REPO_RE.pattern})/{route}/([1-9][0-9]*)/?", url.path)
        if match:
            return forge, match[1], int(match[2])
    return None


def _open_reason(cfg: Config, row):
    """Say why an unfinished item must stay open after a merge, or None."""
    if row["issue_type"] == "epic":
        return "it is an epic"
    if row["status"] not in ("open", "in_progress", "in_review"):
        return f"its status is {row['status']}"
    kept = sorted(cfg.keep_open_labels.intersection(row["labels"]))
    if kept:
        return f"it has the label {kept[0]}"
    if row.get("unreadable_deps"):
        raise ValueError("unreadable dependencies")
    if row.get("hold") or row.get("held") or held(cfg, row):
        return "it is on hold"
    if row.get("blocker_kind") or row.get("open_blockers"):
        return "it has an open blocker"
    if row["defer_until"]:
        return f"it is deferred until {row['defer_until']}"
    if row.get("open_children"):
        return "it has an open child"
    for section, key, why in (("external_blockers", "blockers", "it has an open external blocker"),
                              ("gates", "gates", "it has an open gate")):
        if row[section]["status"] != "exact" or not isinstance(row[section][key], list):
            raise ValueError("unknown tracker blockers")
        if row[section][key]:
            return why
    if row["issue_type"] not in ("task", "bug", "feature", "chore"):
        return f"its type is {row['issue_type']}"
    return _open_relation(cfg, row)


_NO_TOUCH = object()


def merge_action(cfg: Config, item: str, evidence: str, merged: tuple[str, int]):
    """Return a tracker command, None for closed items, or _NO_TOUCH for protected items."""
    row = _single_issue(tracker(cfg, "show", item), item)
    if not _active(row):
        return None
    if not isinstance(row["issue_type"], str) or not row["issue_type"].strip():
        raise ValueError("invalid target type")  # it could be an ask
    if row["issue_type"] == "ask":
        return _NO_TOUCH
    if (row.get("labels_complete", True) is not True or not isinstance(row["labels"], list)
            or not all(isinstance(v, str) and v.strip() for v in row["labels"])):
        raise ValueError("invalid target labels")
    if cfg.no_touch_labels.intersection(row["labels"]):
        return _NO_TOUCH
    why = _open_reason(cfg, row)
    if why:
        return ("comments", "add", item, f"{evidence}. Left open because {why}.")
    current = _external_pr(cfg, row.get("external_ref"))
    if current:
        forge, repo, number = current
        if (forge, repo.lower(), number) != (cfg.forge, merged[0].lower(), merged[1]):
            return ("comments", "add", item,
                    f"{evidence}. Left open because the item now points to {forge} {repo}#{number}.")
    proof = [row[key] for key in ("description", "notes", "acceptance_criteria")]
    if POST_MERGE.search("\n".join(v for v in proof if v is not None)):
        return ("comments", "add", item, f"{evidence}. Awaiting post-merge acceptance.")
    return ("close", item, "--reason", evidence)


def _write_landed(cfg: Config, item: str, evidence: str):
    """Look on the item itself for the result of an earlier uncertain write."""
    row = _single_issue(tracker(cfg, "show", item, "--all-comments"), item)
    if not _active(row):
        return True
    comments = row["comments"]
    if not isinstance(comments, list) or _count(row["comments_total"]) != len(comments):
        raise ValueError("incomplete comments")
    return any(comment["text"].startswith(f"{evidence}.") for comment in comments)


def _reserve_receipt(path: Path, item: str, evidence: str):
    with os.fdopen(os.open(path, os.O_CREAT | os.O_WRONLY | os.O_EXCL, 0o600), "w") as stream:
        stream.write(f"{item} {evidence}\n")
        stream.flush()
        os.fsync(stream.fileno())
    _sync_dir(path.parent)


def check_merge_route(cfg: Config, *, required: bool):
    """Bind provisioned inboxes to one forge and tracker graph."""
    route = Path(cfg.merge_inbox) / ".merge-route"
    if route.is_symlink():
        raise ValueError("invalid merge route")
    try:
        binding = route.read_text()
    except FileNotFoundError:
        if required:
            raise
        return  # Existing manually supplied inboxes have no route file.
    if binding != f"{cfg.forge}\n{cfg.graph}\n":
        raise ValueError("merge route mismatch")


def _matching_receipt(path, item, evidence):
    """Only absence or an exact, private receipt is a known state."""
    expected = f"{item} {evidence}\n".encode()
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return False
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
                or info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o600):
            raise ValueError("unsafe merge receipt")
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if stream.read(len(expected) + 1) != expected:
            raise ValueError("mismatched merge receipt")
    return True


_MERGE_ERRORS = (OSError, RuntimeError, ValueError, TypeError, KeyError, AttributeError,
                 subprocess.TimeoutExpired)


def _failure(exc):
    """A bounded reason without the command line, which names the endpoint."""
    if isinstance(exc, subprocess.TimeoutExpired):
        text = "tracker did not answer in time"
    elif isinstance(exc, OSError):
        text = exc.strerror or "I/O failure"
    elif isinstance(exc, KeyError):
        text = f"missing field {exc}"
    else:
        text = str(exc)
    return " ".join(f"{type(exc).__name__}: {text}".split())[:200]


def _apply_target(cfg: Config, receipts: Path, event: str, target, *, merged, observed):
    item, key, evidence = target
    done = receipts / key
    if _matching_receipt(done, item, evidence):
        return
    pending = done.with_suffix(".pending")
    if _matching_receipt(pending, item, evidence):
        # The write may have landed. Reading can prove that. Never write again.
        if not _write_landed(cfg, item, evidence):
            raise RuntimeError("an earlier write is uncertain and not visible on the item, review it")
        pending.replace(done)
        return
    # Reads reserve nothing, so any failure up to here is simply retried.
    action = merge_action(cfg, item, evidence, merged)
    if action is _NO_TOUCH:
        # No tracker write can be in flight, so record completion directly.
        _reserve_receipt(done, item, evidence)
        return _NO_TOUCH
    _reserve_receipt(pending, item, evidence)
    ran = action and not done.exists()
    if ran:
        tracker(cfg, *action)
    pending.replace(done)
    if ran and action[0] == "close" and observed is not None:
        # tracker verified the committed close for this exact item. Neither
        # the receipt nor a successful comment by itself establishes that.
        # Never make a telemetry failure retry or interrupt tracker writes.
        try:
            _publish_json(receipts / ".natural-close", {
                "forge": cfg.forge, "event": event, "receipt": done.name,
                "item": item, "evidence": evidence, "merged_at": observed,
                "closed_at": dt.datetime.now(dt.timezone.utc).isoformat(),
            })
        except OSError as exc:
            print(f"pr-lifecycle: close observation unavailable: {type(exc).__name__}", file=sys.stderr)


def apply_merge(cfg: Config, receipts: Path, event: str, targets, *, merged: tuple[str, int], observed=None):
    """Handle each item for itself. Return completion and the number of newly protected targets."""
    complete = True
    protected = 0
    for target in targets:
        name = f"{merged[0]}#{merged[1]} {target[0]}"
        try:
            result = _apply_target(cfg, receipts, event, target, merged=merged, observed=observed)
            if result is _NO_TOUCH:
                protected += 1
                print(f"pr-lifecycle: left protected merge target untouched: {name}", file=sys.stderr)
        except TrackerNotFound as exc:
            print(f"pr-lifecycle: skipped merge reference {name}: {exc}", file=sys.stderr)
        except _MERGE_ERRORS as exc:
            complete = False
            print(f"pr-lifecycle: unresolved merge {name}: {_failure(exc)}", file=sys.stderr)
    return complete, protected


def _drain_order(deliveries, fresh, last):
    """New merges first, then resume the backlog after the last one attempted."""
    return sorted(deliveries, key=lambda path: (path not in fresh, path.name <= last, path.name))


# An unresolved merge gets an hour to settle. It counts as new for a day after it was first
# seen. After that it is known, and only the total shows it.
MERGE_SETTLE_S, MERGE_NEW_S = 3600, 24 * 3600


def _new_unresolved(waiting, now):
    return sum(now - merged > MERGE_SETTLE_S and now - seen <= MERGE_NEW_S for merged, seen in waiting.values())


def _settlement(cfg, repo, number, head):
    key = event_id(repo, number, head, f"{cfg.forge}:settled")
    return Path(cfg.merge_inbox) / "receipts" / f"{key}.settled"


def _send_once(path, record, send):
    """Claim durably before sending. Even a crash before the call consumes the attempt."""
    try:
        _publish_json(path, dict(record, notice="uncertain"), exclusive=True)
    except FileExistsError:
        return
    try:
        status = send()
    except (*_MERGE_ERRORS, subprocess.SubprocessError, http.client.HTTPException) as exc:
        status = f"failed or uncertain ({type(exc).__name__})"
        print(f"pr-lifecycle: {record['repo']}#{record['number']} notice {status}", file=sys.stderr)
    try:
        _publish_json(path, dict(record, notice=status))
    except OSError:
        print("pr-lifecycle: notice outcome remains uncertain", file=sys.stderr)


def _notify_lead(cfg, repo, number, count, key):
    link = cfg.provider.pull_url(cfg, repo, number)
    line = (f"{repo}#{number} {link} names {count} items, "
            "close the finished items by hand")
    lead = cfg.lane_leads.get(cfg.repo_lanes.get(repo))
    if not lead:
        print(line, file=sys.stderr)
        return "logged"
    subprocess.run(["st", "inbox", "broadcast", "--to", lead, "--delivery-key", key, "--json", "-"],
                   input=line, text=True, capture_output=True, check=True, timeout=_time_left(cfg, 10))
    return "sent"


def _github_comment(cfg, path, message, timeout):
    subprocess.run([*cfg.gh, "api", "--hostname", "github.com", "--method", "POST", path,
                    "-f", f"body={message}"], capture_output=True, check=True, timeout=timeout)
    return "sent"


def _forgejo_comment(cfg, path, message, timeout):
    headers = {"Authorization": f"token {os.environ[cfg.forgejo_token_env]}", "Content-Type": "application/json"}
    req = urllib.request.Request(cfg.forgejo_url.rstrip("/") + "/api/v1/" + path,
                                 data=json.dumps({"body": message}).encode(), headers=headers)

    def post():
        with urllib.request.build_opener(_NoRedirect()).open(req, timeout=timeout):
            pass

    _within(timeout, post)
    return "sent"


def warn_open(cfg, prs):
    """Only the live tick with a private merge inbox may comment."""
    if not cfg.merge_inbox:
        return
    for pr in prs:
        try:
            repo, number = pr["repo"], pr["number"]
            if (repo not in cfg.repos or type(number) is not int or number <= 0
                    or skipped(cfg, pr) or held(cfg, pr) or pr.get("cross_repository")):
                continue
            references = _references(cfg, pr["head_ref"], pr.get("body") or "")
            if references is None:
                continue
            items, reason = references
            if not reason:
                continue
            key = event_id(repo, number, "", f"{cfg.forge}:warning")
            path = Path(cfg.merge_inbox) / "receipts" / f"{key}.warning"
            if path.exists():
                continue
            timeout = _time_left(cfg, min(cfg.timeout_s, 10))
            message = (f"Found {len(items)} distinct items in the branch and description. "
                       f"At most {_MAX_TARGETS} are allowed. The description must be under {_BODY_LIMIT:,} characters. "
                       "Otherwise nothing will be closed automatically. Keep only the items this change finishes.")
            record = dict(repo=repo, number=number, reason=reason, count=len(items), time=time.time())
            _send_once(path, record, lambda: cfg.provider.post_comment(
                cfg, repo, number, message, timeout, _github_comment, _forgejo_comment))
        except _MERGE_ERRORS as exc:
            print(f"pr-lifecycle: warning unavailable ({type(exc).__name__})", file=sys.stderr)


def _publish_merge_metrics(cfg: Config, oldest_age, count, new, now, protected):
    graph = (cfg.graph or "").replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")
    labels = f'{{forge="{cfg.forge}",graph="{graph}"}}'
    lines = []
    for name, text, value in (
            ("chaski_merge_protected", "Items left untouched by merge policy in the last pass.", protected),
            ("chaski_merge_unresolved", "Merged pull requests and merge scans that still need a pass.", count),
            ("chaski_merge_unresolved_new",
             "Those over an hour old and first seen in the last 24 hours, and scans over an hour behind.", new),
            ("chaski_merge_oldest_unresolved_age_seconds",
             "Time since the oldest of them merged or advanced.", oldest_age),
            ("chaski_merge_last_pass_timestamp_seconds", "End of the last completed pass.", now)):
        lines += [f"# HELP {name} {text}", f"# TYPE {name} gauge", f"{name}{labels} {value:.0f}"]
    counts = {_TOO_MANY: 0, _TOO_LONG: 0}
    for receipt in (Path(cfg.merge_inbox) / "receipts").glob("*.settled"):
        try:
            row = json.loads(receipt.read_bytes())
            if row["forge"] == cfg.forge:
                counts[row["reason"]] += 1
        except _MERGE_ERRORS:
            print("pr-lifecycle: unreadable settlement receipt", file=sys.stderr)
    lines += ["# HELP chaski_merge_settled Merges left for manual closure.", "# TYPE chaski_merge_settled gauge"]
    for reason, total in counts.items():
        lines.append(f'chaski_merge_settled{labels[:-1]},reason="{reason}"}} {total}')
    _write_metrics(Path(cfg.merge_metrics), lines)


def _write_metrics(path: Path, lines: list[str]):
    temp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        temp.write_text("\n".join(lines) + "\n")
        temp.chmod(0o644)  # The collector runs as another user.
        temp.replace(path)
    finally:
        temp.unlink(missing_ok=True)


def _held_age(pr: dict, now: dt.datetime) -> float:
    for key in ("last_commit_at", "updated_at"):
        try:
            return max(0.0, (now - timestamp(pr.get(key))).total_seconds())
        except ValueError:
            continue
    return 0.0


def _held_complete(cfg: Config, repo: str, inventory: list[dict] | None, census: list) -> bool:
    """Whether this run saw every open PR of the repo and can tell what each held one waits for."""
    states = {pr["number"]: state for pr, state in census if pr["repo"] == repo}
    if {"jobs-unknown", "checks-unknown", "unreadable", "changed"} & set(states.values()):
        return False
    if inventory is None:
        # Forgejo names what it read only in a run that can resume.
        resume = cfg.resume or {"done": None, "unsettled": {}}
        return (0 < len((resume["done"] or {}).get(repo, ())) < cfg.max_prs_per_repo
                and not any(key[0] == repo for key in resume["unsettled"]))
    rows = [p for p in inventory if p["repo"] == repo]
    return (len(rows) < cfg.max_prs_per_repo and all(
        p.get("labels_complete") is not False
        and (p["number"] in states or not (held_target(cfg, p) and considered(cfg, p))) for p in rows))


def report_held(cfg: Config, inventory: list[dict] | None, census: list, now: dt.datetime):
    """The number to watch: held, finished, without a verdict and without a job. Unknown is never zero."""
    def group(name, text):
        return [f"# HELP {name} {text}", f"# TYPE {name} gauge"]

    count = group("chaski_held_unreviewed",
                  "Held pull requests with a finished job, no verdict and no job in progress.")
    oldest = group("chaski_held_unreviewed_oldest_age_seconds", "Age of the oldest head among them.")
    known = group("chaski_held_unreviewed_known", "1 when the last pass could count them, else 0 and no count.")
    passed = group("chaski_held_unreviewed_last_pass_timestamp_seconds", "End of the last pass.")
    passed.append(f'chaski_held_unreviewed_last_pass_timestamp_seconds{{forge="{cfg.forge}"}} {now.timestamp():.0f}')
    for repo in cfg.held_reviews:
        labels = f'{{forge="{cfg.forge}",repo="{repo}"}}'
        ages = [_held_age(pr, now) for pr, state in census if pr["repo"] == repo and state in HELD_WAITING]
        complete = _held_complete(cfg, repo, inventory, census)
        known.append(f"chaski_held_unreviewed_known{labels} {complete:d}")
        if complete:
            count.append(f"chaski_held_unreviewed{labels} {len(ages)}")
            oldest.append(f"chaski_held_unreviewed_oldest_age_seconds{labels} {max(ages, default=0):.0f}")
        print(f"pr-lifecycle: {repo}: {'' if complete else 'at least '}{len(ages)} held pull requests wait for a "
              f"review, oldest {max(ages, default=0):.0f}s", file=sys.stderr)
    if cfg.held_review_metrics:
        try:
            _write_metrics(Path(cfg.held_review_metrics), count + oldest + known + passed)
        except OSError as exc:
            print(f"pr-lifecycle: held review metrics unavailable: {_failure(exc)}", file=sys.stderr)


def print_held(census: list, now: dt.datetime):
    """The one-time list for the switch-on. `before` rows get no request of their own."""
    print("repo\tpr\thead\tstate\tage_hours")
    for pr, state in sorted(census, key=lambda row: (row[0]["repo"], row[0]["number"])):
        print(f"{pr['repo']}\t{pr['number']}\t{pr.get('head')}\t{state}\t{_held_age(pr, now) / 3600:.1f}")


def _keep_search(path: Path, event: dict):
    """Store the state of the board search in the delivery. Its file time can be the age of the merge."""
    info = path.stat()
    _publish_json(path, event)
    os.utime(path, ns=(info.st_atime_ns, info.st_mtime_ns))


def drain_merges(cfg: Config, *, fresh=None, behind=None):
    """One trusted inbox per forge and graph. Never replay an uncertain write.

    `behind` holds what the scan could not deliver. It is unresolved as well."""
    def wait(name, merged, seen):
        # The scan and the webhook can both hold the same merge.
        waiting[name] = tuple(map(min, waiting.get(name, (merged, seen)), (merged, seen)))

    inbox = Path(cfg.merge_inbox)
    fresh = fresh or {}
    deliveries = list(inbox.glob("*.json"))
    check_merge_route(cfg, required=any(p.name.startswith("webhook-") for p in deliveries))
    receipts = inbox / "receipts"
    receipts.mkdir(mode=0o700, exist_ok=True)
    _sync_dir(inbox)
    position = inbox / ".last-delivery"
    try:
        last = position.read_text()
    except (OSError, ValueError):
        last = ""
    # Failed reads repeat every pass. Leave time for the open pull requests.
    if cfg.read_deadline is None:
        cfg = replace(cfg, read_deadline=time.monotonic() + cfg.merge_budget_s)
    waiting, postponed, protected = dict(behind or {}), 0, 0
    for path in _drain_order(deliveries, fresh, last):
        name, merged_at, first_seen = path.name, None, None
        try:
            payload = path.read_bytes()
            event = json.loads(payload)
            first_seen = event.get("first_seen")
            references = _merge_references(cfg, event)
            if references is not None:
                items, reason = references
                pr = event["pull_request"]
                repo, number = event["repository"]["full_name"], pr["number"]
                name, merged_at = f"{repo}#{number}", pr.get("merged_at")
                head = pr["head"]["sha"]
                receipt = _settlement(cfg, repo, number, head)
                if receipt.exists():
                    path.unlink()
                    continue
                complete = False
                if reason:
                    record = dict(repo=repo, number=number, head=head, forge=cfg.forge,
                                  reason=reason, count=len(items), time=time.time())
                    _send_once(receipt, record, lambda: _notify_lead(cfg, repo, number, len(items), receipt.stem))
                    complete = True
                elif time.monotonic() >= cfg.read_deadline:
                    postponed += 1
                else:
                    if path not in fresh:
                        position.write_text(path.name)
                    searched = event.get("record_search")
                    try:
                        targets = list(merge_targets(cfg, event))
                    finally:
                        if event.get("record_search") != searched:
                            _keep_search(path, event)
                    is_new = fresh.get(path) == hashlib.sha256(payload).digest()
                    complete, skipped = apply_merge(
                        cfg, receipts, event_id(repo, number, pr["head"]["sha"], f"{cfg.forge}:merged"),
                        targets, merged=(repo, number), observed=merged_at if is_new else None)
                    protected += skipped
                if not complete:
                    wait(name, _merged_time(path, merged_at), _merged_time(path, first_seen))
                    continue
            path.unlink()
        except _MERGE_ERRORS as exc:
            wait(name, _merged_time(path, merged_at), _merged_time(path, first_seen))
            print(f"pr-lifecycle: unresolved merge {name}: {_failure(exc)}", file=sys.stderr)
    now = time.time()
    oldest = max(0, now - min((merged for merged, _ in waiting.values()), default=now))
    if waiting:
        print(f"pr-lifecycle: {len(waiting)} unresolved merges, oldest {oldest:.0f}s, "
              f"{postponed} deliveries left for the next pass", file=sys.stderr)
    if cfg.merge_metrics:
        try:
            _publish_merge_metrics(cfg, oldest, len(waiting), _new_unresolved(waiting, now), now, protected)
        except OSError as exc:
            print(f"pr-lifecycle: merge metrics unavailable: {_failure(exc)}", file=sys.stderr)


def _merged_time(path: Path, merged_at):
    """The given time, else when the delivery arrived."""
    try:
        return timestamp(merged_at).timestamp()
    except (ValueError, TypeError, AttributeError):
        pass
    try:
        return path.stat().st_mtime
    except OSError:
        return time.time()


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="chaski-pr-lifecycle", description=__doc__.splitlines()[0])
    add_version_argument(ap, "chaski-pr-lifecycle")
    ap.add_argument("--config", required=True)
    ap.add_argument("--fixture", help="JSON list of normalized PRs; no network")
    ap.add_argument("--held-list", action="store_true",
                    help="print the held PRs of held_reviews and their state once; send and write nothing")
    args = ap.parse_args(argv)
    begun = time.monotonic()
    cfg = Config(())
    try:
        cfg = load_config(args.config)
        if args.held_list and not cfg.held_reviews:
            raise ConfigError("--held-list needs held_reviews")
        span = 0 if args.fixture or args.held_list else cfg.tick_budget_s or 0  # 0 is unlimited
        if span:
            cfg = replace(cfg, tick_deadline=begun + span, resume=_load_resume(cfg))

        def until(seconds):
            return replace(cfg, read_deadline=begun + seconds) if span else cfg

        inventory = None
        if cfg.merge_inbox and not args.fixture and not args.held_list:
            # Merges get at most half of the run, and the forge scan at most half of that.
            merges = min(cfg.merge_budget_s, span / 2)
            fresh, behind = observe_merges(until(merges / 2), dt.datetime.now(dt.timezone.utc))
            drain_merges(until(merges), fresh=fresh, behind=behind)
        if args.fixture:
            prs = json.loads(Path(args.fixture).read_text())
        else:
            # A landing needs one more read of its PR, and reading a PR takes at least six.
            # So a sixth of the time that is left confirms what the rest of it can read.
            left = span - (time.monotonic() - begun)
            inventory, prs = cfg.provider.inventory(until(span - left / 6), list_open, add_details, forgejo_prs)
        cfg = until(span)
        prs = add_review_modes(cfg, prs)
        prs = cfg.provider.merge_proofs(cfg, prs, add_merge_proofs)
        runs = None
        if cfg.code_change is not None:
            try:
                # At most half of what is left, since the landings still have to be confirmed.
                half = until((span + time.monotonic() - begun) / 2)
                settings = replace(cfg.code_change, timeout_s=_time_left(half, cfg.code_change.timeout_s))
                runs = ccr.runs_for(settings, ccr.read_status(settings))
            except (ccr.StatusUnknown, ReadDeadline) as exc:
                print(f"pr-lifecycle: code-change runs UNKNOWN ({exc}); state-based routes only",
                      file=sys.stderr)
        now, census = dt.datetime.now(dt.timezone.utc), []
        out = records(cfg, prs, now, inventory=inventory, runs=runs, census=census)
        if args.held_list:
            print_held(census, now)
            return 1 if any(state == "jobs-unknown" for _, state in census) else 0
        if not args.fixture:
            if cfg.held_reviews:
                report_held(cfg, inventory, census, now)
            out = confirm_landings(cfg, prs, out) + _unsettled_rows(cfg)
            warn_open(cfg, inventory if inventory is not None else prs)
    except (ConfigError, RuntimeError, OSError, ValueError, KeyError, TypeError,
            subprocess.TimeoutExpired) as exc:
        print(f"pr-lifecycle: {type(exc).__name__}: {exc}"[:500], file=sys.stderr)
        _save_resume(cfg, printed=False)
        return 1
    json.dump(out, sys.stdout, sort_keys=True)
    print(flush=True)
    _save_resume(cfg, printed=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
