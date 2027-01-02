"""PR state backstop: give every open PR exactly one next action (docs/pr-lifecycle.md).

Reads the open PRs of GitHub and Forgejo repositories through the same
readers as chaski-pr-lifecycle, and puts each one in one class:

    ci-red              red required CI on the head      -> task: fix on that head
    conflict-or-behind  conflicted, or behind its base   -> task: rebase
    unarmed             green, approved, not armed       -> arm through pr-risk
    unreviewed          green, no verdict                -> review
    draft-or-stale      draft, or no commit for N days   -> task: finish-or-close

A PR that is held (hold label, operator hold, desk item, active lead ruling)
gets no job. Idle mode reports the holder once per UTC day.
Anything else (pending, armed, queued,
change requested, unreadable) also gets none. Unknown never acts.

Two modes:

    tick     (default) prints the admitted actions for one emitter tick.
    backlog  (--backlog) prints a TSV census of every open PR. Dry run unless
             --execute, which appends the admitted actions to the ledger, the
             JSONL the drain reads.

Admission follows the other opt-in conditions: an explicit `enabled` flag
(default false), a per-tick and a per-hour cap, no action for a PR or item
that already has a live or queued job, and no action twice for one event id.
An unreadable, incomplete or expired job snapshot, or an unreadable ledger,
admits nothing and exits non-zero. Only the
explicit one-shot backlog lifts the caps; the drain's pool cap still paces it.
"""
from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import fcntl
import hashlib
import io
import json
import re
import subprocess
import sys
import time
from collections import Counter
from dataclasses import dataclass, field, replace
from pathlib import Path

import yaml

import pr_holds
import pr_lifecycle as pl
from forge_providers import configured_repository_key, provider_for, repository_key
from chaski_version import add_version_argument

CONDITION = "pr_state_backstop"
# class -> (job, action)
CLASSES = {
    "ci-red": ("task", "fix"),
    "conflict-or-behind": ("task", "rebase"),
    "unarmed": ("arm", "arm"),
    "unreviewed": ("review", "review"),
    "draft-or-stale": ("task", "finish-or-close"),
}
CENSUS = ("repo", "pr", "class", "action", "item", "held_by", "dispatch")
BEAD_LINE = re.compile(r"^\s*Bead:\s*(\S+)", re.I | re.M)


class Unreadable(ValueError):
    """A job list, ledger or settings file that cannot be trusted. Admit nothing."""


@dataclass(frozen=True)
class Settings:
    enabled: bool = False
    per_tick: int = 2
    per_hour: int = 6
    stale_days: int = 3
    stale_hours: dict[str, int] = field(default_factory=dict)
    label_owners: dict[str, str] = field(default_factory=dict)
    held_labels: frozenset[str] = frozenset({"hold", "needs-stiwi", "desk"})
    held_items: dict = field(default_factory=dict)
    held_prs: dict = field(default_factory=dict)
    diff_bound_repos: frozenset[str] = frozenset()

    hold_end: str = "off"
    hold_start: dt.datetime | None = None
    freeze: frozenset[str] = frozenset()
    private_repos: frozenset[str] = frozenset()
    hold_gates: frozenset[str] = frozenset({"hold-gate", "hold-dequeue"})

    def __post_init__(self):
        """Key every repository table the way PRs and jobs are compared."""
        def rekey(name, table, key):
            out = {}
            for raw, value in table.items():
                try:
                    canonical = key(raw)
                except ValueError as exc:
                    raise pl.ConfigError(f"{name}: {raw!r}: {exc}") from exc
                if canonical in out:
                    raise pl.ConfigError(f"{name} names {canonical} twice")
                out[canonical] = value
            return out

        if self.hold_end not in ("off", "list"):
            raise pl.ConfigError("hold_end must be off or list")
        if self.hold_start is not None and (
                not isinstance(self.hold_start, dt.datetime) or self.hold_start.tzinfo is None):
            raise pl.ConfigError("hold_start needs a timezone")
        for name in ("freeze", "private_repos"):
            table = dict.fromkeys(getattr(self, name))
            object.__setattr__(self, name, frozenset(rekey(name, table, configured_repository_key)))
        object.__setattr__(self, "stale_hours", rekey("stale_hours", self.stale_hours, configured_repository_key))
        object.__setattr__(self, "held_prs", rekey("holds.prs", self.held_prs, _held_pr_key))
        object.__setattr__(self, "diff_bound_repos", frozenset(rekey(
            "diff_bound_repos", dict.fromkeys(self.diff_bound_repos), configured_repository_key)))


def _held_pr_key(name: str) -> str:
    repo, separator, number = name.rpartition("#")
    if not separator or not re.fullmatch(r"[1-9][0-9]*", number):
        raise ValueError("expected owner/name#number")
    return f"{configured_repository_key(repo)}#{number}"


def load_settings(path: Path | str) -> Settings:
    doc = yaml.safe_load(Path(path).read_text()) or {}
    if not isinstance(doc, dict):
        raise pl.ConfigError("settings must be a mapping")
    known = {"enabled", "per_tick", "per_hour", "stale_days", "stale_hours", "held_labels", "holds",
             "diff_bound_repos", "hold_end", "hold_start", "freeze", "private_repos", "hold_gates"}
    if set(doc) - known:
        raise pl.ConfigError(f"unknown settings: {sorted(set(doc) - known)}")
    enabled = doc.get("enabled", False)
    if type(enabled) is not bool:
        raise pl.ConfigError("enabled must be true or false")

    def bounded(key, default, hi):
        v = doc.get(key, default)
        if type(v) is not int or not 1 <= v <= hi:
            raise pl.ConfigError(f"{key} must be an integer 1..{hi}")
        return v

    def names(key, default=()):
        v = doc.get(key, list(default))
        if not isinstance(v, list) or not all(isinstance(s, str) and s.strip() for s in v):
            raise pl.ConfigError(f"{key} must be a list of non-empty strings")
        return frozenset(v)

    hours = doc.get("stale_hours", {})
    if not isinstance(hours, dict) or ("stale_hours" in doc and not hours) or not all(
            isinstance(repo, str) and pl.REPO_RE.fullmatch(repo.split(":", 1)[-1])
            and type(value) is int and value > 0 for repo, value in hours.items()):
        raise pl.ConfigError("stale_hours must map repositories to positive integer hours")

    holds = doc.get("holds") or {}
    if not isinstance(holds, dict) or set(holds) - {"items", "prs", "labels"}:
        raise pl.ConfigError("holds takes items, prs and labels mappings")
    tables = {}
    for key in ("items", "prs", "labels"):
        table = holds.get(key) or {}
        if not isinstance(table, dict) or not all(
                isinstance(k, str) and k and isinstance(v, str) and v.strip() for k, v in table.items()):
            raise pl.ConfigError(f"holds.{key} must map names to a non-empty holder")
        tables[key] = dict(table)
    repos = names("diff_bound_repos")
    if not all(pl.REPO_RE.fullmatch(r) for r in repos):
        raise pl.ConfigError("diff_bound_repos must be owner/name")
    start = doc.get("hold_start")
    if isinstance(start, str):
        start = pl.timestamp(start)
    mode = doc.get("hold_end", "off")
    return Settings(hold_end="off" if mode is False else mode, hold_start=start,
                    freeze=names("freeze"), private_repos=names("private_repos"),
                    hold_gates=names("hold_gates", Settings.hold_gates), enabled=enabled,
                    per_tick=bounded("per_tick", 2, 50), per_hour=bounded("per_hour", 6, 500),
                    stale_hours=hours, label_owners=tables["labels"],
                    stale_days=bounded("stale_days", 3, 90),
                    held_labels=names("held_labels", ("hold", "needs-stiwi", "desk")),
                    held_items=tables["items"], held_prs=tables["prs"], diff_bound_repos=repos)


# ---------------------------------------------------------------- judgement

def item_of(cfg: pl.Config, pr: dict) -> str | None:
    """The PR's item: an explicit `Bead:` body line, then title, branch, body."""
    m = BEAD_LINE.search((pr.get("body") or "")[:20000])
    if m:
        named = cfg.item_re.fullmatch(m.group(1).strip(".,;"))
        if named:
            return named.group(1)
    return pl.seed_item(cfg, pr)


def identity(pr: dict) -> str:
    forge = pr.get("forge", "github")
    return provider_for(forge).identity(pr["repo"])


def repo_key(pr: dict) -> str:
    """How a PR, census row or ledger line is compared, whatever case it was read in."""
    return repository_key(pr["repo"], pr.get("forge", "github"))


def holder(cfg: pl.Config, settings: Settings, pr: dict, item: str | None) -> str | None:
    if pr.get("labels_complete") is False:
        return "labels-unreadable"
    key = f"{repo_key(pr)}#{pr['number']}"
    if key in settings.held_prs:
        return settings.held_prs[key]
    if item and item in settings.held_items:
        return settings.held_items[item]
    labels = sorted(pr.get("labels") or ())
    for name in labels:
        if name in settings.label_owners:
            return settings.label_owners[name]
    for name in labels:
        if name in cfg.hold_labels or name in settings.held_labels:
            return f"label:{name}"
    return None


def _stale(settings: Settings, pr: dict, now: dt.datetime) -> bool:
    stamp = pr.get("last_commit_at")
    if not isinstance(stamp, str):
        return False
    try:
        at = dt.datetime.fromisoformat(stamp.replace("Z", "+00:00"))
    except ValueError:
        return False
    return at.tzinfo is not None and now - at > dt.timedelta(days=settings.stale_days)


def _conflicted(pr: dict) -> bool:
    return (pr.get("mergeable") in (False, "CONFLICTING")
            or pr.get("merge_state") in ("BEHIND", "DIRTY"))


def _exclusion(cfg, pr):
    # Keep the verified release exception and all eligibility decisions in the judge.
    if not pl.skipped(cfg, {**pr, "draft": False}):
        return None
    author = pr.get("author") or ""
    if pr.get("author_is_bot") or author.endswith("[bot]"):
        return "bot"
    if author in cfg.skip_authors:
        return "skip-author"
    if not pl.trusted(cfg, author, pr.get("author_association")):
        return "untrusted"
    return "skip-branch"


def classify(cfg: pl.Config, settings: Settings, pr: dict, now: dt.datetime, *, listing=False) -> dict:
    """One census row: class, job, action, item and holder for this PR."""
    if provider_for(pr.get("forge", "github")) is not cfg.provider:
        raise ValueError("PR forge differs from configuration")
    item = item_of(cfg, pr)
    row = {"forge": pr.get("forge", "github"), "repo": pr["repo"], "pr": pr["number"],
           "head": pr.get("head"), "item": item, "held_by": None, "class": "unknown", "job": None,
           "action": "none"}

    def done(cls, reason="-"):
        if listing:
            row["reason"] = reason
        row["class"] = cls
        if cls in CLASSES:
            row["job"], row["action"] = CLASSES[cls]
        return row

    if listing and (reason := pr.get("_list_reason")):
        return done("not-judged" if reason in ("closed", "merged") else "unknown", reason)
    if reason := _exclusion(cfg, pr):
        return done("not-judged", reason)
    if not isinstance(row["head"], str) or not pl.SHA_RE.fullmatch(row["head"]):
        return done("unknown", "missing-head")
    if pr.get("merged", False) is not False or pr.get("state", "open") not in ("open", "OPEN"):
        return done("not-judged", "merged" if pr.get("merged") else "not-open")
    if pr.get("head_ref_oid") and pr["head_ref_oid"] != row["head"]:
        return done("unknown", "head-drift")
    if settings.stale_hours:
        hours = settings.stale_hours.get(repo_key(pr))
        if hours is None or pr.get("draft"):
            return done("not-judged", "unmapped-repo" if hours is None else "draft")
        if pr.get("labels_complete") is not True:
            return done("unknown", "incomplete-labels")

        def recent(stamps):
            return (now - max(map(pl.timestamp, stamps))).total_seconds() <= hours * 3600

        def entries(*groups):
            return [e["at"] for g in groups for e in pr.get(g) or () if e.get("at") is not None]

        # A re-arm, queue entry, notice or comment does not repair a red or
        # conflicted head or lift a hold. Only a commit or check run does.
        try:
            work = recent([pr.get("last_commit_at"), *entries("checks")])
            activity = recent([pr.get("updated_at"), *entries("reviews", "comments")])
        except ValueError:
            return done("unknown", "missing-time")
        blocked = holder(cfg, settings, pr, item) or pl.check_state(pr) == "red" or _conflicted(pr)
        if work or (activity and not blocked):
            return done("recent")
    row["held_by"] = holder(cfg, settings, pr, item)
    if row["held_by"]:
        if settings.stale_hours:
            row.update(action="hold-notice", day=now.astimezone(dt.UTC).date().isoformat())
        return done("held")
    if pl.queued(pr):
        return done("queued")
    verdicts = pl.head_verdicts(cfg, pr)
    if pl.active_churn(cfg, pr, verdicts):
        return done("review-churn")
    checks = pl.check_state(pr)
    if not pr.get("checks_complete") or checks == "unknown":
        return done("unknown", "incomplete-checks")
    if verdicts is None:
        return done("unknown", "incomplete-verdicts")
    if verdicts and verdicts[-1] == "changes":
        return done("changes-requested")
    if pr.get("draft"):
        return done("draft-or-stale")
    if checks == "red":
        return done("ci-red")
    if _conflicted(pr):
        return done("conflict-or-behind")
    if checks == "green":
        if pl.review_satisfied(cfg, pr, verdicts):
            return done("armed" if pr.get("auto_merge") else "unarmed")
        return done("unreviewed")
    if not settings.stale_hours and _stale(settings, pr, now):
        return done("draft-or-stale")
    return done("pending")


def event_id(row: dict) -> str:
    scope = row.get("day", row["head"])
    key = f"{row['forge']}:{row['repo']}|{row['pr']}|{scope}|{row['class']}"
    return hashlib.sha256(f"chaski.pr-state-backstop/v1\n{key}".encode()).hexdigest()


def _step(row: dict) -> tuple | None:
    """What an event id covers, ignoring the case of the repository. None when a line lacks it."""
    try:
        return repo_key(row), row["pr"], row.get("day", row["head"]), row["class"]
    except (KeyError, ValueError, TypeError, AttributeError):
        return None


def action_of(settings: Settings, row: dict, now: dt.datetime, mode: str) -> dict:
    action = {"event_id": event_id(row), "condition": CONDITION, "forge": row["forge"], "repo": row["repo"],
              "pr": row["pr"], "head": row["head"], "class": row["class"], "job": row["job"],
              "action": row["action"], "item": row["item"], "reason": f"pr-state-{row['class']}",
              "mode": mode, "observed_at": now.astimezone(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")}
    if row["action"] == "hold-notice":
        action.update(held_by=row["held_by"], day=row["day"])
    if row["job"] == "arm":
        # Forgejo never uses merge_when_checks_succeed: pr-risk merges at complete green.
        provider = provider_for(row["forge"])
        action["lane"] = provider.landing_lane
        action["diff_bound"] = provider.supports_diff_bound and repo_key(row) in settings.diff_bound_repos
    return action


# ---------------------------------------------------------------- admission

JOBS_SCHEMA = "chaski.live-jobs/v1"
JOBS_MAX_AGE = dt.timedelta(minutes=5)
_JOBS_FIELDS = {"schema", "complete", "observed_at", "expires_at", "jobs"}
_JOB_FIELDS = {"state", "forge", "repo", "pr", "item"}


@dataclass(frozen=True)
class LiveJobs:
    prs: set
    items: set
    observed_at: dt.datetime
    expires_at: dt.datetime

    def require_current(self, now: dt.datetime) -> None:
        if not self.observed_at <= now < self.expires_at:
            raise Unreadable("job snapshot is expired or from the future")


def _unique(pairs: list) -> dict:
    out = dict(pairs)
    if len(out) != len(pairs):
        raise ValueError("repeated field")
    return out


def _utc(value) -> dt.datetime:
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{4}(-[0-9]{2}){2}T[0-9]{2}(:[0-9]{2}){2}Z", value):
        raise ValueError("job snapshot time is not UTC seconds")
    return dt.datetime.fromisoformat(value.replace("Z", "+00:00"))


def _job_target(job) -> tuple[tuple | None, str | None]:
    """The PR and item one snapshot entry occupies. An entry that says less than it should is an error."""
    if not isinstance(job, dict) or set(job) - _JOB_FIELDS or job.get("state") not in ("live", "queued"):
        raise ValueError("job entry malformed")
    forge, repo, number, item = (job.get(k) for k in ("forge", "repo", "pr", "item"))
    if item is not None and (not isinstance(item, str) or not item or re.search(r"\s", item)):
        raise ValueError("job entry item malformed")
    if forge is not None:
        provider_for(forge)
    if repo is not None:
        if not isinstance(repo, str):
            raise ValueError("job entry repository malformed")
        repo = repository_key(repo, forge)
    if number is not None and (type(number) is not int or number < 1 or repo is None):
        raise ValueError("job entry PR malformed")
    if number is None and item is None:
        raise ValueError("job entry lacks an item or repository and PR number")
    return (repo, number) if number is not None else None, item


def read_jobs(path: Path, now: dt.datetime) -> LiveJobs:
    """Every live and queued job, from one complete and current snapshot. Anything else admits nothing."""
    try:
        doc = json.loads(path.read_bytes(), object_pairs_hook=_unique)
    except (OSError, ValueError) as exc:
        raise Unreadable("job snapshot unreadable") from exc
    if not isinstance(doc, dict) or set(doc) != _JOBS_FIELDS or doc["schema"] != JOBS_SCHEMA:
        raise Unreadable(f"job snapshot is not {JOBS_SCHEMA}")
    if doc["complete"] is not True or not isinstance(doc["jobs"], list):
        raise Unreadable("job snapshot incomplete")
    try:
        observed, expires = _utc(doc["observed_at"]), _utc(doc["expires_at"])
        targets = [_job_target(job) for job in doc["jobs"]]
    except ValueError as exc:
        raise Unreadable(str(exc)) from exc
    if not dt.timedelta() < expires - observed <= JOBS_MAX_AGE:
        raise Unreadable("job snapshot validity is not within five minutes")
    live = LiveJobs({pr for pr, _ in targets if pr}, {item for _, item in targets if item}, observed, expires)
    live.require_current(now)
    return live


def read_ledger(stream) -> list[dict]:
    rows = []
    for line in stream.read().splitlines():
        if not line.strip():
            continue
        try:
            doc = json.loads(line)
        except ValueError as exc:
            raise Unreadable("ledger line unreadable") from exc
        if not isinstance(doc, dict) or not isinstance(doc.get("event_id"), str) \
                or not isinstance(doc.get("observed_at"), str):
            raise Unreadable("ledger line malformed")
        rows.append(doc)
    return rows


def admit(settings: Settings, rows: list[dict], live: tuple[set, set], ledger: list[dict],
          now: dt.datetime, *, one_shot: bool) -> dict:
    """{event_id: verdict} for every actionable row; verdict 'admit' or why not."""
    seen = {r["event_id"] for r in ledger}
    steps = {step for r in ledger if (step := _step(r))}
    hour_ago = now - dt.timedelta(hours=1)
    recent = 0
    for r in ledger:
        if r.get("condition", CONDITION) != CONDITION or r.get("mode") == "backlog":
            continue
        try:
            at = dt.datetime.fromisoformat(r["observed_at"].replace("Z", "+00:00"))
        except ValueError as exc:
            raise Unreadable("ledger time unreadable") from exc
        if at.tzinfo is None:
            raise Unreadable("ledger time has no zone")
        recent += at > hour_ago and r.get("action") != "hold-notice"
    budget = None if one_shot else max(0, min(settings.per_tick, settings.per_hour - recent))
    live_prs, live_items = map(set, live)
    out = {}
    for row in rows:
        if row["action"] == "none":
            continue
        eid = event_id(row)
        if eid in seen or eid in out or _step(row) in steps:
            out[eid] = "deduped-ledger"
        elif row["action"] == "hold-notice":
            out[eid] = "admit"
        elif (repo_key(row), row["pr"]) in live_prs or (row["item"] and row["item"] in live_items):
            out[eid] = "deduped-live"
        elif budget is not None and budget <= 0:
            out[eid] = "capped"
        else:
            out[eid] = "admit"
            live_prs.add((repo_key(row), row["pr"]))
            if row["item"]:
                live_items.add(row["item"])
            if budget is not None:
                budget -= 1
    return out


# ---------------------------------------------------------------- read

_EXTRA = ("state isDraft updatedAt mergeable mergeStateStatus autoMergeRequest { enabledAt } "
          "commits(last: 1) { nodes { commit { oid committedDate } } }")


_READ_ERRORS = (RuntimeError, OSError, ValueError, KeyError, TypeError, AttributeError, subprocess.SubprocessError)


def _unjudged(pr, reason, incomplete):
    if reason not in ("closed", "merged"):
        incomplete.append(f"{identity(pr)}#{pr['number']}: {reason}")
    return {**pr, "head": None, "_list_reason": reason}


def _snapshot_reason(pr, state, head, draft):
    if state in ("closed", "CLOSED"):
        return "closed"
    if state == "MERGED":
        return "merged"
    if state not in ("OPEN", "open") or not head or type(draft) is not bool:
        return "missing-detail"
    if head != pr.get("head_ref_oid"):
        return "head-drift"
    if draft != pr["draft"]:
        return "draft-drift"
    return None


def github_prs(cfg: pl.Config, *, incomplete=None) -> list[dict]:
    if incomplete is None:
        listed = pl.list_open(cfg)
        details = pl.add_details(cfg, listed, keep_drafts=True)
    else:
        unique = {}
        try:
            inventory = pl.list_open(cfg, incomplete=incomplete)
        except _READ_ERRORS as exc:
            incomplete.append(f"GitHub open inventory unreadable ({type(exc).__name__})")
            return []
        for p in inventory:
            key = p["repo"], p["number"]
            if key in unique and unique[key] != p:
                p = _unjudged(p, "inventory-drift", incomplete)
            unique[key] = p
        listed = list(unique.values())
        observed = {}
        try:
            details = pl.add_details(cfg, [p for p in listed if "_list_reason" not in p],
                                     keep_drafts=True, observed=observed)
        except _READ_ERRORS as exc:
            incomplete.append(f"GitHub details: {type(exc).__name__}")
            details = []
    detailed = {(p["repo"], p["number"]): p for p in details}
    if incomplete is not None:
        for p in listed:
            key = p["repo"], p["number"]
            if key not in observed:
                continue
            node = observed[key] or {}
            reason = _snapshot_reason(p, node.get("state"), node.get("headRefOid"), node.get("isDraft"))
            if not reason and node.get("updatedAt") != p.get("updated_at"):
                reason = "update-drift"
            if not reason and (key not in detailed or not detailed[key].get("head")):
                reason = "missing-detail"
            if not reason and detailed[key]["head"] != p["head_ref_oid"]:
                reason = "head-drift"
            if reason:
                detailed[key] = _unjudged(p, reason, incomplete)
    judged = [p for p in detailed.values() if "_list_reason" not in p]
    for start in range(0, len(judged), pl.MAX_BATCH):
        batch = judged[start:start + pl.MAX_BATCH]
        parts = []
        for i, p in enumerate(batch):
            owner, name = pl._split(p["repo"])
            parts.append(f"p{i}: repository(owner: {owner}, name: {name}) "
                         f"{{ pullRequest(number: {int(p['number'])}) {{ {_EXTRA} }} }}")
        try:
            data = pl._graphql(cfg, "query { " + " ".join(parts) + " }")
        except _READ_ERRORS as exc:
            if incomplete is None:
                raise
            incomplete.append(f"GitHub snapshot: {type(exc).__name__}")
            for p in judged[start:]:
                p.update(_unjudged(p, "missing-detail", incomplete))
            break
        for i, p in enumerate(batch):
            node = (data.get(f"p{i}") or {}).get("pullRequest") or {}
            commits = (node.get("commits") or {}).get("nodes") or []
            commit = commits[0]["commit"] if commits else {}
            if incomplete is not None:
                reason = _snapshot_reason(p, node.get("state"), commit.get("oid"), node.get("isDraft"))
                if not reason and node.get("updatedAt") != p.get("updated_at"):
                    reason = "update-drift"
                if reason:
                    p.update(_unjudged(p, reason, incomplete))
                    continue
            if commit.get("oid") != p.get("head"):
                p["head"] = None  # moved between reads: unknown
                continue
            if (node.get("state") != "OPEN" or node.get("isDraft") != p["draft"]
                    or node.get("updatedAt") != p.get("updated_at")):
                p["updated_at"] = None
            p.update(mergeable=node.get("mergeable"), merge_state=node.get("mergeStateStatus"),
                     auto_merge=node.get("autoMergeRequest") is not None,
                     last_commit_at=commit.get("committedDate"))
    out = []
    for p in listed:
        key = p["repo"], p["number"]
        if incomplete is not None and "_list_reason" in p:
            out.append(p)
            continue
        if key in detailed:
            out.append(detailed[key])
        elif incomplete is not None and not _exclusion(cfg, p):
            out.append(_unjudged(p, "missing-detail", incomplete))
        elif p["draft"] or pl.skipped(cfg, p):
            out.append({**p, "head": p.get("head_ref_oid")})
        else:
            out.append({**p, "head": None})  # detail unreadable: unknown
    return out


def _forgejo_reason(listed, observed):
    initial = observed["initial"]
    for node in (initial, observed.get("final")):
        if node is None:
            continue
        if node.get("merged") is True:
            return "merged"
        if node.get("state") == "closed":
            return "closed"
        if node.get("merged") is not False or node.get("state") != "open":
            return "missing-detail"
    pr = observed["normalized"]
    for node in (listed, observed.get("final")):
        if node is None:
            continue
        head = (node.get("head") or {}).get("sha", pr["head"])
        draft = node.get("draft", pr["draft"] if node is listed else False)
        reason = _snapshot_reason(pr, "open", head, draft)
        if reason:
            return reason
    return None


def _forgejo_list(cfg, get, incomplete):
    """Use the same bounded detail window, retaining IDs outside it and on failed reads."""
    out = []
    failed = False
    for repo in cfg.repos:
        if failed:
            break
        seen = []
        try:
            pulls = pl._forgejo_pages(cfg, f"repos/{repo}/pulls?state=open&sort=oldest",
                                      get, key="number", observed=seen)
        except _READ_ERRORS as exc:
            incomplete.append(f"{repo}: open inventory incomplete ({type(exc).__name__})")
            failed = not isinstance(exc, pl.IncompleteInventory)
            for number in dict.fromkeys(p["number"] for p in seen
                                        if type(p.get("number")) is int and p["number"] > 0):
                out.append(_unjudged(dict(forge=cfg.forge, repo=repo, number=number),
                                     "incomplete-inventory", incomplete))
            continue
        if not pulls:
            continue
        first = {p["number"]: p for p in pulls}
        conflicts = {p["number"] for p in seen if p != first[p["number"]]}
        window = {p["number"] for p in pl._open_window(cfg, repo, pulls, None)}
        for listed in pulls:
            number = listed["number"]
            stub = dict(forge=cfg.forge, repo=repo, number=number)
            if number in conflicts:
                out.append(_unjudged(stub, "inventory-drift", incomplete))
                continue
            if failed:
                out.append(_unjudged(stub, "missing-detail", incomplete))
                continue
            if number not in window:
                out.append(_unjudged(stub, "detail-limit", incomplete))
                continue
            observed = {}
            try:
                pr = pl._forgejo_pr(cfg, repo, number, get, True, observed=observed)
                reason = _forgejo_reason(listed, observed)
            except _READ_ERRORS as exc:
                failed = True
                incomplete.append(f"{repo}#{number}: {type(exc).__name__}")
                reason = "missing-detail"
            if reason:
                out.append(_unjudged(stub, reason, incomplete))
            elif pr is not None:
                out.append(pr)
            elif _exclusion(cfg, observed["normalized"]):
                out.append(observed["normalized"])
            else:
                out.append(_unjudged(stub, "incomplete-evidence", incomplete))
    if failed:
        return [p if "_list_reason" in p or _exclusion(cfg, p) else _unjudged(p, "incomplete-evidence", incomplete)
                for p in out]
    return out


def forgejo_prs(cfg: pl.Config, get=pl._forgejo_get, *, incomplete=None) -> list[dict]:
    if incomplete is None:
        prs = pl.forgejo_prs(cfg, get, keep_drafts=True)
    else:
        prs = _forgejo_list(cfg, get, incomplete)
    for i, p in enumerate(prs):
        if incomplete is not None and ("_list_reason" in p or _exclusion(cfg, p)):
            continue
        if p["draft"]:
            continue
        try:
            commit = get(cfg, f"repos/{p['repo']}/git/commits/{p['head']}")
        except _READ_ERRORS:
            if incomplete is None:
                raise
            for pending in prs[i:]:
                if "_list_reason" not in pending and not _exclusion(cfg, pending) and not pending["draft"]:
                    pending.update(_unjudged(pending, "missing-commit", incomplete))
            break
        p["last_commit_at"] = ((commit.get("commit") or {}).get("committer") or {}).get("date") \
            if isinstance(commit, dict) else None
    return prs


def read_all(configs: list[pl.Config], *, incomplete=None) -> list[tuple[pl.Config, dict]]:
    prs = []
    for cfg in configs:
        if incomplete is None:
            batch = cfg.provider.census(cfg, github_prs, forgejo_prs)
        else:
            batch = cfg.provider.census(cfg, lambda c: github_prs(c, incomplete=incomplete),
                                        lambda c: forgejo_prs(c, pl._forgejo_get, incomplete=incomplete))
            prs.extend((cfg, p) for p in batch if "_list_reason" in p)
            batch = [p for p in batch if "_list_reason" not in p]
        batch = pl.add_review_modes(cfg, batch)
        batch = cfg.provider.merge_proofs(cfg, batch, pl.add_merge_proofs)
        prs.extend((cfg, p) for p in batch)
    return prs


# ---------------------------------------------------------------- run

@contextlib.contextmanager
def _locked_ledger(path: Path):
    try:
        stream = path.open("r+", encoding="utf-8")
    except OSError as exc:
        raise Unreadable("ledger unreadable") from exc
    with stream:
        fcntl.flock(stream, fcntl.LOCK_EX)
        try:
            stream.seek(0)
            yield stream
        finally:
            fcntl.flock(stream, fcntl.LOCK_UN)


def confirm_arms(settings: Settings, rows: list[dict], observed: dict, verdicts: dict, reread) -> None:
    """Refuse each admitted arm that a last read does not prove open and unheld.

    A refused arm is not written, so a later tick can still offer it."""
    pulls: dict = {}
    for row in rows:
        if row["job"] == "arm" and verdicts.get(event_id(row)) == "admit":
            cfg, pr = observed[repo_key(row), row["pr"]]
            pulls.setdefault(cfg.forge, (cfg, []))[1].append((row, pr))
    for cfg, group in pulls.values():
        facts = reread(cfg, [pr for _, pr in group])
        for row, pr in group:
            fresh = facts.get((pr["repo"], pr["number"]))
            if not pl.landing_open(cfg, pr, fresh) or holder(cfg, settings, {**pr, **fresh}, row["item"]):
                verdicts[event_id(row)] = "recheck-refused"
                print(f"pr-state-backstop: {identity(row)}#{row['pr']}: held, changed or unreadable just "
                      "before the arm; not sent", file=sys.stderr)


def run(settings: Settings, judged: list[tuple[pl.Config, dict]], args, now: dt.datetime, out=None,
        clock=None, reread=None) -> int:
    """`clock` gives the time the job snapshot is used: reading PRs or waiting for
    the ledger can outlast it. It defaults to `now`. `reread` reads a PR again
    just before an arm is written; only an offline fixture leaves it out."""
    out = out or sys.stdout
    clock = clock or (lambda: now)
    listing = args.backlog and settings.hold_end == "list"
    rows = []
    observed = {}
    for cfg, pr in judged:
        key = repo_key(pr), pr["number"]
        if key in observed:
            if observed[key][1] != pr:
                raise Unreadable("conflicting observations for one pull request")
            continue
        observed[key] = cfg, pr
        rows.append(classify(cfg, settings, pr, now, listing=listing))
    mode = "backlog" if args.backlog else "tick"
    if listing and args.execute:
        raise Unreadable("hold_end list is read-only")
    dispatching = not args.backlog or args.execute
    if dispatching and not settings.enabled:
        print(f"pr-state-backstop: disabled; no {mode} dispatch", file=sys.stderr)
        if args.backlog:
            return 2
        if args.emitter:
            print("[]", file=out)
        return 0
    live = None
    ledger = []
    verdicts: dict = {}
    if dispatching or (args.jobs and args.ledger):
        if not args.jobs or not args.ledger:
            raise Unreadable("--jobs and --ledger are required to dispatch")
        if args.backlog and args.execute:
            with _locked_ledger(Path(args.ledger)) as stream:
                live = read_jobs(Path(args.jobs), clock())
                verdicts = admit(settings, rows, (live.prs, live.items), read_ledger(stream), now, one_shot=True)
                if reread:
                    confirm_arms(settings, rows, observed, verdicts, reread)
                live.require_current(clock())
                stream.seek(0, 2)
                for row in rows:
                    if row["action"] != "none" and verdicts.get(event_id(row)) == "admit":
                        stream.write(json.dumps(action_of(settings, row, now, mode), sort_keys=True) + "\n")
                stream.flush()
        else:
            path = Path(args.ledger)
            try:
                text = path.read_text(encoding="utf-8")
            except OSError as exc:
                raise Unreadable("ledger unreadable") from exc
            live = read_jobs(Path(args.jobs), clock())
            ledger = read_ledger(io.StringIO(text))
            verdicts = admit(settings, rows, (live.prs, live.items), ledger, now,
                             one_shot=bool(args.backlog))
            if reread and dispatching:
                confirm_arms(settings, rows, observed, verdicts, reread)
            live.require_current(clock())
    if args.backlog:
        if listing:
            if args.jobs and not live:
                live = read_jobs(Path(args.jobs), clock())
            if args.ledger and not args.jobs:
                with Path(args.ledger).open() as stream:
                    ledger = read_ledger(stream)
            today = now.astimezone(dt.UTC).date()
            repairs = Counter(repo_key(r) for r in ledger if r.get("action") in ("fix", "rebase")
                              and pl.timestamp(r["observed_at"]).astimezone(dt.UTC).date() == today)
            started = time.monotonic()
        print("\t".join(CENSUS + (pr_holds.COLUMNS + ("reason",) if listing else ())), file=out)
        for row in sorted(rows, key=lambda r: (r["forge"], r["repo"], r["pr"])):
            if row["action"] == "none":
                dispatch = "none"
            elif not args.execute:
                dispatch = f"dry-run:{verdicts[event_id(row)]}" if verdicts else "dry-run"
            else:
                dispatch = {"admit": "queued"}.get(verdicts[event_id(row)], verdicts[event_id(row)])
            repo = identity(row)
            extra = []
            if listing:
                cfg, pr = observed[repo_key(row), row["pr"]]
                deadline = started + cfg.merge_budget_s
                for bound in (cfg.read_deadline, cfg.tick_deadline):
                    if bound is not None:
                        deadline = min(deadline, bound)
                cfg = replace(cfg, read_deadline=deadline, timeout_s=min(20, cfg.timeout_s))
                if live and clock() >= live.expires_at:
                    live = None
                if "_list_reason" in pr or row["reason"] in ("bot", "skip-author", "untrusted", "skip-branch"):
                    extra = ["-"] * len(pr_holds.COLUMNS)
                else:
                    extra = pr_holds.project(cfg, settings, pr, row, now, reread is not None, live, repairs, clock)
                extra.append(row["reason"])
            print("\t".join([repo, str(row["pr"]), row["class"], row["action"], row["item"] or "-",
                             row["held_by"] or "-", dispatch, *extra]), file=out)
        counts: dict[str, int] = {}
        for row in rows:
            counts[row["class"]] = counts.get(row["class"], 0) + 1
        print("pr-state-backstop: " + " ".join(f"{k}={v}" for k, v in sorted(counts.items())), file=sys.stderr)
        return 0
    actions = [action_of(settings, row, now, mode) for row in rows
               if row["action"] != "none" and verdicts.get(event_id(row)) == "admit"]
    if args.emitter:
        records = [{"item": f"{a['forge']}:{a['repo']}#{a['pr']}@{a.get('day', a['head'])}:{a['class']}",
                    "verdict": "READY",
                    "event_id": a["event_id"], "work_kind": a["job"] or "hold-notice", "evidence": a["reason"],
                    "action": a}
                   for a in actions]
        print(json.dumps(records, sort_keys=True), file=out)
    else:
        for action in actions:
            print(json.dumps(action, sort_keys=True), file=out)
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="chaski-pr-state-backstop", description=__doc__.splitlines()[0])
    add_version_argument(ap, "chaski-pr-state-backstop")
    ap.add_argument("--settings", required=True, help="backstop settings YAML (enabled, caps, holds)")
    ap.add_argument("--config", action="append", required=True,
                    help="a chaski-pr-lifecycle config; repeat for GitHub and Forgejo")
    ap.add_argument("--fixture", help="JSON list of normalized PRs (with forge); no network")
    ap.add_argument("--jobs", help=f"{JOBS_SCHEMA} snapshot of every live and queued job")
    ap.add_argument("--ledger", help="the JSONL the drain reads; dedupe and hourly cap")
    ap.add_argument("--emitter", action="store_true", help="tick mode: print emitter records")
    ap.add_argument("--backlog", action="store_true", help="one-shot TSV census of all open PRs")
    ap.add_argument("--execute", action="store_true", help="with --backlog: append admitted actions")
    args = ap.parse_args(argv)
    if args.execute and not args.backlog:
        ap.error("--execute applies only to --backlog")
    now = dt.datetime.now(dt.UTC)
    try:
        settings = load_settings(args.settings)
        configs = [pl.load_config(c) for c in args.config]
        if len({c.forge for c in configs}) != len(configs):
            raise pl.ConfigError("one config per forge")
        configured = {repository_key(repo, c.forge) for c in configs for repo in c.repos}
        if set(settings.stale_hours) - configured:
            raise pl.ConfigError("stale_hours names an unconfigured repository")
        incomplete = [] if args.backlog and settings.hold_end == "list" else None
        if incomplete is not None and args.execute:
            raise Unreadable("hold_end list is read-only")
        if args.fixture:
            by_forge = {c.forge: c for c in configs}
            judged = []
            for pr in json.loads(Path(args.fixture).read_text()):
                judged.append((by_forge[pr.get("forge", "github")], pr))
        else:
            if args.backlog and settings.hold_end == "list":
                start = time.monotonic()
                configs = [replace(c, tick_deadline=start + c.tick_budget_s) if c.tick_budget_s else c
                           for c in configs]
            judged = read_all(configs, incomplete=incomplete)
        status = run(settings, judged, args, now, clock=lambda: dt.datetime.now(dt.UTC),
                     reread=None if args.fixture else pl.reread)
        if incomplete:
            print("pr-state-backstop: incomplete census: " + "; ".join(incomplete)[:500], file=sys.stderr)
            return 1
        return status
    except (pl.ConfigError, RuntimeError, OSError, ValueError, KeyError, TypeError,
            subprocess.SubprocessError, yaml.YAMLError) as exc:
        print(f"pr-state-backstop: {type(exc).__name__}: {exc}"[:500], file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
