"""Code-change transition routes: a PR's signed Shuttle state picks its next job.

st keeps ONE Shuttle run of `st-code-change-v1` per (repo, PR), named from the
PR itself (shantytown code_change.run_id). Jobs sign only what they witnessed:
the task job's publication signs `open-pr`, the review job signs `ci-passed`,
`classify-risk`, `require-review`/`no-review`, `review` and its verdict step,
and a landing signs `enqueue`/`merge`. This module reads where each run is and
recruits the job its last signed transition calls for:

    ci-green (after ci-passed)  review mode none     -> landing (enqueue)
                                review mode non-author -> review, or landing
                                                        once approved on the head
    ci-green (after modify)     verdict REQUEST CHANGES on the head -> fix task;
                                a new, green, unreviewed head -> review again
    risk-classified, review-required, reviewed, no-review
                                a review job holds the run: nothing
    enqueued (after approve or enqueue)
                                landing at the head (the same event id as
                                before, so a replay is one event)
    rejected                    terminal: nothing is spawned (WAIT, visible)
    merged                      deploy/verify belong to the driver: WAIT

A landing is `auto-merge`/`review-satisfied` on GitHub and `merge`/`ci-green`
on Forgejo (the deterministic pr-risk lane), the only pairs st's PR-event
drain admits for a landing. The drain is the real `st agent spawn --ephemeral`
spawner; nothing here spawns by hand.

Dedup: every action keeps the pr-lifecycle contract
`event_id = sha256(repo|pr|head|job)`, so a transition route and the
state-based judgement for the same head and job are ONE event. Lane: at most
one new landing per repository per run, the lowest PR number first; the others
WAIT for a later run, so landings in a repository stay serialized.

Unknown never emits. An unreadable `shuttle status` falls back to the
state-based judgement for every PR (the behaviour before this module); a run
whose st ledger does not agree with Shuttle has an UNKNOWN last step, and a
ci-green run with an unknown last step recruits nothing. Fix work found by
the state-based judgement (red CI, a standing REQUEST CHANGES, churn) always
wins over a transition route.
"""
from __future__ import annotations

import json
import os
import re
import stat
import subprocess
from dataclasses import dataclass
from pathlib import Path

DEFINITION = "st-code-change-v1"
STATES = ("authored", "pr-open", "ci-green", "risk-classified", "review-required", "no-review",
          "reviewed", "enqueued", "merged", "deployed", "verified", "rejected")
# Steps that end in each state (st-code-change-v1). A ledger whose last step
# cannot reach the state Shuttle reports is not believed.
ENTERED_BY = {"pr-open": ("open-pr",), "ci-green": ("ci-passed", "modify"),
              "risk-classified": ("classify-risk",), "review-required": ("require-review",),
              "no-review": ("no-review",), "reviewed": ("review",), "enqueued": ("approve", "enqueue"),
              "merged": ("merge",), "deployed": ("deploy",), "verified": ("verify",),
              "rejected": ("reject",)}
# A review job is between its own steps: it owns the run until it reports.
IN_FLIGHT = frozenset({"risk-classified", "review-required", "reviewed", "no-review"})
# Fallback: no transition route, the state-based judgement decides.
UNROUTED = frozenset({"authored", "pr-open"})
REPAIRS = frozenset({"task", "lead"})
_RUN = re.compile(r"code-change-[A-Za-z0-9][A-Za-z0-9._-]*--[A-Za-z0-9][A-Za-z0-9._-]*-pr[1-9][0-9]{0,9}")
LEDGER_LIMIT = 1024 * 1024


class StatusUnknown(RuntimeError):
    """`shuttle status` could not be read completely."""


@dataclass(frozen=True)
class Settings:
    shuttle: tuple[str, ...] = ("shuttle",)
    ledger_dir: str | None = None
    timeout_s: int = 20


@dataclass(frozen=True)
class Run:
    run: str
    state: str
    last_step: str | None = None


def run_id(repo: str, pr: int, forge: str = "github") -> str:
    """The run st names for this PR (shantytown code_change.run_id)."""
    owner, _, name = repo.partition("/")
    prefix = "code-change" if forge in (None, "github") else f"code-change-{forge}"
    return f"{prefix}-{owner}--{name}-pr{pr}"


def pr_of(run: str, repo: str, forge: str = "github") -> int | None:
    """The PR number when `run` is this repo's run on this forge, else None.
    Matched against the configured repo, never reverse-parsed: a hyphenated
    owner and a forge prefix would otherwise read alike."""
    prefix = run_id(repo, 1, forge)[:-1]
    if not run.startswith(prefix):
        return None
    number = run[len(prefix):]
    return int(number) if re.fullmatch(r"[1-9][0-9]{0,9}", number) else None


def parse_settings(conf) -> Settings | None:
    """The `code_change:` config block. Absent means off; any malformed field
    is a ValueError for the caller's ConfigError."""
    if conf is None:
        return None
    if not isinstance(conf, dict) or set(conf) - {"enabled", "shuttle", "ledger_dir", "timeout_s"}:
        raise ValueError("code_change must be a mapping of enabled, shuttle, ledger_dir, timeout_s")
    enabled = conf.get("enabled", False)
    if type(enabled) is not bool:
        raise ValueError("code_change.enabled must be true or false")
    if not enabled:
        return None
    shuttle = conf.get("shuttle", ["shuttle"])
    shuttle = [shuttle] if isinstance(shuttle, str) else shuttle
    if not isinstance(shuttle, list) or not shuttle or not all(isinstance(s, str) and s for s in shuttle):
        raise ValueError("code_change.shuttle must be a command (string or argv list)")
    ledger = conf.get("ledger_dir")
    if ledger is not None and (not isinstance(ledger, str) or not Path(ledger).is_absolute()):
        raise ValueError("code_change.ledger_dir must be an absolute path")
    timeout = conf.get("timeout_s", 20)
    if type(timeout) is not int or not 1 <= timeout <= 120:
        raise ValueError("code_change.timeout_s must be an integer 1..120")
    return Settings(shuttle=tuple(shuttle), ledger_dir=ledger, timeout_s=timeout)


def parse_status(text: str) -> dict[str, str]:
    """run -> state for every `st-code-change-v1` row of `shuttle status`.

    Rows are `run<TAB>definition<TAB>state<TAB>open|terminal`. A code-change
    row that does not have that shape, or names a state the definition lacks,
    makes the whole read UNKNOWN: a half-parsed listing is not a listing."""
    runs = {}
    for line in text.splitlines():
        if not line.strip():
            continue
        fields = line.split("\t")
        if len(fields) < 3 or fields[1] != DEFINITION:
            continue
        run, _, state = fields[:3]
        if state not in STATES or not _RUN.fullmatch(run):
            raise StatusUnknown(f"unreadable code-change status row for {run[:80]!r}")
        if runs.get(run, state) != state:
            raise StatusUnknown(f"two states for {run}")
        runs[run] = state
    return runs


def read_status(settings: Settings, run=subprocess.run) -> dict[str, str]:
    try:
        p = run([*settings.shuttle, "status"], capture_output=True, text=True, timeout=settings.timeout_s)
    except (OSError, subprocess.SubprocessError) as exc:
        raise StatusUnknown(f"shuttle status unavailable: {type(exc).__name__}") from None
    if p.returncode != 0:
        raise StatusUnknown(f"shuttle status exited {p.returncode}")
    return parse_status(p.stdout or "")


def _ledger_entry(directory: str, run: str) -> dict | None:
    """st's per-PR ledger row for `run`, or None when absent or unsafe."""
    try:
        fd = os.open(Path(directory) / f"{run}.json", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except OSError:
        return None
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_size > LEDGER_LIMIT:
            return None
        data = stream.read(LEDGER_LIMIT + 1)
    try:
        entry = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, ValueError, RecursionError):
        return None
    return entry if isinstance(entry, dict) else None


def last_step(directory: str | None, run: str, state: str) -> str | None:
    """The step st last signed on `run`, only when its ledger agrees with
    Shuttle's state; otherwise None (UNKNOWN). Shuttle owns the truth."""
    if not directory:
        return None
    entry = _ledger_entry(directory, run)
    if not entry or entry.get("run") != run or entry.get("state") != state:
        return None
    steps = entry.get("steps")
    if not isinstance(steps, list) or not steps or not isinstance(steps[-1], dict):
        return None
    row = steps[-1]
    step = row.get("step")
    if row.get("to") != state or step not in ENTERED_BY.get(state, ()):
        return None
    return step


def runs_for(settings: Settings, statuses: dict[str, str]) -> dict[str, Run]:
    return {run: Run(run, state, last_step(settings.ledger_dir, run, state)) for run, state in statuses.items()}


# ---------------------------------------------------------------- routing

def landing(lc, cfg, pr: dict, verdicts: list[str]) -> list[tuple[str, str]]:
    """The provider's landing for a head the run says may land."""
    return cfg.provider.landing(cfg, pr, verdicts, lc.check_state(pr), [("auto-merge", "review-satisfied")],
                                lc.forgejo_landing)


def _review_exempt(cfg, pr: dict) -> bool:
    """Review mode none, and on GitHub a proof the head changes no workflow."""
    return pr.get("review_mode") == "none" and (
        not cfg.provider.requires_workflow_proof or pr.get("workflow_change") is False)


def route(lc, cfg, pr: dict, run: Run | None, judged: list[tuple[str, str]]) -> list[tuple[str, str]] | None:
    """[(job, reason)] for the PR's signed transition; None = no transition
    route, use `judged` (the state-based judgement) unchanged.

    `lc` is the pr_lifecycle module (its readers of checks and verdicts)."""
    if run is None or run.state in UNROUTED:
        return None
    repairs = [j for j in judged if j[0] in REPAIRS]
    if repairs:
        return repairs              # red CI, a standing veto or churn: repair first
    state = run.state
    if state in IN_FLIGHT or state == "rejected" or state in ("merged", "deployed", "verified"):
        return []
    head = pr.get("head")
    if (not isinstance(head, str) or not lc.SHA_RE.fullmatch(head) or lc.skipped(cfg, pr) or lc.queued(pr)
            or pr.get("head_ref_oid", head) != head or lc.held(cfg, pr)):
        return []
    verdicts = lc.head_verdicts(cfg, pr)
    if verdicts is None:
        return []                   # hidden history may hold a veto
    if state == "enqueued":
        return landing(lc, cfg, pr, verdicts)
    # ci-green: which step brought the run here decides.
    if run.last_step == "modify":
        if not verdicts and lc.check_state(pr) == "green":
            return [("review", "new-head-unreviewed")]   # the fix is pushed: review it
        return []
    if run.last_step != "ci-passed":
        return []                   # UNKNOWN last step
    if _review_exempt(cfg, pr):
        return landing(lc, cfg, pr, verdicts)
    if pr.get("review_mode") not in ("non-author", "none"):
        return []                   # policy UNKNOWN: no classification, no job
    if verdicts and verdicts[-1] == "approve":
        return landing(lc, cfg, pr, verdicts)
    if not verdicts:
        return [("review", "new-head-unreviewed")]
    return []


def serialize(cfg, routed: list[tuple[dict, list[tuple[str, str]]]]) -> tuple[set[tuple[str, int]], list[dict]]:
    """One landing per repository per run, lowest PR first. Returns the PRs
    whose landing waits and one WAIT record for each."""
    held, rows, taken = set(), [], set()
    for pr, actions in sorted(routed, key=lambda x: (x[0]["repo"], x[0]["number"])):
        if not any(job in ("auto-merge", "merge") for job, _ in actions):
            continue
        if pr["repo"] in taken:
            held.add((pr["repo"], pr["number"]))
            identity = cfg.provider.identity(pr["repo"])
            rows.append({"item": f"{identity}#{pr['number']}:landing", "verdict": "WAIT",
                         "work_kind": "landing", "evidence": "lane-busy"})
            continue
        taken.add(pr["repo"])
    return held, rows


def run_rows(cfg, runs: dict[str, Run], open_prs: set[tuple[str, int]]) -> list[dict]:
    """Visible WAIT records for runs that recruit nothing: rejected PRs and
    merged ones whose deploy/verify step belongs to the driver."""
    rows = []
    for run in sorted(runs.values(), key=lambda r: r.run):
        found = [(repo, n) for repo in cfg.repos
                 if (n := pr_of(run.run, repo, cfg.provider.name)) is not None]
        if len(found) != 1:
            continue
        repo, number = found[0]
        identity = cfg.provider.identity(repo)
        if run.state == "merged":
            rows.append({"item": f"{identity}#{number}:code-change", "verdict": "WAIT",
                         "work_kind": "deploy-verify", "evidence": "merged-awaiting-driver"})
        elif run.state == "rejected" and (repo, number) in open_prs:
            rows.append({"item": f"{identity}#{number}:code-change", "verdict": "WAIT",
                         "work_kind": "code-change", "evidence": "rejected"})
    return rows
