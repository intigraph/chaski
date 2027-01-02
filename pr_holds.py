"""Read-only projections for the pull request backlog."""
from __future__ import annotations

import datetime as dt
import json
import re
import subprocess
import time
from dataclasses import dataclass, replace

import pr_lifecycle as pl
from forge_providers import repository_key

COLUMNS = ("hold_owner", "hold_kind", "hold_until", "hold_state", "would", "would_reason")
PROTECTED = {"security", "permissions", "credentials", "decision"}
KINDS = PROTECTED | {"order", "window", "review", "workflow"}
DAY = dt.timedelta(days=1)


@dataclass
class Hold:
    owner: str = "-"
    kind: str = "-"
    until: str = "-"
    state: str = "-"
    ended: bool = False


def unique(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate field")
    return obj


def parse(cfg, line, private):
    if not line.startswith("hold-v1 "):
        raise ValueError
    doc = json.loads(line.removeprefix("hold-v1 "), object_pairs_hook=unique)
    if not isinstance(doc, dict) or set(doc) != {"owner", "kind", "reason", "until"}:
        raise ValueError
    owner, kind, reason, until = (doc[k] for k in ("owner", "kind", "reason", "until"))
    if owner not in {"author", "lead", "administrator"} or kind not in KINDS:
        raise ValueError
    names = cfg.trusted_logins | cfg.verdict_logins | set(cfg.lane_leads.values())
    if (not isinstance(reason, str) or not reason.strip() or len(reason) > 200 or not reason.isprintable()
            or cfg.item_re.search(reason.lower()) or re.search(r"@|://|\w\.\w|[.!?]\s+\S", reason)
            or any(re.search(rf"(?<![\w-]){re.escape(n)}(?![\w-])", reason, re.I) for n in names)):
        raise ValueError
    if not isinstance(until, dict) or len(until) != 1:
        raise ValueError
    key, value = next(iter(until.items()))
    if key == "decision" and kind == "decision" and value is True:
        return Hold(owner, kind, "decision", "running"), key, value
    if not isinstance(value, str):
        raise ValueError
    if key == "pr":
        if (not re.fullmatch(rf"{pl.REPO_RE.pattern}#[1-9][0-9]*", value)
                or any(part in (".", "..") for part in value.split("#")[0].split("/"))):
            raise ValueError
    elif key == "item" and private and cfg.item_re.fullmatch(value):
        pass
    elif key != "time" or not re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d(:\d\d)?Z", value):
        raise ValueError
    return Hold(owner, kind, value, "running"), key, value


def label_time(cfg, pr):
    root = f"repos/{pr['repo']}/issues/{pr['number']}"
    return cfg.provider.hold_label_time(cfg, root, pl._merge_get, pl._forgejo_pages, pl.timestamp)


def target_closed(cfg, key, value):
    if key == "item":
        if not cfg.graph or not cfg.quipu_url:
            raise ValueError
        status = pl._single_issue(pl.tracker(cfg, "show", value), value)["status"]
        if status not in ("open", "in_progress", "in_review", "blocked", "deferred", "closed"):
            raise ValueError
        return status == "closed"
    repo, number = value.split("#")
    target = pl._merge_get(cfg, f"repos/{repo}/pulls/{number}")
    if (target["number"] != int(number) or target["base"]["repo"]["full_name"].lower() != repo.lower()
            or type(target["merged"]) is not bool):
        raise ValueError
    return target["merged"]


def describe(cfg, settings, pr, now, online):
    if not pr.get("comments_complete"):
        raise ValueError
    since = label_time(cfg, pr) if online else pl.timestamp(pr["hold_since"])
    if since > now:
        raise ValueError
    candidates = []
    for c in pr["comments"]:
        line = c.get("hold_line", c["body"].partition("\n")[0].rstrip("\r"))
        if not re.match(r"^hold-v1\b", line) or not pl.trusted(cfg, c["author"], c.get("association")):
            continue
        at = pl.timestamp(c["at"])
        if at > now:
            raise ValueError
        if at >= since:
            candidates.append((at, line))
    if not candidates:
        if not settings.hold_start or since <= settings.hold_start:
            return Hold(state="no-comment", until="legacy")
        end = since + dt.timedelta(hours=12)
        return Hold(state="no-comment", until=end.astimezone(dt.UTC).isoformat(), ended=now >= end)
    at, line = max(candidates)
    if sum(t == at for t, _ in candidates) != 1:
        raise ValueError
    private = repository_key(pr["repo"], cfg.forge) in settings.private_repos
    hold, key, value = parse(cfg, line, private)
    if key == "time":
        end = pl.timestamp(value)
        if not at <= end <= at + DAY:
            raise ValueError
        hold.ended = now >= end
    elif key != "decision":
        hold.ended = now >= at + DAY
        if not hold.ended:
            closed = target_closed(cfg, key, value) if online else pr.get("hold_target_closed")
            if type(closed) is not bool:
                raise ValueError
            hold.ended = closed
    if hold.ended:
        hold.state = "overdue"
    return hold


def confirm(cfg, pr):
    """Fence supplemental reads against a moving PR or a label reset."""
    current = pl._merge_get(cfg, f"repos/{pr['repo']}/pulls/{pr['number']}")
    if (current["number"] != pr["number"] or current["head"]["sha"] != pr["head"]
            or current["state"] != "open" or current["draft"] is not pr["draft"]
            or pl.timestamp(current["updated_at"]) != pl.timestamp(pr["updated_at"])
            or sorted(pl._rest_labels(current)) != sorted(pr["labels"])):
        raise ValueError
    return current


def workflow(cfg, pr, online):
    if not online:
        return pr.get("workflow_change")
    return cfg.provider.hold_workflow(cfg, pr, workflow_files)


def workflow_files(cfg, pr):
    root = f"repos/{pr['repo']}/pulls/{pr['number']}"
    files = pl._forgejo_get(cfg, root + "/files?limit=50&page=1")
    current = confirm(cfg, pr)
    if (not isinstance(files, list) or not files
            or len(files) != current["changed_files"]):
        return None
    for file in files:
        for path in (file["filename"], file.get("previous_filename") or file["filename"]):
            if not path or path.startswith((".github/", ".forgejo/workflows/", ".gitea/workflows/")):
                return True
        if file.get("status") == "renamed" and not file.get("previous_filename"):
            return None
    return False


def project(cfg, settings, pr, row, now, online, live, repairs, clock):
    """Return TSV cells only. No recommendation is ever an admission."""
    hold = Hold()
    repo = repository_key(pr["repo"], cfg.forge)
    labels = set(pr.get("labels") or ())
    held = "hold" in labels or row["held_by"] is not None

    def result(would, why):
        return [hold.owner, hold.kind, hold.until, hold.state, would, why]

    def unknown(why):
        hold.state = "unknown"
        return result("notify", why)

    try:
        if pr.get("labels_complete") is not True:
            return unknown("labels unreadable")
        other = labels & (settings.held_labels | cfg.hold_labels | {"desk"}) - {"hold"}
        if (f"{repo}#{row['pr']}" in settings.held_prs or row["item"] in settings.held_items
                or labels.intersection(settings.label_owners)):
            return unknown("operator hold")
        if other:
            return unknown("label " + sorted(other)[0])
        if "hold" in labels:
            hold = describe(cfg, settings, pr, now, online)
        if repo in settings.freeze:
            return result("notify", "repository freeze")
        if hold.kind in PROTECTED:
            return result("notify", hold.kind)
        if (pl.skipped(cfg, {**pr, "draft": False})
                or not pl.SHA_RE.fullmatch(pr.get("head") or "") or pr.get("head_ref_oid") != pr["head"]
                or pr.get("merged", False) is not False or pr.get("state", "open") not in ("open", "OPEN")
                or not pr.get("updated_at") or not pr.get("checks_complete")):
            return unknown("incomplete pull request")
        verdicts = pl.head_verdicts(replace(cfg, carry_verdicts_over_base_merges=False), pr)
        if verdicts is None:
            return unknown("incomplete verdicts")
        approved = bool(verdicts and verdicts[-1] == "approve")
        draft = pr.get("draft")
        if type(draft) is not bool or (draft and hold.state not in ("running", "overdue")):
            return result("notify", "draft without a valid hold comment")
        checks = pr["checks"]
        required = [c for c in checks if c.get("required")] or checks
        pool = []
        for check in required:
            if "hold" in labels:
                job = cfg.provider.check_job(check["name"], settings.hold_gates)
                if job is None:
                    return unknown("hold check name ambiguous")
                if job in settings.hold_gates:
                    continue
            pool.append(check)
        state = pl.check_state({**pr, "checks": pool})
        conflict = pr.get("mergeable") in (False, "CONFLICTING") or pr.get("merge_state") == "DIRTY"
        if not conflict and pr.get("mergeable") not in (True, "MERGEABLE"):
            return unknown("mergeability unknown")
        if not approved and (state == "red" or conflict):
            if hold.kind == "workflow" or workflow(cfg, pr, online) is not False:
                return result("notify", "workflow approval required or files unknown")
        if conflict or state == "red":
            if live is None:
                return unknown("jobs unknown")
            if (repo, row["pr"]) in live.prs or row["item"] in live.items:
                return result("nothing", "job in progress")
            if repairs[repo] >= 3:
                return result("nothing", "daily repair cap")
            if online:
                current = confirm(cfg, pr)
                if conflict and current.get("mergeable") is not False:
                    return unknown("mergeability unknown")
            if not live.observed_at <= clock() < live.expires_at:
                return unknown("jobs unknown")
            repairs[repo] += 1
            return result("repair", "conflict" if conflict else "required check failed")
        if not held:
            return result("nothing", "no hold")
        if hold.state == "no-comment" and not hold.ended:
            return result("notify", "legacy hold" if hold.until == "legacy" else "missing comment")
        if state == "unknown":
            return unknown("checks unknown")
        if not hold.ended:
            return result("nothing", "hold running")
        if not approved:
            if hold.kind == "workflow" or pr.get("workflow_change") is True:
                return result("notify", "workflow approval required")
            return result("notify", "head approval missing")
        if state != "green" or pr.get("merge_state") == "BEHIND":
            return result("notify", "checks pending or behind")
        if online:
            current = confirm(cfg, pr)
            merge_state = cfg.provider.hold_merge_state(current)
            if current.get("mergeable") is False or merge_state == "dirty":
                return result("notify", "conflict")
            if current.get("mergeable") is not True:
                return unknown("mergeability unknown")
            if merge_state == "behind":
                return result("notify", "checks pending or behind")
        return result("lift", "end reached and approved" + (", also mark ready" if draft else ""))
    except pl.ReadDeadline:
        return unknown("read budget exhausted")
    except (ValueError, TypeError, KeyError, AttributeError, RuntimeError, OSError,
            subprocess.SubprocessError, OverflowError, RecursionError):
        if online and cfg.read_deadline is not None and time.monotonic() >= cfg.read_deadline:
            return unknown("read budget exhausted")
        return unknown("repository freeze" if repo in settings.freeze else "hold evidence unreadable")
