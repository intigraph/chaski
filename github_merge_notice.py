"""GitHub merge activity adapter and text-only PiPup command sink."""
from __future__ import annotations

import argparse
import hashlib
import http.client
import json
import re
import socket
import sqlite3
import sys
import time
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, time as clock, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import yaml

import github_routes as gr
from chaski_version import add_version_argument
from github_notify import EX_TEMPFAIL, ActivityAdapter, Ambiguous, first_line

SCHEMA = "chaski.github.merge-notice/v1"
PREFIX = "github-merge-notice"


def positive(value, maximum=10080):
    if type(value) is not int or not 1 <= value <= maximum:
        raise ValueError(f"expected integer in [1, {maximum}]")
    return value


def name(value):
    if not isinstance(value, str) or not value.strip():
        raise ValueError("expected non-empty string")
    return value.strip().casefold()


@dataclass(frozen=True)
class Config:
    graph: str
    repos: list[str]
    ledger: Path
    sentinel: Path
    enabled: bool
    age: int
    window: int
    zone: ZoneInfo
    start: clock
    end: clock
    device: dict
    display: dict
    first_line: list[str] | None

    def period(self, ts):
        """Local date of the last quiet-hours end, or None during quiet hours."""
        local = datetime.fromtimestamp(ts, self.zone)
        t = local.time()
        if self.start < self.end:
            quiet = self.start <= t < self.end
        else:
            quiet = t >= self.start or t < self.end
        return None if quiet else local.date() - timedelta(days=int(t < self.end))

    def stopped(self):
        if not self.enabled or name(self.device["name"]) in map(name, self.device["denylist"]):
            return True
        try:
            self.sentinel.lstat()
        except FileNotFoundError:
            return False
        return True


def load_config(path):
    doc = yaml.safe_load(Path(path).read_text())
    if doc["version"] != 1 or not gr.IRI.fullmatch(doc["graph"]):
        raise ValueError("expected version 1 and a graph IRI")
    repos = doc["repos"]
    if not isinstance(repos, list) or not repos or any(not gr.REPO.fullmatch(r) for r in repos):
        raise ValueError("expected a list of owner/name repositories")
    device = doc["device"]
    name(device["name"])
    if not isinstance(device["denylist"], list) or not all(name(n) for n in device["denylist"]):
        raise ValueError("expected a device denylist")
    if not re.fullmatch(r"[A-Za-z0-9.-]+", device["host"]):
        raise ValueError("expected a hostname or IPv4 address")
    positive(device["port"], 65535)
    device["timeout_s"] = positive(device.get("timeout_s", 5), 60)
    style = doc.get("display", {})
    display = {"duration": positive(style.get("duration", 8)), "position": style.get("position", 0),
               "title": style.get("title", "GitHub"), "titleSize": positive(style.get("titleSize", 16)),
               "messageSize": positive(style.get("messageSize", 14)), "titleColor": style.get("titleColor", "#ffffff"),
               "messageColor": style.get("messageColor", "#ffffff"),
               "backgroundColor": style.get("backgroundColor", "#cc000000")}
    if type(display["position"]) is not int or any(not isinstance(display[k], str) for k in
                                                   ("title", "titleColor", "messageColor", "backgroundColor")):
        raise ValueError("invalid display settings")
    argv = doc["first_line"]["argv"] if "first_line" in doc else None
    if argv is not None and (not isinstance(argv, list) or not argv or any(not name(a) for a in argv)):
        raise ValueError("expected first_line.argv string list")
    return Config(doc["graph"], repos, Path(doc["ledger"]).expanduser(), Path(doc["sentinel"]).expanduser(),
                  doc.get("enabled") is True, positive(doc["max_age_minutes"]) * 60,
                  positive(doc.get("window_minutes", 10)) * 60, ZoneInfo(doc["timezone"]),
                  clock.fromisoformat(doc.get("quiet_start", "22:00")),
                  clock.fromisoformat(doc.get("quiet_end", "08:00")), device, display, argv)


def event_id(item):
    return hashlib.sha256(f"{SCHEMA}\n{item}".encode()).hexdigest()


class Adapter(ActivityAdapter):
    def describe(self):
        desc = super().describe()
        desc["attributes"].extend([gr.AEGIS + "githubMerged", gr.AEGIS + "githubMergeCommitSha"])
        return desc

    def notices(self, repo, now):
        if repo not in self.cfg.repos:
            return {}
        if (repo, now) in self._cache:
            return self._cache[repo, now]
        notices = {}
        for row in self.facts.snapshot(repo, now).rows:
            if row["kind"] != "pull_request.closed" or row["merged"] is not True:
                continue
            if row["ts"] is None or not 0 <= now - row["ts"] <= self.cfg.age:
                continue
            sha = row.get("merge_sha")
            if not sha or not gr.SHA.fullmatch(sha):
                print(f"skipping {repo} #{row['num']}: missing or invalid merge_sha", file=sys.stderr)
                continue
            if row["num"] and row["num"] > 0:
                item = f"{PREFIX}:{repo}:{sha}"
                notices[item] = {"schema": SCHEMA, "item": item, "event_id": event_id(item),
                                 "number": row["num"], "ts": row["ts"]}
        self._cache[repo, now] = notices
        return notices

    def evaluate(self, items, now):
        records = []
        for item in items:
            _, repo, _ = item.split(":")
            req = self.notices(repo, now).get(item)
            if req:
                records.append({"item": item, "verdict": gr.READY, "event_id": req["event_id"],
                                "work_kind": "notify", "assignee": None, "evidence": json.dumps(req, sort_keys=True)})
        return {"version": 1, "scope": list(items), "records": records,
                "next_checks": {r["item"]: None for r in records}}


class Suppressed(RuntimeError):
    """The delivery policy no longer allows this send; nothing was requested."""


def publish(cfg, message, gate=None):
    """POST one notice. ``gate`` runs after connect, immediately before the request, and
    returns the final message or None: connect can block for up to ``timeout_s``, and policy
    must hold, and the message must be true, when the POST starts."""
    device = cfg.device
    # Direct connection only. Never follow redirects or consult proxy settings.
    with closing(http.client.HTTPConnection(device["host"], device["port"], timeout=device["timeout_s"])) as conn:
        try:
            conn.connect()
        except (ConnectionRefusedError, socket.gaierror) as exc:
            raise ConnectionError(str(exc)) from exc
        except OSError as exc:
            raise Ambiguous(str(exc)) from exc
        if gate is not None:
            message = gate()
            if message is None:
                raise Suppressed("delivery policy changed before the request")
        try:
            conn.request("POST", "/notify", json.dumps({**cfg.display, "message": message}),
                         {"Content-Type": "application/json"})
            status = conn.getresponse().status
        except (OSError, http.client.HTTPException) as exc:
            raise Ambiguous(str(exc)) from exc
        if status in {400, 401, 403, 404, 405, 409, 413, 415, 422, 429}:
            raise ConnectionError(f"HTTP {status}")
        if not 200 <= status < 300:
            raise Ambiguous(f"HTTP {status}")


def claim(db, path, ledger, repo, eid, ts):
    """Serialize the window decision and reserve folded rows before network I/O."""
    with db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT state FROM merges WHERE id=?", (eid,)).fetchone()
        if row and row[0] != "retry":
            return None
        # Lock acquisition can outlast the current delivery policy.
        cfg = load_config(path)
        if cfg.ledger != ledger or repo not in cfg.repos:
            raise ValueError("ledger or repository changed during delivery")
        now = time.time()
        period = cfg.period(now)
        stopped = cfg.stopped()
        for key, at in db.execute("SELECT id, at FROM merges WHERE state='folded'").fetchall():
            if stopped or period is None or now - at > cfg.age or cfg.period(at) != period:
                db.execute("UPDATE merges SET state='dropped' WHERE id=?", (key,))
        if stopped or period is None or not 0 <= now - ts <= cfg.age or cfg.period(ts) != period:
            state = "dropped"
        elif db.execute("SELECT 1 FROM merges WHERE state IN ('sent','ambiguous') AND attempted > ? LIMIT 1",
                        (now - cfg.window,)).fetchone():
            state = "folded"
        else:
            # A process death from here onward leaves a terminal uncertain outcome.
            state = "ambiguous"
        db.execute("INSERT OR REPLACE INTO merges(id, at, attempted, state) VALUES(?,?,?,?)", (eid, ts, now, state))
        if state == "ambiguous":
            count = db.execute("UPDATE merges SET state='included', batch=? WHERE state='folded'", (eid,)).rowcount
            return cfg, count
    return None


def target(cfg):
    """The display a notice goes to."""
    return cfg.device["name"], cfg.device["host"], cfg.device["port"]


def deliver(event, path):
    cfg = load_config(path)
    req = json.loads(event["evidence"])
    item = event["item"]
    prefix, repo, sha = item.split(":")
    eid = event_id(item)
    if (prefix != PREFIX or repo not in cfg.repos or not gr.SHA.fullmatch(sha) or req["schema"] != SCHEMA
            or req["item"] != item or event["event_id"] != eid or req["event_id"] != eid):
        raise ValueError("invalid merge evidence")
    number, ts = positive(req["number"], 2**63 - 1), float(req["ts"])
    cfg.ledger.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    with closing(sqlite3.connect(cfg.ledger, timeout=30)) as db:
        db.execute("CREATE TABLE IF NOT EXISTS merges(id TEXT PRIMARY KEY, at REAL, attempted REAL, state TEXT, "
                   "batch TEXT)")
        cfg.ledger.chmod(0o600)
        now = time.time()
        title = ""
        if (not cfg.stopped() and 0 <= now - ts <= cfg.age and cfg.period(now) is not None
                and not db.execute("SELECT 1 FROM merges WHERE id=? AND state!='retry'", (eid,)).fetchone()):
            title = first_line(cfg, {"url": f"https://github.com/{repo}/pull/{number}"}, fallback="")[:60]
        reservation = claim(db, path, cfg.ledger, repo, eid, ts)
        if reservation is None:
            return 0
        current, count = reservation
        message = f"merged: {repo} #{number} {title}".rstrip()
        if count:
            message += f" and {count} more"
        def final():
            """The last decision, under the ledger lock, after connect and before the request.

            The lock is taken FIRST, so the clock and the policy are read after any wait for
            it. On refusal the reservation and its folded merges are dropped in the same
            transaction. On success ``attempted`` becomes the request time, so the window is
            measured between requests, and the count covers only folded merges still valid."""
            with db:
                # EXCLUSIVE, not IMMEDIATE: in rollback-journal mode an IMMEDIATE transaction
                # still admits readers, and its COMMIT can then wait on them after the clock
                # was read. Holding the exclusive lock first makes the sampled time final.
                db.execute("BEGIN EXCLUSIVE")
                fresh = load_config(path)
                at = time.time()
                period = fresh.period(at)
                # The title was read under the FIRST config, so the display must still be that
                # one: compare against both the first read and the reservation.
                allowed = (fresh.ledger == current.ledger and repo in fresh.repos and not fresh.stopped()
                           and target(fresh) == target(current) == target(cfg)
                           and period is not None and fresh.period(ts) == period and 0 <= at - ts <= fresh.age
                           and not db.execute("SELECT 1 FROM merges WHERE id!=? AND state IN ('sent','ambiguous') "
                                              "AND attempted > ? LIMIT 1", (eid, at - fresh.window)).fetchone())
                if not allowed:
                    db.execute("UPDATE merges SET state='dropped' WHERE id=? OR batch=?", (eid, eid))
                    return None
                for key, merged_at in db.execute("SELECT id, at FROM merges WHERE batch=? AND state='included'",
                                                 (eid,)).fetchall():
                    if not 0 <= at - merged_at <= fresh.age or fresh.period(merged_at) != period:
                        db.execute("UPDATE merges SET state='dropped' WHERE id=?", (key,))
                more = db.execute("SELECT COUNT(*) FROM merges WHERE batch=? AND state='included'",
                                  (eid,)).fetchone()[0]
                db.execute("UPDATE merges SET attempted=? WHERE id=?", (at, eid))
            # A title read by a reader the config no longer names is not sent.
            shown = title if fresh.first_line == cfg.first_line else ""
            message = f"merged: {repo} #{number} {shown}".rstrip() + (f" and {more} more" if more else "")
            # The ledger work and COMMIT above take time after the clock was read. Recheck the
            # clock-only gates last, with no database work after them, so the only remaining gap
            # is the request call itself.
            # Switches first: stopped() can block on a filesystem lookup, so the clock is read
            # after it, as the very last step.
            stopped = fresh.stopped()
            last = time.time()
            if stopped or fresh.period(last) != period or not 0 <= last - ts <= fresh.age:
                with db:
                    db.execute("UPDATE merges SET state='dropped' WHERE id=? OR batch=?", (eid, eid))
                return None
            return message

        try:
            publish(current, message, final)
        except Suppressed as exc:
            # Nothing was requested. final() already dropped the reservation and the merges
            # folded into it: quiet hours and switches drop, they never defer.
            print(f"suppressed: {exc}", file=sys.stderr)
            return 0
        except Ambiguous as exc:
            print(f"ambiguous: {exc}", file=sys.stderr)
            return 0
        except ConnectionError as exc:
            with db:
                db.execute("UPDATE merges SET state='retry' WHERE id=?", (eid,))
                # Only merges still included go back to the fold; ones final() dropped stay dropped.
                db.execute("UPDATE merges SET state='folded', batch=NULL WHERE batch=? AND state='included'",
                           (eid,))
            print(f"retry: {exc}", file=sys.stderr)
            return EX_TEMPFAIL
        with db:
            db.execute("UPDATE merges SET state='sent' WHERE id=?", (eid,))
        return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    add_version_argument(parser, "chaski-github-merge-notice")
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--quipu")
    parser.add_argument("--fixture", type=Path)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--describe", action="store_true")
    mode.add_argument("--changes", action="store_true")
    mode.add_argument("cmd", nargs="?", choices=["deliver"])
    args = parser.parse_args(argv)
    try:
        if args.cmd:
            return deliver(json.load(sys.stdin), args.config)
        cfg = load_config(args.config)
        facts = None
        if args.fixture:
            facts = gr.FixtureFacts([e["episode"] for e in json.loads(args.fixture.read_text())["episodes"]])
        elif args.quipu:
            facts = gr.QuipuFacts(args.quipu, cfg.graph, (cfg.age + 86399) // 86400,
                                   operation="github-merge-notice")
        elif args.changes:
            parser.error("--changes requires --fixture or --quipu")
        adapter = Adapter(cfg, facts)
        print(json.dumps(adapter.describe() if args.describe else adapter.handle(json.load(sys.stdin))))
        return 0
    except gr.FactsUnknown as exc:
        print(f"UNKNOWN: {exc}", file=sys.stderr)
        return 3
    except (KeyError, ValueError, TypeError, OSError, yaml.YAMLError) as exc:
        print(f"refused: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
