"""Project activity deadlines and route authenticated Quipu lapses into the external outbox."""
import argparse
import datetime as dt
import hashlib
import json
import re
import sqlite3
import sys
from contextlib import closing
from pathlib import Path

import yaml

import emitter
from chaski import parse_emitters
from chaski_version import add_version_argument
from external_event import MAX_BYTES
from forge_providers import provider_for
from operator_settings import SETTINGS
from pr_lifecycle import REPO_RE, SHA_RE
from ready_work import EXCLUDED, ITEM_RE
from stale_blocker import timestamp

EXPIRES = "https://quipu.dev/ontology/expiresAt"
ROUTES = (("recruit",), ("alert",), ("alert", "brief"), ("brief",))


def positive(n):
    if type(n) is not int or n < 1:
        raise ValueError("expected positive integer")
    return n


def describe(row):
    """Return display name and clock origin, or None for confirmed inactive objects."""
    kind = row["kind"]
    if kind == "item":
        if not ITEM_RE.fullmatch(row["item"]) or row["item"].startswith("-"):
            raise ValueError("invalid item")
        if row["status"] in ("closed", "open", "blocked", "deferred", "in_pr"):
            return None
        if row["status"] != "in_progress":
            raise ValueError("unknown status")
        return row["item"], timestamp(row["updated_at"])

    repo = row["repo"]
    provider = provider_for(row["forge"])
    if not REPO_RE.fullmatch(repo):
        raise ValueError("invalid repository")
    name = f"{provider.name} {repo}"
    if kind == "branch":
        if row["merged"] is True or row["has_open_pr"] is True or row["deleted"] is True:
            return None
        if any(row[k] is not False for k in ("merged", "has_open_pr", "deleted")):
            raise ValueError("unknown branch state")
        if not re.fullmatch(r"[^\s\x00-\x1f\x7f]{1,255}", row["branch"]):
            raise ValueError("invalid branch")
        name += ":" + row["branch"]
    elif kind in ("pr", "label"):
        if row["state"] in ("closed", "merged"):
            return None
        if row["state"] != "open":
            raise ValueError("unknown PR state")
        name += f"#{positive(row['pr'])}"
        if kind == "label":
            if row["label"] not in ("hold", "blocked") or type(row["applied"]) is not bool:
                raise ValueError("unknown label state")
            if not row["applied"]:
                return None
            return name + " " + row["label"], timestamp(row["labeled_at"])
    else:
        raise ValueError("unknown kind")
    return name, timestamp(row["last_activity"])


def owner(cfg, row):
    labels = row["labels"]
    if not isinstance(labels, list) or not all(isinstance(v, str) for v in labels):
        raise ValueError("invalid labels")
    lanes = {v[5:] for v in labels if v.startswith("lane:")}
    if len(lanes) > 1:
        raise ValueError("ambiguous lane")
    lane = lanes.pop() if lanes else cfg["repositories"][row["repo"]]
    return cfg["leads"][lane]


HOLD_LABELS = EXCLUDED | SETTINGS.hold_labels | {"desk", "operator-hold"}


def recruitable(cfg, row):
    """Require fresh, explicit clearance even when the source is trusted."""
    if cfg.get("recruit_enabled") is not True or row["kind"] == "label":
        return False
    if row.get("held") is not False or row.get("operator_hold") is not False:
        return False
    if any(row.get(key, False) is not False for key in ("hold", "item_hold", "pr_hold", "blocked")):
        return False
    if row.get("held_by") is not None:
        return False
    labels = row.get("labels")
    return isinstance(labels, list) and all(
        isinstance(label, str) and label.strip() and label.partition(":")[0].strip().casefold() not in HOLD_LABELS
        for label in labels
    )


def plan(cfg, source, now):
    row = source["current"]
    if source["complete"] is not True or not re.fullmatch(r"\S{1,1024}", row["subject"]):
        raise ValueError("incomplete source")
    hours = cfg["hours"]
    if not isinstance(hours, list) or len(hours) != len(ROUTES) or hours != sorted(set(map(positive, hours))):
        raise ValueError("invalid tiers")
    subject = row["subject"]
    obj = describe(row)
    if obj:
        name, origin = obj
        origin = origin.astimezone(dt.UTC)
        deadlines = [origin + dt.timedelta(hours=h) for h in hours]
    if source["type"] == "activity":
        return dict(subject=subject, predicate=EXPIRES, expires_at=deadlines[0].isoformat() if obj else None), []

    fact = source["payload"]
    if source["type"] != "entity.lapsed" or source["subject"] != subject or fact["predicate"] != EXPIRES:
        raise ValueError("unexpected event")
    due = timestamp(fact["expires_at"])
    tx = positive(fact["fact_tx"])
    if not obj or tx != positive(row["fact_tx"]):
        return {"ignored": True}, []
    if due != timestamp(row["expires_at"]) or due > now:
        raise ValueError("inconsistent deadline")
    if due not in deadlines:
        # Activity has moved on while the old expiry was still in flight.
        if due < deadlines[0]:
            return {"ignored": True}, []
        raise ValueError("deadline does not match policy")

    # A delayed subscription skips obsolete pages and jobs.
    tier = max(i for i, deadline in enumerate(deadlines) if deadline <= now)
    following = deadlines[tier + 1].isoformat() if tier + 1 < len(hours) else None
    receipt = dict(subject=subject, predicate=EXPIRES, if_fact_tx=tx, expires_at=following)
    age = (now - origin) // dt.timedelta(hours=1)
    actions = []
    for route in ROUTES[tier]:
        key = json.dumps([subject, origin.isoformat(), hours[tier], route])
        eid = hashlib.sha256(key.encode()).hexdigest()
        action = dict(event_id=eid, subject=subject, kind=row["kind"], age_hours=age,
                      tier_hours=hours[tier], summary=f"{name} stale for {age}h", observed_at=now.isoformat())
        if route == "alert":
            recipient = owner(cfg, row) if tier == 1 else cfg["escalation"]
            if not re.fullmatch(r"[A-Za-z0-9_.:-]{1,128}", recipient):
                raise ValueError("invalid recipient")
            action["recipient"] = recipient
        elif route == "brief":
            action["audience"] = "operator" if tier == 3 else "lead"
        else:
            if not recruitable(cfg, row):
                continue
            if type(row["trusted"]) is not bool:
                raise ValueError("unknown trust")
            if not row["trusted"]:
                continue
            item = row.get("item")
            if item is not None and (not ITEM_RE.fullmatch(item) or item.startswith("-")):
                raise ValueError("invalid job item")
            if row["kind"] != "item" and not SHA_RE.fullmatch(row["head"]):
                raise ValueError("invalid head")
            action.update(job="task", reason="finish-or-close", item=item)
            if row["kind"] != "item":
                action.update(repo=row["repo"], head=row["head"], forge=row["forge"])
                if row["kind"] == "branch":
                    action["branch"] = row["branch"]
                else:
                    action["pr"] = row["pr"]
        actions.append((route, action))
    return receipt, actions


def receive(conn, doc, source, now):
    receipt, actions = plan(doc["stale_work"], source, now)
    if "if_fact_tx" not in receipt:
        return receipt
    definitions = parse_emitters(doc)
    conn.execute("PRAGMA synchronous=FULL")
    conn.execute("BEGIN IMMEDIATE")
    try:
        # Replay a lost receipt even if a higher tier has since become due.
        conn.execute("""CREATE TABLE IF NOT EXISTS stale_work_receipts(
            subject TEXT, fact_tx INTEGER, expires_at TEXT, receipt TEXT,
            PRIMARY KEY(subject, fact_tx, expires_at))""")
        key = (receipt["subject"], receipt["if_fact_tx"], source["payload"]["expires_at"])
        prior = conn.execute("SELECT receipt FROM stale_work_receipts "
                             "WHERE subject=? AND fact_tx=? AND expires_at=?", key).fetchone()
        if prior:
            stored = json.loads(prior[0])
            conn.execute("COMMIT")
            return stored
        conn.execute("INSERT INTO stale_work_receipts VALUES (?, ?, ?, ?)", (*key, json.dumps(receipt)))
        for route, action in actions:
            (definition, sink), = [pair for pair in definitions if pair[0].label == "stale-" + route]
            if route == "alert":
                if "alertmanager" not in sink:
                    raise ValueError("missing alert route")
            elif set(sink) != {"jsonl"} or sink["jsonl"].get("project") != "action":
                raise ValueError("expected nonpaging action queue")
            if (not definition.externally_triggered or not definition.baseline_emits
                    or definition.event != "stale." + route or definition.generation_event_ids):
                raise ValueError("invalid external route")
            eid = action["event_id"]
            record = {definition.key: eid, "verdict": definition.to_verdict, "event_id": eid,
                      "owner": action.get("recipient"), "action": action, "evidence": json.dumps(action)}
            emitter.observe(conn, definition, [record], now.timestamp(), scope={eid})
            if not conn.execute("SELECT 1 FROM outbox WHERE event_id=? AND emitter=?",
                                (eid, definition.label)).fetchone():
                raise ValueError("missing outbox record")
        conn.execute("COMMIT")
    except BaseException:
        conn.execute("ROLLBACK")
        raise
    return receipt


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    add_version_argument(parser, "chaski-stale-work")
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--state", required=True, type=Path)
    args = parser.parse_args(argv)
    try:
        raw = sys.stdin.buffer.read(MAX_BYTES + 1)
        if len(raw) > MAX_BYTES:
            raise ValueError("oversized source")
        doc = yaml.safe_load(args.config.read_text())
        with closing(emitter.connect(args.state.resolve(strict=True))) as conn:
            result = receive(conn, doc, json.loads(raw), dt.datetime.now(dt.UTC))
        print(json.dumps(result))
    except (OSError, KeyError, TypeError, ValueError, AttributeError, OverflowError,
            sqlite3.Error, yaml.YAMLError) as exc:
        print(f"stale-work: UNKNOWN ({type(exc).__name__})", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
