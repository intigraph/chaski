"""Project protected poller observations and current board owners into triage hints."""
import argparse
import datetime as dt
import hashlib
import json
import re
import subprocess
import sys
import time
from pathlib import Path

import yaml

from chaski_version import add_version_argument
from ready_work import load_config
from stale_blocker import LIMIT, item_id, read

SECOND = 1_000_000_000
TOKEN = re.compile(r"[A-Za-z0-9_.:-]{1,128}")


def onset(value):
    """Keep Alertmanager precision even for episodes less than a microsecond apart."""
    match = re.fullmatch(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?Z", value, flags=re.ASCII)
    if not match:
        raise ValueError("expected UTC onset")
    base, fraction = match.groups()
    seconds = int(dt.datetime.fromisoformat(base + "Z").timestamp())
    digits = (fraction or "").rstrip("0")
    canonical = base + ("." + digits if digits else "") + "Z"
    return canonical, seconds * SECOND + int(digits.ljust(9, "0"))


def candidate(row, observed):
    if not (row["sre_action"] == "investigate" and row["active"] is True and row["suppressed"] is False
            and row["firing"] is True and row["ack_state"] == "known" and row["acked"] is False
            and row["adopted"] is False and row["test"] is False and row["canary"] is False
            and row["item"] is not None):
        return None
    start, start_ns = onset(row["startsAt"])
    window = row["ack_window_s"]
    if type(window) is not int or window <= 0:
        raise ValueError("invalid acknowledgement window")
    if observed <= start_ns + window * SECOND:
        return None
    kind, fingerprint = row["kind"], row["fingerprint"]
    if not all(TOKEN.fullmatch(v) for v in (kind, fingerprint, row["keeper"])):
        raise ValueError("invalid identity")
    identity = [kind, fingerprint, start]
    encoded = json.dumps(identity, separators=(",", ":"))
    eid = hashlib.sha256(("chaski.investigate-unacked/v1\n" + encoded).encode()).hexdigest()
    return eid, identity, item_id(row["item"]), row["keeper"]


def records(cfg, generation, max_age_s, clock=time.time_ns):
    rows = generation["alerts"]
    observed = generation["observed_ns"]
    if (generation["complete"] is not True or generation["graph"] != cfg.graph
            or not isinstance(rows, list) or len(rows) > LIMIT or type(observed) is not int
            or not 0 < max_age_s <= 600):
        raise ValueError("invalid generation")

    def check_age():
        if not 0 <= clock() - observed <= max_age_s * SECOND:
            raise ValueError("expired or future generation")

    check_age()
    candidates = []
    seen = set()
    for row in rows:
        subject = row["kind"], row["fingerprint"]
        if subject in seen:
            raise ValueError("ambiguous alert observation")
        seen.add(subject)
        if match := candidate(row, observed):
            candidates.append(match)

    ids = sorted({item for _, _, item, _ in candidates})
    owners = {}
    for start in range(0, len(ids), 32):
        batch = ids[start:start + 32]
        details = read(cfg, "show", "--comments-limit", "1", *batch)
        if not isinstance(details, list) or sorted(d["id"] for d in details) != batch:
            raise ValueError("incomplete owner read")
        owners.update((d["id"], d) for d in details)
    check_age()
    out = []
    for eid, identity, item, keeper in candidates:
        owner = owners[item]
        if owner["status"] != "open" or owner["assignee"] != keeper or owner["issue_type"] == "ops":
            continue
        revision = owner["revision"]
        if type(revision) is not int or revision < 1:
            raise ValueError("invalid owner revision")
        action = dict(reason="investigate-alert", job="triage", event_id=eid, alert_identity=identity,
                      item=item, revision=revision, observed_ns=observed)
        out.append(dict(item=eid, event_id=eid, verdict="READY", work_kind="triage",
                        evidence="investigate-alert", action=action))
    return out


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    add_version_argument(parser, "chaski-investigate-alert")
    parser.add_argument("--config", required=True)
    parser.add_argument("--generation", required=True, type=Path)
    parser.add_argument("--max-age-s", required=True, type=int)
    parser.add_argument("--emitter", action="store_true")
    args = parser.parse_args(argv)
    try:
        cfg = load_config(args.config)
        generation = json.loads(args.generation.read_bytes())
        out = records(cfg, generation, args.max_age_s)
    except (OSError, ValueError, KeyError, TypeError, AttributeError, OverflowError,
            subprocess.SubprocessError, yaml.YAMLError) as exc:
        print(f"investigate-alert: {type(exc).__name__}: snapshot unavailable", file=sys.stderr)
        return 1
    if args.emitter:
        print(json.dumps(out, sort_keys=True))
    else:
        for record in out:
            print(json.dumps(record["action"], sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
