"""The question a fill of the activity copy asks before each page: may it go on?

This module only judges evidence. It opens no connection, file or log, and no
command uses it yet. The caller's `read` returns the evidence, which must not
come from a request to Quipu: the fill has the only connection.

    {"health":     {"observed_at", "query_p95_seconds", "refused_total"},
     "deployment": {"observed_at", "running"},
     "follower":   {"observed_at", "covered_since", "lock_errors"}}

Times are Unix seconds. `refused_total` counts the answers 408 and 503 of Quipu.
`lock_errors` are the times at which the follower did not get the write lock,
complete from `covered_since` to `observed_at`; `follower_lock_errors` finds them
in its log.

A known reason ends the run as `stopped`. Evidence that is missing, stale or
malformed ends it as `evidence_unknown`: it is never read as "no problem".
"""
from __future__ import annotations

import json
import math
import re
import time
from datetime import datetime
from datetime import time as clock_time
from zoneinfo import ZoneInfo

from activity_fill import EvidenceUnknown

MAX_AGE_SECONDS = 90            # one missed scrape of a minute and a half is already too old
SKEW_SECONDS = 5                # evidence may come from another clock, but not from the future
P95_SECONDS = 1.0               # /query slower than this: the fill gives way
LOCK_ERRORS, LOCK_ERROR_SECONDS = 2, 30 * 60
WINDOW_KEYS = {"services", "timezone", "repeat", "hosts", "start_minute", "end_minute", "start", "end", "from",
               "until", "release_after_success", "reason"}
# One lost page writes one of these lines. The reader thread then logs a second one without the cause.
LOCKED = re.compile(r"change (?:delivery|feed) UNKNOWN.*: database (?:table |schema )?is locked")


def closed(windows, service, now):
    """The reason of the first closed window at `now`, or None.

    The format is the deployment policy's `quiet_windows`, with the same meaning,
    plus one window with `from` and `until`. Two parts of a policy only shorten a
    window and are not used: the early end after a success, and the hosts."""
    mine = [w for w in windows if service in w["services"]]
    if not mine:
        raise EvidenceUnknown(f"no closed windows are known for {service}")
    found = None
    for window in mine:
        if set(window) - WINDOW_KEYS:
            raise EvidenceUnknown("a closed window has a field this check does not know")
        if "from" in window:
            start, end = (datetime.fromisoformat(window[k]) for k in ("from", "until"))
            if start.tzinfo is None or end.tzinfo is None or not start < end:
                raise EvidenceUnknown("a single closed window needs two times with a zone, in order")
            shut = start.timestamp() <= now < end.timestamp()
        else:
            local = datetime.fromtimestamp(now, ZoneInfo(window["timezone"])).time()
            repeat = window.get("repeat", "daily")
            if repeat == "hourly":
                start, end = window["start_minute"], window["end_minute"]
                if type(start) is not int or type(end) is not int or not 0 <= start < end <= 60:
                    raise EvidenceUnknown("an hourly closed window needs 0 <= start_minute < end_minute <= 60")
                shut = start <= local.minute < end
            elif repeat == "daily":
                start, end = clock_time.fromisoformat(window["start"]), clock_time.fromisoformat(window["end"])
                if start == end:
                    raise EvidenceUnknown("a closed window is empty")
                shut = start <= local < end if start < end else local >= start or local < end
            else:
                raise EvidenceUnknown(f"a closed window repeats in an unknown way: {repeat}")
        if shut and found is None:  # the other windows must still be readable
            found = window["reason"]
    return found


def follower_lock_errors(lines):
    """The times of the follower's lock errors in its journal, one JSON object for each line."""
    times = []
    for line in lines:
        entry = json.loads(line)
        if not isinstance(entry["MESSAGE"], str):  # the journal writes unprintable text as numbers
            raise EvidenceUnknown("a line of the follower's log is not text")
        if LOCKED.search(entry["MESSAGE"]):
            times.append(int(entry["__REALTIME_TIMESTAMP"]) / 1_000_000)
    return times


def _number(part, key):
    value = part[key]
    if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
        raise EvidenceUnknown(f"{key} is not a number")
    return value


class Check:
    """`check` for `activity_fill.run`; one for each run, because it remembers the first count of refusals."""
    def __init__(self, read, windows, *, service, clock=time.time):
        self.read, self.windows, self.service, self.clock = read, windows, service, clock
        self.refused = None

    def __call__(self):
        reasons, unknown = [], []
        try:
            evidence = self.read()
        except Exception as exc:  # noqa: BLE001 — no evidence is not good evidence
            evidence, unknown = {}, [f"the evidence was not read: {type(exc).__name__}"]
        now = self.clock()  # after the read: a slow read makes its evidence older
        for name, judge in (("closed window", self._window), ("health", self._health),
                            ("deployment", self._deployment), ("follower", self._follower)):
            try:
                if name == "closed window":
                    reason = judge(None, now)
                else:
                    part = evidence[name]
                    age = now - _number(part, "observed_at")
                    if not -SKEW_SECONDS <= age <= MAX_AGE_SECONDS:
                        raise EvidenceUnknown(f"observed {age:.0f} s ago")
                    reason = judge(part, now)
            except EvidenceUnknown as exc:
                unknown.append(f"{name}: {exc}")
            except Exception as exc:  # noqa: BLE001 — malformed evidence, whatever its shape
                unknown.append(f"{name}: missing or malformed ({type(exc).__name__})")
            else:
                if reason:
                    reasons.append(f"{name}: {reason}")
        if reasons:
            return "; ".join(reasons + [f"UNKNOWN {u}" for u in unknown])
        if unknown:
            raise EvidenceUnknown("; ".join(unknown))
        return None

    def _window(self, _, now):
        return closed(self.windows, self.service, now)

    def _health(self, part, _):
        p95, refused = _number(part, "query_p95_seconds"), _number(part, "refused_total")
        if self.refused is None:
            self.refused = refused
        if p95 > P95_SECONDS:
            return f"/query p95 is {p95:.2f} s"
        if refused > self.refused:
            return f"{refused - self.refused:.0f} answers 408 or 503 since the run began"
        if refused < self.refused:  # Quipu started again; what it refused before that is lost
            raise EvidenceUnknown("the count of refusals began again")
        return None

    def _deployment(self, part, _):
        if type(part["running"]) is not bool:
            raise EvidenceUnknown("running is not yes or no")
        return "one is running" if part["running"] else None

    def _follower(self, part, now):
        times = [_number({"lock_errors": t}, "lock_errors") for t in part["lock_errors"]]
        recent = [t for t in times if t >= now - LOCK_ERROR_SECONDS]
        if len(recent) >= LOCK_ERRORS:  # known, however incomplete the rest is
            return f"{len(recent)} lock errors in {LOCK_ERROR_SECONDS // 60} minutes"
        if _number(part, "covered_since") > now - LOCK_ERROR_SECONDS:
            raise EvidenceUnknown(f"its log does not cover {LOCK_ERROR_SECONDS // 60} minutes")
        return None
