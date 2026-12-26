#!/usr/bin/env python3
"""chaski — a post-commit and time-driven reactor for a quipu knowledge graph.

Stage 1: READ-ONLY. chaski follows quipu's public event feed, evaluates rules,
and exports Prometheus metrics. It writes nothing to quipu and sends no pages.

A rule's `condition` is a SPARQL `SELECT ?focus`. Its result is the set of nodes
the rule is firing for right now; a node leaving the set resolves it.

Three outcomes per evaluation, never two: firing / not firing / UNKNOWN. A query
that times out or errors is UNKNOWN. The rule keeps its previous firing set and
the failure is counted, because rendering "could not look" as "nothing is
firing" silently resolves real alerts.
"""
from __future__ import annotations

import argparse
import json
from chaski_version import add_version_argument
import logging
import re
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import TYPE_CHECKING

import yaml

if TYPE_CHECKING:
    import emitter

LOG = logging.getLogger("chaski")

# quipu serves its change feed from the WRITER lock, so a tight poll contends
# with every write in the store. The floor is not configurable downwards.
MIN_EVENT_POLL_S = 60
USER_AGENT = "chaski/0.1"
CLIENT_LABEL = "chaski"

TRIGGER_KINDS = {"event", "schedule"}
SEVERITIES = {"info", "warning", "critical", "page"}
ACTIONS = {"alert", "page", "bead", "webhook"}
DURATION = re.compile(r"^PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?$")


class RuleError(ValueError):
    pass


def parse_duration(text: str) -> int:
    """ISO-8601 time-only duration (PTnHnMnS) to seconds."""
    m = DURATION.fullmatch(text or "")
    if not m or not any(m.groups()):
        raise RuleError(f"schedule {text!r} is not an ISO-8601 duration like PT5M")
    h, mi, s = (int(g or 0) for g in m.groups())
    return h * 3600 + mi * 60 + s


@dataclass
class Rule:
    """Field names mirror the aegis:Reaction shape (quipu proposal #20) 1:1."""

    label: str
    triggerKind: str
    condition: str
    severity: str
    action: list[str]
    owner: str
    eventTypes: str = ""
    schedule: str = ""
    enabled: bool = True
    comment: str = ""
    interval_s: int = 0
    definition_tx: int | None = field(default=None, init=False)

    @classmethod
    def from_dict(cls, d: dict) -> "Rule":
        known = {f for f in cls.__dataclass_fields__ if f not in {"interval_s", "definition_tx"}}
        extra = set(d) - known
        if extra:
            raise RuleError(f"unknown field(s) {sorted(extra)}; fields mirror aegis:Reaction")
        missing = [f for f in ("label", "triggerKind", "condition", "severity", "action", "owner") if not d.get(f)]
        if missing:
            raise RuleError(f"rule {d.get('label', '?')!r} is missing {missing}")
        action = d["action"] if isinstance(d["action"], list) else [d["action"]]
        rule = cls(**{**d, "action": action})
        if rule.triggerKind not in TRIGGER_KINDS:
            raise RuleError(f"{rule.label}: triggerKind must be one of {sorted(TRIGGER_KINDS)}")
        if rule.severity not in SEVERITIES:
            raise RuleError(f"{rule.label}: severity must be one of {sorted(SEVERITIES)}")
        if not set(rule.action) <= ACTIONS:
            raise RuleError(f"{rule.label}: action must be within {sorted(ACTIONS)}")
        if "?focus" not in rule.condition:
            raise RuleError(f"{rule.label}: condition must SELECT ?focus")
        if rule.triggerKind == "schedule":
            rule.interval_s = parse_duration(rule.schedule)
        elif not rule.eventTypes:
            raise RuleError(f"{rule.label}: an event rule needs eventTypes")
        return rule


def load_rules(path: Path) -> list[Rule]:
    doc = yaml.safe_load(path.read_text()) or {}
    rules = [Rule.from_dict(r) for r in doc.get("rules", [])]
    labels = [r.label for r in rules]
    dupes = {x for x in labels if labels.count(x) > 1}
    if dupes:
        raise RuleError(f"duplicate rule label(s): {sorted(dupes)}")
    return [r for r in rules if r.enabled]


class Quipu:
    """The public read API only: POST /query and GET /events."""

    def __init__(self, base: str, timeout: float = 10.0):
        self.base = base.rstrip("/")
        self.timeout = timeout

    def _request(self, method: str, path: str, body: dict | None = None) -> dict:
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(
            self.base + path, data=data, method=method,
            headers={"Content-Type": "application/json", "User-Agent": USER_AGENT,
                     "X-Quipu-Client": CLIENT_LABEL,
                     "X-Quipu-Operation": "reconcile" if path == "/query" else "poll"},
        )
        with urllib.request.urlopen(req, timeout=self.timeout) as resp:
            return json.load(resp)

    def select_focus(self, sparql: str) -> set[str]:
        """The firing set. Raises on ANY failure: the caller decides UNKNOWN."""
        out = self._request("POST", "/query", {"query": sparql})
        rows = out.get("rows")
        if rows is None:
            raise ValueError(f"no rows in /query response: {str(out)[:200]}")
        return {str(r["focus"]) for r in rows if r.get("focus") is not None}

    def events(self, since: int, types: str, limit: int = 500) -> dict:
        q = urllib.parse.urlencode({"since": since, "types": types, "limit": limit})
        return self._request("GET", f"/events?{q}")


@dataclass
class RuleState:
    firing: set[str] = field(default_factory=set)
    firing_tx: dict[str, int] = field(default_factory=dict)
    last_success: float = 0.0
    last_attempt: float = 0.0
    evaluations: dict[str, int] = field(default_factory=lambda: {"true": 0, "false": 0, "unknown": 0})
    transitions: int = 0


class Reactor:
    def __init__(self, quipu: Quipu, rules: list[Rule], state_path: Path, event_poll_s: int):
        self.quipu = quipu
        self.rules = rules
        self.state_path = state_path
        self.event_poll_s = max(MIN_EVENT_POLL_S, event_poll_s)
        self.states = {r.label: RuleState() for r in rules}
        self.cursor = self._load_cursor()
        self.event_lag = -1
        self.event_errors = 0
        self.last_event_poll = 0.0
        self.lock = threading.Lock()
        self.definitions = None
        self.change_feed = None
        self.change_stream = None
        self.runners: list = []  # stage 2 emitters, attached by main()
        self.request_budget = None  # one process-wide quipu request budget
        self.reconciler = None
        self.suspended_emitters = {}  # label -> reason its startup --describe failed
        self.scheduled = None  # Quipu ScheduledJobs runner; only with an enabled config block
        from deadline_heap import DeadlineHeap
        self.deadlines = DeadlineHeap()
        self._rules = {r.label: r for r in rules}
        self._event_rules = [r for r in rules if r.triggerKind == 'event']
        self._timers_ready = False
        self._runner_by_label = {}
        self.wakes = 0
        self.due_evaluations = 0

    def _initialize_timers(self, now):
        if self._timers_ready:
            return
        for rule in self._rules.values():
            if rule.enabled and rule.triggerKind == 'schedule':
                self.deadlines.set(('rule', rule.label),
                                   self.states[rule.label].last_attempt + rule.interval_s)
        self._runner_by_label = {r.emitter.label: r for r in self.runners}
        for label in self._runner_by_label:
            self.deadlines.set(('runner', label), now)
        if self._event_rules or (self.change_feed is not None and self.change_stream is None):
            self.deadlines.set(('poll', ''), self.last_event_poll + self.event_poll_s)
        if self.reconciler is not None:
            self.deadlines.set(('reconcile', ''), now)
        if self.scheduled is not None:
            self.deadlines.set(('scheduled', ''), now)
        self._timers_ready = True

    def update_rule(self, rule):
        """Owner-thread replacement/cancel; no graph read or recurrence inference."""
        self._rules[rule.label] = rule
        self.states.setdefault(rule.label, RuleState())
        self._event_rules = [r for r in self._rules.values()
                             if r.enabled and r.triggerKind == 'event']
        key = ('rule', rule.label)
        self.deadlines.cancel(key)
        if rule.enabled and rule.triggerKind == 'schedule':
            self.deadlines.set(key, self.states[rule.label].last_attempt + rule.interval_s)
        if self._event_rules:
            self.deadlines.set(('poll', ''), self.last_event_poll + self.event_poll_s)
        elif self.change_feed is None or self.change_stream is not None:
            self.deadlines.cancel(('poll', ''))

    def wait_timeout(self, now):
        self._initialize_timers(now)
        due = self.deadlines.peek()
        return None if due is None else max(0.0, due - now)

    def _load_cursor(self) -> int:
        try:
            return int(json.loads(self.state_path.read_text())["cursor"])
        except (OSError, ValueError, KeyError):
            return -1  # unknown: the first poll asks for the tail and starts there

    def _save_cursor(self) -> None:
        tmp = self.state_path.with_suffix(".tmp")
        tmp.write_text(json.dumps({"cursor": self.cursor}))
        tmp.replace(self.state_path)

    def _admit_read(self, now: float) -> bool:
        """Stage-1 graph reads also spend the global budget when it exists."""
        if self.request_budget is None:
            return True
        from reconcile import FEED
        return self.request_budget.try_reserve(FEED, 1, now)

    def evaluate(self, rule: Rule, now: float) -> None:
        st = self.states[rule.label]
        st.last_attempt = now
        if not self._admit_read(now):
            return  # not admitted this pass; the rule's next deadline retries
        try:
            focus = self.quipu.select_focus(rule.condition)
        except Exception as exc:  # noqa: BLE001 — every failure is UNKNOWN by design
            st.evaluations["unknown"] += 1
            LOG.warning("rule %s UNKNOWN (keeping %d firing): %s", rule.label, len(st.firing), exc)
            return
        st.evaluations["true" if focus else "false"] += 1
        started, resolved = focus - st.firing, st.firing - focus
        st.transitions += len(started) + len(resolved)
        for f in sorted(started):
            if rule.definition_tx is not None:
                st.firing_tx[f] = rule.definition_tx
            LOG.info("rule %s FIRING for %s definition_tx=%s", rule.label, f, rule.definition_tx)
        for f in sorted(resolved):
            LOG.info("rule %s RESOLVED for %s definition_tx=%s", rule.label, f, st.firing_tx.pop(f, None))
        st.firing = focus
        st.last_success = now

    def poll_events(self, now: float) -> set[str]:
        """Labels of event rules whose types appeared since the cursor."""
        self.last_event_poll = now
        wanted = {t for r in self._event_rules for t in r.eventTypes.split(",") if t}
        if not wanted or not self._admit_read(now):
            return set()
        try:
            if self.cursor < 0:
                out = self.quipu.events(0, ",".join(sorted(wanted)), limit=1)
                # Start at the tail: S1 reacts to what happens from now on, and
                # a replay of history would fire every rule for past events.
                self.cursor = int(out.get("next_offset", 0)) + int(out.get("lag", 0))
                self._save_cursor()
                return set()
            out = self.quipu.events(self.cursor, ",".join(sorted(wanted)))
        except Exception as exc:  # noqa: BLE001
            self.event_errors += 1
            LOG.warning("event poll failed: %s", exc)
            return set()
        seen = {e.get("type") for e in out.get("events", [])}
        self.cursor = int(out.get("next_offset", self.cursor))
        self.event_lag = int(out.get("lag", 0))
        self._save_cursor()
        return {r.label for r in self._event_rules if seen & set(r.eventTypes.split(","))}

    def tick(self, now: float) -> None:
        self._initialize_timers(now)
        self.wakes += 1
        if self.definitions is not None:
            if self.change_stream is not None:
                self.change_stream.pump(self.change_feed)
            if self.change_feed.definition_changed or now >= self.definitions.retry:
                self.change_feed.definition_changed = False
                self.definitions.refresh(now)
        poll_changes, event_due, runners_due = False, set(), set()
        reconcile_due = scheduled_due = False
        with self.lock:
            # Freeze this batch before rescheduling; an invalid zero interval
            # cannot make pop_due consume its own new entry forever.
            for (kind, label), _due in list(self.deadlines.pop_due(now)):
                if kind == 'rule':
                    rule = self._rules[label]
                    self.evaluate(rule, now)
                    self.due_evaluations += 1
                    self.deadlines.set((kind, label), now + max(1, rule.interval_s))
                elif kind in ('definitions', 'head'):
                    continue  # the wake itself is enough; tick checks both below
                elif kind == 'runner':
                    runners_due.add(label)
                elif kind == 'reconcile':
                    reconcile_due = True
                elif kind == 'scheduled':
                    scheduled_due = True
                else:
                    event_due |= self.poll_events(now)
                    poll_changes = self.change_feed is not None and self.change_stream is None
                    self.deadlines.set(('poll', ''), now + self.event_poll_s)
            for label in event_due:
                self.evaluate(self._rules[label], now)
                self.due_evaluations += 1
        paused = False
        if self.reconciler is not None:
            if reconcile_due:
                if self.reconciler.step(now) == 'jumped':
                    self._resume_after_jump()
                    runners_due.update(self._runner_by_label)
                runners_due.update(self.reconciler.take_dirty())
                self.deadlines.set(('reconcile', ''), self.reconciler.next_wakeup(now))
            paused = self.reconciler.paused
            if paused and self.change_stream is not None:
                # No open server stream while discovering against a pinned watermark.
                self.change_stream.close()
                self.change_stream = None
                self._stream_held = True
            # Snapshot on the owner thread; the scrape thread must not touch SQLite.
            self._reconcile_lines = self.reconciler.metrics(_esc)
            for runner in self.runners:
                if runner.emitter.change_driven:
                    runner.paused = paused
        # While reconcile mode discovers against a pinned watermark the feed waits:
        # the cursor jumps to that watermark instead of replaying history.
        if poll_changes and not paused:
            self.change_feed.poll(now)
        if self.change_stream is not None and not paused and self.definitions is None:
            if self.request_budget is not None:
                self.change_stream.grant(self.request_budget, now)
            self.change_stream.pump(self.change_feed)
        self._sample_head(now, paused)
        if self.change_feed is not None:
            runners_due.update(self.change_feed.take_dirty() & self._runner_by_label.keys())
            if self.definitions is not None and self.change_feed.definition_changed:
                self.deadlines.set(('definitions', ''), now)
            if self.scheduled is not None and self.change_feed.take_watched():
                self.scheduled.mark_changed()  # a write landed in the job graph
                scheduled_due = True
        if scheduled_due:
            # OUTSIDE the lock as well: a shuttle start is a subprocess.
            wake = self.scheduled.step(now)
            if wake is None:
                self.deadlines.cancel(('scheduled', ''))
            else:
                self.deadlines.set(('scheduled', ''), max(wake, now + 1))
        # OUTSIDE the lock: an adapter run takes minutes, and metrics() takes
        # this lock. Runners publish their own snapshots for the scrape.
        for label in runners_due:
            runner = self._runner_by_label[label]
            if not runner.emitter.change_driven or (self.change_feed and self.change_feed.ready):
                runner.tick(now)
                self.deadlines.set(('runner', label), runner.next_wakeup(now))
            else:
                # Bootstrap failed; poll transport owns retry, not a fast runner tick.
                self.deadlines.set(('runner', label), now + self.event_poll_s)

    def _sample_head(self, now, paused):
        """Keep the change lag measurable when no page arrives to carry a watermark.

        The deadline matters as much as the read: an idle stream has no other
        reason to wake this thread. Runs after the pump and the reconnect grant,
        so a page just applied counts and a sample never takes a reconnect's token.
        A stream stopped at a refused record stays UNKNOWN and is not sampled.
        """
        streaming = self.change_stream is not None and getattr(self.change_stream, "refused_tx", None) is None
        if not (paused or streaming) or getattr(self.change_feed, "sample_head", None) is None:
            self.deadlines.cancel(('head', ''))
            return
        (self.reconciler if paused else self.change_feed).sample_head(now)
        self.deadlines.set(('head', ''), self.change_feed.head_due)

    def _resume_after_jump(self):
        """Restart the transport at the new durable cursor (the pinned watermark)."""
        if self.change_stream is not None or getattr(self, "_stream_held", False):
            from change_stream import ChangeStream
            if self.change_stream is not None:
                self.change_stream.close()
            self.change_stream = ChangeStream(self.quipu, self.change_feed.cursor_tx,
                                              budgeted=self.request_budget is not None)
            self._stream_held = False

    def metrics(self) -> str:
        with self.lock:
            lines = [
                f'chaski_reactor_wakes_total {self.wakes}',
                f'chaski_reactor_due_evaluations_total {self.due_evaluations}',
                f'chaski_reactor_deadlines {len(self.deadlines)}',
                "# HELP chaski_rule_firing 1 while the rule's condition returns this focus node.",
                "# TYPE chaski_rule_firing gauge",
            ]
            for r in self.rules:
                for f in sorted(self.states[r.label].firing):
                    if f in self.states[r.label].firing_tx:
                        lines.append(f'chaski_rule_firing_definition_tx{{rule="{_esc(r.label)}",focus="{_esc(f)}"}} '
                                     f'{self.states[r.label].firing_tx[f]}')
                    # keeper = the rule's owner, so Alertmanager routes by who acts on it.
                    lines.append(f'chaski_rule_firing{{rule="{_esc(r.label)}",focus="{_esc(f)}",'
                                 f'severity="{r.severity}",keeper="{_esc(r.owner)}"}} 1')
            lines += ["# HELP chaski_rule_evaluations_total Evaluations by result; unknown = could not look.",
                      "# TYPE chaski_rule_evaluations_total counter"]
            for r in self.rules:
                for res, n in self.states[r.label].evaluations.items():
                    lines.append(f'chaski_rule_evaluations_total{{rule="{_esc(r.label)}",result="{res}"}} {n}')
            lines += ["# HELP chaski_last_success_timestamp_seconds Last evaluation that got an answer.",
                      "# TYPE chaski_last_success_timestamp_seconds gauge"]
            for r in self.rules:
                lines.append(f'chaski_last_success_timestamp_seconds{{rule="{_esc(r.label)}"}} '
                             f'{self.states[r.label].last_success:.0f}')
            lines += ["# TYPE chaski_transitions_total counter"]
            for r in self.rules:
                lines.append(f'chaski_transitions_total{{rule="{_esc(r.label)}"}} {self.states[r.label].transitions}')
            # A stopped stream observes no new head: its last lag is not a measurement.
            refused_tx = getattr(self.change_stream, "refused_tx", None)
            change_lag = None
            if self.change_feed is not None and refused_tx is None:
                from incremental import HEAD_FRESH_S
                # Polling observes the head only as often as it polls.
                fresh_s = HEAD_FRESH_S if self.change_stream else max(HEAD_FRESH_S, 3 * self.event_poll_s)
                change_lag = self.change_feed.lag_report(time.time(), fresh_s)
            feed_lag = max(self.event_lag, -1 if change_lag is None else change_lag)
            if self.change_feed is not None and change_lag is None and feed_lag == 0:
                feed_lag = -1  # caught up on events says nothing about the unknown change feed
            feed_errors = (self.event_errors + (self.change_feed.errors if self.change_feed else 0)
                           + (self.change_stream.errors if self.change_stream else 0))
            lines += ["# HELP chaski_events_lag Events or change transactions behind the feed head, "
                      "whichever is larger; -1 = not known.",
                      "# TYPE chaski_events_lag gauge", f"chaski_events_lag {feed_lag}",
                      "# TYPE chaski_event_poll_errors_total counter",
                      f"chaski_event_poll_errors_total {feed_errors}"]
            if self.change_feed is not None:
                seen = self.change_feed.head_observed_at
                lines += ["# HELP chaski_changes_lag_transactions Newest observed Quipu watermark "
                          "minus the durable cursor; absent while UNKNOWN (see chaski_changes_lag_known).",
                          "# TYPE chaski_changes_lag_transactions gauge"]
                if change_lag is not None:
                    lines.append(f"chaski_changes_lag_transactions {change_lag}")
                lines += ["# HELP chaski_changes_lag_known 1 when the lag is measured, 0 when UNKNOWN or too old.",
                          "# TYPE chaski_changes_lag_known gauge",
                          f"chaski_changes_lag_known {int(change_lag is not None)}",
                          "# HELP chaski_changes_head_unknown_total Head samples that got no usable watermark.",
                          "# TYPE chaski_changes_head_unknown_total counter",
                          f"chaski_changes_head_unknown_total {self.change_feed.head_unknown}"]
                if seen is not None:
                    lines += ["# HELP chaski_changes_head_observed_timestamp_seconds When the watermark "
                              "behind the reported lag was observed.",
                              "# TYPE chaski_changes_head_observed_timestamp_seconds gauge",
                              f"chaski_changes_head_observed_timestamp_seconds {seen:.0f}"]
                lines += [f"chaski_changes_errors_total {self.change_feed.errors}"]
                lines += ["# HELP chaski_changes_cursor_offset Durable transaction cursor; "
                          "-1 means UNKNOWN. Not an /events offset.",
                          "# TYPE chaski_changes_cursor_offset gauge",
                          f"chaski_changes_cursor_offset {self.change_feed.cursor_tx}",
                          "# HELP chaski_changes_poll_fallback_events_total Change records committed "
                          "through polling, excluding initial tail bootstrap.",
                          "# TYPE chaski_changes_poll_fallback_events_total counter",
                          f"chaski_changes_poll_fallback_events_total {self.change_feed.poll_events_received}"]
            if self.change_stream is not None:
                lines += ["# HELP chaski_changes_stream_events_received_total SSE change pages received "
                          "by the reactor, including refused and replayed deliveries; not commit acknowledgements.",
                          "# TYPE chaski_changes_stream_events_received_total counter",
                          f"chaski_changes_stream_events_received_total {self.change_stream.received}",
                          "# HELP chaski_changes_stream_refused_transaction The transaction Quipu refuses to "
                          "stream (one record exceeds a frame); 0 = none. The stream has stopped.",
                          "# TYPE chaski_changes_stream_refused_transaction gauge",
                          f"chaski_changes_stream_refused_transaction {refused_tx or 0}"]
            if self.request_budget is not None:
                lines += self.request_budget.metrics(_esc)
            lines += getattr(self, "_reconcile_lines", [])
            if self.scheduled is not None:
                lines += _scheduled_metrics(self.scheduled)
            if self.suspended_emitters:
                lines += ["# HELP chaski_emitter_describe_suspended 1 while an emitter is suspended "
                          "because its startup --describe probe failed.",
                          "# TYPE chaski_emitter_describe_suspended gauge"]
                for label, reason in sorted(self.suspended_emitters.items()):
                    lines.append(f'chaski_emitter_describe_suspended{{emitter="{_esc(label)}",'
                                 f'reason="{_esc(reason)}"}} 1')
            if self.runners:
                lines += ["# HELP chaski_emitter_outbox_pending Events queued and not yet received.",
                          "# TYPE chaski_emitter_outbox_pending gauge"]
                for runner in self.runners:
                    lines += runner.metrics(_esc)
            return "\n".join(lines) + "\n"


def _esc(s: str) -> str:
    return s.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def _scheduled_metrics(runner) -> list[str]:
    modes: dict[str, int] = {}
    for job in list(runner.jobs or []):
        modes[job.mode] = modes.get(job.mode, 0) + 1
    lines = ["# HELP chaski_scheduled_jobs Quipu ScheduledJobs in the loaded set, by mode.",
             "# TYPE chaski_scheduled_jobs gauge"]
    lines += [f'chaski_scheduled_jobs{{mode="{_esc(m)}"}} {n}' for m, n in sorted(modes.items())]
    lines += ["# HELP chaski_scheduled_job_reads_total Job-graph reads; unknown = could not look.",
              "# TYPE chaski_scheduled_job_reads_total counter",
              f'chaski_scheduled_job_reads_total{{result="ok"}} {runner.reads - runner.unknown_reads}',
              f'chaski_scheduled_job_reads_total{{result="unknown"}} {runner.unknown_reads}']
    return lines


def serve_metrics(reactor: Reactor, port: int) -> ThreadingHTTPServer:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802
            if self.path != "/metrics":
                self.send_error(404)
                return
            body = reactor.metrics().encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; version=0.0.4")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_):
            pass

    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def load_emitters(path: Path) -> list[tuple[emitter.Emitter, dict]]:
    """Stage 2 emitters (see emitter.py). Separate from `rules` on purpose: a
    rule is a SPARQL condition mirroring aegis:Reaction; an emitter runs an
    external verdict adapter and owns transition state."""
    return parse_emitters(yaml.safe_load(path.read_text()) or {})


def parse_emitters(doc):
    import emitter
    import camayoc_command_sink

    try:
        declared = camayoc_command_sink.parse_declarations(doc.get("commands"))
    except ValueError as exc:
        raise RuleError(f"commands: {exc}") from None
    out = []
    for d in doc.get("emitters", []):
        required = ("label", "schedule", "owner", "sink")
        if d.get("trigger", "schedule") != "external":
            required += ("command",)
        missing = [f for f in required if not d.get(f)]
        if missing:
            raise RuleError(f"emitter {d.get('label', '?')!r} is missing {missing}")
        kinds = set(d["sink"])
        if kinds == {"scheduled"}:
            from scheduled_sink_factory import validate
            try:
                validate(d["sink"]["scheduled"])
            except (ValueError, TypeError, OSError) as exc:
                raise RuleError(f"emitter {d['label']}: invalid scheduled sink: {exc}") from None
        elif kinds == {"camayoc-command"} or ("camayoc-command" in kinds and "graph" in kinds
                                               and kinds <= {"graph", "camayoc-command", "alertmanager"}):
            # A declared Camayoc command; the legacy argv command sink is exclusive with it.
            try:
                camayoc_command_sink.check_reaction(d["label"])
                binding = camayoc_command_sink.parse_binding(d["sink"]["camayoc-command"], declared)
            except ValueError as exc:
                raise RuleError(f"emitter {d['label']}: {exc}") from None
            d = {**d, "sink": {**d["sink"], "camayoc-command": binding}}
        elif kinds != {"jsonl"} and not ("graph" in kinds and kinds <= {"graph", "command", "alertmanager"}):
            raise RuleError(f"emitter {d['label']}: sink must be {{jsonl: <path>}}, {{graph: {{...}}}}"
                            " optionally with command: {...} (legacy argv) or camayoc-command: {...}"
                            " and/or alertmanager: {...} beside graph, or camayoc-command: {...} alone")
        if kinds == {"jsonl"} and isinstance(d["sink"]["jsonl"], dict):
            j = d["sink"]["jsonl"]
            if (set(j) - {"path", "project"} or not isinstance(j.get("path"), str) or not j["path"]
                    or not isinstance(j.get("project", ""), str)):
                raise RuleError(f"emitter {d['label']}: jsonl sink is a path or {{path: ..., project: <field>}}")
        elif kinds == {"jsonl"} and not (isinstance(d["sink"]["jsonl"], str) and d["sink"]["jsonl"]):
            raise RuleError(f"emitter {d['label']}: jsonl sink is a path or {{path: ..., project: <field>}}")
        if "command" in kinds and not (d["sink"]["command"] or {}).get("argv"):
            raise RuleError(f"emitter {d['label']}: command sink needs argv")
        if "alertmanager" in kinds:
            a = d["sink"]["alertmanager"]
            need = [f for f in ("url", "alertname", "severity") if not a.get(f)]
            if need:
                raise RuleError(f"emitter {d['label']}: alertmanager sink needs {need}")
        if "graph" in kinds:
            g = d["sink"]["graph"]
            import graph_sink
            vocabulary = g.get("vocabulary", graph_sink.DEFAULT_VOCABULARY)
            if not isinstance(vocabulary, str) or vocabulary not in graph_sink.VOCABULARIES:
                raise RuleError(f"emitter {d['label']}: invalid graph vocabulary")
            need = [f for f in ("severity", "action", "condition", "comment") if not g.get(f)]
            if need:
                raise RuleError(f"emitter {d['label']}: graph sink needs the Reaction fields {need}")
        if "resolve_event" in d:
            raise RuleError("use the received-firing resolve_recovery protocol")
        for option in ("generation_event_ids", "missing_is_from"):
            if option in d and type(d[option]) is not bool:
                raise RuleError(f"{option} must be a boolean")
        if d.get("missing_is_from") and not (d.get("resolve_recovery") and d.get("generation_event_ids")):
            raise RuleError("complete-inventory recovery requires resolve_recovery and generation_event_ids")
        renew = d.get("renew_interval_s", 0)
        if type(renew) is not int or renew < 0:
            raise RuleError("renew_interval_s must be a nonnegative integer")
        if renew and (d.get("trigger", "schedule") != "schedule" or "alertmanager" not in kinds
                      or not d.get("resolve_recovery") or not d.get("generation_event_ids")):
            raise RuleError("renewal requires a scheduled generation-bound recovering alert emitter")
        if renew:
            ttl = d["sink"]["alertmanager"].get("ttl_s", 86400)
            if type(ttl) is not int or not parse_duration(d["schedule"]) <= renew < ttl:
                raise RuleError("renewal interval must fit schedule and finite alert TTL")
        drain = d.get("drain_interval_s", 300)
        if type(drain) is not int or not 0 <= drain <= 86400:
            raise RuleError("drain_interval_s must be an integer 0..86400")
        recovery = d.get("resolve_recovery", False)
        if not isinstance(recovery, bool) or (recovery and ({"command", "camayoc-command"} & kinds
                                                             or d.get("trigger") == "external")):
            raise RuleError("recovery must be boolean and requires a verdict emitter without a command sink")
        backlog = d.get("directive_backlog_jsonl")
        if "directive_backlog_jsonl" in d:
            if (not isinstance(backlog, str) or not backlog.strip() or d.get("from") != "NOT_LAPSED"
                    or d.get("to") != "LAPSED" or d.get("trigger") == "external"
                    or d.get("missing_is_from") or kinds == {"scheduled"}):
                raise RuleError("directive_backlog_jsonl requires a path and NOT_LAPSED to LAPSED observations")
            if kinds == {"jsonl"}:
                target = d["sink"]["jsonl"]
                if Path(backlog).resolve() == Path(target["path"] if isinstance(target, dict) else target).resolve():
                    raise RuleError("directive backlog requires a separate nonpaging file")
        e = emitter.Emitter(label=d["label"], command=list(d.get("command", [])),
                            interval_s=parse_duration(d["schedule"]), owner=d["owner"],
                            event=d.get("event", "unblocked"), timeout_s=int(d.get("timeout_s", 300)),
                            key=d.get("key", "item"),
                            from_verdict=d.get("from", emitter.BLOCKED),
                            to_verdict=d.get("to", emitter.UNBLOCKED),
                            baseline_emits=bool(d.get("baseline_emits", False)),
                            generation_event_ids=bool(d.get("generation_event_ids", False)),
                            missing_is_from=bool(d.get("missing_is_from", False)),
                            resolve_recovery=recovery, directive_backlog_jsonl=backlog,
                            change_driven=d.get("trigger", "schedule") == "changes",
                            externally_triggered=d.get("trigger", "schedule") == "external",
                            renew_interval_s=renew, drain_interval_s=drain)
        if d.get("trigger", "schedule") not in {"schedule", "changes", "external"}:
            raise RuleError("emitter trigger must be schedule, changes or external")
        if e.externally_triggered and d.get("baseline_emits") is not True:
            raise RuleError("external emitters require baseline_emits: true to retain their first event")
        if kinds == {"scheduled"}:
            from scheduled_sink_factory import validate_emitter
            try:
                validate_emitter(e)
            except ValueError as exc:
                raise RuleError(f"emitter {d['label']}: {exc}") from None
        out.append((e, d["sink"]))
    return out


def make_sink(e: emitter.Emitter, sink: dict, quipu_url: str):
    """The receiver for one emitter's events. The graph sink writes, so it is
    the one place chaski needs a quipu write credential: read from a file,
    never from the rules or the command line."""
    import emitter as em

    if set(sink) == {"scheduled"}:
        from scheduled_sink_factory import build
        return build(e, sink["scheduled"])
    if "jsonl" in sink:
        j = sink["jsonl"]
        if isinstance(j, dict):
            return em.JsonlSink(j["path"], project=j.get("project"))
        return em.JsonlSink(j)
    command = None
    if "camayoc-command" in sink:
        import camayoc_command_sink as ccs
        binding = sink["camayoc-command"]
        if not isinstance(binding, ccs.Binding):
            raise RuleError(f"emitter {e.label}: camayoc-command sink was not loaded through its declarations")
        command = ccs.CamayocCommandSink(e.label, binding)
        if set(sink) == {"camayoc-command"}:
            return command
    import graph_sink

    g = sink["graph"]
    token_file = g.get("token_file")
    token = Path(token_file).read_text().strip() if token_file else None
    reaction = {"label": e.label, "schedule": f"PT{e.interval_s}S", "owner": e.owner,
                "severity": g["severity"], "action": list(g["action"]),
                "condition": g["condition"], "comment": g["comment"]}
    if e.definition_tx is not None:
        reaction["definition_predicate"] = g["definition_predicate"]
    if e.externally_triggered:
        reaction.update(trigger_kind="event", event_types=e.event)
    graph = graph_sink.QuipuFiringSink(
        quipu_url, token, reaction,
        vocabulary=g.get("vocabulary", graph_sink.DEFAULT_VOCABULARY))
    if not {"command", "camayoc-command", "alertmanager"} & set(sink):
        return graph
    import alertmanager_sink

    # Order: graph (the firing exists), then the command (the domain work), then
    # Alertmanager (a person is told). Every member is idempotent on the event id.
    chain = [graph]
    if command is not None:
        chain.append(command)
    if "command" in sink:  # legacy: an operator argv, for adapters that are not yet commands
        import command_sink
        c = sink["command"]
        chain.append(command_sink.CommandSink(c["argv"], float(c.get("timeout_s", 120))))
    if "alertmanager" not in sink:
        return alertmanager_sink.ChainSink(chain)

    a = sink["alertmanager"]
    pw_file = a.get("password_file")
    password = Path(pw_file).read_text().strip() if pw_file else None
    am = alertmanager_sink.AlertmanagerSink(a["url"], a, e.label, user=a.get("user"), password=password,
                                            owner=e.owner)
    return alertmanager_sink.ChainSink([*chain, am])


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    if argv and argv[0] == "prime":
        # Orientation must not write a source-tree bytecode cache or enter custody.
        previous = sys.dont_write_bytecode
        sys.dont_write_bytecode = True
        try:
            from chaski_prime import main as prime_main
            return prime_main(argv[1:])
        finally:
            sys.dont_write_bytecode = previous
    if argv and argv[0] == "demo":
        from demo import main as demo_main
        return demo_main(argv[1:])
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0],
                                 epilog="For read-only agent orientation, run: chaski prime")
    add_version_argument(ap, "chaski")
    ap.add_argument("--quipu", required=True, help="quipu base URL")
    source = ap.add_mutually_exclusive_group(required=True)
    source.add_argument("--rules", type=Path)
    source.add_argument("--definitions", type=Path, help="named graph and trusted host bindings")
    ap.add_argument("--state", required=True, type=Path, help="event cursor file")
    ap.add_argument("--metrics-port", type=int, default=9481)
    ap.add_argument("--event-poll", type=int, default=MIN_EVENT_POLL_S,
                    help=f"seconds between event polls (floor {MIN_EVENT_POLL_S})")
    ap.add_argument("--once", action="store_true", help="evaluate every rule once, print metrics, exit")
    ap.add_argument("--emitters", type=Path, help="stage 2 emitters YAML (optional)")
    ap.add_argument("--emitter-db", type=Path, help="emitter state (default: beside --state)")
    ap.add_argument("--emitter-write-interval", type=float, default=10.0,
                    help="GLOBAL minimum seconds between sink writes, across all emitters")
    ap.add_argument("--adapter-drain-interval", type=float, default=600.0,
                    help="GLOBAL minimum seconds between incremental adapter drain ticks,"
                         " across all change-driven emitters")
    ap.add_argument("--request-budget-rate", type=float, default=0.0,
                    help="ONE process-wide quipu request budget in req/s;"
                         " 0 keeps the per-tick drain budget. Requires budget-capped adapters")
    ap.add_argument("--request-budget-burst", type=int, default=40,
                    help="token bucket size in requests; also the largest single reservation")
    ap.add_argument("--request-budget-max-window-rate", type=float, default=0.3,
                    help="refuse a rate/burst pair whose worst 15-minute window"
                         " (rate + burst/900) exceeds this many req/s")
    ap.add_argument("--adapter-call-requests", type=int, default=40,
                    help="hard request cap reserved for (and passed to) each adapter call")
    ap.add_argument("--reconcile", action=argparse.BooleanOptionalAction, default=True,
                    help="catch up after downtime by reconcile mode instead of replay"
                         " (only with the request budget, and only if every change emitter is eligible)")
    ap.add_argument("--reconcile-max-lag-tx", type=int, default=5000)
    ap.add_argument("--reconcile-max-backlog", type=int, default=5000)
    ap.add_argument("--reconcile-cooldown", type=int, default=86400,
                    help="seconds after a completed run before lag/backlog may trigger another")
    ap.add_argument("--changes-stream", action=argparse.BooleanOptionalAction, default=True,
                    help="use committed transaction stream (default); requires existing durable cursor")
    source_mode = ap.add_mutually_exclusive_group()
    source_mode.add_argument("--bind-change-source", type=Path,
                             help="explicit local transition: protected store_id/log_epoch JSON")
    source_mode.add_argument("--check-change-source", type=Path,
                             help="read-only preflight against protected store_id/log_epoch JSON")
    source_mode.add_argument("--init-change-inbox", action="store_true",
                             help="create an ABSENT change-driven inbox at the current Quipu head;"
                                  " delivers nothing and evaluates no rules")
    ap.add_argument("--change-source", type=Path,
                    help="with --init-change-inbox: bind this store_id/log_epoch JSON in the"
                         " same transaction")
    ap.add_argument("--expected-change-cursor", type=int,
                    help="exact existing cursor for the reviewed source-binding transition")
    args = ap.parse_args(argv)
    if args.definitions and args.emitters:
        ap.error("--definitions cannot be combined with file emitters")
    if args.change_source is not None and not args.init_change_inbox:
        ap.error('--change-source requires --init-change-inbox')
    if args.init_change_inbox:
        if args.expected_change_cursor is not None or args.once:
            ap.error('inbox initialization observes the head cursor and cannot evaluate rules')
        return _init_change_inbox(args, args.emitter_db or args.state.with_name("emitter.db"))
    if args.check_change_source is not None:
        if args.expected_change_cursor is not None or args.once:
            ap.error('source preflight cannot bind a cursor or evaluate rules')
        return _check_consumer_source(
            args.emitter_db or args.state.with_name("emitter.db"), args.check_change_source)
    if args.bind_change_source is not None:
        if args.expected_change_cursor is None or args.once:
            ap.error('source binding requires an exact cursor and cannot evaluate rules')
    elif args.expected_change_cursor is not None:
        ap.error('--expected-change-cursor requires --bind-change-source')
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    from consumer_lease import ConsumerLease, ConsumerLeaseError

    inbox = ((args.emitter_db or args.state.with_name("emitter.db"))
             if args.emitters or args.definitions or args.bind_change_source else None)
    if args.bind_change_source is not None and not inbox.is_file():
        ap.error('source binding requires existing inbox custody; no initialization')
    try:
        with ConsumerLease(args.state, inbox):
            if args.bind_change_source is not None:
                return _bind_consumer_source(args, inbox)
            return run_consumer(args)
    except ConsumerLeaseError as exc:
        LOG.error("%s", exc)
        return 2


def _check_consumer_source(inbox, identity_file):
    """Read existing custody without leases, initialization, rules or network."""
    import sqlite3
    from incremental import _source_identity
    from emitter import ProtocolError

    def refuse(reason):
        print(json.dumps({'status': 'REFUSED', 'reason': reason}))
        return 2

    try:
        with identity_file.open('rb') as file:
            raw = file.read(4097)
    except OSError:
        return refuse('identity_unreadable')
    if len(raw) > 4096:
        return refuse('identity_exceeds_budget')
    try:
        expected = _source_identity(json.loads(raw))
    except (ValueError, UnicodeError, ProtocolError):
        return refuse('identity_invalid')
    if not inbox.is_file():
        return refuse('missing_inbox')
    try:
        conn = sqlite3.connect(inbox.resolve().as_uri() + '?mode=ro', uri=True,
                               timeout=2, isolation_level=None)
        try:
            conn.execute('PRAGMA query_only=ON')
            conn.execute('BEGIN')
            row = conn.execute('SELECT tx FROM change_cursor WHERE id=1').fetchone()
            if row is None or type(row[0]) is not int or not 0 <= row[0] <= 9223372036854775807:
                return refuse('cursor_invalid')
            exists = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='change_source'").fetchone()
            if not exists:
                return refuse('source_unbound')
            # A read transaction keeps cursor and identity on one snapshot;
            # two rows suffice to refuse any ambiguous binding.
            rows = conn.execute('SELECT store_id,log_epoch FROM change_source LIMIT 2').fetchall()
            if len(rows) != 1:
                return refuse('source_ambiguous')
            try:
                bound = _source_identity(dict(zip(('store_id', 'log_epoch'), rows[0])))
            except ProtocolError:
                return refuse('source_invalid')
            if bound != expected:
                return refuse('source_mismatch')
            print(json.dumps({'status': 'READY', 'cursor': row[0], 'binding_matches': True}))
            return 0
        finally:
            conn.close()
    except (OSError, sqlite3.Error):
        return refuse('inbox_unreadable')


def _init_change_inbox(args, inbox):
    """Create an absent inbox at the observed head under both consumer leases.

    Reads no rules and no history, and writes no inbox, outbox or delivery row.
    A zero-length file holds no state (the lease itself creates one), so it
    counts as absent; any other existing path is refused, never reset.
    """
    import sqlite3
    import stat
    from consumer_lease import ConsumerLease, ConsumerLeaseError
    from emitter import ProtocolError
    from incremental import _source_identity, init_stream_inbox, observe_change_head

    def refuse(reason):
        print(json.dumps({'status': 'REFUSED', 'reason': reason}))
        return 2

    def absent():
        if any(Path(str(inbox) + suffix).exists() for suffix in ('-wal', '-journal', '-shm')):
            return False
        try:
            info = inbox.lstat()
        except FileNotFoundError:
            return True
        return stat.S_ISREG(info.st_mode) and info.st_size == 0

    identity = None
    if args.change_source is not None:
        try:
            with args.change_source.open('rb') as file:
                raw = file.read(4097)
        except OSError:
            return refuse('identity_unreadable')
        if len(raw) > 4096:
            return refuse('identity_exceeds_budget')
        try:
            identity = json.loads(raw)
            _source_identity(identity)
        except (ValueError, UnicodeError, ProtocolError):
            return refuse('identity_invalid')
    if not absent():
        return refuse('inbox_exists')
    try:
        with ConsumerLease(args.state, inbox):
            # Recheck under custody: another initializer may have finished first.
            if not absent():
                return refuse('inbox_exists')
            try:
                cursor = observe_change_head(Quipu(args.quipu), identity)
            except ProtocolError as exc:
                LOG.error("change head refused: %s", exc)
                return refuse('head_invalid')
            except (OSError, ValueError) as exc:
                LOG.error("change head UNKNOWN: %s", exc)
                return refuse('head_unavailable')
            conn = sqlite3.connect(inbox, isolation_level=None)
            try:
                init_stream_inbox(conn, cursor, identity)
            except (ProtocolError, sqlite3.Error) as exc:
                LOG.error("inbox initialization rolled back: %s", exc)
                return refuse('init_failed')
            finally:
                conn.close()
    except ConsumerLeaseError as exc:
        LOG.error("%s", exc)
        return refuse('lease_unavailable')
    print(json.dumps({'status': 'INITIALIZED', 'cursor': cursor}))
    return 0


def _bind_consumer_source(args, inbox):
    import sqlite3
    from incremental import bind_stream_source

    if not inbox.is_file():
        raise RuntimeError('source binding requires existing inbox custody')
    with args.bind_change_source.open('rb') as file:
        raw = file.read(4097)
    if len(raw) > 4096:
        raise RuntimeError('change source identity exceeds budget')
    conn = sqlite3.connect(inbox, isolation_level=None)
    try:
        bind_stream_source(conn, json.loads(raw), args.expected_change_cursor)
    finally:
        conn.close()
    print(json.dumps({'status': 'BOUND', 'cursor': args.expected_change_cursor}))
    return 0


def scheduled_jobs_config(path: Path) -> dict | None:
    """The rules file's ``scheduled_jobs:`` block; None (off) unless enabled: true."""
    doc = yaml.safe_load(path.read_text()) or {}
    if "scheduled_jobs" not in doc:
        return None  # absent: the module is not even imported
    from quipu_scheduled_jobs import config_block
    try:
        return config_block(doc)
    except ValueError as exc:
        raise RuleError(str(exc)) from None


def attach_scheduled_jobs(args, reactor, conf: dict) -> None:
    """Drive Quipu ScheduledJobs from the reactor's deadline heap (no new loop)."""
    import quipu_scheduled_jobs as qs
    from quipu_reactions import _knot_writer

    def query(sparql: str) -> list[dict]:
        from runtime_definitions import read_rows
        try:
            return read_rows(reactor.quipu, sparql)
        except ValueError as exc:
            raise qs.Unknown(str(exc)) from exc

    ledger = qs.SlotLedger(conf.get("state") or args.state.with_name("scheduled-jobs.db"))
    reactor.scheduled = qs.Runner(conf, query, _knot_writer({**conf, "quipu": args.quipu}),
                                  ledger, admit=reactor._admit_read)
    if reactor.change_feed is not None:
        reactor.change_feed.watch_graphs.add(conf["graph"])
    else:
        LOG.info("scheduled jobs: no change feed; job-graph edits load at the next due"
                 " wakeup or restart")


class GraphDefinitions:
    """Stage a full candidate before replacing the reactor's live timers and runners."""

    def __init__(self, reactor, host, conn, args):
        import emitter
        from incremental import AdapterBudget, ChangeFeed, SCHEMA

        self.reactor, self.host, self.conn = reactor, host, conn
        self.budget = emitter.WriteBudget(args.emitter_write_interval)
        self.drain = AdapterBudget(args.adapter_drain_interval)
        self.snapshot = None
        self.retry = float("inf")
        conn.executescript(SCHEMA)
        reactor.change_feed = ChangeFeed(reactor.quipu, [], conn=conn)
        reactor.change_feed.definition_graph = host["graph"]
        reactor.definitions = self

    def refresh(self, now):
        import emitter
        from incremental import ChangeRunner
        from runtime_definitions import load

        reactor = self.reactor
        staged, runners = [], []
        old = {r.emitter.label: r for r in reactor.runners}
        configs = {e.label: sink for e, sink in self.snapshot.emitters} if self.snapshot else {}
        try:
            candidate = load(reactor.quipu, self.host, self.snapshot)
            for source, sink_config in candidate.emitters:
                current = old.get(source.label)
                if current and current.emitter == source and configs[source.label] == sink_config:
                    runners.append(current)
                    continue
                sink = make_sink(source, sink_config, reactor.quipu.base)
                staged.append(sink)
                runners.append(ChangeRunner(source, self.conn, sink, self.budget, self.drain, stage=True)
                               if source.change_driven else emitter.Runner(source, self.conn, sink, self.budget))
            retired = [r for r in reactor.runners if r not in runners]
            for runner in retired:
                if self.conn.execute("SELECT 1 FROM outbox o WHERE emitter=? AND delivered_at IS NULL AND "
                                     + emitter.undisposed("o") + " LIMIT 1", (runner.emitter.label,)).fetchone():
                    raise ValueError("pending delivery still needs previous sink")
            with self.conn:
                self.conn.execute("BEGIN IMMEDIATE")
                for runner in runners:
                    if runner.emitter.change_driven and old.get(runner.emitter.label) is not runner:
                        runner.activate_subscription()
        except Exception as exc:
            LOG.warning("definition read UNKNOWN, keeping previous definitions (%s)", type(exc).__name__)
            self.retry = now + reactor.event_poll_s
            reactor.deadlines.set(("definitions", ""), self.retry)
            _close_sinks(staged)
            return False

        with reactor.lock:
            self.snapshot = candidate
            self.retry = float("inf")
            reactor.deadlines.cancel(("definitions", ""))
            for label in reactor._rules:
                reactor.deadlines.cancel(("rule", label))
            reactor.rules = candidate.rules
            reactor._rules = {}
            reactor.states = {r.label: reactor.states.get(r.label, RuleState()) for r in candidate.rules}
            for rule in candidate.rules:
                reactor.update_rule(rule)
            for runner in retired:
                reactor.deadlines.cancel(("runner", runner.emitter.label))
            reactor.runners = runners
            reactor._runner_by_label = {r.emitter.label: r for r in runners}
            reactor.change_feed.runners = [r for r in runners if r.emitter.change_driven]
            for runner in runners:
                if old.get(runner.emitter.label) is not runner:
                    reactor.deadlines.set(("runner", runner.emitter.label), now)
        _close_sinks([r.sink for r in retired])
        return True


def run_graph_consumer(args):
    import emitter

    if args.request_budget_rate:
        raise RuleError("graph definitions do not yet support budgeted adapters")
    host = yaml.safe_load(args.definitions.read_text())
    reactor = Reactor(Quipu(args.quipu), [], args.state, args.event_poll)
    conn = emitter.connect(args.emitter_db or args.state.with_name("emitter.db"))
    try:
        runtime = GraphDefinitions(reactor, host, conn, args)
        if (not args.once and not args.changes_stream
                and not conn.execute("SELECT tx FROM change_cursor WHERE id=1").fetchone()):
            # Establish the poll cursor before reading so a concurrent edit is replayed.
            reactor.change_feed.poll()
            if not reactor.change_feed.ready:
                LOG.error("definition change cursor UNKNOWN")
                return 2
        if not runtime.refresh(time.time()):
            return 2
        scheduled = scheduled_jobs_config(args.definitions)
        if scheduled:
            attach_scheduled_jobs(args, reactor, scheduled)
        return _serve_consumer(args, reactor, reactor.rules)
    finally:
        try:
            if reactor.change_stream is not None:
                reactor.change_stream.close()
            _close_sinks([r.sink for r in reactor.runners])
        finally:
            conn.close()


def run_consumer(args) -> int:
    """Enter only after both persistent cursor and inbox custody are held."""
    if getattr(args, "definitions", None):
        return run_graph_consumer(args)
    LOG.warning("file rule and emitter configuration is deprecated, migrate to --definitions")
    rules = load_rules(args.rules)
    scheduled = scheduled_jobs_config(args.rules)
    reactor = Reactor(Quipu(args.quipu), rules, args.state, args.event_poll)
    conn, sinks = None, []
    try:
        if args.emitters:
            import emitter

            conn = emitter.connect(args.emitter_db or args.state.with_name("emitter.db"))
            budget = emitter.WriteBudget(args.emitter_write_interval)  # ONE, shared by all
            from incremental import AdapterBudget, ChangeFeed, ChangeRunner, DescribeFailed

            drain = AdapterBudget(args.adapter_drain_interval)  # ONE, shared by change emitters
            rate = getattr(args, "request_budget_rate", 0.0) or 0.0
            if rate < 0:
                raise RuleError("--request-budget-rate must be >= 0 (0 disables the global budget)")
            requests = None
            if rate > 0:
                import reconcile
                requests = reconcile.RequestBudget(conn, rate, args.request_budget_burst,
                                                   max_window_rate=args.request_budget_max_window_rate)
                reactor.request_budget = requests
                budget = reconcile.BudgetedWrite(budget, requests)
            for e, definition in load_emitters(args.emitters):
                if requests is not None and not e.change_driven:
                    raise RuleError(f"emitter {e.label}: the global request budget admits only"
                                    " change-driven emitters with budget-capped adapters")
                sink = make_sink(e, definition, args.quipu)
                sinks.append(sink)  # retain custody even if runner construction fails
                try:
                    reactor.runners.append(
                        ChangeRunner(e, conn, sink, budget, drain, request_budget=requests,
                                     call_requests=args.adapter_call_requests) if e.change_driven and requests
                        else ChangeRunner(e, conn, sink, budget, drain) if e.change_driven
                        else emitter.Runner(e, conn, sink, budget))
                except DescribeFailed as exc:
                    # One adapter's failed probe suspends that emitter only; the
                    # process and every other emitter keep running. The gauge
                    # below alerts until a restart describes it successfully.
                    reactor.suspended_emitters[e.label] = exc.reason
                    LOG.error("emitter %s SUSPENDED: %s", e.label, exc)
            changing = [r for r in reactor.runners if r.emitter.change_driven]
            if changing:
                reactor.change_feed = ChangeFeed(reactor.quipu, changing)
                reactor.change_feed.request_budget = requests
                if requests is not None and args.reconcile:
                    import reconcile
                    reactor.reconciler = reconcile.Reconciler(
                        conn, reactor.change_feed, changing, requests,
                        max_lag_tx=args.reconcile_max_lag_tx, max_backlog=args.reconcile_max_backlog,
                        cooldown_s=args.reconcile_cooldown, page_requests=args.adapter_call_requests)
                    if not reactor.reconciler.is_eligible:
                        LOG.warning("reconcile mode DISABLED: emitters without the contract: %s",
                                    ", ".join(reactor.reconciler.blocking))
        if scheduled is not None:
            attach_scheduled_jobs(args, reactor, scheduled)
        return _serve_consumer(args, reactor, rules)
    finally:
        # Drain before releasing ConsumerLease; pending outbox rows remain
        # unacknowledged until their next delivery verifies the result.
        try:
            _close_sinks(sinks)
        finally:
            if conn is not None:
                conn.close()


def _close_sinks(sinks):
    error = None
    for sink in reversed(sinks):
        try:
            close = getattr(sink, 'close', None)
            if close is not None:
                close()
        except Exception as exc:
            if error is None:
                error = exc
    if error is not None:
        raise error


def _serve_consumer(args, reactor, rules):
    LOG.info("chaski: %d rule(s), event poll %ds", len(rules), reactor.event_poll_s)
    if args.once:
        now = time.time()
        for rule in rules:
            reactor.evaluate(rule, now)
        if reactor.scheduled is not None:
            reactor.scheduled.step(now)
        print(reactor.metrics(), end="")
        return 0
    if args.changes_stream and reactor.change_feed is not None:
        from change_stream import ChangeStream
        row = reactor.change_feed.conn.execute("SELECT tx FROM change_cursor WHERE id=1").fetchone()
        if row is None:
            raise RuntimeError("stream requires an explicitly bootstrapped durable cursor; no tail reset")
        from incremental import require_stream_source
        require_stream_source(reactor.change_feed.conn)
        # Existing custody is the resume point. A startup GET could both poll
        # and move that point before the stream had delivered anything.
        reactor.change_feed.cursor_tx = row[0]
        reactor.change_feed.ready = True
        if getattr(reactor, "request_budget", None) is not None:
            reactor.change_stream = ChangeStream(reactor.quipu, row[0], budgeted=True)
        else:
            reactor.change_stream = ChangeStream(reactor.quipu, row[0])
    serve_metrics(reactor, args.metrics_port)
    shutdown = threading.Event()
    while True:
        reactor.tick(time.time())
        timeout = reactor.wait_timeout(time.time())
        if reactor.change_stream is not None:
            reactor.change_stream.wait(timeout)
        else:
            shutdown.wait(timeout)


if __name__ == "__main__":
    raise SystemExit(main())
