"""Durable fact-change inbox and bounded, deadline-driven verdict evaluation.

Cursor advancement and inbox insertion are one transaction. Inbox acknowledgement,
deadlines, verdicts and outbox insertion are another. A crash can replay work but
cannot skip it. Reconciliation only discovers keys; evaluation drains in batches
so a daily reconciliation never monopolizes the reactor with a population scan.
"""
from __future__ import annotations

import hashlib
import json
import logging
import math
import re
import sqlite3
import subprocess
import time
import urllib.parse
from datetime import datetime

from adapter_stderr import RequestCapRefused, adapter_failure, redact
from adapter_process import run as run_process
from change_stream import StagedRecords
from emitter import DELIVER_PER_TICK, ProtocolError, Runner, deliver_pending, observe, queue_recoveries

try:
    import activity_copy
except ModuleNotFoundError as exc:
    # Some installations copy a fixed list of files. Following changes must not
    # depend on this one: a copy the cursor passed without it reads as UNKNOWN.
    if exc.name != "activity_copy":
        raise
    activity_copy = None

LOG = logging.getLogger("chaski.changes")
_DEADLINE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
                       r"(?:[.][0-9]{1,9})?(?:Z|[+-][0-9]{2}:[0-5][0-9])")
TYPE = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type"
BATCH = 2
# A failed adapter tick (e.g. a Quipu read that timed out) retries after an
# exponential back-off: base (at least the drain bound), doubling per
# consecutive failure, capped. The change inbox keeps the work meanwhile.
UNKNOWN_BACKOFF_BASE_S = 60
UNKNOWN_BACKOFF_MAX_S = 3600


def _valid_deadline(value):
    if not _DEADLINE.fullmatch(value):
        return False
    try:
        datetime.fromisoformat(value)
    except ValueError:
        return False
    return True


def unknown_backoff(failures: int, drain_interval_s: float = 0) -> float:
    base = max(UNKNOWN_BACKOFF_BASE_S, drain_interval_s or 0)
    return min(UNKNOWN_BACKOFF_MAX_S, base * 2 ** min(max(failures, 1) - 1, 16))


SCHEMA = """
CREATE TABLE IF NOT EXISTS change_cursor (id INTEGER PRIMARY KEY CHECK(id=1), tx INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS change_inbox (
 emitter TEXT NOT NULL, tx INTEGER NOT NULL, seq INTEGER NOT NULL, payload TEXT NOT NULL,
 PRIMARY KEY(emitter,tx,seq));
-- Look up all changes for selected entities. Batch selection uses the maintained
-- frontier below; grouping this index on every tick would still scan the inbox.
CREATE INDEX IF NOT EXISTS change_inbox_entity
 ON change_inbox(emitter,json_extract(payload,'$.entity'),tx,seq);
CREATE TABLE IF NOT EXISTS adapter_deadlines (
 emitter TEXT NOT NULL, item TEXT NOT NULL, due REAL NOT NULL, priority INTEGER NOT NULL DEFAULT 1,
 PRIMARY KEY(emitter,item));
CREATE TABLE IF NOT EXISTS adapter_reconcile (
 emitter TEXT PRIMARY KEY, last_success REAL NOT NULL);
CREATE TABLE IF NOT EXISTS adapter_subscription (
 emitter TEXT PRIMARY KEY, digest TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS adapter_deadlines_due ON adapter_deadlines(emitter,due);
CREATE TABLE IF NOT EXISTS adapter_call_cost (
 emitter TEXT NOT NULL, kind TEXT NOT NULL,
 minimum INTEGER NOT NULL CHECK(minimum > 0),
 measured INTEGER CHECK(measured IS NULL OR measured > 0),
 PRIMARY KEY(emitter,kind));
"""


INBOX_PROJECTION = """
CREATE INDEX IF NOT EXISTS change_inbox_entity_seq
 ON change_inbox(emitter,json_extract(payload,'$.entity'),seq);
CREATE TABLE change_inbox_frontier (
 emitter TEXT NOT NULL, entity TEXT NOT NULL, min_tx INTEGER NOT NULL, min_seq INTEGER NOT NULL,
 PRIMARY KEY(emitter,entity));
CREATE INDEX change_inbox_frontier_order ON change_inbox_frontier(emitter,min_tx,min_seq,entity);
CREATE TABLE change_inbox_counts (emitter TEXT PRIMARY KEY, pending INTEGER NOT NULL);
INSERT INTO change_inbox_frontier
 SELECT emitter,json_extract(payload,'$.entity'),MIN(tx),MIN(seq) FROM change_inbox
 WHERE json_extract(payload,'$.entity') IS NOT NULL GROUP BY emitter,json_extract(payload,'$.entity');
INSERT INTO change_inbox_counts SELECT emitter,COUNT(*) FROM change_inbox GROUP BY emitter;
CREATE TRIGGER change_inbox_projection_insert AFTER INSERT ON change_inbox BEGIN
 INSERT INTO change_inbox_counts VALUES (NEW.emitter,1)
 ON CONFLICT(emitter) DO UPDATE SET pending=pending+1;
 INSERT INTO change_inbox_frontier
 SELECT NEW.emitter,json_extract(NEW.payload,'$.entity'),NEW.tx,NEW.seq
 WHERE json_extract(NEW.payload,'$.entity') IS NOT NULL
 ON CONFLICT(emitter,entity) DO UPDATE SET
 min_tx=MIN(min_tx,excluded.min_tx), min_seq=MIN(min_seq,excluded.min_seq);
END;
CREATE TRIGGER change_inbox_projection_delete AFTER DELETE ON change_inbox BEGIN
 UPDATE change_inbox_counts SET pending=pending-1 WHERE emitter=OLD.emitter;
 DELETE FROM change_inbox_frontier WHERE emitter=OLD.emitter AND entity=json_extract(OLD.payload,'$.entity');
 INSERT INTO change_inbox_frontier
 SELECT OLD.emitter,json_extract(OLD.payload,'$.entity'),
 (SELECT MIN(tx) FROM change_inbox INDEXED BY change_inbox_entity
  WHERE emitter=OLD.emitter AND json_extract(payload,'$.entity')=json_extract(OLD.payload,'$.entity')),
 (SELECT MIN(seq) FROM change_inbox INDEXED BY change_inbox_entity_seq
  WHERE emitter=OLD.emitter AND json_extract(payload,'$.entity')=json_extract(OLD.payload,'$.entity'))
 WHERE EXISTS (SELECT 1 FROM change_inbox INDEXED BY change_inbox_entity
  WHERE emitter=OLD.emitter AND json_extract(payload,'$.entity')=json_extract(OLD.payload,'$.entity'));
END;
CREATE TABLE change_inbox_projection_version (version INTEGER PRIMARY KEY CHECK(version=1));
INSERT INTO change_inbox_projection_version VALUES (1);
"""


def prepare_inbox_projection(conn):
    """Backfill once without changing retained inbox rows or their cursor.

    Index construction/backfill is an explicit startup migration cost. Thereafter
    INSERT/DELETE triggers maintain the frontier and count in the writer's own
    transaction, including when an older binary is used for rollback.
    """
    if conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                    "AND name='change_inbox_projection_version'").fetchone():
        return
    try:
        conn.executescript("BEGIN IMMEDIATE;\n" + INBOX_PROJECTION + "\nCOMMIT;")
    except BaseException:
        if conn.in_transaction:
            conn.rollback()
        raise


def call(emitter, request=None):
    flag = "--describe" if request is None else "--changes"
    proc = run_process([*emitter.command, flag], input=json.dumps(request) if request is not None else None,
                       timeout=emitter.timeout_s)
    if proc.returncode:
        raise adapter_failure(proc.returncode, proc.stderr)
    out = json.loads(proc.stdout)
    if not isinstance(out, dict) or out.get("version") != 1:
        raise ProtocolError("expected incremental adapter protocol version 1")
    return out


class DescribeFailed(ProtocolError):
    """One emitter's --describe probe failed at startup.

    The caller suspends that emitter and keeps the process and every other
    emitter running. `reason` is a bounded metric label: exit, timeout,
    unparseable or unavailable. The message never carries raw adapter output.
    """

    def __init__(self, label, reason, detail):
        super().__init__(f"emitter {label}: --describe failed ({reason}): {detail}")
        self.label, self.reason, self.detail = label, reason, detail


def describe(emitter):
    """Run and validate one emitter's --describe probe, or raise DescribeFailed."""
    try:
        subscription = call(emitter)
        attributes = strings(subscription.get("attributes"))
        graphs = strings(subscription.get("graphs"))
        types = strings(subscription.get("types", []))
    except subprocess.TimeoutExpired:
        raise DescribeFailed(emitter.label, "timeout", f"no answer within {emitter.timeout_s}s") from None
    except ValueError as exc:  # JSON decode and protocol violations
        raise DescribeFailed(emitter.label, "unparseable", str(exc)) from None
    except OSError as exc:
        raise DescribeFailed(emitter.label, "unavailable", str(exc)) from None
    except RuntimeError as exc:  # nonzero exit or capture overflow; already redacted
        raise DescribeFailed(emitter.label, "exit", str(exc)) from None
    return subscription, attributes, graphs, types


def strings(value):
    if not isinstance(value, list) or any(not isinstance(v, str) or not v for v in value):
        raise ProtocolError("expected a list of nonempty strings")
    return set(value)


class AdapterBudget:
    """ONE drain budget shared by every change-driven emitter in the
    process. Each emitter's own drain_interval_s bounds that emitter only; with
    several change emitters the per-emitter bounds add up. This budget admits at
    most one adapter drain tick per `interval_s` across all of them, and a failed
    tick spends it like a successful one so an adapter error storm stays bounded."""

    def __init__(self, interval_s: float):
        self.interval_s = interval_s
        self._last = float("-inf")

    def due(self) -> float:
        return self._last + self.interval_s

    def ready(self, now: float) -> bool:
        return now >= self.due()

    def spend(self, now: float) -> None:
        self._last = now


class NotAdmitted(Exception):
    """The global request budget did not admit this call now (not a failure)."""

    def __init__(self, reason="tokens"):
        super().__init__(reason)
        self.reason = reason


class ChangeRunner(Runner):
    # Defaults for runners built without __init__ (fixtures); __init__ overrides.
    request_budget = None
    call_requests = 40
    max_batch = 50
    paused = False
    suspended = False
    batch = BATCH
    cost_per_item = None
    adapter_budget = None
    _waiting_since = {}
    _min_cost: dict = {}      # rebound, never mutated, so the class default stays empty
    _measured_cost: dict = {}  # rebound, never mutated, so the class default stays empty
    not_admitted: dict = {}   # rebound, never mutated, so the class default stays empty
    deadline_conflicts = 0
    deadline_write_failures = 0
    _started_at = 0.0
    # after this many consecutive live evaluations while reconcile
    # work is due, one reconcile batch runs (a bounded share, not strict priority).
    RECONCILE_EVERY = 4

    def __init__(self, emitter, conn, sink, budget=None, adapter_budget=None,
                 request_budget=None, call_requests=40, max_batch=50, *, stage=False, deadline_stream=None):
        self.deadline_stream = deadline_stream
        self.emitter = emitter
        self.adapter_budget = adapter_budget
        # with a global request budget every adapter call pre-reserves
        # `call_requests` tokens and passes that hard cap to the adapter; the bucket,
        # not the per-emitter drain interval, bounds the load.
        self.request_budget = request_budget
        self.call_requests = call_requests
        self.max_batch = max_batch
        self.paused = False      # set by the reactor while reconcile mode discovers
        self.suspended = False   # an adapter broke its cost contract; UNKNOWN until restart
        self.batch = BATCH
        self._reconcile_retry_limit = None
        self._reconcile_growth_limit = None
        self.cost_per_item = None
        self._kind_cost = {}      # call kind -> EWMA of the settled request cost
        # Per-kind one-item floor, restored from emitter.db below. A successful
        # measurement and a refusal's lower bound remain distinct.
        self._min_cost = {}
        # Only a one-item SUCCESS measures; a failure infers "at least" (see _call).
        self._measured_cost = {}
        self._live_streak = 0     # consecutive live evaluations with reconcile work due
        # refusals were silent, so "0 crashes" read as healthy while no
        # emitter ran. Count them by reason, and remember when the current wait began.
        self.not_admitted = {}
        self._waiting_since = {}
        self._started_at = time.time()
        conn.executescript(SCHEMA)
        for kind, minimum, measured in conn.execute(
                "SELECT kind,minimum,measured FROM adapter_call_cost WHERE emitter=?",
                (emitter.label,)):
            if (kind not in ("evaluate", "route") or type(minimum) is not int or minimum < 1
                    or (measured is not None and (type(measured) is not int or measured < 1))):
                raise ProtocolError("invalid persisted adapter call cost")
            self._min_cost[kind] = minimum
            if measured is not None:
                self._measured_cost[kind] = measured
        prepare_inbox_projection(conn)
        self.subscription, self.attributes, self.graphs, self.types = describe(emitter)
        if request_budget is not None:
            if self.subscription.get("budget_cap") != 1:
                raise ProtocolError(f"emitter {emitter.label}: the global request budget needs an"
                                    " adapter that declares budget_cap (a hard request cap)")
            if type(call_requests) is not int or not 1 <= call_requests <= request_budget.burst:
                raise ProtocolError("call_requests must be 1..burst")
            if type(max_batch) is not int or max_batch < 1:
                raise ProtocolError("max_batch must be a positive integer")
        self.retry_at = 0.0
        self.unknown_streak = 0   # consecutive failed ticks; drives the back-off
        self.last_drain = float("-inf")
        if not stage:
            self._reconcile_on_new_subscription(conn, emitter.label)
        super().__init__(emitter, conn, sink, budget)

    def activate_subscription(self):
        """Apply staged subscription changes inside the owner's transaction."""
        self._reconcile_on_new_subscription(self.conn, self.emitter.label, commit=False)

    def _reconcile_on_new_subscription(self, conn, label, *, commit=True):
        """A changed subscription reconciles at once, not on the daily pass.

        Changes to an attribute the OLD subscription did not include were
        consumed while the old adapter ran and the cursor moved past them, so
        nothing routes them again. Measured 2026-10-08: 68
        WorkItems gained a newly subscribed attribute, 20 of them due, and
        chaski saw none of them for most of a day. Forgetting the last
        reconcile makes the next tick rediscover every candidate; the
        verdict/outbox state keeps that idempotent. Also true on the first start
        after this change, where no digest has been stored yet."""
        definition = self.subscription
        if getattr(self.emitter, "resolve_recovery", False):
            definition = {"subscription": definition, "resolve_recovery": True}
        if emitter_tx := getattr(self.emitter, "definition_tx", None):
            definition = {"subscription": definition, "definition_tx": emitter_tx}
        digest = hashlib.sha256(json.dumps(definition, sort_keys=True).encode()).hexdigest()
        row = conn.execute("SELECT digest FROM adapter_subscription WHERE emitter=?", (label,)).fetchone()
        if row and row[0] == digest:
            return
        conn.execute("DELETE FROM adapter_reconcile WHERE emitter=?", (label,))
        conn.execute("INSERT OR REPLACE INTO adapter_subscription VALUES (?,?)", (label, digest))
        if commit:
            conn.commit()

    def accepts(self, record):
        if record["graph"] not in self.graphs:
            return False
        if record["attribute"] in self.attributes:
            return True
        return record["attribute"] == TYPE and any(
            isinstance(record.get(k), dict) and record[k].get("ref") in self.types
            for k in ("value", "old_value"))

    def _cap(self, now):
        """The hard cap for one call: call_requests, but never more than the bucket
        can actually reach. FEED/SINK traffic held the bucket at
        <= 20 tokens while a first call reserved 40, so it was never admitted."""
        rb = self.request_budget
        if rb is None or now is None:
            return self.call_requests
        return max(1, min(self.call_requests, rb.attainable(now)))

    def _starved(self, kind, now):
        """Overdue for a turn: the next call is one minimal batch that
        skips the priority wait (as the reconcile class's guard does)."""
        return (self.request_budget is not None and kind in self._waiting_since
                and now - self._waiting_since[kind] >= self.request_budget.turn_after)

    def _limit(self, kind, base, now):
        """Size a batch to the cap the way _adapt_batch does: a measured per-item
        cost fills ~80% of the cap; with no measurement yet, scale the default
        batch down by the cap's share of call_requests. A starved call sends one."""
        if self.request_budget is None:
            return base
        if self._starved(kind, now):
            return 1
        cap = self._cap(now)
        if self._min_cost.get(kind, 0) >= cap:
            return 1   # one item already needs the whole cap
        if kind == "evaluate" and self.cost_per_item is not None:
            return max(1, min(base, int(cap * 0.8 // self.cost_per_item)))
        if self._kind_cost.get(kind) is None and cap < self.call_requests:
            return max(1, base * cap // self.call_requests)
        return base

    @property
    def stranded(self):
        """A proven one-item floor cannot fit the burst; token waits do not count."""
        return self.request_budget is not None and any(
            floor > self.request_budget.burst for floor in self._min_cost.values())

    def _reservation(self, kind, items=None, now=None, *, reconcile_retry=False):
        """Requests to pre-reserve for one call of this kind.

        The reservation is also the hard cap passed to the adapter, so the bucket
        still never pays for more than it reserved. Sized from the measured cost
        of the same kind of call with 25% headroom, never above call_requests; the
        first call of a kind, and the call after any failure, reserve the full cap.
        Reserving the full cap for every call held ~2.6x the tokens actually spent
        and starved the drain behind them. An evaluation scales with its batch,
        which _adapt_batch grows, so it reserves per item for the batch it sends."""
        # A live success can repopulate the shared estimate between attempts.
        # Keep the usual post-failure cap for the smaller reconcile probe.
        estimate = self._cap(now) if reconcile_retry else self._estimate(kind, items, now)
        if self.request_budget.draining and self._starved(kind, now):
            estimate = min(estimate, self.request_budget.turn_cap)
        return self._floored(kind, estimate)

    def _estimate(self, kind, items, now):
        cap = self._cap(now)
        if kind == "evaluate" and items and self.cost_per_item is not None and kind in self._kind_cost:
            return max(1, min(cap, math.ceil(self.cost_per_item * items * 1.25)))
        ewma = self._kind_cost.get(kind)
        if ewma is None:
            return cap
        return max(1, min(cap, math.ceil(ewma * 1.25)))

    def _floored(self, kind, reserve):
        """Never reserve below a measured one-item cost. The cap
        bounds what a call is SIZED to; it can not make one item cheaper, and a
        call capped below its item's cost fails on every retry (a livelock that
        burns its reservation each time). Clamped to the burst for due()."""
        c = self._min_cost.get(kind)
        if c is None:
            return reserve
        return max(reserve, min(c, self.request_budget.burst))

    def _persist_min_cost(self, kind):
        # The same emitter.db as the request bucket; commit before another call
        # can use this floor. No token credit or deadline acknowledgement here.
        self.conn.execute(
            "INSERT INTO adapter_call_cost VALUES (?,?,?,?) ON CONFLICT(emitter,kind) "
            "DO UPDATE SET minimum=excluded.minimum, measured=excluded.measured",
            (self.emitter.label, kind, self._min_cost[kind], self._measured_cost.get(kind)))

    def _learn_min_cost(self, kind, cost):
        """A one-item success MEASURED the cost of one item of this kind."""
        prev = self._measured_cost.get(kind)
        self._min_cost = {**self._min_cost, kind: cost}
        self._measured_cost = {**self._measured_cost, kind: cost}
        self._persist_min_cost(kind)
        if cost > self.call_requests and prev != cost:
            LOG.error("incremental emitter %s CONFIGURATION ERROR: one %s item costs %d requests (measured),"
                      " more than call_requests=%d; it is reserved at %d, above the configured cap."
                      " Raise call_requests (chaski_emitter_min_call_cost)",
                      self.emitter.label, kind, cost, self.call_requests, cost)

    def _infer_min_cost(self, kind, reserve):
        """A one-item call failed under a hard cap of `reserve`. The adapter's error
        is untyped (a Quipu 5xx, a timeout and cap exhaustion all exit nonzero), so
        this is only a hint that the item MAY need more: reserve one more next time.
        It is clamped to the burst, so a run of transient failures can at worst make
        the kind wait for a full bucket; it can never strand it. It is not a
        configuration error and is not exported: only a measured cost is."""
        floor = min(reserve + 1, self.request_budget.burst)
        if floor <= self._min_cost.get(kind, 0):
            return
        self._min_cost = {**self._min_cost, kind: floor}
        self._persist_min_cost(kind)
        LOG.warning("incremental emitter %s: a one-item %s call failed under a cap of %d;"
                    " the next one reserves at least %d%s", self.emitter.label, kind, reserve, floor,
                    " (the whole burst: if it still fails, one item needs more than the burst)"
                    if floor == self.request_budget.burst else "")

    def _call(self, cls, request, now, kind="evaluate"):
        """One adapter call, pre-reserved against the global budget when it exists."""
        rb = self.request_budget
        if rb is None:
            return call(self.emitter, request)
        units = len(request.get("items") or ()) or len(
            {c.get("entity") for c in request.get("route") or () if isinstance(c, dict)})
        from reconcile import RECONCILE
        retry = cls == RECONCILE and self._reconcile_retry_limit is not None
        reserve = self._reservation(kind, units, now, reconcile_retry=retry)
        starved = self._starved(kind, now)
        c = self._min_cost.get(kind)
        # A typed refusal can prove that one item exceeds the whole burst.
        # Retain its work and report admission failure without spending again.
        reason = ("cost_exceeds_cap" if c is not None and c > rb.burst else
                  rb.reserve(cls, reserve, now, starved=starved, caller=(self.emitter.label, kind),
                             floor=starved))
        if reason == "tokens" and c is not None and c > self._cap(now):
            reason = "cost_exceeds_cap"   # waiting for tokens >= c, not calling and failing
        if reason is not None:
            self.not_admitted = {**self.not_admitted, reason: self.not_admitted.get(reason, 0) + 1}
            if kind not in self._waiting_since:
                self._waiting_since = {**self._waiting_since, kind: now}
                LOG.info("incremental emitter %s not admitted (%s): %s call needs %d of %.1f tokens",
                         self.emitter.label, reason, kind, reserve, rb.tokens)
            else:
                LOG.debug("incremental emitter %s not admitted (%s), waiting %.0fs",
                          self.emitter.label, reason, now - self._waiting_since[kind])
            raise NotAdmitted(reason)
        if starved:
            LOG.warning("incremental emitter %s starved %.0fs; one minimal %s call admitted (%d requests)",
                        self.emitter.label, now - self._waiting_since[kind], kind, reserve)
        self._waiting_since.pop(kind, None)
        # A failed call keeps its whole reservation: an error storm stays bounded.
        try:
            out = call(self.emitter, dict(request, budget={"max_requests": reserve}))
        except Exception as error:
            rb.adapter_accounting_unknown()
            self._kind_cost.pop(kind, None)   # the next call of this kind reserves the full cap
            if (cls == RECONCILE and units > 1 and isinstance(error, RequestCapRefused)
                    and error.cap == reserve):
                # The attainable cap may have cut the actual call far below
                # self.batch. Restart at most at the cold batch size, strictly
                # smaller than the failed prefix. Keep the original deadlines.
                self._reconcile_retry_limit = min(BATCH, units // 2)
            if units == 1:
                # A typed cap refusal gives a lower bound; other failures remain
                # ambiguous. Only a successful call gives a measured cost.
                if isinstance(error, RequestCapRefused) and error.cap == reserve:
                    self._min_cost = {**self._min_cost, kind: max(
                        self._min_cost.get(kind, 0), error.required)}
                    self._persist_min_cost(kind)
                    LOG.warning("incremental emitter %s: deterministic %s cap refusal; "
                                "one item needs at least %d requests (burst %d)",
                                self.emitter.label, kind, error.required, rb.burst)
                else:
                    self._infer_min_cost(kind, reserve)
            raise
        before = rb.violations.get(self.emitter.label, 0)
        self._last_cost = rb.settle(reserve, out.get("cost"), self.emitter.label)
        if rb.violations.get(self.emitter.label, 0) > before:
            self.suspended = True
            raise ProtocolError(f"emitter {self.emitter.label} broke its request-cost contract; suspended")
        prev = self._kind_cost.get(kind)
        self._kind_cost[kind] = self._last_cost if prev is None else 0.7 * prev + 0.3 * self._last_cost
        if units == 1:
            self._learn_min_cost(kind, max(1, self._last_cost))
        return out

    def reconcile(self, now):
        if self.request_budget is not None:
            return  # the Reconciler owns discovery under the global budget
        row = self.conn.execute("SELECT last_success FROM adapter_reconcile WHERE emitter=?",
                                (self.emitter.label,)).fetchone()
        if row and now - row[0] < self.emitter.interval_s:
            return
        items = strings(call(self.emitter, {"discover": True, "now": now}).get("items"))
        label = self.emitter.label
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            tracked = {r[0] for r in self.conn.execute(
                "SELECT item FROM verdicts WHERE emitter=? AND"
                " (tracked=1 OR (? AND recovery_at IS NULL))",
                (label, getattr(self.emitter, "resolve_recovery", False)))}
            observe(self.conn, self.emitter, [], now, scope=tracked - items)
            self.conn.executemany("INSERT INTO adapter_deadlines (emitter,item,due,priority) VALUES (?,?,?,2)"
                                  " ON CONFLICT(emitter,item)"
                                  " DO UPDATE SET due=MIN(due,excluded.due)",
                                  [(label, item, now) for item in items])
            self.conn.execute("INSERT OR REPLACE INTO adapter_reconcile VALUES (?,?)", (label, now))
            self.conn.execute("COMMIT")
        except BaseException:
            self.conn.execute("ROLLBACK")
            raise

    def route_pending(self, now):
        label = self.emitter.label
        # Unary + removes the frontier TEXT affinity, matching json_extract's
        # expression-index affinity; otherwise SQLite can scan every emitter row.
        if self.paused:
            return False
        pending = self.conn.execute(
            "SELECT tx,seq,payload FROM change_inbox INDEXED BY change_inbox_entity "
            "WHERE emitter=? AND json_extract(payload,'$.entity') IN "
            "(SELECT +entity FROM change_inbox_frontier WHERE emitter=? "
            " ORDER BY min_tx,min_seq,entity LIMIT ?) ORDER BY tx,seq",
            (label, label, self._limit("route", BATCH, now))).fetchall()
        if not pending:
            return False
        from reconcile import LIVE
        try:
            out = self._call(LIVE, {"now": now, "route": [json.loads(r[2]) for r in pending]}, now,
                             kind="route")
        except NotAdmitted:
            return False
        items = strings(out.get("items"))
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            self.conn.executemany("INSERT INTO adapter_deadlines (emitter,item,due,priority) VALUES (?,?,?,0)"
                                  " ON CONFLICT(emitter,item) DO UPDATE SET due=MIN(due,excluded.due), priority=0",
                                  [(label, item, now) for item in items])
            self.conn.executemany("DELETE FROM change_inbox WHERE emitter=? AND tx=? AND seq=?",
                                  [(label, row[0], row[1]) for row in pending])
            self.conn.execute("COMMIT")
        except BaseException:
            self.conn.execute("ROLLBACK")
            raise
        return True

    def evaluate_pending(self, now):
        label = self.emitter.label
        if self.paused:
            return False
        limit = self._limit("evaluate", self.batch, now) if self.request_budget is not None else BATCH
        selected = self.conn.execute(
            "SELECT item,priority FROM adapter_deadlines WHERE emitter=? AND due<=? ORDER BY priority,due,item LIMIT ?",
            (label, now, limit)).fetchall()
        reconcile_due = False
        if self.request_budget is not None and selected and selected[0][1] < 2:
            reconcile_due = self.conn.execute(
                "SELECT 1 FROM adapter_deadlines WHERE emitter=? AND due<=? AND priority=2 LIMIT 1",
                (label, now)).fetchone() is not None
            if reconcile_due and self._live_streak >= self.RECONCILE_EVERY:
                # Bounded share: strict live-first priority let a live
                # backlog starve reconcile work indefinitely. Same budget, reordered.
                selected = self.conn.execute(
                    "SELECT item,priority FROM adapter_deadlines WHERE emitter=? AND due<=? AND priority=2"
                    " ORDER BY due,item LIMIT ?", (label, now, limit)).fetchall()
            else:
                selected = [r for r in selected if r[1] < 2]   # never charge reconcile work as live
        if selected and selected[0][1] == 2:
            selected = selected[:self._reconcile_retry_limit or self._reconcile_growth_limit]
        items = [r[0] for r in selected]
        if not items:
            return False
        from reconcile import LIVE, RECONCILE
        # Reconcile-queued work (priority 2) runs below live changes and natural deadlines.
        cls = RECONCILE if selected[0][1] == 2 else LIVE
        try:
            result = self._call(cls, {"now": now, "items": items, "changes": []}, now)
        except NotAdmitted:
            return False
        except Exception:
            if self.request_budget is not None:
                self.batch = max(1, self.batch // 2)  # e.g. the batch hit the hard cap
            raise
        scope = strings(result.get("scope"))
        records, deadlines = result.get("records"), result.get("next_checks")
        if not isinstance(records, list) or not isinstance(deadlines, dict) or not set(items) <= scope:
            raise ProtocolError("partial result must cover the requested keys")
        if set(deadlines) != {r.get(self.emitter.key) for r in records if isinstance(r, dict)} or any(t is not None and
                (isinstance(t, bool) or not isinstance(t, (float, int)) or not math.isfinite(t) or t <= now)
                for t in deadlines.values()):
            raise ProtocolError("invalid future deadline")
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            queued = observe(self.conn, self.emitter, records, now, scope=scope)
            self.conn.executemany("DELETE FROM adapter_deadlines WHERE emitter=? AND item=?",
                                  [(label, item) for item in scope])
            self.conn.executemany("INSERT INTO adapter_deadlines (emitter,item,due) VALUES (?,?,?)",
                                  [(label, item, due) for item, due in deadlines.items() if due is not None])
            self.conn.execute("COMMIT")
        except BaseException:
            self.conn.execute("ROLLBACK")
            raise
        self.queued_total += len(queued)
        self.runs["ok"] += 1
        self.last_success = now
        self._report_deadline_conflicts(records)
        if self.request_budget is not None:
            # Count committed batches only. Priority refusals must not spend a live turn.
            self._live_streak = self._live_streak + 1 if cls == LIVE and reconcile_due else 0
            if cls == RECONCILE:
                self._reconcile_growth_limit = None
                if self._reconcile_retry_limit is not None:
                    # Relearn from the committed probe. Its first item(s) may be
                    # unusually cheap, so at most double once before normal sizing.
                    self.cost_per_item = None
                    self._reconcile_growth_limit = 2 * len(items)
                    self._reconcile_retry_limit = None
            self._adapt_batch(len(items))
        return True

    def _report_deadline_conflicts(self, records):
        """Count committed observations only. Other deadline errors share the quarantine tag."""
        for record in records:
            if record["verdict"] != "UNKNOWN" or record.get("quarantine") != "deadline-unknown":
                continue
            item = record[self.emitter.key]
            evidence = record.get("evidence")
            prefix = f"{item}: deadline UNKNOWN: conflicting traceability deadlines; no grace fallback: "
            if not isinstance(evidence, str) or not evidence.startswith(prefix):
                continue
            self.deadline_conflicts += 1
            if self.deadline_stream is None:
                continue
            # Only two bounded timestamps and a safe key may reach the diagnostic log.
            dates = evidence[len(prefix):len(prefix) + 96].split(", ", 2)[:2]
            if len(dates) != 2 or not all(_valid_deadline(value) for value in dates):
                dates = ["unavailable"]
            key = redact(item) if re.fullmatch(r"[a-zA-Z0-9_./:#~-]{1,256}", item) else "suppressed"
            self._write_deadline_conflict(key, ",".join(dates))

    def _write_deadline_conflict(self, key, dates):
        # Keep evidence out of LogRecords. StreamHandler.handleError can dump
        # both the record arguments and the stream exception to stderr.
        line = f"incremental emitter {self.emitter.label} deadline conflict item={key} deadlines={dates}\n"
        try:
            self.deadline_stream.write(line)
            self.deadline_stream.flush()
        except Exception:
            # Even the exception message may contain the rejected line.
            self.deadline_write_failures += 1

    def _adapt_batch(self, count):
        """Size the next batch so its expected cost fits ~80% of the hard cap."""
        per = max(self._last_cost / count, 0.01)
        self.cost_per_item = per if self.cost_per_item is None else 0.7 * self.cost_per_item + 0.3 * per
        self.batch = max(1, min(self.max_batch, int(self.call_requests * 0.8 // self.cost_per_item)))

    def _drained(self, now):
        self.last_drain = now
        if self.adapter_budget is not None:
            self.adapter_budget.spend(now)

    def _admitted(self, now):
        if now < self.retry_at:
            return False
        if self.request_budget is not None:
            return not self.suspended   # the bucket bounds the cadence
        return (now >= self.last_drain + self.emitter.drain_interval_s
                and (self.adapter_budget is None or self.adapter_budget.ready(now)))

    def tick(self, now):
        if self._admitted(now):
            try:
                self.reconcile(now)
                # Only a tick that actually ran the adapter starts the drain bound.
                if self.route_pending(now) | self.evaluate_pending(now):
                    self._drained(now)
                self.unknown_streak = 0
            except Exception as exc:  # noqa: BLE001
                self.runs["unknown"] += 1
                self.unknown_streak += 1
                # With a global request budget the bucket bounds cadence, so
                # the back-off starts at the base; otherwise at the drain bound.
                bound = 0 if self.request_budget is not None else getattr(self.emitter, "drain_interval_s", 0)
                self.retry_at = now + unknown_backoff(self.unknown_streak, bound)
                # A failed tick starts the bound too: an adapter/quipu error storm
                # (e.g. 408s) must not drain faster than a healthy backlog.
                self._drained(now)
                LOG.warning("incremental emitter %s UNKNOWN (work retained): %s", self.emitter.label, exc)
        self._deliver_backlog(now)
        self.queued_total += len(queue_recoveries(self.conn, self.emitter))
        deliver_pending(self.conn, self.sink, now, self.emitter.label, self.budget, limit=DELIVER_PER_TICK,
                        resolve_recovery=getattr(self.emitter, "resolve_recovery", False))
        self._publish()

    def next_wakeup(self, now):
        label = self.emitter.label
        row = self.conn.execute('SELECT last_success FROM adapter_reconcile WHERE emitter=?',
                                (label,)).fetchone()
        source_due = row[0] + self.emitter.interval_s if row else now
        if self.request_budget is not None:
            source_due = now + 86400  # discovery belongs to the Reconciler
        deadline = self.conn.execute('SELECT MIN(due) FROM adapter_deadlines WHERE emitter=?',
                                     (label,)).fetchone()[0]
        if deadline is not None:
            source_due = min(source_due, deadline)
        pending = self.conn.execute('SELECT 1 FROM change_inbox WHERE emitter=? LIMIT 1',
                                    (label,)).fetchone()
        if pending:
            source_due = now
        # a backlog or past-due deadline must not mean back-to-back
        # adapter runs; bound the drain cadence so quipu load stays bounded.
        if self.request_budget is not None:
            from reconcile import LIVE
            kind = "route" if pending else "evaluate"
            live_due = None
            if not pending and self._reconcile_retry_limit is not None:
                live_due = self.conn.execute(
                    "SELECT MIN(due) FROM adapter_deadlines WHERE emitter=? AND priority<2", (label,)).fetchone()[0]
            retry = (not pending and self._reconcile_retry_limit is not None
                     and (live_due is None or live_due > now))
            reserve = self._reservation(kind, self._limit(kind, self.batch, now), now, reconcile_retry=retry)
            ready = self.request_budget.due(reserve, now, None if self._starved(kind, now) else LIVE,
                                            caller=(label, kind))
            # Recheck when a minimal turn becomes eligible, even if the
            # original full batch would still be waiting for refill.
            if self.request_budget.draining and kind in self._waiting_since and not self._starved(kind, now):
                ready = min(ready, self._waiting_since[kind] + self.request_budget.turn_after)
            if retry and live_due is not None:
                ready = min(ready, live_due)  # recheck live work before a larger probe
            source_due = max(source_due, self.retry_at, ready)
            if (self.suspended or self.paused
                    or self._min_cost.get(kind, 0) > self.request_budget.burst):
                source_due = max(source_due, now + 60)
        else:
            source_due = max(source_due, self.retry_at, self.last_drain + self.emitter.drain_interval_s,
                             self.adapter_budget.due() if self.adapter_budget is not None else source_due)
        obligations = [source_due]
        for due in (self.delivery_due(now), self.setup_due(now)):
            if due is not None:
                obligations.append(due)
        return max(now + 0.01, min(obligations))

    def _snapshot_values(self):
        snap = super()._snapshot_values()
        row = self.conn.execute("SELECT pending FROM change_inbox_counts WHERE emitter=?",
                                (self.emitter.label,)).fetchone()
        pending = row[0] if row else 0
        count, due = self.conn.execute("SELECT COUNT(*), MIN(due) FROM adapter_deadlines WHERE emitter=?",
                                      (self.emitter.label,)).fetchone()
        snap.update(deadline_conflicts=self.deadline_conflicts,
                    deadline_write_failures=self.deadline_write_failures,
                    change_pending=pending, deadlines=count, next_due=due or 0,
                    not_admitted=dict(self.not_admitted), started_at=self._started_at,
                    min_call_cost=dict(self._measured_cost), stranded=self.stranded)
        return snap

    def metrics(self, esc):
        lines = super().metrics(esc)
        with self._snap_lock:
            s = dict(self._snapshot)
        for name, value in (("deadline_conflicts_total", s["deadline_conflicts"]),
                            ("deadline_write_failures_total", s["deadline_write_failures"]),
                            ("changes_pending", s["change_pending"]), ("deadlines", s["deadlines"]),
                            ("next_due_timestamp_seconds", s["next_due"])):
            lines.append(f'chaski_emitter_{name}{{emitter="{esc(self.emitter.label)}"}} {value}')
        if self.request_budget is not None:
            label = esc(self.emitter.label)
            lines.append(f'chaski_emitter_stranded{{emitter="{label}"}} {int(s.get("stranded", False))}')
            # refusals are not failures, but they are not health either.
            for reason in ("priority", "tokens", "cost_exceeds_cap"):
                lines.append(f'chaski_emitter_not_admitted_total{{emitter="{label}",reason="{reason}"}} '
                             f'{s.get("not_admitted", {}).get(reason, 0)}')
            # the measured cost of one item, per call kind; above
            # call_requests is a configuration error (0 = unmeasured).
            for kind in ("evaluate", "route"):
                lines.append(f'chaski_emitter_min_call_cost{{emitter="{label}",kind="{kind}"}} '
                             f'{s.get("min_call_cost", {}).get(kind, 0)}')
            since = s["last_success"] or s.get("started_at") or time.time()
            lines.append(f'chaski_emitter_last_run_age_seconds{{emitter="{label}"}} '
                         f'{max(0.0, time.time() - since):.0f}')
        return lines


def _source_identity(value):
    if (not isinstance(value, dict) or set(value) != {'store_id', 'log_epoch'}
            or any(not isinstance(v, str) or not v for v in value.values())):
        raise ProtocolError('explicit change store and epoch required')
    return value['store_id'], value['log_epoch']


def require_stream_source(conn, identity=None):
    exists = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='change_source'").fetchone()
    if not exists:
        raise ProtocolError('change source unbound; explicit reviewed transition required')
    rows = conn.execute('SELECT store_id,log_epoch FROM change_source').fetchall()
    if len(rows) != 1:
        raise ProtocolError('ambiguous durable change source')
    bound = _source_identity(dict(zip(('store_id', 'log_epoch'), rows[0])))
    if identity is not None and _source_identity(identity) != bound:
        raise ProtocolError('change store or epoch changed; cursor retained')
    return bound


def bind_stream_source(conn, identity, expected_cursor):
    """Explicit local transition; caller holds both normal consumer leases."""
    source = _source_identity(identity)
    if type(expected_cursor) is not int or not 0 <= expected_cursor <= 9223372036854775807:
        raise ProtocolError('exact existing change cursor required')
    conn.execute('BEGIN IMMEDIATE')
    try:
        if conn.execute('SELECT tx FROM change_cursor WHERE id=1').fetchall() != [(expected_cursor,)]:
            raise ProtocolError('change cursor differs from transition')
        exists = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='change_source'").fetchone()
        if exists:
            require_stream_source(conn, identity)
        else:
            conn.execute('CREATE TABLE change_source(store_id TEXT NOT NULL,log_epoch TEXT NOT NULL)')
            conn.execute('INSERT INTO change_source VALUES (?,?)', source)
        conn.execute('COMMIT')
    except BaseException:
        conn.execute('ROLLBACK')
        raise


def observe_change_head(quipu, identity=None):
    """The committed head watermark, read as the reconcile pin reads it.

    The tail request returns no history at or before the head, so nothing is
    replayed. A response that names a different source is refused.
    """
    out = quipu._request("GET", "/changes?since=9223372036854775807"
                                "&capture=old_and_new_values&limit=1")
    if not isinstance(out, dict):
        raise ProtocolError("invalid change head response")
    watermark = out.get("watermark_tx")
    if type(watermark) is not int or not 0 <= watermark <= 9223372036854775807:
        raise ProtocolError("change head watermark missing")
    if identity is not None and out.get("source") is not None:
        if _source_identity(out["source"]) != _source_identity(identity):
            raise ProtocolError("change store or epoch differs from the supplied identity")
    return watermark


def _statements(script):
    pending = ''
    for line in script.splitlines(keepends=True):
        pending += line
        if sqlite3.complete_statement(pending):
            yield pending
            pending = ''
    if pending.strip():
        raise ProtocolError('incomplete schema statement')


def init_stream_inbox(conn, cursor, identity=None):
    """Create a new inbox at ``cursor`` in ONE transaction; caller holds the leases.

    Refuses any database that already has a table: there is no re-init and no
    reset. No inbox, outbox or delivery row is written.
    """
    from emitter import SCHEMA as EMITTER_SCHEMA, upgrade_columns

    source = _source_identity(identity) if identity is not None else None
    if type(cursor) is not int or not 0 <= cursor <= 9223372036854775807:
        raise ProtocolError('exact change cursor required')
    conn.execute('BEGIN IMMEDIATE')
    try:
        if conn.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone():
            raise ProtocolError('inbox already initialized; no re-init or reset')
        # executescript would COMMIT first; run each statement in this transaction.
        for statement in _statements(EMITTER_SCHEMA + SCHEMA + INBOX_PROJECTION):
            conn.execute(statement)
        upgrade_columns(conn)
        conn.execute('INSERT INTO change_cursor VALUES (1,?)', (cursor,))
        if source is not None:
            conn.execute('CREATE TABLE change_source(store_id TEXT NOT NULL,log_epoch TEXT NOT NULL)')
            conn.execute('INSERT INTO change_source VALUES (?,?)', source)
        conn.execute('COMMIT')
    except BaseException:
        if conn.in_transaction:
            conn.execute('ROLLBACK')
        raise


# One head read per interval, failures included. An observation that outlives
# several intervals no longer says how far behind this consumer is.
HEAD_SAMPLE_S = 60.0
HEAD_FRESH_S = 300.0


class ChangeFeed:
    def __init__(self, quipu, runners, *, conn=None):
        self.quipu, self.runners = quipu, runners
        self.conn = runners[0].conn if conn is None else conn
        self.lag = -1
        self.errors = 0
        self.ready = False
        self.cursor_tx = -1  # UNKNOWN until a durable page commit is observed
        # The newest Quipu watermark this consumer has OBSERVED (a page, the
        # reconcile pin or a head sample); -1 = never observed. Kept apart
        # from `lag`, which drives reconcile entry and is unchanged.
        self.head_tx = -1
        self.head_observed_at = None
        self.head_attempted_at = None   # last head read, answered or not
        self.head_due = 0.0             # when sample_head next has work
        self.head_unknown = 0
        self.poll_events_received = 0
        self.dirty = set()
        self.request_budget = None   # each polled page costs one request
        # Graphs whose committed writes wake a non-runner consumer (Quipu
        # ScheduledJobs); seen only, never routed into the inbox.
        self.definition_graph = None
        self.definition_changed = False
        self.watch_graphs = set()
        self.watched = False

    def take_watched(self):
        watched, self.watched = self.watched, False
        return watched

    def note_head(self, tx, at):
        """Record an observed watermark; never moves backwards."""
        if type(tx) is int and tx >= 0 and tx >= self.head_tx:
            self.head_tx, self.head_observed_at = tx, at

    def sample_head(self, now, *, head=None, budget=None):
        """Read the committed head when nothing observed it for HEAD_SAMPLE_S.

        A stream that delivers no page observes no watermark, so without this a
        stuck consumer looks the same as an idle one. Owner thread only; it never
        moves the cursor. Each read is one FEED request from the shared budget.
        True: observed. False: not due or not admitted. None: UNKNOWN; the last
        observation is kept and ages out of lag_report.
        """
        recent = [at for at in (self.head_attempted_at, self.head_observed_at)
                  if at is not None and at - HEAD_SAMPLE_S < now < at + HEAD_SAMPLE_S]
        if recent:
            self.head_due = max(recent) + HEAD_SAMPLE_S
            return False
        budget = self.request_budget if budget is None else budget
        if budget is not None:
            from reconcile import FEED
            if not budget.try_reserve(FEED, 1, now):
                self.head_due = max(now + 1, budget.due(1, now, FEED))
                return False
        self.head_attempted_at, self.head_due = now, now + HEAD_SAMPLE_S
        try:
            tx = head() if head is not None else observe_change_head(self.quipu, self._bound_source())
            if tx < max(self.head_tx, self.cursor_tx):
                raise ProtocolError("change head is behind an observed transaction")
        except Exception as exc:  # noqa: BLE001
            self.head_unknown += 1
            LOG.warning("change head UNKNOWN (cursor retained): %s", exc)
            return None
        self.note_head(tx, now)
        return True

    def _bound_source(self):
        """The source this inbox is bound to, or None for an unbound polling inbox."""
        if not self.conn.execute("SELECT 1 FROM sqlite_master WHERE type='table'"
                                 " AND name='change_source'").fetchone():
            return None
        return dict(zip(("store_id", "log_epoch"), require_stream_source(self.conn)))

    def lag_report(self, now=None, fresh_s=HEAD_FRESH_S):
        """Transactions between the durable cursor and the newest observed
        watermark, or None (UNKNOWN) when either is unknown. Never -1.
        With `now`, an observation older than `fresh_s` is UNKNOWN too."""
        if self.head_tx < 0 or self.cursor_tx < 0:
            return None
        if now is not None and (self.head_observed_at is None or abs(now - self.head_observed_at) > fresh_s):
            return None
        return max(0, self.head_tx - self.cursor_tx)

    def take_dirty(self):
        dirty, self.dirty = self.dirty, set()
        return dirty

    def poll(self, now=None):
        # Bounded catch-up in one poll: a normal burst need not wait another
        # minute per page. Each page commits independently before the next read.
        for _ in range(10):
            if not self._page(now):
                break

    def _page(self, now=None):
        if self.request_budget is not None:
            import time
            from reconcile import FEED
            if not self.request_budget.try_reserve(FEED, 1, time.time() if now is None else now):
                return False
        try:
            row = self.conn.execute("SELECT tx FROM change_cursor WHERE id=1").fetchone()
            # Tail before initial discovery. Subsequent writes remain after the
            # durable cursor even when the catalogue takes several ticks to drain.
            since = row[0] if row else 9223372036854775807
            query = urllib.parse.urlencode({"since": since, "capture": "old_and_new_values", "limit": 100})
            out = self.quipu._request("GET", "/changes?" + query)
            more = self.accept_page(out, since)
            # Count poll records only after admission/commit; the initial
            # tail bootstrap discards records and is not a fallback delivery.
            if since != 9223372036854775807:
                self.poll_events_received += len(out["records"])
            return more
        except Exception as exc:  # noqa: BLE001
            self.errors += 1
            LOG.warning("change feed UNKNOWN (cursor retained): %s", exc)

    def accept_page(self, out, since, stream_id=None):
        """Apply a delivered page atomically; delivery alone never advances the cursor.

        Network readers pass pages to the SQLite owner thread. Stream identifiers
        are transaction cursors, not offsets accepted by /events/commit.
        """
        row = self.conn.execute("SELECT tx FROM change_cursor WHERE id=1").fetchone()
        if row is not None and row[0] != since:
            raise ProtocolError("stale change delivery")
        records, watermark, cursor = out["records"], out["watermark_tx"], out["next_tx"]
        if not isinstance(records, (list, StagedRecords)) or type(watermark) is not int or type(cursor) is not int:
            raise ProtocolError("invalid change page")
        if watermark < 0 or cursor < 0 or (row is not None and cursor > watermark):
            raise ProtocolError("change cursor outside committed prefix")
        if row and cursor < since:
            raise ProtocolError("change cursor regressed")
        if stream_id is not None and (row is None or type(stream_id) is not int
                                      or stream_id != cursor or stream_id <= since):
            raise ProtocolError("stream ID is not the durable transaction cursor")
        cursor = cursor if row and (records or stream_id is not None) else watermark
        dirty, watched = set(), set()
        def deliveries():
            # SQLite consumes this generator inside ONE transaction. A bad late
            # record rolls back earlier inbox inserts as well as the cursor;
            # multipart staging never becomes a whole-transaction Python list.
            for r in records if row else []:
                if (not isinstance(r, dict) or type(r.get("tx")) is not int
                        or type(r.get("sequence")) is not int or r["sequence"] < 0
                        or not since < r["tx"] <= cursor
                        or r.get("op") not in {"assert", "retract", "tombstone"}):
                    raise ProtocolError("invalid change record")
                if r.get("graph") in self.watch_graphs or (
                        self.definition_graph and r.get("graph") == self.definition_graph):
                    watched.add(r["graph"])
                for runner in self.runners:
                    if runner.accepts(r):
                        dirty.add(runner.emitter.label)
                        yield runner.emitter.label, r["tx"], r["sequence"], json.dumps(r)
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            if stream_id is not None:
                _source_identity(out.get('source'))
                require_stream_source(self.conn, out['source'])
            self.conn.executemany("INSERT OR IGNORE INTO change_inbox VALUES (?,?,?,?)", deliveries())
            if row and activity_copy is not None:
                activity_copy.follow(self.conn, records, since, cursor, out.get("source"))
            self.conn.execute("INSERT OR REPLACE INTO change_cursor VALUES (1,?)", (cursor,))
            self.conn.execute("COMMIT")
        except BaseException:
            if self.conn.in_transaction:  # on a full disk SQLite has already ended it
                self.conn.execute("ROLLBACK")
            raise
        self.lag = watermark - cursor
        self.cursor_tx = cursor
        import time as _time
        self.note_head(watermark, _time.time())
        self.ready = True
        self.dirty.update(dirty)
        self.watched = self.watched or bool(watched & self.watch_graphs)
        self.definition_changed |= self.definition_graph in watched
        if row is None:
            self.dirty.update(r.emitter.label for r in self.runners)
        return row is not None and cursor > since and cursor < watermark
