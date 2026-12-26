"""Camayoc command sink: a reaction calls a declared Camayoc command.

The legacy command sink (command_sink.py) runs an operator-written argv with the
frozen event on stdin. Its program is not a graph entity, and its input and
output have no shape. This sink names a DECLARED Camayoc command instead, plus
a bind from event fields to that command's parameters:

    commands:                       # the declarations a reaction may name
      brief.rikuy-pin:
        idempotent: true
        parameters:
          tag: {positional: true}
    emitters:
      - label: rikuy-release-pin
        ...
        sink:
          camayoc-command:
            command: brief.rikuy-pin
            bind: {tag: {path: evidence.facts.tag}}
            match: {evidence.facts.prerelease: false}
            ledger: /var/lib/chaski/command-calls.db

Chaski calls the installed `cy` CLI (`cy brief rikuy-pin <tag>`). Camayoc
validates the parameters, runs the command and writes the CommandCall and its
Receipt. A reaction can name only a declared command, so a change to the
reaction cannot introduce a new program: an undeclared name is refused when
the rules load and is never run.

The bind language is deliberately tiny: each parameter is either a dotted path
into the event (`{path: a.b.c}`) or a constant (`{const: value}`). There are no
expressions. `match` is the same: a dotted path must equal a constant, or the
event is acknowledged without a call. A path that reaches a JSON string (the
adapter's `evidence`) descends into its decoded object.

Each (reaction, event id, command) has ONE receipt in a sqlite call ledger. Its
key is created once and stays the same over retry, crash and overlap. Every call
is a separate attempt under it, with a start, an end and a result. States:

- `done`: the command returned an asserted receipt. A replay of the same event
  returns the existing receipt without a second call. Only declarations with
  dedup: args also suppress different events with identical completed arguments.
- `rejected`: settled, never retried. `reason` says which kind: a
  missing-argument, unknown-argument or invalid-argument names the `argument`
  and is found before anything runs; command-refused is an answer from cy.
- `pending`: nothing asserted and nothing uncertain. The sink raises, the
  emitter keeps the event and retries it with the SAME event id.
- `claimed`: a call is running. An overlapping delivery waits for it.
- `unknown`: a call started and its outcome was not observed (a crash, a
  timeout, an uncertain answer). Only a command declared idempotent is called
  again; otherwise the sink keeps raising until an operator settles it.
- `skipped`: `match` did not hold. No call was made.

Every call tells cy the reaction, the event id and a new UUIDv4 for the attempt,
so that Camayoc's own receipt of that call links to the one kept here. The UUID
is on disk before cy starts. Nothing runs unattributed: a cy that does not offer
all three options leaves the event pending and unclaimed. That is checked before
every call, because cy can be replaced while Chaski runs and two builds can
carry one version.

An event id that Camayoc cannot name is refused before any of this. It gets no
receipt, since it is no usable key, but a rejection with its reason, source and
time, and only a shortened and escaped copy of the id.
"""
from __future__ import annotations

import json
import logging
import re
import shutil
import sqlite3
import subprocess
import threading
import time
import uuid
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path

from emitter import CALLER_TOKEN, shown_id

LOG = logging.getLogger(__name__)
NAME = re.compile(r"[a-z][a-z0-9-]{0,47}\.[a-z][a-z0-9-]{0,47}")
PARAM = re.compile(r"[a-z][a-z0-9_]{0,47}")
SEGMENT = re.compile(r"[A-Za-z_][A-Za-z0-9_-]{0,63}")
MAX_VALUE = 1024
MAX_OUTCOME = 512
CALLER_OPTIONS = ("--caller-reaction", "--caller-event", "--caller-attempt")
PROBE_TIMEOUT_S = 15.0
# How long after its timeout a call may still be recording its outcome.
CLAIM_GRACE_S = 10.0
SETTLED = ("done", "skipped", "rejected")


class ExecutionUnknown(RuntimeError):
    """A call started without an observed outcome. Only a repeatable command is called again."""


class Pending(ConnectionError):
    """The command answered without an asserted receipt; retry the same event."""


class ArgumentRejected(ValueError):
    """A bound argument is missing, unknown or invalid. No retry can mend it."""

    def __init__(self, reason: str, argument: str, message: str):
        super().__init__(message)
        self.reason, self.argument = reason, argument


@dataclass(frozen=True)
class Parameter:
    name: str
    positional: bool = False
    boolean: bool = False
    optional: bool = False


@dataclass(frozen=True)
class Declaration:
    name: str
    parameters: tuple[Parameter, ...]
    cy: str | None
    idempotent: bool = False
    dedup_args: bool = False

    @property
    def verb(self) -> list[str]:
        return self.name.split(".", 1)


@dataclass(frozen=True)
class Binding:
    """One reaction's validated camayoc-command sink."""
    declaration: Declaration
    bind: tuple[tuple[str, str, object], ...]   # (parameter, "path"|"const", value)
    match: tuple[tuple[str, object], ...]       # (dotted path, constant)
    ledger: str
    timeout_s: float = 180.0


def parse_declarations(doc) -> dict[str, Declaration]:
    """The `commands:` section: the only command names a reaction may use."""
    if doc is None:
        return {}
    if not isinstance(doc, dict):
        raise ValueError("commands must map a declared command name to its parameters")
    executable = shutil.which("cy")
    cy = str(Path(executable).absolute()) if executable else None
    out = {}
    for name, spec in doc.items():
        if not isinstance(name, str) or not NAME.fullmatch(name):
            raise ValueError(f"command name {name!r} must be <interface>.<verb>")
        spec = {} if spec is None else spec
        if not isinstance(spec, dict) or set(spec) - {"parameters", "idempotent", "dedup"}:
            raise ValueError(f"command {name}: only parameters, idempotent and dedup are declared here")
        if "dedup" in spec and spec["dedup"] != "args":
            raise ValueError(f"command {name}: dedup must be args")
        if type(spec.get("idempotent", False)) is not bool:
            raise ValueError(f"command {name}: idempotent must be a boolean")
        raw = spec.get("parameters") or {}
        if not isinstance(raw, dict):
            raise ValueError(f"command {name}: parameters must be a mapping")
        params = []
        for key, p in raw.items():
            p = {} if p is None else p
            if not isinstance(key, str) or not PARAM.fullmatch(key):
                raise ValueError(f"command {name}: invalid parameter name {key!r}")
            if not isinstance(p, dict) or set(p) - {"positional", "type", "optional"}:
                raise ValueError(f"command {name}.{key}: parameter takes positional, type, optional")
            if p.get("type", "string") not in ("string", "boolean"):
                raise ValueError(f"command {name}.{key}: type is string or boolean")
            if any(type(p.get(flag, False)) is not bool for flag in ("positional", "optional")):
                raise ValueError(f"command {name}.{key}: positional and optional are booleans")
            boolean = p.get("type") == "boolean"
            if boolean and p.get("positional"):
                raise ValueError(f"command {name}.{key}: a boolean is a flag, not positional")
            params.append(Parameter(key, bool(p.get("positional")), boolean,
                                    bool(p.get("optional")) or boolean))
        out[name] = Declaration(name, tuple(params), cy, spec.get("idempotent", False),
                                dedup_args=spec.get("dedup") == "args")
    return out


def _path(text, what: str) -> str:
    if not isinstance(text, str) or not all(SEGMENT.fullmatch(s) for s in text.split(".")):
        raise ValueError(f"{what}: a path is dotted field names, no expressions")
    return text


def _constant(value, what: str):
    if value is None or isinstance(value, (dict, list, float)):
        raise ValueError(f"{what}: a constant is a string, integer or boolean")
    return value


def parse_binding(spec, declarations: dict[str, Declaration]) -> Binding:
    """Validate one `camayoc-command:` sink against the declarations."""
    if not isinstance(spec, dict) or set(spec) - {"command", "bind", "match", "ledger", "timeout_s"}:
        raise ValueError("camayoc-command takes command, bind, match, ledger and timeout_s")
    name = spec.get("command")
    if name not in declarations:
        raise ValueError(f"camayoc-command names undeclared command {name!r}")
    declaration = declarations[name]
    raw = spec.get("bind") or {}
    if not isinstance(raw, dict):
        raise ValueError("camayoc-command bind must map parameters to {path: ...} or {const: ...}")
    by_name = {p.name: p for p in declaration.parameters}
    unknown = set(raw) - set(by_name)
    if unknown:
        raise ArgumentRejected("unknown-argument", str(min(unknown, key=str)),
                               f"camayoc-command bind names undeclared parameters {sorted(unknown, key=str)}")
    missing = [p.name for p in declaration.parameters if not p.optional and p.name not in raw]
    if missing:
        raise ArgumentRejected("missing-argument", missing[0],
                               f"camayoc-command bind is missing required parameters {missing}")
    bind = []
    for key in (p.name for p in declaration.parameters if p.name in raw):
        source = raw[key]
        if not isinstance(source, dict) or len(source) != 1 or set(source) - {"path", "const"}:
            raise ValueError(f"bind {key}: exactly one of path or const")
        if "path" in source:
            bind.append((key, "path", _path(source["path"], f"bind {key}")))
        else:
            value = _constant(source["const"], f"bind {key}")
            if by_name[key].boolean != (type(value) is bool):
                raise ValueError(f"bind {key}: constant does not fit the parameter type")
            bind.append((key, "const", value))
    match = spec.get("match") or {}
    if not isinstance(match, dict):
        raise ValueError("camayoc-command match maps a dotted path to a constant")
    guards = tuple((_path(k, "match"), _constant(v, f"match {k}")) for k, v in match.items())
    ledger = spec.get("ledger")
    if not isinstance(ledger, str) or not ledger:
        raise ValueError("camayoc-command needs a ledger path")
    timeout = spec.get("timeout_s", 180)
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or not 0 < timeout <= 900:
        raise ValueError("camayoc-command timeout_s must be in (0, 900]")
    return Binding(declaration, tuple(bind), guards, ledger, float(timeout))


_MISSING = object()


def lookup(event: dict, path: str):
    """A dotted path into the event. A JSON string on the way is decoded."""
    value = event
    for segment in path.split("."):
        if isinstance(value, str):
            try:
                value = json.loads(value)
            except ValueError:
                return _MISSING
        if not isinstance(value, dict) or segment not in value:
            return _MISSING
        value = value[segment]
    return value


def bound_arguments(binding: Binding, event: dict) -> dict:
    params = {p.name: p for p in binding.declaration.parameters}
    out = {}
    for key, _kind, _source in binding.bind:
        if key not in params:
            raise ArgumentRejected("unknown-argument", key, f"bind {key}: not a declared parameter")
    bound = {key for key, _kind, _source in binding.bind}
    for p in binding.declaration.parameters:
        if not p.optional and p.name not in bound:
            raise ArgumentRejected("missing-argument", p.name, f"bind {p.name}: required and not bound")
    for key, kind, source in binding.bind:
        value = source if kind == "const" else lookup(event, source)
        if value is _MISSING or value is None:
            if params[key].optional:
                continue
            raise ArgumentRejected("missing-argument", key, f"bind {key}: event has no {source}")
        if params[key].boolean:
            if type(value) is not bool:
                raise ArgumentRejected("invalid-argument", key, f"bind {key}: not a boolean")
        else:
            if type(value) is int:
                value = str(value)
            if (not isinstance(value, str) or not value or len(value) > MAX_VALUE
                    or value.startswith("-") or any(ord(c) < 32 or ord(c) == 127 for c in value)):
                raise ArgumentRejected("invalid-argument", key, f"bind {key}: not a safe argument value")
        out[key] = value
    return out


def command_argv(binding: Binding, arguments: dict, caller: tuple[str, str, str]) -> list[str]:
    """`cy <interface> <caller options> <verb>`, positionals in declared order, then options."""
    if binding.declaration.cy is None:
        raise FileNotFoundError("cy missing on PATH at config load")
    interface, verb = binding.declaration.verb
    attribution = [text for pair in zip(CALLER_OPTIONS, caller) for text in pair]
    argv = [binding.declaration.cy, interface, *attribution, verb]
    for p in binding.declaration.parameters:
        if p.name not in arguments:
            continue
        value = arguments[p.name]
        if p.boolean:
            if value:
                argv.append("--" + p.name.replace("_", "-"))
        elif p.positional:
            argv.append(value)
        else:
            argv.extend(["--" + p.name.replace("_", "-"), value])
    return argv


def check_reaction(label) -> None:
    """Camayoc must be able to name the reaction, or none of its events could ever run."""
    if not isinstance(label, str) or not CALLER_TOKEN.fullmatch(label):
        raise ValueError("camayoc-command needs a reaction label of 1 to 256 characters: an ASCII letter or"
                         " digit, then letters, digits or ._:/#@?&=+,~%-")


def _bounded(text: str) -> str:
    """The last line, short and without control characters."""
    lines = [line for line in (text or "").splitlines() if line.strip()]
    return "".join(c if c.isprintable() or c == "\t" else c.encode("unicode_escape").decode()
                   for c in (lines[-1] if lines else "")[:MAX_OUTCOME])[:MAX_OUTCOME]


@dataclass(frozen=True)
class Receipt:
    """What Chaski knows about one command for one firing of one reaction."""
    receipt_id: str
    reaction: str
    event_id: str
    command: str
    args_sha256: str
    state: str
    attempts: int
    first_at: float
    last_at: float
    outcome: str | None
    reason: str | None
    argument: str | None


@dataclass(frozen=True)
class Attempt:
    """One call. `ended_at` is None while it runs, and if its end was never observed.

    `attempt_id` is the UUID that Camayoc's receipt of this call carries. It is
    None only for a call made before attempts had one."""
    number: int
    attempt_id: str | None
    started_at: float
    ended_at: float | None
    result: str | None
    outcome: str | None


@dataclass(frozen=True)
class Rejection:
    """An event refused because its id cannot name a firing. Nothing ran."""
    number: int
    source: str  # the reaction that delivered it
    command: str
    reason: str
    at: float
    value: str   # shortened and escaped, never the raw id
    state = "rejected"


def receipt_id(reaction: str, event_id: str, command: str) -> str:
    return "sha256:" + sha256(json.dumps([reaction, event_id, command]).encode()).hexdigest()


class CallLedger:
    """One create-only receipt per (reaction, event id, command), attempts beneath it."""

    COLUMNS = ("receipt_id, reaction, event_id, command, args_sha256, state, attempts,"
               " first_at, last_at, outcome, reason, argument")

    def __init__(self, path):
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        # One sink owns this connection; its runner may deliver from another thread.
        self.db = sqlite3.connect(str(path), check_same_thread=False)
        # An upgrade can remove raw ids. Overwrite them, do not only unlink them.
        self.db.execute("PRAGMA secure_delete=ON")
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            tables = dict(self.db.execute("SELECT name, sql FROM sqlite_master WHERE type='table'"))
            if "command_calls" not in tables:
                self._create_tables()
            elif "command_rejections" not in tables:
                self._upgrade(tables)

    def _create_tables(self):
        self.db.execute(
            "CREATE TABLE command_calls (receipt_id TEXT NOT NULL UNIQUE,"
            " reaction TEXT NOT NULL, event_id TEXT NOT NULL,"
            " command TEXT NOT NULL, args_sha256 TEXT NOT NULL,"
            " state TEXT NOT NULL CHECK(state IN ('claimed','pending','done','skipped','unknown','rejected')),"
            " attempts INTEGER NOT NULL DEFAULT 0, first_at REAL NOT NULL, last_at REAL NOT NULL,"
            " outcome TEXT, reason TEXT, argument TEXT, PRIMARY KEY (reaction, event_id, command))")
        self.db.execute(
            "CREATE TABLE command_attempts (receipt_id TEXT NOT NULL REFERENCES command_calls(receipt_id),"
            " attempt INTEGER NOT NULL, attempt_id TEXT UNIQUE,"
            " started_at REAL NOT NULL, deadline_at REAL NOT NULL, ended_at REAL,"
            " result TEXT CHECK(result IN ('done','pending','rejected','unknown')), outcome TEXT,"
            " PRIMARY KEY (receipt_id, attempt))")
        self.db.execute(
            "CREATE TABLE command_rejections (number INTEGER PRIMARY KEY, source TEXT NOT NULL,"
            " command TEXT NOT NULL, reason TEXT NOT NULL, at REAL NOT NULL, value TEXT NOT NULL)")

    def _upgrade(self, tables):
        """Rebuild: SQLite cannot widen a primary key or a CHECK in place.

        Rows of an id that is now refused stay as evidence under a shortened
        name, without free text, which can quote the id. No delivery can reach
        them, so a call without an end is unknown."""
        receipts = "receipt_id" in tables["command_calls"]
        attempts = "command_attempts" in tables
        self.db.execute("ALTER TABLE command_calls RENAME TO command_calls_old")
        if attempts:
            self.db.execute("ALTER TABLE command_attempts RENAME TO command_attempts_old")
        self._create_tables()
        for rowid, old_key, reaction, event_id, command, digest, state, *times, outcome, reason, argument in (
                self.db.execute(
                    f"SELECT rowid, {'receipt_id' if receipts else 'NULL'}, reaction, event_id, command, args_sha256,"
                    " state, attempts, first_at, last_at, outcome,"
                    f" {'reason, argument' if receipts else 'NULL, NULL'}"
                    " FROM command_calls_old ORDER BY rowid").fetchall()):
            usable = CALLER_TOKEN.fullmatch(event_id) is not None
            if outcome and outcome.startswith("duplicate of "):
                outcome = "duplicate of " + shown_id(outcome.removeprefix("duplicate of "))
            if not usable:
                event_id, outcome = f"{shown_id(event_id)} #{rowid}", None
                state = "unknown" if state == "claimed" else state
            key = receipt_id(reaction, event_id, command)
            self.db.execute(f"INSERT INTO command_calls ({self.COLUMNS}) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                            (key, reaction, event_id, command, digest, state, *times, outcome, reason, argument))
            if attempts:
                self.db.execute("INSERT INTO command_attempts SELECT ?, attempt, NULL, started_at, deadline_at,"
                                " ended_at, CASE WHEN ? THEN result ELSE COALESCE(result, 'unknown') END,"
                                " CASE WHEN ? THEN outcome END FROM command_attempts_old WHERE receipt_id=?",
                                (key, usable, usable, old_key))
        if attempts:
            self.db.execute("DROP TABLE command_attempts_old")
        self.db.execute("DROP TABLE command_calls_old")

    def reject(self, source: str, command: str, reason: str, at: float, value: str) -> Rejection:
        with self.db:
            number = self.db.execute(
                "INSERT INTO command_rejections (source, command, reason, at, value) VALUES (?,?,?,?,?)",
                (source, command, reason, at, value)).lastrowid
        return Rejection(number, source, command, reason, at, value)

    def rejections(self) -> list[Rejection]:
        return [Rejection(*row) for row in self.db.execute(
            "SELECT number, source, command, reason, at, value FROM command_rejections ORDER BY number")]

    def _receipts(self, reaction: str, event_id: str) -> list[Receipt]:
        return [Receipt(*row) for row in self.db.execute(
            f"SELECT {self.COLUMNS} FROM command_calls WHERE reaction=? AND event_id=? ORDER BY first_at, rowid",
            (reaction, event_id))]

    def receipt(self, reaction: str, event_id: str, command: str) -> Receipt | None:
        return next((r for r in self._receipts(reaction, event_id) if r.command == command), None)

    def attempts(self, receipt: str) -> list[Attempt]:
        return [Attempt(*row) for row in self.db.execute(
            "SELECT attempt, attempt_id, started_at, ended_at, result, outcome FROM command_attempts"
            " WHERE receipt_id=? ORDER BY attempt", (receipt,))]

    def get(self, reaction: str, event_id: str):
        found = self._receipts(reaction, event_id)
        return (found[-1].state, found[-1].args_sha256, found[-1].attempts, found[-1].outcome) if found else None

    def done_with(self, reaction: str, command: str, digest: str):
        row = self.db.execute("SELECT event_id FROM command_calls WHERE reaction=? AND command=?"
                              " AND args_sha256=? AND state='done' ORDER BY first_at LIMIT 1",
                              (reaction, command, digest)).fetchone()
        return row[0] if row else None

    def _standing(self, reaction, event_id, command, repeatable, now) -> tuple[str, Receipt | None]:
        """What earlier deliveries of this event allow: settled, running, unknown or open."""
        verdict: tuple[str, Receipt | None] = ("open", None)
        for r in self._receipts(reaction, event_id):
            if r.state in SETTLED:
                # Also when the reaction has since been changed to name another command.
                return "settled", r
            if r.state == "claimed":
                deadline = self.db.execute("SELECT deadline_at FROM command_attempts WHERE receipt_id=?"
                                           " AND attempt=?", (r.receipt_id, r.attempts)).fetchone()
                if deadline and now < deadline[0]:
                    verdict = ("running", r)
                    continue
                # The caller is gone. When its command ended was not observed.
                self.db.execute("UPDATE command_attempts SET result='unknown' WHERE receipt_id=? AND attempt=?",
                                (r.receipt_id, r.attempts))
                self.db.execute("UPDATE command_calls SET state='unknown', last_at=? WHERE receipt_id=?",
                                (now, r.receipt_id))
            if r.state in ("claimed", "unknown") and not (repeatable and r.command == command):
                verdict = ("unknown", r)
        return verdict

    def standing(self, reaction, event_id, command, repeatable, now) -> tuple[str, Receipt | None]:
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            return self._standing(reaction, event_id, command, repeatable, now)

    def _create(self, reaction, event_id, command, digest, now) -> str:
        key = receipt_id(reaction, event_id, command)
        self.db.execute(f"INSERT INTO command_calls ({self.COLUMNS}) VALUES (?,?,?,?,?,'pending',0,?,?,NULL,NULL,NULL)"
                        " ON CONFLICT DO NOTHING", (key, reaction, event_id, command, digest, now, now))
        return key

    def settle(self, reaction, event_id, command, digest, state, now, outcome,
               reason=None, argument=None) -> Receipt:
        """Settle without a call. An unobserved earlier call keeps its receipt UNKNOWN."""
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            key = self._create(reaction, event_id, command, digest, now)
            self.db.execute("UPDATE command_calls SET state=?, args_sha256=?, last_at=?, outcome=?, reason=?,"
                            " argument=? WHERE receipt_id=? AND state='pending'",
                            (state, digest, now, outcome, reason, argument, key))
            return self.receipt(reaction, event_id, command)

    def claim(self, reaction, event_id, command, digest, repeatable, now, deadline,
              attempt_id) -> tuple[str, Receipt | None]:
        """Open the next attempt, unless another delivery got here first."""
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            verdict, earlier = self._standing(reaction, event_id, command, repeatable, now)
            if verdict != "open":
                return verdict, earlier
            key = self._create(reaction, event_id, command, digest, now)
            self.db.execute("UPDATE command_calls SET state='claimed', args_sha256=?, attempts=attempts+1,"
                            " last_at=? WHERE receipt_id=?", (digest, now, key))
            receipt = self.receipt(reaction, event_id, command)
            self.db.execute("INSERT INTO command_attempts VALUES (?,?,?,?,?,NULL,NULL,NULL)",
                            (key, receipt.attempts, attempt_id, now, deadline))
            return "claimed", receipt

    def finish(self, claimed: Receipt, result: str, now: float, outcome: str, reason=None) -> Receipt:
        """End one attempt. A late end never undoes a success or a newer attempt."""
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            self.db.execute("UPDATE command_attempts SET ended_at=?, result=?, outcome=?"
                            " WHERE receipt_id=? AND attempt=?",
                            (now, result, outcome, claimed.receipt_id, claimed.attempts))
            self.db.execute("UPDATE command_calls SET state=?, last_at=?, outcome=?, reason=?"
                            " WHERE receipt_id=? AND state!='done' AND (attempts=? OR ?='done')",
                            (result, now, outcome, reason, claimed.receipt_id, claimed.attempts, result))
            return self.receipt(claimed.reaction, claimed.event_id, claimed.command)

    def close(self) -> None:
        self.db.close()


class CamayocCommandSink:
    def __init__(self, reaction: str, binding: Binding, run=subprocess.run, clock=time.time):
        check_reaction(reaction)
        self.reaction, self.binding = reaction, binding
        self.ledger = CallLedger(binding.ledger)
        self._run, self._clock = run, clock
        self._lock = threading.Lock()

    def close(self) -> None:
        self.ledger.close()

    def deliver(self, event: dict) -> Receipt | Rejection:
        with self._lock:
            return self._deliver(event)

    def _log_rejection(self, receipt: Receipt) -> None:
        LOG.error("reaction %s event %r command %s rejected: %s%s: %s", self.reaction, receipt.event_id,
                  receipt.command, receipt.reason, f" {receipt.argument}" if receipt.argument else "",
                  receipt.outcome)

    def _earlier(self, verdict: str, receipt: Receipt | None) -> Receipt | None:
        """The settled receipt, None when a call may start, or the reason to wait."""
        if verdict == "running":
            raise Pending(f"{receipt.command}: another call for {receipt.event_id} has not ended")
        if verdict == "unknown":
            raise ExecutionUnknown(f"{receipt.command}: an earlier call for {receipt.event_id} has no observed"
                                   " outcome; it is not run again")
        return receipt

    def _capability_gap(self) -> str | None:
        """Why the cy installed right now cannot be told the caller, or None. Its version cannot tell."""
        declaration = self.binding.declaration
        if declaration.cy is None:
            return "cy missing on PATH at config load"
        try:
            done = subprocess.run([declaration.cy, declaration.verb[0], "--help"], capture_output=True, text=True,
                                  errors="replace", timeout=min(PROBE_TIMEOUT_S, self.binding.timeout_s), check=False)
        except (OSError, subprocess.TimeoutExpired) as exc:
            return f"cy capability check failed ({type(exc).__name__})"
        if done.returncode != 0:
            return f"cy capability check exited {done.returncode}"
        missing = set(CALLER_OPTIONS) - set(re.findall(r"--[a-z][a-z-]*", done.stdout))
        return f"the installed cy does not offer {', '.join(sorted(missing))}" if missing else None

    def _deliver(self, event: dict) -> Receipt | Rejection:
        event_id = event.get("event_id")
        name, repeatable = self.binding.declaration.name, self.binding.declaration.idempotent
        if not isinstance(event_id, str) or not CALLER_TOKEN.fullmatch(event_id):
            rejection = self.ledger.reject(self.reaction, name, "invalid-event-id", self._clock(), shown_id(event_id))
            LOG.error("reaction %s command %s rejected an event: %s %s (rejection %d)", self.reaction, name,
                      rejection.reason, rejection.value, rejection.number)
            return rejection
        key = (self.reaction, event_id, name)
        settled = self._earlier(*self.ledger.standing(*key, repeatable, self._clock()))
        if settled is not None:
            return settled  # never a second run
        if any(lookup(event, path) != want for path, want in self.binding.match):
            return self._settle(key, "", "skipped", "match did not hold")
        try:
            arguments = bound_arguments(self.binding, event)
        except ArgumentRejected as exc:
            return self._settle(key, "", "rejected", _bounded(str(exc)), exc.reason, exc.argument)
        digest = sha256(json.dumps([name, arguments], sort_keys=True).encode()).hexdigest()
        earlier = (self.ledger.done_with(self.reaction, name, digest)
                   if self.binding.declaration.dedup_args else None)
        if earlier is not None:
            return self._settle(key, digest, "done", f"duplicate of {earlier}")
        # Before the claim: a cy that cannot be told the caller leaves nothing behind.
        gap = self._capability_gap()
        if gap:
            LOG.warning("reaction %s event %s command %s is not called: %s", self.reaction, event_id, name, gap)
            raise Pending(f"{name}: {gap}; not called")
        now, attempt_id = self._clock(), str(uuid.uuid4())
        # Committed with the attempt, so a crash from here on leaves a call that can be looked up.
        verdict, receipt = self.ledger.claim(*key, digest, repeatable, now,
                                             now + self.binding.timeout_s + CLAIM_GRACE_S, attempt_id)
        if verdict != "claimed":
            return self._earlier(verdict, receipt)
        return self._call(receipt, arguments, attempt_id)

    def _settle(self, key, digest, state, outcome, reason=None, argument=None) -> Receipt:
        receipt = self.ledger.settle(*key, digest, state, self._clock(), outcome, reason, argument)
        if receipt.state not in SETTLED:
            raise ExecutionUnknown(f"{receipt.command}: an earlier call for {receipt.event_id} has no observed"
                                   f" outcome; not settled as {state}")
        if receipt.state == "rejected":
            self._log_rejection(receipt)
        return receipt

    def _call(self, claimed: Receipt, arguments: dict, attempt_id: str) -> Receipt:
        name = claimed.command
        caller = (self.reaction, claimed.event_id, attempt_id)
        try:
            done = self._run(command_argv(self.binding, arguments, caller), capture_output=True, text=True,
                             errors="replace", timeout=self.binding.timeout_s, check=False)
        except FileNotFoundError as exc:
            # Nothing started, so nothing ran: the event stays pending.
            return self._end(claimed, "pending", "cy not found", Pending(f"{name}: {exc}"), exc)
        except (OSError, subprocess.TimeoutExpired) as exc:
            return self._end(claimed, "unknown", type(exc).__name__,
                             ExecutionUnknown(f"{name}: no observed outcome ({type(exc).__name__})"), exc)
        if done.returncode == 0:
            return self.ledger.finish(claimed, "done", self._clock(), _bounded(done.stdout))
        answer = (done.stdout + "\n" + done.stderr).strip()
        outcome = _bounded(answer)
        failed = f"{name} exited {done.returncode}: {outcome[:300]}"
        if done.returncode == 2 and "external outcome may be uncertain" not in answer:
            if "REFUSED" not in answer and answer.startswith("usage:") and self._capability_gap():
                return self._end(claimed, "pending", "usage error, nothing ran; cy was replaced", Pending(failed))
            # Camayoc also reports an external recipe precondition failure as exit 2.
            if self.binding.declaration.idempotent and answer == "REFUSED: external command failed":
                return self._end(claimed, "pending", outcome, Pending(failed))
            receipt = self.ledger.finish(claimed, "rejected", self._clock(), _bounded(f"cy exited 2: {outcome}"),
                                         "command-refused")
            if receipt.state == "rejected":
                self._log_rejection(receipt)
            return receipt
        # A crash of cy, or a receipt it could not write, says nothing about the command.
        return self._end(claimed, "unknown", outcome, ExecutionUnknown(f"no certain outcome: {failed}"))

    def _end(self, claimed: Receipt, result: str, outcome: str, error: Exception, cause=None) -> Receipt:
        receipt = self.ledger.finish(claimed, result, self._clock(), outcome)
        if receipt.state == "done":
            return receipt  # another attempt succeeded in the meantime
        raise error from cause
