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

Delivery identity is (reaction, event id), kept in a sqlite call ledger:

- `done`: the command returned an asserted receipt. A replay of the same event
  is acknowledged without a second call. Only declarations with dedup: args
  also suppress different events with identical completed arguments.
- `rejected`: invalid arguments or a CLI validation failure. Logged and settled.
- `pending`: the command returned a refusal or a not-yet-landed outcome. The
  sink raises, the emitter keeps the event and retries it with the SAME event
  id; nothing new is minted.
- `claimed` or `unknown`: a call started but no outcome was observed (a crash
  or a timeout). A command not declared idempotent is never run a second time
  for that event: the sink keeps raising until an operator settles it.
- `skipped`: `match` did not hold. No call was made.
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
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path

LOG = logging.getLogger(__name__)
NAME = re.compile(r"[a-z][a-z0-9-]{0,47}\.[a-z][a-z0-9-]{0,47}")
PARAM = re.compile(r"[a-z][a-z0-9_]{0,47}")
SEGMENT = re.compile(r"[A-Za-z_][A-Za-z0-9_-]{0,63}")
MAX_VALUE = 1024
MAX_OUTCOME = 512


class ExecutionUnknown(RuntimeError):
    """A call started without an observed outcome; it is never run again."""


class Pending(ConnectionError):
    """The command answered without an asserted receipt; retry the same event."""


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
        raise ValueError(f"camayoc-command bind names undeclared parameters {sorted(unknown)}")
    missing = [p.name for p in declaration.parameters if not p.optional and p.name not in raw]
    if missing:
        raise ValueError(f"camayoc-command bind is missing required parameters {missing}")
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
    for key, kind, source in binding.bind:
        value = source if kind == "const" else lookup(event, source)
        if value is _MISSING or value is None:
            if params[key].optional:
                continue
            raise ValueError(f"bind {key}: event has no {source}")
        if params[key].boolean:
            if type(value) is not bool:
                raise ValueError(f"bind {key}: not a boolean")
        else:
            if type(value) is int:
                value = str(value)
            if (not isinstance(value, str) or not value or len(value) > MAX_VALUE
                    or value.startswith("-") or any(ord(c) < 32 or ord(c) == 127 for c in value)):
                raise ValueError(f"bind {key}: not a safe argument value")
        out[key] = value
    return out


def command_argv(binding: Binding, arguments: dict) -> list[str]:
    """`cy <interface> <verb>` with positionals in declared order, then options."""
    if binding.declaration.cy is None:
        raise FileNotFoundError("cy missing on PATH at config load")
    argv = [binding.declaration.cy, *binding.declaration.verb]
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


def _bounded(text: str) -> str:
    lines = [line for line in (text or "").splitlines() if line.strip()]
    return (lines[-1] if lines else "")[:MAX_OUTCOME]


class CallLedger:
    """(reaction, event id) -> state. Survives restarts; never reruns a done call."""

    def __init__(self, path):
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        # One sink owns this connection; its runner may deliver from another thread.
        self.db = sqlite3.connect(str(path), check_same_thread=False)
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            schema = self.db.execute(
                "SELECT sql FROM sqlite_master WHERE type='table' AND name='command_calls'").fetchone()
            if schema and "'rejected'" not in schema[0]:
                # SQLite requires rebuilding the table to widen the state CHECK.
                self.db.execute("ALTER TABLE command_calls RENAME TO command_calls_old")
                self._create_table()
                self.db.execute("INSERT INTO command_calls SELECT * FROM command_calls_old")
                self.db.execute("DROP TABLE command_calls_old")
            elif not schema:
                self._create_table()

    def _create_table(self):
        self.db.execute(
            "CREATE TABLE command_calls (reaction TEXT NOT NULL, event_id TEXT NOT NULL,"
            " command TEXT NOT NULL, args_sha256 TEXT NOT NULL,"
            " state TEXT NOT NULL CHECK(state IN ('claimed','pending','done','skipped','unknown','rejected')),"
            " attempts INTEGER NOT NULL DEFAULT 0, first_at REAL NOT NULL, last_at REAL NOT NULL,"
            " outcome TEXT, PRIMARY KEY (reaction, event_id))")

    def get(self, reaction: str, event_id: str):
        return self.db.execute("SELECT state, args_sha256, attempts, outcome FROM command_calls"
                               " WHERE reaction=? AND event_id=?", (reaction, event_id)).fetchone()

    def done_with(self, reaction: str, command: str, digest: str):
        row = self.db.execute("SELECT event_id FROM command_calls WHERE reaction=? AND command=?"
                              " AND args_sha256=? AND state='done' ORDER BY first_at LIMIT 1",
                              (reaction, command, digest)).fetchone()
        return row[0] if row else None

    def set(self, reaction: str, event_id: str, command: str, digest: str, state: str,
            now: float, outcome: str | None = None, attempt: bool = False) -> None:
        self.db.execute(
            "INSERT INTO command_calls VALUES (?,?,?,?,?,?,?,?,?)"
            " ON CONFLICT(reaction, event_id) DO UPDATE SET state=excluded.state,"
            " attempts=attempts+excluded.attempts, last_at=excluded.last_at,"
            " outcome=COALESCE(excluded.outcome, outcome)",
            (reaction, event_id, command, digest, state, int(attempt), now, now, outcome))
        self.db.commit()

    def close(self) -> None:
        self.db.close()


class CamayocCommandSink:
    def __init__(self, reaction: str, binding: Binding, run=subprocess.run, clock=time.time):
        self.reaction, self.binding = reaction, binding
        self.ledger = CallLedger(binding.ledger)
        self._run, self._clock = run, clock
        self._lock = threading.Lock()

    def close(self) -> None:
        self.ledger.close()

    def deliver(self, event: dict) -> None:
        with self._lock:
            self._deliver(event)

    def _reject(self, event_id: str, digest: str, reason: str) -> None:
        name = self.binding.declaration.name
        self.ledger.set(self.reaction, event_id, name, digest, "rejected", self._clock(), _bounded(reason))
        LOG.error("reaction %s event %s command %s rejected: %s", self.reaction, event_id, name, _bounded(reason))

    def _deliver(self, event: dict) -> None:
        event_id = event.get("event_id")
        if not isinstance(event_id, str) or not event_id:
            raise ValueError("camayoc-command needs the event id")
        name = self.binding.declaration.name
        now = self._clock()
        row = self.ledger.get(self.reaction, event_id)
        if row is not None and row[0] in ("done", "skipped", "rejected"):
            return  # this event was already settled: never a second run
        if row is not None and row[0] in ("claimed", "unknown") and not self.binding.declaration.idempotent:
            self.ledger.set(self.reaction, event_id, name, row[1], "unknown", now)
            raise ExecutionUnknown(f"{name}: an earlier call for {event_id} has no observed outcome;"
                                   " it is not run again")
        if any(lookup(event, path) != want for path, want in self.binding.match):
            self.ledger.set(self.reaction, event_id, name, "", "skipped", now, "match did not hold")
            return
        try:
            arguments = bound_arguments(self.binding, event)
        except ValueError as exc:
            self._reject(event_id, "", str(exc))
            return
        digest = sha256(json.dumps([name, arguments], sort_keys=True).encode()).hexdigest()
        earlier = (self.ledger.done_with(self.reaction, name, digest)
                   if self.binding.declaration.dedup_args else None)
        if earlier is not None:
            self.ledger.set(self.reaction, event_id, name, digest, "done", now, f"duplicate of {earlier}")
            return
        self.ledger.set(self.reaction, event_id, name, digest, "claimed", now, attempt=True)
        try:
            argv = command_argv(self.binding, arguments)
            done = self._run(argv, capture_output=True, text=True, timeout=self.binding.timeout_s,
                             check=False)
        except FileNotFoundError as exc:
            # Nothing started, so nothing ran: the event stays pending.
            self.ledger.set(self.reaction, event_id, name, digest, "pending", self._clock(),
                            "cy not found")
            raise Pending(f"{name}: {exc}") from exc
        except (OSError, subprocess.TimeoutExpired) as exc:
            self.ledger.set(self.reaction, event_id, name, digest, "unknown", self._clock(),
                            type(exc).__name__)
            raise ExecutionUnknown(f"{name}: no observed outcome ({type(exc).__name__})") from exc
        if done.returncode == 0:
            self.ledger.set(self.reaction, event_id, name, digest, "done", self._clock(),
                            _bounded(done.stdout))
            return
        outcome = _bounded(done.stdout + "\n" + done.stderr)
        # Camayoc also reports an external recipe precondition failure as exit 2.
        retryable = (self.binding.declaration.idempotent
                     and (done.stdout + "\n" + done.stderr).strip() == "REFUSED: external command failed")
        if done.returncode == 2 and not retryable:
            self._reject(event_id, digest, f"cy exited 2: {outcome}")
            return
        self.ledger.set(self.reaction, event_id, name, digest, "pending", self._clock(), outcome)
        raise Pending(f"{name} exited {done.returncode}: {outcome[:300]}")
