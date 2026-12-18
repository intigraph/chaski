"""Opt-in admission for resolved graph definitions at the command boundary.

Only trusted host adapters supply grants, command reach, call provenance,
review and approval records. None of these come from the triggering event.
"""
from dataclasses import asdict, dataclass
import hashlib
import json
from pathlib import Path
import re
import subprocess

from camayoc_command_sink import Binding, bound_arguments, lookup


def fingerprint(value):
    raw = json.dumps(value, sort_keys=True, allow_nan=False, separators=(",", ":"))
    return hashlib.sha256(raw.encode()).hexdigest()


@dataclass(frozen=True)
class Definition:
    graph: str
    subject: str
    kind: str
    revision: int  # Last change to the complete resolved definition, including linked records.
    binding: Binding
    reach: str
    max_depth: int

    def __post_init__(self):
        if self.kind not in ("ReactionRule", "Emitter"):
            raise ValueError("unknown definition kind")
        if self.reach not in ("read", "write", "act", "outward", "spend"):
            raise ValueError("unknown command reach")
        if not all(isinstance(v, str) and v.strip() for v in (self.graph, self.subject)):
            raise ValueError("missing graph or subject")
        if any(type(v) is not int or v < 1 for v in (self.revision, self.max_depth)):
            raise ValueError("positive revision and depth required")

    @property
    def pin(self):
        return fingerprint(asdict(self))


@dataclass(frozen=True)
class Fact:
    event: dict
    # Ordered definition IRIs resolved from the originating CommandCall chain.
    ancestors: tuple[str, ...] | None


@dataclass(frozen=True)
class Approval:
    pin: str
    record: str


@dataclass(frozen=True)
class Report:
    pin: str
    policy_output: str
    decisions: tuple[dict, ...]

    @property
    def receipt(self):
        return fingerprint(asdict(self))


@dataclass(frozen=True)
class Review:
    receipt: str
    person: str


def present_for_review(definition: Definition, report: Report, *, person: str,
                       show=print, confirm=input) -> Review | None:
    """Present the complete replay on a trusted operator console before acknowledgement."""
    if not person.strip() or report.pin != definition.pin or not report.decisions:
        raise ValueError("review requires a person and matching history")
    receipt = report.receipt
    show(json.dumps({"definition": asdict(definition), "backtest": asdict(report)},
                    indent=2, sort_keys=True))
    if confirm("Type reviewed to acknowledge this backtest: ") == "reviewed":
        return Review(receipt, person)
    return None


def evaluate(definition: Definition, fact: Fact):
    event_id = fact.event.get("event_id")
    binding = definition.binding
    row = dict(pin=definition.pin, event_id=event_id, command=binding.declaration.name,
               outcome="refused")
    chain = fact.ancestors
    if not isinstance(event_id, str) or not event_id:
        return dict(row, reason="missing event id")
    if not isinstance(chain, tuple) or any(not isinstance(s, str) or not s.strip() for s in chain):
        return dict(row, reason="unknown provenance")
    if definition.subject in chain:
        return dict(row, reason="re-entry")
    if len(chain) >= definition.max_depth:
        return dict(row, reason="depth exceeded")
    if any(lookup(fact.event, key) != value for key, value in binding.match):
        return dict(row, outcome="skipped")
    try:
        arguments = bound_arguments(binding, fact.event)
    except ValueError as exc:
        return dict(row, reason=str(exc))
    return dict(row, outcome="would-call", arguments=fingerprint(arguments))


def backtest(definition: Definition, history, *, database: Path, policy_dir: Path,
             from_tx: int, to_tx: int) -> Report:
    """Replay actual policy transactions and the corresponding recorded command inputs."""
    if not database.is_file() or not 1 <= from_tx <= to_tx:
        raise ValueError("existing history and bounded interval required")
    decisions = tuple(evaluate(definition, fact) for fact in history)
    if not decisions:
        raise ValueError("no recorded events")
    policy = policy_dir / f"{definition.kind}.ttl"
    result = subprocess.run(
        ["quipu", "policy", "backtest", str(policy), "--db", str(database),
         "--from-tx", str(from_tx), "--to-tx", str(to_tx)],
        capture_output=True, text=True, check=True, timeout=120)
    summary = (rf"^backtest of '[^']+/Approve{definition.kind}' over tx {from_tx}\.\.={to_tx}: "
               r"this rule would have fired \d+ time\(s\) across [1-9]\d* evaluation\(s\)")
    if not re.search(summary, result.stdout, re.MULTILINE):
        raise ValueError("unverified policy coverage")
    return Report(definition.pin, result.stdout, decisions)


def deliver(definition: Definition, fact: Fact, *, definitions_graph: str,
            writer_grants: set[str], record, dispatch, report: Report | None = None,
            review: Review | None = None, approval: Approval | None = None):
    """Audit before dispatch. The host supplies current, verified records on each call."""
    if definition.graph != definitions_graph or definitions_graph not in writer_grants:
        record(dict(pin=definition.pin, outcome="refused", reason="definitions grant required"))
        return
    row = evaluate(definition, fact)
    if row["outcome"] != "would-call":
        record(row)
        return
    if not (report and report.decisions and report.policy_output.strip() and report.pin == definition.pin
            and review and review.person.strip()
            and review.receipt == report.receipt):
        record(dict(row, reason="pending human backtest review"))
        return
    if definition.reach not in ("read", "write"):
        if not (approval and approval.pin == definition.pin and approval.record.strip()):
            record(dict(row, reason="require-approval"))
            return
        row["approval"] = approval.record
    record(dict(row, outcome="dispatch", review=review.receipt, person=review.person))
    dispatch(definition, fact.event, fact.ancestors + (definition.subject,))
