"""Quipu-held Reactions: load, damp, fire, start a Shuttle run, recruit.

Local YAML rules stay the default. This module reads Reaction facts back from
ONE named graph and acts on a Reaction only when all of these hold:

- the operator pinned the Reaction's label to the SHA-256 of its canonical
  fields (``reaction_digest``), and the served fields hash to that pin;
- the Reaction carries an explicit ``enabled true`` fact (default OFF), or a
  ``shadow true`` fact, in which case it records would-recruit facts only.

On a match the pipeline is: damping decision -> ReactionFiring fact (focus,
focus version, causal depth) -> ``shuttle start`` of the pinned workflow with
``--with focus=<IRI>`` -> ``<run> firedBy <firing>`` fact -> ``st agent spawn
--ephemeral --job <job> --workflow-run <run IRI>``. st derives repo/pr/head
from the run's bound focus and is idempotent on (run, step).

Damping: a firing whose causal depth exceeds MAX_CAUSAL_DEPTH is refused;
depth = 1 + the deepest firing behind the run whose job wrote the focus fact.
The dedupe key is (reaction, focus, focus version), and one focus fires at
most once per FOCUS_COOLDOWN_S. Every refusal is written as a fact, never a
silent drop. A read that fails is UNKNOWN: the match is refused (as a fact)
and evaluated again next tick, never treated as depth 1 or as no match.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import logging
import re
import sqlite3
import subprocess
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable

LOG = logging.getLogger("chaski.quipu_reactions")

MAX_CAUSAL_DEPTH = 3
FOCUS_COOLDOWN_S = 600
CORE = "https://w3id.org/intigraph/camayoc/core/ns#"
QUIPU = "https://w3id.org/intigraph/quipu/ns#"
PROV = "http://www.w3.org/ns/prov#"
RDFS_LABEL = "http://www.w3.org/2000/01/rdf-schema#label"
IRI = re.compile(r"[A-Za-z][A-Za-z0-9+.-]*:[^\s<>\"{}|^`\\]+")
SHA256 = re.compile(r"[0-9a-f]{64}")
RUN_ID = re.compile(r"[A-Za-z0-9._-]{1,128}")
JOBS = {"review", "merge", "triage", "task"}

# Terms default to the owned vocabulary chaski already writes; every one can be
# overridden in config so a deployment names exactly the served IRI.
DEFAULT_TERMS = {
    "Reaction": QUIPU + "Reaction",
    "ReactionFiring": QUIPU + "ReactionFiring",
    "ReactionRefusal": CORE + "ReactionRefusal",
    "condition": CORE + "condition",
    "triggerKind": CORE + "triggerKind",
    "eventTypes": CORE + "eventTypes",
    "schedule": QUIPU + "schedule",
    "owner": QUIPU + "owner",
    "enabled": CORE + "enabled",
    "shadow": CORE + "shadow",
    "assignsWorkflow": CORE + "assignsWorkflow",
    "workflowVersion": CORE + "workflowVersion",
    "workflowDigest": CORE + "workflowDigest",
    "recruitsJob": CORE + "recruitsJob",
    "firedBy": CORE + "firedBy",
    "focus": CORE + "focus",
    "focusVersion": CORE + "focusVersion",
    "causalDepth": CORE + "causalDepth",
    "startedAt": CORE + "startedAt",
    "refusalReason": CORE + "refusalReason",
    "wouldRecruit": CORE + "wouldRecruit",
}

# Fields that make up a Reaction's identity for the digest pin. A change to any
# of them changes the digest, so the operator must re-pin before it acts.
DIGEST_FIELDS = ("label", "triggerKind", "condition", "eventTypes", "schedule", "owner",
                 "workflow", "workflowVersion", "workflowDigest", "job")


class Unknown(RuntimeError):
    """A read could not be completed; the answer is UNKNOWN, not empty."""


def _iri(value: str) -> str:
    if not isinstance(value, str) or not IRI.fullmatch(value):
        raise ValueError(f"not an absolute IRI: {str(value)[:80]!r}")
    return f"<{value}>"


def _lit(value) -> str:
    return json.dumps(str(value))


def _truthy(values: set[str]) -> bool:
    """Only one unambiguous true literal counts; anything else stays off."""
    return values == {"true"} or values == {"1"}


def reaction_digest(fields: dict) -> str:
    canon = {k: fields.get(k, "") for k in DIGEST_FIELDS}
    raw = json.dumps(canon, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(raw.encode("ascii")).hexdigest()


@dataclass(frozen=True)
class QuipuReaction:
    iri: str
    fields: dict
    digest: str
    mode: str  # "active" | "shadow" | "off" | "refused"
    reason: str = ""

    @property
    def label(self) -> str:
        return self.fields["label"]


def load_reactions(query: Callable[[str], list[dict]], graph: str, pins: dict[str, str],
                   terms: dict[str, str] | None = None) -> list[QuipuReaction]:
    """Read Reactions from one named graph and classify each against its pin.

    Raises Unknown when the read fails or is truncated: the caller keeps its
    previously loaded set rather than treating "could not look" as "none".
    """
    t = {**DEFAULT_TERMS, **(terms or {})}
    props = {"label": RDFS_LABEL, **{k: t[k] for k in (
        "triggerKind", "condition", "eventTypes", "schedule", "owner", "enabled", "shadow",
        "workflowVersion", "workflowDigest")}, "workflow": t["assignsWorkflow"],
        "job": t["recruitsJob"]}
    values = " ".join(f"(<{iri}> {_lit(name)})" for name, iri in props.items())
    sparql = (f"SELECT ?r ?k ?v WHERE {{ GRAPH {_iri(graph)} {{ ?r a <{t['Reaction']}> . "
              f"VALUES (?p ?k) {{ {values} }} ?r ?p ?v }} }} LIMIT 2001")
    try:
        rows = query(sparql)
    except Exception as exc:  # noqa: BLE001 - any failure is UNKNOWN
        raise Unknown(f"reaction read failed: {type(exc).__name__}: {str(exc)[:200]}") from None
    if len(rows) > 2000:
        raise Unknown("reaction read truncated")
    found: dict[str, dict[str, set[str]]] = {}
    for row in rows:
        try:
            found.setdefault(str(row["r"]), {}).setdefault(str(row["k"]), set()).add(str(row["v"]))
        except KeyError:
            raise Unknown("reaction read returned a malformed row") from None
    out = []
    for iri in sorted(found):
        vals = found[iri]
        single = {k: next(iter(v)) for k, v in vals.items() if len(v) == 1}
        fields = {k: single.get(k, "") for k in DIGEST_FIELDS}
        digest = reaction_digest(fields)
        mode, reason = _classify(iri, vals, fields, digest, pins)
        out.append(QuipuReaction(iri, fields, digest, mode, reason))
    return out


def _classify(iri, vals, fields, digest, pins):
    ambiguous = sorted(k for k in DIGEST_FIELDS if len(vals.get(k, ())) > 1)
    if ambiguous:
        return "refused", f"ambiguous field(s) {ambiguous}"
    label = fields["label"]
    if not label:
        return "refused", "no label"
    pin = pins.get(label)
    if pin is None:
        return "off", "not pinned by the operator"
    if pin != digest:
        return "refused", "served fields differ from the pinned digest"
    if "?focus" not in fields["condition"]:
        return "refused", "condition must SELECT ?focus"
    if fields["job"] not in JOBS:
        return "refused", "recruitsJob must name a known job"
    if not (fields["workflow"] and fields["workflowVersion"]
            and SHA256.fullmatch(fields["workflowDigest"])):
        return "refused", "workflow name, version and digest must be pinned"
    if _truthy(vals.get("enabled", set())):
        return "active", ""
    if _truthy(vals.get("shadow", set())):
        return "shadow", ""
    return "off", "no enabled fact (default off)"


@dataclass(frozen=True)
class Decision:
    admit: bool
    reason: str = ""
    depth: int | None = None


class Damper:
    """Dedupe on (reaction, focus, focus version) and a per-focus cooldown.

    State is a small SQLite file so a restart neither repeats a firing nor
    forgets a cooldown.
    """

    def __init__(self, path: Path | str, cooldown_s: int = FOCUS_COOLDOWN_S,
                 max_depth: int = MAX_CAUSAL_DEPTH):
        self.db = sqlite3.connect(str(path))
        self.db.execute("CREATE TABLE IF NOT EXISTS fired (reaction TEXT, focus TEXT, version TEXT,"
                        " at REAL, PRIMARY KEY (reaction, focus, version))")
        self.db.commit()
        self.cooldown_s, self.max_depth = cooldown_s, max_depth

    def decide(self, reaction: str, focus: str, version: str, depth: int | None,
               now: float) -> Decision:
        if depth is None:
            return Decision(False, "causal depth UNKNOWN", None)
        if depth > self.max_depth:
            return Decision(False, f"causal depth {depth} exceeds {self.max_depth}", depth)
        if self.db.execute("SELECT 1 FROM fired WHERE reaction=? AND focus=? AND version=?",
                           (reaction, focus, version)).fetchone():
            return Decision(False, "duplicate (reaction, focus, focus version)", depth)
        last = self.db.execute("SELECT MAX(at) FROM fired WHERE focus=?", (focus,)).fetchone()[0]
        if last is not None and now - last < self.cooldown_s:
            return Decision(False, f"focus cooldown {self.cooldown_s}s", depth)
        return Decision(True, "", depth)

    def record(self, reaction: str, focus: str, version: str, now: float) -> None:
        self.db.execute("INSERT OR IGNORE INTO fired VALUES (?, ?, ?, ?)",
                        (reaction, focus, version, now))
        self.db.commit()


def causal_depth(query: Callable[[str], list[dict]], focus: str,
                 terms: dict[str, str] | None = None) -> int | None:
    """1 + the deepest firing behind a run whose job wrote the focus fact.

    The job ledger exports each recruited job as prov:wasInformedBy its run;
    the focus fact names its writer through prov. No such chain is depth 1. A
    failed read is None (UNKNOWN), which the damper refuses.
    """
    t = {**DEFAULT_TERMS, **(terms or {})}
    sparql = (f"SELECT (MAX(?d) AS ?depth) WHERE {{ "
              f"{_iri(focus)} <{PROV}wasGeneratedBy>|<{PROV}wasAttributedTo> ?job . "
              f"?job <{PROV}wasInformedBy> ?run . ?run <{t['firedBy']}> ?firing . "
              f"?firing <{t['causalDepth']}> ?d }}")
    try:
        rows = query(sparql)
    except Exception:  # noqa: BLE001 - UNKNOWN, never depth 1
        return None
    raw = rows[0].get("depth") if rows else None
    if raw in (None, ""):
        return 1
    try:
        return 1 + int(str(raw).split("^^")[0].strip('"'))
    except ValueError:
        return None


def run_id_for(reaction: str, focus: str, version: str) -> str:
    key = json.dumps([reaction, focus, version], separators=(",", ":"))
    return "reaction-" + hashlib.sha256(key.encode()).hexdigest()[:32]


def firing_iri_for(ns: str, run_id: str) -> str:
    return f"{ns}firing-{run_id.removeprefix('reaction-')}"


@dataclass
class Pipeline:
    """One evaluation pass over the loaded Quipu Reactions."""

    query: Callable[[str], list[dict]]
    write: Callable[[str, str], None]  # (turtle, snapshot) -> raises on failure
    damper: Damper
    ns: str
    shuttle_argv: list[str] = field(default_factory=lambda: ["shuttle"])
    st_argv: list[str] = field(default_factory=lambda: ["st"])
    shuttle_agent: str = "chaski"
    run_ns: str = "urn:shuttle:run:"
    terms: dict[str, str] = field(default_factory=dict)
    run: Callable[..., subprocess.CompletedProcess] = subprocess.run
    timeout_s: float = 600.0

    def __post_init__(self):
        self.t = {**DEFAULT_TERMS, **self.terms}

    def matches(self, reaction: QuipuReaction) -> list[tuple[str, str]]:
        rows = self.query(reaction.fields["condition"])
        out = set()
        for row in rows:
            focus = row.get("focus")
            if focus is None:
                continue
            _iri(str(focus))
            out.add((str(focus), str(row.get("focusVersion") or "")))
        return sorted(out)

    def tick(self, reactions: list[QuipuReaction], now: float | None = None) -> list[dict]:
        now = time.time() if now is None else now
        results = []
        for reaction in reactions:
            if reaction.mode not in ("active", "shadow"):
                continue
            try:
                found = self.matches(reaction)
            except Exception as exc:  # noqa: BLE001 - UNKNOWN: keep no new state
                LOG.warning("%s: condition UNKNOWN: %s", reaction.label, type(exc).__name__)
                results.append({"reaction": reaction.label, "outcome": "unknown"})
                continue
            for focus, version in found:
                results.append(self.fire(reaction, focus, version, now))
        return results

    def fire(self, reaction: QuipuReaction, focus: str, version: str, now: float) -> dict:
        depth = causal_depth(self.query, focus, self.t)
        decision = self.damper.decide(reaction.iri, focus, version, depth, now)
        run_id = run_id_for(reaction.iri, focus, version)
        base = {"reaction": reaction.label, "focus": focus, "focus_version": version,
                "depth": depth, "run": self.run_ns + run_id}
        if not decision.admit:
            self._refusal(reaction, focus, version, decision, now)
            return {**base, "outcome": "refused", "reason": decision.reason}
        firing = firing_iri_for(self.ns, run_id)
        if reaction.mode == "shadow":
            self.write(self._firing_turtle(reaction, firing, focus, version, depth, now,
                                           shadow=True), f"chaski-shadow-{run_id}")
            self.damper.record(reaction.iri, focus, version, now)
            return {**base, "outcome": "would-recruit"}
        self.write(self._firing_turtle(reaction, firing, focus, version, depth, now),
                   f"chaski-firing-{run_id}")
        started, detail = self._shuttle_start(reaction, run_id, focus)
        if not started:
            # The firing stands; no damper record, so the next tick retries.
            self._refusal(reaction, focus, version, Decision(False, detail, depth), now)
            return {**base, "outcome": "start-failed", "reason": detail}
        run_iri = self.run_ns + run_id
        self.write(f"{_iri(run_iri)} <{self.t['firedBy']}> {_iri(firing)} .\n",
                   f"chaski-run-{run_id}")
        self.damper.record(reaction.iri, focus, version, now)
        spawned, detail = self._recruit(reaction, run_iri)
        if not spawned:
            # The run stays waiting at its step; st is idempotent on (run, step).
            self._refusal(reaction, focus, version, Decision(False, detail, depth), now)
            return {**base, "outcome": "recruit-refused", "reason": detail}
        return {**base, "outcome": "recruited"}

    def shuttle_start_argv(self, reaction: QuipuReaction, run_id: str, focus: str) -> list[str]:
        f = reaction.fields
        return [*self.shuttle_argv, "start", "--agent", self.shuttle_agent,
                "--version", f["workflowVersion"], "--digest", f["workflowDigest"],
                "--with", f"focus={focus}", f["workflow"], run_id]

    def recruit_argv(self, reaction: QuipuReaction, run_iri: str) -> list[str]:
        return [*self.st_argv, "agent", "spawn", "--ephemeral", "--job",
                reaction.fields["job"], "--workflow-run", run_iri]

    def _call(self, argv: list[str]) -> tuple[int, str]:
        try:
            p = self.run(argv, capture_output=True, text=True, timeout=self.timeout_s,
                         check=False)
        except (OSError, subprocess.TimeoutExpired) as exc:
            return -1, f"{argv[0]}: {type(exc).__name__}"
        return p.returncode, ((p.stdout or "") + (p.stderr or "")).strip()[-300:]

    def _shuttle_start(self, reaction, run_id, focus):
        if not RUN_ID.fullmatch(run_id):
            return False, "run id malformed"
        code, out = self._call(self.shuttle_start_argv(reaction, run_id, focus))
        if code == 0 or f"run '{run_id}' already exists" in out:
            return True, out
        return False, f"shuttle start exited {code}: {out}"

    def _recruit(self, reaction, run_iri):
        code, out = self._call(self.recruit_argv(reaction, run_iri))
        if code == 0:
            return True, out
        return False, f"st exited {code}: {out}"

    def _stamp(self, now: float) -> str:
        return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now))

    def _firing_turtle(self, reaction, firing, focus, version, depth, now, shadow=False):
        t = self.t
        lines = [f"{_iri(firing)} a <{t['ReactionFiring']}> ;",
                 f"  <{t['firedBy']}> {_iri(reaction.iri)} ;",
                 f"  <{t['focus']}> {_iri(focus)} ;",
                 f"  <{t['causalDepth']}> {int(depth)} ;",
                 f"  <{t['startedAt']}> \"{self._stamp(now)}\"^^"
                 "<http://www.w3.org/2001/XMLSchema#dateTime>"]
        if version:
            lines[-1] += " ;"
            lines.append(f"  <{t['focusVersion']}> {_lit(version)}")
        if shadow:
            lines[-1] += " ;"
            lines.append(f"  <{t['wouldRecruit']}> {_lit(reaction.fields['job'])}")
        return "\n".join(lines) + " .\n"

    def _refusal(self, reaction, focus, version, decision, now):
        key = json.dumps([reaction.iri, focus, version, decision.reason, int(now)])
        iri = f"{self.ns}reaction-refusal-{hashlib.sha256(key.encode()).hexdigest()[:32]}"
        t = self.t
        turtle = (f"{_iri(iri)} a <{t['ReactionRefusal']}> ;\n"
                  f"  <{t['firedBy']}> {_iri(reaction.iri)} ;\n"
                  f"  <{t['focus']}> {_iri(focus)} ;\n"
                  + (f"  <{t['focusVersion']}> {_lit(version)} ;\n" if version else "")
                  + (f"  <{t['causalDepth']}> {int(decision.depth)} ;\n"
                     if decision.depth is not None else "")
                  + f"  <{t['refusalReason']}> {_lit(decision.reason)} ;\n"
                  f"  <{t['startedAt']}> \"{self._stamp(now)}\"^^"
                  "<http://www.w3.org/2001/XMLSchema#dateTime> .\n")
        try:
            self.write(turtle, iri.rsplit("/", 1)[-1])
        except Exception as exc:  # noqa: BLE001 - logged, and the match retries next tick
            LOG.error("%s: refusal fact not written (%s): %s", reaction.label,
                      decision.reason, type(exc).__name__)


def main(argv: list[str] | None = None) -> int:
    """One pass: `python quipu_reactions.py --config reactions.yaml`."""
    import yaml

    import chaski

    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--config", type=Path, required=True)
    ap.add_argument("--dry-run", action="store_true", help="load and classify only")
    a = ap.parse_args(argv)
    conf = yaml.safe_load(a.config.read_text()) or {}
    quipu = chaski.Quipu(conf["quipu"], float(conf.get("timeout_s", 10)))

    def query(sparql: str) -> list[dict]:
        out = quipu._request("POST", "/query", {"query": sparql})
        if out.get("truncated") or out.get("rows") is None:
            raise Unknown("query truncated or without rows")
        return out["rows"]

    loaded = load_reactions(query, conf["graph"], dict(conf.get("pins") or {}),
                            conf.get("terms"))
    for r in loaded:
        print(json.dumps({"reaction": r.label, "iri": r.iri, "mode": r.mode,
                          "digest": r.digest, "reason": r.reason}, sort_keys=True))
    if a.dry_run:
        return 0
    sink = _knot_writer(conf)
    pipe = Pipeline(query, sink, Damper(conf["state"]), conf["ns"],
                    shuttle_argv=list(conf.get("shuttle_argv") or ["shuttle"]),
                    st_argv=list(conf.get("st_argv") or ["st"]),
                    terms=dict(conf.get("terms") or {}))
    for result in pipe.tick(loaded):
        print(json.dumps(result, sort_keys=True))
    return 0


def _knot_writer(conf: dict) -> Callable[[str, str], None]:
    import urllib.request

    from graph_sink import CLIENT_LABEL, USER_AGENT, provenance_headers
    token = Path(conf["token_file"]).read_text().strip() if conf.get("token_file") else ""

    def write(turtle: str, snapshot: str) -> None:
        body = {"turtle": turtle, "actor": "chaski", "source": snapshot,
                "replace_snapshot": True, "snapshot": snapshot}
        req = urllib.request.Request(
            conf["quipu"].rstrip("/") + "/knot", data=json.dumps(body).encode(), method="POST",
            headers={"Content-Type": "application/json", "User-Agent": USER_AGENT,
                     "X-Quipu-Client": CLIENT_LABEL, **provenance_headers(),
                     **({"Authorization": f"Bearer {token}"} if token else {})})
        with urllib.request.urlopen(req, timeout=float(conf.get("timeout_s", 10))) as resp:
            out = json.loads(resp.read() or b"{}")
        if out.get("conforms") is False or not out.get("tx_id"):
            raise ConnectionError(f"{snapshot}: write not proved: {str(out)[:200]}")
    return write


if __name__ == "__main__":
    raise SystemExit(main())
