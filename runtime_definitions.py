"""Read one complete declaration graph. Only the host binds executable capabilities."""
from collections import defaultdict
from dataclasses import dataclass
import json
import re

from quipu_reactions import CORE, QUIPU, RDFS_LABEL, _iri

TYPE = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type"


def read_rows(quipu, query, *, strict=False):
    result = quipu._request("POST", "/query", {"query": query})
    rows = result.get("rows")
    if (not isinstance(rows, list) or result.get("truncated", strict) is not False
            or result.get("partial", False) is not False or result.get("error")
            or result.get("complete", True) is not True
            or result.get("count", None if strict else len(rows)) != len(rows)):
        raise ValueError("incomplete definition query")
    return rows


@dataclass
class Snapshot:
    rules: list
    emitters: list
    policies: dict
    revisions: dict


def _one(fields, key):
    values = fields.get(key, ())
    if len(values) != 1:
        raise ValueError(f"expected one {key}")
    return next(iter(values))


def _boolean(value):
    return {"true": True, "false": False, "1": True, "0": False}[value]


def _routing(policies, host):
    from github_routes import parse_config

    doc = {"version": 1, "members": host["members"], "repos": {}}
    for policy in policies:
        for key in ("graph", "administrator", "window_days"):
            if doc.setdefault(key, policy[key]) != policy[key]:
                raise ValueError("inconsistent routing policies")
        repo = policy["repository"]
        if repo in doc["repos"]:
            raise ValueError("duplicate repository")
        doc["repos"][repo] = {"required_checks": policy["required_checks"]}
    parse_config(doc)
    return json.dumps(doc, sort_keys=True)


def load(quipu, host, previous=None):
    from chaski import Rule, parse_emitters

    graph, p = host["graph"], host["profile"]
    _iri(p)
    query = (f"SELECT (STR(?s) AS ?subject) (STR(?k) AS ?key) (STR(?v) AS ?value) "
             f"WHERE {{ GRAPH {_iri(graph)} {{ ?s ?k ?v }} }}")
    nodes = defaultdict(lambda: defaultdict(set))
    for row in read_rows(quipu, query, strict=True):
        s, k, v = (row[name] for name in ("subject", "key", "value"))
        _iri(s)
        _iri(k)
        if not isinstance(v, str) or not v.strip() or v in nodes[s][k]:
            raise ValueError("empty or ambiguous definition value")
        nodes[s][k].add(v)
    rules, policies, sinks, revisions, sources = {}, {}, {}, {}, {}
    labels = set()
    for s, fields in nodes.items():
        kinds = fields[TYPE] - {QUIPU + "Reaction"}
        if len(kinds) != 1:
            raise ValueError("ambiguous declaration type")
        kind = next(iter(kinds))
        label, owner = _one(fields, RDFS_LABEL), _one(fields, QUIPU + "owner")
        if (kind, label) in labels:
            raise ValueError("duplicate declaration label")
        labels.add((kind, label))
        tx = _one(fields, p + "definitionTx")
        if not re.fullmatch("[1-9][0-9]*", tx):
            raise ValueError("invalid definition transaction")
        revisions[s] = (int(tx), fields)
        if previous and s in previous.revisions:
            old, body = previous.revisions[s]
            if int(tx) < old or (old == int(tx) and body != fields):
                raise ValueError("stale definition transaction")
        if kind == p + "ReactionRule":
            if QUIPU + "Reaction" not in fields[TYPE]:
                raise ValueError("missing Reaction type")
            data = {key: _one(fields, CORE + key) for key in ("triggerKind", "condition")}
            if QUIPU + "schedule" in fields:
                data["schedule"] = _one(fields, QUIPU + "schedule")
            if CORE + "eventTypes" in fields:
                data["eventTypes"] = ",".join(sorted(fields[CORE + "eventTypes"]))
            if ("schedule" in data) == ("eventTypes" in data):
                raise ValueError("expected one trigger")
            rule = Rule.from_dict(dict(data, label=label, owner=owner,
                                       severity=_one(fields, QUIPU + "severity"),
                                       enabled=_boolean(_one(fields, CORE + "enabled")),
                                       action=sorted(fields.get(CORE + "action", ()))))
            rule.definition_tx = int(tx)
            rules[s] = rule
        elif kind == p + "RoutingPolicy":
            policy = {key: _one(fields, p + key) for key in ("graph", "repository", "administrator")}
            policy["window_days"] = int(_one(fields, p + "windowDays"))
            policy["required_checks"] = sorted(fields.get(p + "requiredCheck", ()))
            _routing([policy], host)
            policies[s] = policy
        elif kind == p + "Sink":
            name = _one(fields, p + "binding")
            sink_kind = _one(fields, p + "kind")
            sinks[s] = (sink_kind, host["sinks"][name][sink_kind])
        elif kind == p + "Emitter":
            sources[s] = dict(label=label, owner=owner, schedule=_one(fields, QUIPU + "schedule"),
                              baseline_emits=_boolean(_one(fields, p + "baselineEmits")),
                              **{key: _one(fields, p + key) for key in ("trigger", "event", "key", "from", "to")})
        else:
            raise ValueError("unsupported declaration type")

    active = [rule for rule in rules.values() if rule.enabled]
    if not active:
        raise ValueError("empty active rule set")
    emitters = []
    for s, data in sources.items():
        fields = nodes[s]
        links = fields.get(p + "sink", set())
        routes = sorted(fields.get(p + "policy", ()))
        data["sink"] = dict(sinks[link] for link in links)
        if not links or len(data["sink"]) != len(links):
            raise ValueError("missing or duplicate sink")
        if data["trigger"] != "external":
            command = host["adapters"][_one(fields, p + "adapter")]
            if not isinstance(command, list) or not command or not all(isinstance(a, str) and a for a in command):
                raise ValueError("invalid adapter binding")
            if command.count("{routing}") != int(bool(routes)):
                raise ValueError("routing policy binding mismatch")
            data["command"] = [_routing([policies[r] for r in routes], host) if a == "{routing}" else a
                               for a in command]
        elif routes or p + "adapter" in fields:
            raise ValueError("external emitter cannot invoke an adapter")
        [(emitter, sink)] = parse_emitters({"emitters": [data], "commands": host.get("commands")})
        emitter.definition_tx = max(revisions[ref][0] for ref in [s, *links, *routes])
        emitters.append((emitter, sink))
    return Snapshot(active, emitters, policies, revisions)
