"""Offline checks for the draft declaration profile."""

import ast
import re
from pathlib import Path

from pyshacl import validate
from rdflib import Graph, Literal, Namespace

HERE = Path(__file__).parent
P = Namespace("urn:example:reaction-profile:")
EX = Namespace("https://example.org/config/")
CORE = Namespace("https://w3id.org/intigraph/camayoc/core/ns#")
Q = Namespace("https://w3id.org/intigraph/quipu/ns#")


def check_flags():
    register = (HERE / "README.md").read_text().split("## Invocation register")[1]
    rows = [line.split("|")[1:3] for line in register.splitlines() if line.startswith("|")]
    aliases = {"chaski_prime": "chaski prime", "demo": "chaski demo", "emitter": "emitter disposition"}
    for path in HERE.parents[1].glob("*.py"):
        if path.name.startswith("test_"):
            continue
        name = aliases.get(path.stem, path.stem)
        entries = [flags for names, flags in rows if name in names.strip().split(" / ")]
        if name == "chaski":
            entries.extend(flags for names, flags in rows if names.strip() in {
                "Resource and stream controls", "Source custody",
            })
        documented = set(re.findall(r"--[a-z0-9-]+", " ".join(entries)))
        for call in ast.walk(ast.parse(path.read_text())):
            if not isinstance(call, ast.Call) or getattr(call.func, "attr", "") != "add_argument":
                continue
            for arg in call.args:
                if isinstance(arg, ast.Constant) and str(arg.value).startswith("--"):
                    if arg.value != "--version" and arg.value not in documented:
                        raise AssertionError((path.name, arg.value))


def check():
    check_flags()
    shapes = Graph().parse(HERE / "proposal.ttl")
    example = Graph().parse(HERE / "example.ttl")
    valid, _, report = validate(example, shacl_graph=shapes, meta_shacl=True)
    if not valid:
        raise AssertionError(report)

    for subject, predicate, value in (
        (EX.rule, CORE.enabled, Literal("false")),
        (EX.rule, Q.schedule, Literal("PT1M")),
        (EX.rule, P.recruitsAgentType, EX.missing),
        (EX.source, P.sink, EX.policy),
        (EX.source, P.trigger, Literal("external")),
        (EX.policy, P.windowDays, Literal(0)),
        (EX.output, P.binding, Literal("/tmp/output")),
        (EX.output, P.reaction, EX.source),
    ):
        candidate = example + Graph()
        candidate.set((subject, predicate, value))
        if validate(candidate, shacl_graph=shapes)[0]:
            raise AssertionError((subject, predicate, value))
    print("Shape syntax, example and eight invalid variants checked")


if __name__ == "__main__":
    check()
