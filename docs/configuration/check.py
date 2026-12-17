"""Offline checks for the draft declaration profile."""

import ast
import os
import re
from tempfile import TemporaryDirectory
from pathlib import Path

from pyshacl import validate
from rdflib.namespace import SH
from rdflib import Graph, Literal, Namespace

HERE = Path(__file__).parent
P = Namespace("urn:example:reaction-profile:")
EX = Namespace("https://example.org/config/")
CORE = Namespace("https://w3id.org/intigraph/camayoc/core/ns#")
Q = Namespace("https://w3id.org/intigraph/quipu/ns#")


def module_flags(path):
    flags = set()
    for call in ast.walk(ast.parse(path.read_text(), filename=str(path))):
        if not isinstance(call, ast.Call) or getattr(call.func, "attr", "") != "add_argument":
            continue
        negative = any(
            kw.arg == "action" and getattr(kw.value, "attr", None) == "BooleanOptionalAction"
            for kw in call.keywords
        )
        for arg in call.args:
            # Never silently omit a dynamically constructed option.
            if not isinstance(arg, ast.Constant) or not isinstance(arg.value, str):
                raise AssertionError(f"{path}:{call.lineno}: unresolved argument {ast.unparse(arg)}")
            if arg.value.startswith("-"):
                flags.add(arg.value)
                if negative and arg.value.startswith("--"):
                    flags.add("--no-" + arg.value[2:])
    return flags


def check_flags(root=HERE.parents[1]):
    register = (HERE / "README.md").read_text().split("## Invocation register")[1].split("## ")[0]
    documented = {}
    for line in register.splitlines():
        if line.startswith("|"):
            names, options = line.split("|")[1:3]
            for name in names.strip().split(" / "):
                if name in {"Resource and stream controls", "Source custody"}:
                    name = "chaski"
                flags = re.findall(r"(?<![\w-])--?[a-zA-Z0-9][\w-]*", options)
                if flags:
                    documented.setdefault(name, set()).update(flags)

    aliases = {"chaski_prime": "chaski prime", "demo": "chaski demo", "emitter": "emitter disposition"}
    actual = {}
    for directory, dirs, files in os.walk(root):
        dirs[:] = [d for d in dirs if not d.startswith(".") and d not in {"tests", "__pycache__"}]
        if Path(directory) == root:
            dirs[:] = [d for d in dirs if d not in {"docs", "scripts", "build", "dist"}]
        for filename in files:
            if not filename.endswith(".py") or filename.startswith("test_"):
                continue
            path = Path(directory) / filename
            module = path.relative_to(root).with_suffix("").as_posix()
            if flags := module_flags(path):
                actual[aliases.get(module, module)] = flags

    for name in sorted(actual.keys() | documented.keys()):
        missing = actual.get(name, set()) - documented.get(name, set())
        stale = documented.get(name, set()) - actual.get(name, set())
        if missing or stale:
            raise AssertionError(f"{name}: undocumented {sorted(missing)}, stale {sorted(stale)}")


def check_drift():
    with TemporaryDirectory() as directory:
        root = Path(directory)
        adapter = root / "adapters" / "nested.py"
        adapter.parent.mkdir()
        for expression, expected in [('"--drift"', "--drift"), ("option", "unresolved argument")]:
            adapter.write_text(f'option = "--drift"\nparser.add_argument({expression})\n')
            try:
                check_flags(root)
            except AssertionError as error:
                if "adapters/nested" not in str(error) or expected not in str(error):
                    raise
            else:
                raise AssertionError("Accepted a drifted adapter")


def check():
    check_flags()
    check_drift()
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
        valid, results, report = validate(candidate, shacl_graph=shapes)
        if predicate == P.recruitsAgentType and not any(
            (result, SH.sourceConstraintComponent, SH.ClassConstraintComponent) in results
            for result in results.subjects(SH.resultPath, predicate)
        ):
            raise AssertionError(report)
        if valid:
            raise AssertionError((subject, predicate, value))
    print("Shape syntax, example and eight invalid variants checked")


if __name__ == "__main__":
    check()
