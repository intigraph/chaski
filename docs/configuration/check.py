"""Offline checks for the draft declaration profile."""

from pathlib import Path

from pyshacl import validate
from rdflib import Graph, Literal, Namespace

HERE = Path(__file__).parent
P = Namespace("urn:example:reaction-profile:")
EX = Namespace("https://example.org/config/")
CORE = Namespace("https://w3id.org/intigraph/camayoc/core/ns#")
Q = Namespace("https://w3id.org/intigraph/quipu/ns#")


def check():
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
