#!/usr/bin/env python3
"""Private corpus controls for Chaski's copied pointer-only release query.

# arming: agent-invoked; run before publishing the repository-pendant source.
"""

import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
from rdflib import Dataset, Graph, Literal, Namespace, RDF, RDFS, URIRef

A = Namespace("http://aegis.gastown.local/ontology/")
CODE = Namespace(str(A) + "code/chaski/")
DOC = Namespace(str(A) + "doc/chaski/")
QUERY = (Path(__file__).resolve().parents[1] / "queries/repository-share-chaski.rq").read_text()
OWL_NS = Namespace("http://www.w3.org/2002/07/owl#")
W3ID = "https://w3id.org/intigraph/"
IDEA = "https://quipu.dev/knowledge/"


def public(node):
    """The public name the release query gives an internal entity IRI."""
    text = str(node)
    for kind in ("code", "doc", "chunk"):
        prefix = f"{A}{kind}/"
        if text.startswith(prefix):
            owner, rest = text[len(prefix):].split("/", 1)
            return URIRef(f"{W3ID}{owner}/id/{kind}/{rest}")
    if text == f"{A}repo_caboodle":
        return URIRef(f"{W3ID}tambo/id/repo")
    if text.startswith(f"{A}repo_"):
        return URIRef(f"{W3ID}{text[len(str(A)) + 5:]}/id/repo")
    if text.startswith(IDEA) and not text.startswith(IDEA + "publication-policy/"):
        return URIRef(f"{W3ID}quipu/id/idea/{text[len(IDEA):]}")
    return node


def published(triples):
    """Rename subjects and non-class objects, and link each renamed subject back."""
    out = set()
    for s, p, o in triples:
        new = public(s)
        obj = o if p == RDF.type or not isinstance(o, URIRef) else public(o)
        out.add((new, p, obj))
    return out


class RepositoryQuery(unittest.TestCase):
    def test_pointer_corpus_and_private_boundaries(self):
        source = Graph()
        doc, chunk = DOC["README.md"], DOC["README.md/chunk/0"]
        expected = {
            (doc, RDF.type, A.Document),
            (doc, A.filePath, Literal("README.md")),
            (chunk, RDF.type, A.Chunk),
            (chunk, A.inDocument, doc),
            (chunk, A.chunkOrder, Literal(0)),
            (chunk, A.mentions, Literal("Store")),
            (CODE["store.rs"], A.filePath, Literal("src/store.rs")),
        }
        for triple in expected:
            source.add(triple)
        blocked = {
            (chunk, A.content, Literal("body must not be exported")),
            (chunk, A.startLine, Literal(1)),
            (chunk, A.endLine, Literal(30)),
            (chunk, A.mentions, URIRef("https://example.org/resolved")),
            (DOC["private"], RDFS.label, Literal("aegis-private123")),
            (DOC["private"], RDF.type, A.Document),
            (URIRef(str(A) + "doc/other/README.md"), A.filePath, Literal("foreign")),
            (URIRef("urn:quipu:memory:private"), RDFS.label, Literal("memory")),
        }
        for triple in blocked:
            source.add(triple)
        result = set(source.query(QUERY).graph)
        self.assertEqual(result, published(expected))

    def test_ideas_and_sssom_records_survive_without_identity_knots(self):
        source = Graph()
        S = Namespace("https://w3id.org/sssom/")
        OWL = Namespace("http://www.w3.org/2002/07/owl#")
        record = URIRef("https://example.org/fixture/mapping")
        pointer = DOC["guide.md#idea"]
        other = URIRef("https://example.org/other/idea")
        expected = {
            (pointer, RDF.type, A.Concept),
            (pointer, RDFS.comment, Literal("Curated high-level idea")),
            (pointer, A.reviewAfter, Literal("2026-11-01T00:00:00Z")),
            (record, RDF.type, OWL.Axiom),
            (record, S.subject_id, pointer),
            (record, S.object_id, other),
            (record, S.predicate_id, URIRef("http://www.w3.org/2004/02/skos/core#closeMatch")),
            (record, S.mapping_justification, URIRef("https://w3id.org/semapv/vocab/LexicalMatching")),
        }
        for triple in expected:
            source.add(triple)
        source.add((pointer, OWL.sameAs, other))
        self.assertEqual(set(source.query(QUERY).graph), published(expected))

    def test_actual_anonymous_chunk_lane_and_foreign_text_negatives(self):
        source = Graph()
        chunk = URIRef(str(A) + "chunk/chaski/README.md#C1")
        expected = {
            (chunk, RDF.type, A.Chunk),
            (chunk, A.filePath, Literal("README.md")),
            (chunk, RDFS.label, Literal("anonymous pointer")),
        }
        blocked = {
            (chunk, A.content, Literal("private source body")),
            (chunk, A.startLine, Literal(1)),
            (chunk, A.endLine, Literal(9)),
            (URIRef(str(A) + "chunk/foreign/file.py#C1"), RDF.type, A.Chunk),
            (URIRef(str(A) + "chunk/chaski-other/file.py#C1"), RDF.type, A.Chunk),
        }
        for triple in expected | blocked:
            source.add(triple)
        self.assertEqual(set(source.query(QUERY).graph), published(expected))

    def test_empty_is_empty_with_populated_positive(self):
        self.assertEqual(len(Graph().query(QUERY).graph), 0)
        source = Graph()
        triple = (DOC["README.md"], A.filePath, Literal("README.md"))
        source.add(triple)
        self.assertEqual(set(source.query(QUERY).graph), published({triple}))


    def test_public_policy_catalogue_survives_and_private_policy_does_not(self):
        POLICY = "https://quipu.dev/knowledge/publication-policy/"
        public = Graph()
        for name in ("access-tokens", "private-keys", "user-directories", "demo-private-domain"):
            rule = URIRef(POLICY + name)
            public.add((rule, RDF.type, A.InternalIdentifierPattern))
            public.add((rule, RDFS.label, Literal(name + " label")))
            public.add((rule, A.regex, Literal(name + "-pattern")))
            public.add((rule, A.enforcementTier, Literal("block")))
        rules = set(public.subjects(RDF.type, A.InternalIdentifierPattern))
        source = Dataset(default_union=True)
        for triple in public:
            source.add(triple)
        shadowed = URIRef(POLICY + "private-keys")
        private = source.graph(URIRef("urn:quipu:private-release-policy"))
        # A private rule, and a private regex attached to a public rule IRI.
        private.add((URIRef(POLICY + "internal-hosts"), RDF.type, A.InternalIdentifierPattern))
        private.add((URIRef(POLICY + "internal-hosts"), A.regex, Literal("corp[.]internal")))
        private.add((shadowed, A.regex, Literal("secret-host-name")))
        # A public rule IRI cannot carry an unreviewed predicate.
        source.add((URIRef(POLICY + "access-tokens"), RDFS.comment, Literal("extra")))
        result = set(source.query(QUERY).graph)
        expected = {
            t for t in public
            if t[0] != shadowed and t[1] in (RDF.type, RDFS.label, A.regex, A.enforcementTier)
        }
        self.assertEqual(result, expected)
        self.assertEqual(
            {s for s, _, _ in result}, rules - {shadowed}
        )
        self.assertFalse(any("secret-host-name" in str(o) or "corp" in str(o) for _, _, o in result))

    def test_public_names_are_the_same_in_every_repository(self):
        # Internal entity names never ship; a reference into another
        # repository lands on the name that repository's pendant publishes.
        source = Graph()
        foreign = URIRef(str(A) + "doc/quipu/README.md")
        own = URIRef(str(A) + "doc/chaski/README.md")
        literal = Literal(str(A) + "doc/chaski/not-an-identity")
        source.add((own, RDF.type, A.Document))
        source.add((own, RDFS.seeAlso, foreign))
        source.add((own, A.mentions, literal))
        result = set(source.query(QUERY).graph)
        new = URIRef(W3ID + "chaski/id/doc/README.md")
        self.assertIn((new, RDF.type, A.Document), result)
        self.assertIn((new, RDFS.seeAlso, URIRef(W3ID + "quipu/id/doc/README.md")), result)
        self.assertIn((new, A.mentions, literal), result)
        self.assertFalse(any(p == OWL_NS.sameAs for _, p, _ in result))
        for s, p, o in result:
            self.assertFalse(str(s).startswith(str(A)), s)
            if p != RDF.type and isinstance(o, URIRef):
                self.assertFalse(str(o).startswith(str(A)), o)

    def test_context_keeps_repository_provenance_without_untraced_directive(self):
        source = Graph()
        repo = A.repo_chaski
        directive = A["repo-embedded-knowledge-databases-directive-2026-09-03"]
        expected = {
            (repo, RDF.type, A.GitRepo),
            (repo, RDFS.label, Literal("repo_chaski")),
            (repo, A.repositorySha, Literal("a" * 40)),
        }
        for triple in expected:
            source.add(triple)
        source.add((directive, RDF.type, A.Directive))
        source.add((directive, RDFS.label, Literal("Untraced directive")))
        source.add((directive, A.applies_to, repo))
        source.add((repo, RDFS.seeAlso, directive))
        self.assertEqual(set(source.query(QUERY).graph), published(expected))

    def test_stored_queries_find_public_records(self):
        root = Path(__file__).resolve().parents[1]
        spec = importlib.util.spec_from_file_location("knowledge", root / "scripts/build-repository-knowledge.py")
        knowledge = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(knowledge)
        source = Graph().parse(data=knowledge.render(root, "a" * 40, lambda subject: "fixture"), format="nt")
        exported = source.query(QUERY).graph
        for definition in json.loads((root / "docs/knowledge/stored-queries.json").read_text()):
            with self.subTest(query=definition["name"]):
                self.assertTrue(list(exported.query(definition["template"])))

    def test_build_refuses_identity_aliases(self):
        spec = importlib.util.spec_from_file_location(
            "share_builder", Path(__file__).resolve().parents[1] / "scripts/build-repository-share.py")
        builder = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(builder)
        own = URIRef(str(A) + "doc/chaski/README.md")
        source = Graph()
        source.add((own, RDF.type, A.Document))
        source.add((own, A.filePath, Literal("README.md")))
        new = "https://w3id.org/intigraph/chaski/id/doc/README.md"
        same = "<http://www.w3.org/2002/07/owl#sameAs>"
        with tempfile.TemporaryDirectory() as work:
            export = Path(work) / "export.nt"
            export.write_bytes(source.query(QUERY).graph.serialize(format="nt", encoding="utf-8"))
            builder.verify_no_aliases(export)
            refused = {
                "arbitrary": f"<{new}> {same} <https://example.org/other> .",
                "mismatched path": f"<{new}> {same} <{A}doc/chaski/OTHER.md> .",
                "other repository": f"<{new}> {same} <{A}doc/quipu/README.md> .",
                "reverse": f"<{own}> {same} <{new}> .",
                "public to public": f"<{new}> {same} <https://w3id.org/intigraph/quipu/id/doc/README.md> .",
                "former name": f"<{new}> {same} <{own}> .",
            }
            for name, line in refused.items():
                with self.subTest(name=name):
                    export.write_text(line + "\n")
                    with self.assertRaises(ValueError):
                        builder.verify_no_aliases(export)

if __name__ == "__main__":
    unittest.main()
