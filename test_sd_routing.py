"""Exercise the installed sd against isolated, in-memory RDF datasets."""
import http.server
import json
import os
import re
import shutil
import subprocess
import threading
from types import SimpleNamespace

import pytest

import github_work
import pr_lifecycle
import ready_work
import stale_blocker

GRAPH = "https://example.org/project/demo"
REQUEST = {"request_id": "1234567890abcdef"}


@pytest.fixture
def endpoint(tmp_path, monkeypatch, mode, operation):
    sd = shutil.which("sd")
    if not sd:
        pytest.skip("requires sd with read credential support")
    rdf = pytest.importorskip("pyoxigraph")
    monkeypatch.chdir(tmp_path)
    for key in list(os.environ):
        monkeypatch.delenv(key)
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("SEEDS_PREFIX", "demo")
    if mode in ("split", "refused"):
        reader = tmp_path / "reader"
        reader.write_text("fixture" if mode == "split" else "invalid")
        monkeypatch.setenv("SEEDS_QUIPU_READ_TOKEN_FILE", str(reader))

    root = rdf.Store()
    project = root if mode == "legacy" else rdf.Store()

    def seed(namespace):
        project.load(f"""
            @prefix schema: <https://schema.org/> .
            <{namespace}/item/demo-ab> a schema:Action ; schema:identifier "demo-ab" ;
                <{namespace}/ontology/status> "open" ;
                schema:name "sample" ; schema:keywords "{github_work.dedupe_label(REQUEST['request_id'])}" .
        """, rdf.RdfFormat.TURTLE, to_graph=rdf.NamedNode(GRAPH))

    reads = []
    ephemeral = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"tx":1,"status":"ok"}')

        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            assert self.path == "/query" and list(body) == ["query"]
            query = body["query"]
            scoped = f"GRAPH <{GRAPH}>" in query or f"GRAPH <{GRAPH}#seeds-ephemeral>" in query
            if f"GRAPH <{GRAPH}#seeds-ephemeral>" in query and f"GRAPH <{GRAPH}>" not in query:
                ephemeral.append(query)
            if scoped:
                authorized = self.headers.get_all("Authorization")
                reads.append(authorized)
                if mode != "legacy" and authorized != ["Bearer fixture"]:
                    self.send_error(403)
                    return
            if mode == "split" and self.headers.get("X-Quipu-Require-Substring"):
                self.send_error(400)
                return
            if not len(project):
                seed(re.search(r"<([^>]+)/ontology/revision>", query)[1])
            result = (project if scoped else root).query(query).serialize(format=rdf.QueryResultsFormat.JSON)
            self.send_response(200)
            if mode == "legacy" and self.headers.get("X-Quipu-Require-Substring"):
                self.send_header("X-Quipu-Substring-Index", "v6")
            self.end_headers()
            self.wfile.write(result)

    with http.server.HTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = threading.Thread(target=server.serve_forever, args=(0.01,))
        thread.start()
        try:
            yield sd, f"http://127.0.0.1:{server.server_port}", reads, ephemeral
        finally:
            server.shutdown()
            thread.join()


@pytest.mark.parametrize("mode", ["legacy", "split", "missing", "refused"])
@pytest.mark.parametrize("operation", ["intake", "lifecycle", "show", "owner", "blocked", "ready", "search"])
def test_sd_routing(endpoint, mode, operation):
    sd, url, reads, ephemeral = endpoint
    cfg = ready_work.Config(url, GRAPH, (), sd=(sd,))
    lifecycle = SimpleNamespace(quipu_url=url, graph=GRAPH, sd=(sd,), timeout_s=10, read_deadline=None)
    items = github_work.SeedsItems({"argv_prefix": [sd, "--quipu", url, "--graph", GRAPH]}, "admin")
    calls = {
        "intake": lambda: items.find(REQUEST),
        "lifecycle": lambda: pr_lifecycle.tracker(
            lifecycle, "list", "--id", "demo-ab", "--deferred", "--limit", "1")["issues"][0]["id"],
        "show": lambda: pr_lifecycle.tracker(lifecycle, "show", "demo-ab")[0]["id"],
        "owner": lambda: stale_blocker.read(cfg, "show", "--comments-limit", "1", "demo-ab")[0]["id"],
        "search": lambda: pr_lifecycle.tracker(
            lifecycle, "search", "demo-ab", "--full", "--deferred", "--limit", "100"),
        "blocked": lambda: stale_blocker.snapshot(cfg),
        "ready": lambda: ready_work.read_ready(cfg)[0][0]["id"],
    }
    if mode in ("missing", "refused"):
        with pytest.raises((github_work.Refused, RuntimeError, subprocess.CalledProcessError)):
            calls[operation]()
    elif operation == "search" and mode == "legacy":
        assert calls[operation]()["issues"][0]["id"] == "demo-ab"
    elif operation == "search":
        with pytest.raises(pr_lifecycle.TrackerReadError):
            calls[operation]()
    else:
        assert calls[operation]() == (({}, {}) if operation == "blocked" else "demo-ab")
        if operation == "ready":
            assert ephemeral
    expected = {"legacy": None, "missing": None, "split": ["Bearer fixture"], "refused": ["Bearer invalid"]}
    assert reads and all(headers == expected[mode] for headers in reads)
