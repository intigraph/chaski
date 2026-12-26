#!/usr/bin/env python3
"""Packaging/readback refusal controls; synthetic data is not native acceptance.

# arming: ci; release asset publication contract invokes this script.
"""

import contextlib
import importlib.util
import json
from pathlib import Path
import re
import socket
import tempfile
import unittest
import os
import sys
import shutil
import subprocess
from unittest.mock import patch

ROOT = Path(__file__).resolve().parent


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


publisher = load("publisher_test", ROOT / "publish_repository_share.py")
verifier = load("verifier_test", ROOT / "verify-repository-share.py")


class Publication(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.stage = self.root / "stage"
        self.stage.mkdir()
        recipe = {"model": "model.onnx", "model_sha256": "a" * 64, "tokenizer_sha256": "b" * 64, "dimension": 384}
        (self.stage / "manifest.json").write_text(json.dumps({"embedding": recipe}))
        for name in ("export.nt", "manifest.ttl", "shapes.ttl", "queries.ttl"):
            (self.stage / name).write_text("# synthetic fixture only\n")
        self.archive = self.root / "chaski-v1.2.3-repository.pendant.tar.gz"
        self.revision = "1" * 40

    def prepare(self):
        publisher.package(self.stage, self.archive)
        sha = publisher.digest(self.archive)
        self.archive.with_name(self.archive.name + ".sha256").write_text(sha + "  " + self.archive.name + "\n")
        self.proof = {
            "schema": "quipu.repository-share-producer/v1",
            "source_repository": "intigraph/chaski",
            "source_revision": self.revision,
            "release_tag": "v1.2.3",
            "archive_sha256": sha,
            "destination": "outward",
            "quipu_sha256": "2" * 64,
            "quipu_server_sha256": "5" * 64,
            "bobbin_sha256": "3" * 64,
            "engine_source_revision": "4" * 40,
        }
        self.proof_path = self.archive.with_name(self.archive.name + ".provenance.json")
        self.proof_path.write_text(json.dumps(self.proof))

    def test_deterministic_archive_and_exact_readback(self):
        self.prepare()
        other = self.root / "second.tar.gz"
        publisher.package(self.stage, other)
        self.assertEqual(self.archive.read_bytes(), other.read_bytes())
        self.assertEqual(verifier.verify(self.root, "v1.2.3", self.revision)["source_revision"], self.revision)

    def test_required_members_and_recipe(self):
        (self.stage / "queries.ttl").unlink()
        with self.assertRaisesRegex(ValueError, "required nonempty"):
            publisher.check_share(self.stage)
        (self.stage / "queries.ttl").write_text("# query")
        (self.stage / "manifest.json").write_text("{}")
        with self.assertRaisesRegex(ValueError, "provider-byte"):
            publisher.check_share(self.stage)

    def test_text_line_span_and_private_members_refuse(self):
        for predicate in ("content", "startLine", "endLine"):
            (self.stage / "export.nt").write_text(
                "<https://example.org/s> <http://aegis.gastown.local/ontology/" + predicate + '> "body" .\n'
            )
            with self.subTest(predicate=predicate), self.assertRaisesRegex(ValueError, "duplicates source"):
                publisher.check_share(self.stage)
        (self.stage / "export.nt").write_text("# empty synthetic")
        (self.stage / "policy-token").write_text("not a real token")
        with self.assertRaisesRegex(ValueError, "unexpected"):
            publisher.check_share(self.stage)

    def test_foreign_repository_and_wrong_source_refuse(self):
        self.prepare()
        for field, value in [
            ("source_repository", "scbrown/quipu"),
            ("source_repository", "scbrown/chaski"),
            ("source_revision", "f" * 40),
            ("release_tag", "v9.9.9"),
            ("archive_sha256", "f" * 64),
        ]:
            self.proof_path.write_text(json.dumps({**self.proof, field: value}))
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, "provenance mismatch"):
                verifier.verify(self.root, "v1.2.3", self.revision)

    def test_checksum_refuses(self):
        self.prepare()
        self.archive.with_name(self.archive.name + ".sha256").write_text("wrong")
        with self.assertRaisesRegex(ValueError, "checksum"):
            verifier.verify(self.root, "v1.2.3", self.revision)

    def test_hold_absent_and_dangling_symlink_before_any_build(self):
        hold = self.root / "hold"
        with patch.dict(publisher.os.environ, {"QUIPU_SHARE_HOLD_FILE": str(hold)}):
            self.assertFalse(publisher.held())
            hold.symlink_to(self.root / "missing-target")
            self.assertTrue(publisher.held())
            with self.assertRaisesRegex(ValueError, "held before"):
                publisher.publish("invalid-tag", "invalid-revision", self.root / "output")
            self.assertFalse((self.root / "output").exists())

    def test_unreadable_hold_fails_closed(self):
        with patch.object(Path, "lstat", side_effect=PermissionError("synthetic denied")):
            with self.assertRaisesRegex(ValueError, "cannot inspect publication hold"):
                publisher.held()

    def test_readonly_verifier_keeps_nonpython_checkout_clean(self):
        source = self.root / "clean-source"
        (source / "scripts").mkdir(parents=True)
        for name in (
            "verify-repository-share.py",
            "publish_repository_share.py",
            "build-repository-share.py",
            "build-repository-knowledge.py",
        ):
            shutil.copyfile(ROOT / name, source / "scripts" / name)
        subprocess.run(["git", "init", "-q", str(source)], check=True)
        subprocess.run(["git", "-C", str(source), "add", "."], check=True)
        subprocess.run(
            [
                "git",
                "-C",
                str(source),
                "-c",
                "user.name=Fixture",
                "-c",
                "user.email=fixture@example.org",
                "commit",
                "-qm",
                "fixture",
            ],
            check=True,
        )
        environment = dict(os.environ)
        environment.pop("PYTHONDONTWRITEBYTECODE", None)
        result = subprocess.run(
            [sys.executable, str(source / "scripts/verify-repository-share.py"), "not-a-release", "a" * 40],
            cwd=source,
            env=environment,
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("invalid release identity", result.stderr)
        status = subprocess.check_output(["git", "-C", str(source), "status", "--porcelain"], text=True)
        self.assertEqual(status, "")

    def test_wait_is_bounded(self):
        calls, pauses = [], []

        class Result:
            returncode = 1
            stderr = "no matches found for pattern: private detail"

        def run(args, **kwargs):
            calls.append(args)
            return Result()

        with self.assertRaisesRegex(ValueError, "bounded.*no matches") as failure:
            verifier.wait("v1.2.3", self.revision, attempts=2, pause=pauses.append, run=run)
        self.assertNotIn("private detail", str(failure.exception))
        self.assertEqual(len(calls), 2)
        for args in calls:
            self.assertEqual(args[args.index("--repo") + 1], "intigraph/chaski")
        self.assertEqual(pauses, [30])

    def assets(self):
        self.prepare()
        return [self.archive.name, self.archive.name + ".sha256", self.archive.name + ".provenance.json"]

    def readback(self, read, attempts=80, seconds=1, oversleep=0):
        """Run wait() on a fake clock; read(n) gives (delivered assets, exit code or exception)."""
        self.now, self.reads = 0, []

        def advance(amount):
            self.now += amount + oversleep

        def run(args, **kwargs):
            folder = Path(args[args.index("--dir") + 1])
            self.assertEqual(list(folder.iterdir()), [])
            self.assertEqual(args[:4], ["gh", "release", "download", "v1.2.3"])
            self.assertEqual(kwargs["timeout"], 45)
            names, outcome = read(len(self.reads))
            self.reads.append(folder)
            self.now += seconds
            for name in names:
                shutil.copyfile(self.root / name, folder / name)
            if isinstance(outcome, Exception):
                raise outcome
            return subprocess.CompletedProcess(args, outcome, "", "")

        with no_process_or_network():
            return verifier.wait(
                "v1.2.3", self.revision, attempts=attempts, pause=advance, run=run, clock=lambda: self.now
            )

    def test_partial_then_complete_is_verified(self):
        names = self.assets()
        partials = [[]] + [[n for n in names if n != gone] for gone in names] + [[n] for n in names]
        for partial in partials:
            with self.subTest(partial=partial):
                result = self.readback(lambda n: (names if n else partial, 0))
                self.assertEqual(result["source_revision"], self.revision)
                self.assertEqual(len(self.reads), 2)

    def test_late_complete_is_verified(self):
        names = self.assets()
        timeout = subprocess.TimeoutExpired("synthetic", 45)
        early = [([], 1), ([], timeout), (names[:1], 0), (names[:2], timeout)]
        result = self.readback(lambda n: (names, 0) if n == 60 else early[n % 4])
        self.assertEqual(result["release_tag"], "v1.2.3")
        self.assertEqual(len(self.reads), 61)

    def test_persistent_partial_names_every_missing_file(self):
        names = self.assets()
        for present in ([], names[:1], names[1:2], names[2:], names[:2], names[1:], [names[0], names[2]]):
            missing = ", ".join(n for n in names if n not in present)
            with self.subTest(present=present):
                with self.assertRaisesRegex(ValueError, "bounded.*exit=0; missing " + re.escape(missing) + "$"):
                    self.readback(lambda n: (present, 0), attempts=3)
                self.assertEqual(len(self.reads), 3)

    def test_reads_are_never_combined(self):
        names = self.assets()
        for outcome in (0, 1, subprocess.TimeoutExpired("synthetic", 45)):
            with self.subTest(outcome=outcome):
                with self.assertRaisesRegex(ValueError, "bounded"):
                    self.readback(lambda n: ([names[n % 3]], outcome), attempts=6)
                self.assertEqual(len(set(self.reads)), 6)
                self.assertFalse(any(folder.exists() for folder in self.reads))

    def test_complete_files_from_an_unsuccessful_read_are_refused(self):
        names = self.assets()
        for outcome, reported in ((1, "exit=1$"), (subprocess.TimeoutExpired("synthetic", 45), "read timeout$")):
            with self.subTest(reported=reported), self.assertRaisesRegex(ValueError, "bounded.*" + reported):
                self.readback(lambda n: (names, outcome), attempts=2)

    def test_wrong_tag_is_refused(self):
        names = self.assets()
        # Assets named for another release never satisfy the requested names.
        others = [name.replace("v1.2.3", "v1.2.4") for name in names]
        for name, other in zip(names, others):
            shutil.copyfile(self.root / name, self.root / other)
        with self.assertRaisesRegex(ValueError, "bounded.*missing " + re.escape(", ".join(names))):
            self.readback(lambda n: (others, 0), attempts=2)
        # Correct names with another release's provenance are final, not retried.
        self.proof_path.write_text(json.dumps({**self.proof, "release_tag": "v1.2.4"}))
        with self.assertRaisesRegex(ValueError, "provenance mismatch"):
            self.readback(lambda n: (names, 0))
        self.assertEqual(len(self.reads), 1)

    def test_corrupt_digest_is_refused_without_retry(self):
        names = self.assets()
        for name, content, reason in (
            (names[0], b"corrupt", "archive checksum mismatch"),
            (names[1], ("0" * 64 + "  " + names[0] + "\n").encode(), "archive checksum mismatch"),
            (names[1], b"", "archive checksum mismatch"),
            (names[2], json.dumps({**self.proof, "archive_sha256": "0" * 64}).encode(), "provenance mismatch"),
        ):
            original = (self.root / name).read_bytes()
            (self.root / name).write_bytes(content)
            with self.subTest(name=name, content=content[:8]), self.assertRaisesRegex(ValueError, reason):
                self.readback(lambda n: (names if n else names[:1], 0))
            self.assertEqual(len(self.reads), 2)
            (self.root / name).write_bytes(original)

    def test_no_read_after_pause_exceeds_deadline(self):
        names = self.assets()
        with self.assertRaisesRegex(ValueError, "bounded"):
            self.readback(lambda n: (names if n else [], 0), oversleep=verifier.WAIT_SECONDS)
        self.assertEqual(len(self.reads), 1)

    def test_complete_read_after_deadline_is_refused(self):
        names = self.assets()

        def read(n):
            if not n:
                self.now = verifier.WAIT_SECONDS - verifier.PAUSE_SECONDS - verifier.READ_SECONDS
                return [], 0
            self.now += verifier.READ_SECONDS + 1
            return names, 0

        with self.assertRaisesRegex(ValueError, "bounded"):
            self.readback(read, seconds=0)
        self.assertEqual(len(self.reads), 2)

    def test_whole_wait_fits_inside_the_release_job(self):
        workflow = (ROOT.parent / ".github/workflows/release.yml").read_text()
        job = workflow.split("  repository-pendant:\n", 1)[1]
        limit = 60 * int(re.search(r"timeout-minutes: (\d+)", job).group(1))
        for seconds in (0, 1, 4, 20, 45):
            with self.subTest(seconds=seconds):
                with self.assertRaisesRegex(ValueError, "bounded"):
                    self.readback(lambda n: ([], subprocess.TimeoutExpired("synthetic", 45)), seconds=seconds)
                self.assertLessEqual(self.now, limit - 300)
                self.assertGreater(self.now, limit - 300 - 2 * 75)


@contextlib.contextmanager
def no_process_or_network():
    """Fail the test if a synthetic fixture reaches a real process or socket."""
    blocked = AssertionError("fixture reached a process or the network")
    with patch.object(subprocess, "Popen", side_effect=blocked), patch.object(socket, "socket", side_effect=blocked):
        yield


class PublisherRefusal(unittest.TestCase):
    """publish() with synthetic commands and a local build double."""

    TAG = "v1.2.3"
    REVISION = "1" * 40
    STEM = "chaski-v1.2.3-repository.pendant.tar.gz"
    NAMES = [STEM, STEM + ".provenance.json", STEM + ".sha256"]

    def publish(self, present, hold=False):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        self.output = root / "state" / "output"
        if hold:
            (root / "hold").touch()
        self.commands = []

        def command(args):
            args = [str(arg) for arg in args]
            self.commands.append(args)
            if args[0] == "git":
                if args[3] == "status":
                    return ""
                return self.REVISION + "\n"
            if args[:3] == ["gh", "release", "view"]:
                return json.dumps({"assets": [{"name": name} for name in present]})
            raise AssertionError("unexpected command: " + " ".join(args[:3]))

        def build(revision, source, stage):
            stage.mkdir()
            recipe = {"model": "model.onnx", "model_sha256": "a" * 64, "tokenizer_sha256": "b" * 64, "dimension": 384}
            (stage / "manifest.json").write_text(json.dumps({"embedding": recipe}))
            for name in ("export.nt", "manifest.ttl", "shapes.ttl", "queries.ttl"):
                (stage / name).write_text("# synthetic fixture only\n")
            return {}

        with (
            no_process_or_network(),
            patch.dict(os.environ, {"QUIPU_SHARE_HOLD_FILE": str(root / "hold")}),
            patch.object(publisher, "command", command),
            patch.object(publisher, "_build_share", build),
        ):
            return publisher.publish(self.TAG, self.REVISION, self.output)

    def test_partial_release_is_refused_before_any_upload(self):
        for present in [[n] for n in self.NAMES] + [[n for n in self.NAMES if n != gone] for gone in self.NAMES]:
            with self.subTest(present=present):
                with self.assertRaisesRegex(ValueError, "partial publication; explicit reconciliation required"):
                    self.publish(present)
                self.assertEqual(self.commands[-1][:3], ["gh", "release", "view"])
                self.assertFalse(self.output.exists())

    def test_hold_is_refused_before_any_command(self):
        with self.assertRaisesRegex(ValueError, "held before any lookup"):
            self.publish([], hold=True)
        self.assertEqual(self.commands, [])


def load_tests(loader, tests, pattern):
    provider_tests = load("repository_embedding_controls", ROOT / "test-repository-share-embedding.py")
    tests.addTests(loader.loadTestsFromModule(provider_tests))
    return tests


class CommandStderr(unittest.TestCase):
    """A failed tool's own stderr must reach this process's stderr."""

    def run_command(self, code):
        import contextlib
        import io
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            try:
                return publisher.command([sys.executable, "-c", code]), err.getvalue(), None
            except subprocess.CalledProcessError as error:
                return None, err.getvalue(), error

    def test_failed_command_surfaces_its_stderr_and_still_raises(self):
        out, err, error = self.run_command(
            "import sys; sys.stderr.write('HTTP 422: asset name already exists'); sys.exit(3)")
        self.assertIsNotNone(error)
        self.assertEqual(error.returncode, 3)
        self.assertIn("HTTP 422: asset name already exists", err)
        self.assertIn("exited 3", err)

    def test_failed_command_stderr_is_bounded(self):
        _, err, error = self.run_command("import sys; sys.stderr.write('x' * 20000 + 'TAIL'); sys.exit(1)")
        self.assertIsNotNone(error)
        self.assertIn("TAIL", err)
        self.assertLess(len(err), 8500)

    def test_success_returns_stdout_and_stays_quiet(self):
        out, err, error = self.run_command("print('ok')")
        self.assertIsNone(error)
        self.assertEqual(out, "ok\n")
        self.assertEqual(err, "")


if __name__ == "__main__":
    unittest.main()
