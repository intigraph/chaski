#!/usr/bin/env python3
"""Bounded hosted readback; build policy and credentials stay on trusted host."""

import hashlib
import importlib.util
import json
from pathlib import Path
import re
import subprocess
import sys
import tarfile
import tempfile
import time

spec = importlib.util.spec_from_file_location("publisher", Path(__file__).with_name("publish_repository_share.py"))
publisher = importlib.util.module_from_spec(spec)
_previous_bytecode = sys.dont_write_bytecode
try:
    sys.dont_write_bytecode = True
    spec.loader.exec_module(publisher)
finally:
    sys.dont_write_bytecode = _previous_bytecode

# The release job is stopped after 2700 seconds. All reads and pauses end within
# WAIT_SECONDS, so checkout and verification keep a 300 second margin and the
# job reports the last read instead of being cancelled.
WAIT_SECONDS = 2400
READ_SECONDS = 45
PAUSE_SECONDS = 30


def verify(folder, tag, revision):
    if not re.fullmatch(r"v\d+\.\d+\.\d+(?:[.-][A-Za-z0-9.-]+)?", tag) or not re.fullmatch("[0-9a-f]{40}", revision):
        raise ValueError("invalid release identity")
    archive = folder / ("chaski-" + tag + "-repository.pendant.tar.gz")
    sha = hashlib.sha256(archive.read_bytes()).hexdigest()
    if archive.with_name(archive.name + ".sha256").read_text() != sha + "  " + archive.name + "\n":
        raise ValueError("archive checksum mismatch")
    proof = json.loads(archive.with_name(archive.name + ".provenance.json").read_text())
    expected = {
        "schema": "quipu.repository-share-producer/v1",
        "source_repository": publisher.REPOSITORY,
        "source_revision": revision,
        "release_tag": tag,
        "archive_sha256": sha,
        "destination": "outward",
    }
    if any(proof.get(k) != v for k, v in expected.items()):
        raise ValueError("repository/source/tag/provenance mismatch")
    for key in ("quipu_sha256", "quipu_server_sha256", "bobbin_sha256"):
        if not re.fullmatch("[0-9a-f]{64}", proof.get(key, "")):
            raise ValueError("missing engine/indexer digest")
    if not re.fullmatch("[0-9a-f]{40}", proof.get("engine_source_revision", "")):
        raise ValueError("missing engine source pin")
    with tempfile.TemporaryDirectory(prefix="verify-pendant-") as temp:
        stage = Path(temp)
        with tarfile.open(archive) as tar:
            members = tar.getmembers()
            if len(members) != len({m.name for m in members}) or any(
                not m.isfile() or m.name not in publisher.MEMBERS for m in members
            ):
                raise ValueError("unexpected, duplicate, or unsafe archive member")
            # Every member is a flat allowlisted regular file; no path, link or device extraction.
            for member in members:
                (stage / member.name).write_bytes(tar.extractfile(member).read())
        publisher.check_share(stage)
    return expected


def wait(tag, revision, attempts=80, pause=time.sleep, run=subprocess.run, clock=time.monotonic):
    if not re.fullmatch(r"v\d+\.\d+\.\d+(?:[.-][A-Za-z0-9.-]+)?", tag) or not re.fullmatch("[0-9a-f]{40}", revision):
        raise ValueError("invalid release identity before lookup")
    stem = "chaski-" + tag + "-repository.pendant.tar.gz"
    names = [stem, stem + ".sha256", stem + ".provenance.json"]
    last_read = "not attempted"
    deadline = clock() + WAIT_SECONDS
    for number in range(attempts):
        with tempfile.TemporaryDirectory(prefix="repository-pendant-readback-") as temp:
            folder = Path(temp)
            remaining = deadline - clock()
            if remaining <= 0:
                break
            try:
                result = run(
                    [
                        "gh",
                        "release",
                        "download",
                        tag,
                        "--repo",
                        publisher.REPOSITORY,
                        "--dir",
                        temp,
                        *(arg for name in names for arg in ("--pattern", name)),
                    ],
                    capture_output=True,
                    text=True,
                    timeout=min(READ_SECONDS, remaining),
                )
                last_read = "exit=" + str(result.returncode)
                if result.returncode != 0:
                    # Report a fixed category without echoing authenticated CLI output.
                    detail = result.stderr.lower()
                    for marker in ("no assets", "no matches", "release not found", "http 403", "http 404"):
                        if marker in detail:
                            last_read += " (" + marker + ")"
                            break
            except subprocess.TimeoutExpired:
                result = None
                last_read = "read timeout"
            # A download can succeed with only the assets uploaded so far. Retry
            # that in a new folder; a complete set is verified once and any
            # integrity refusal is final.
            missing = [name for name in names if not (folder / name).is_file()]
            if missing:
                last_read += "; missing " + ", ".join(missing)
            elif result is not None and result.returncode == 0:
                if clock() > deadline:
                    last_read = "download completed after deadline"
                    break
                return verify(folder, tag, revision)
        # Pause only when a full read still fits before the deadline.
        if number + 1 == attempts or deadline - clock() < PAUSE_SECONDS + READ_SECONDS:
            break
        pause(PAUSE_SECONDS)
    raise ValueError("repository pendant unverified after bounded trusted-producer wait; " + last_read)


if __name__ == "__main__":
    if len(sys.argv) != 3:
        raise SystemExit("usage: verify-repository-share.py <release-tag> <exact-release-sha>")
    print(json.dumps(wait(sys.argv[1], sys.argv[2])))
