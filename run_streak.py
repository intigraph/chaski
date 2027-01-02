"""Run a scheduled command and count its failed runs in a row.

    chaski-run-streak --metrics /absolute/file.prom --name NAME -- COMMAND [ARG...]

The command keeps its streams and its exit code. The node_exporter textfile holds

    chaski_run_consecutive_failures{run="NAME"}  0 after a success, else one more per failed run
    chaski_run_in_progress{run="NAME"}           1 while the command runs

A run fails when it exits with an error, cannot start or never finishes. The
last case leaves chaski_run_in_progress at 1, so the next run counts it. Runs
with the same file must not overlap. A file that cannot be written is logged
and never stops the command.
"""
from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
from pathlib import Path

from chaski_version import add_version_argument

FAILURES = "chaski_run_consecutive_failures"
RUNNING = "chaski_run_in_progress"
HELP = {FAILURES: "Failed runs since the last successful one.", RUNNING: "1 while the command runs."}


def read(path: Path, name: str) -> tuple[int, bool]:
    """(failures, unfinished run) as the last run left them."""
    try:
        text = path.read_text()
    except FileNotFoundError:
        return 0, False
    values = []
    for metric in (FAILURES, RUNNING):
        found = re.findall(rf'^{metric}\{{run="{re.escape(name)}"\}} ([0-9]{{1,9}})$', text, re.M)
        if len(found) != 1:
            raise ValueError(f"{metric} is missing or repeated")
        values.append(int(found[0]))
    return values[0], values[1] > 0


def write(path: Path, name: str, failures: int, running: bool) -> None:
    lines = []
    for metric, value in ((FAILURES, failures), (RUNNING, int(running))):
        lines += [f"# HELP {metric} {HELP[metric]}", f"# TYPE {metric} gauge", f'{metric}{{run="{name}"}} {value}']
    temp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        temp.write_text("\n".join(lines) + "\n")
        temp.chmod(0o644)  # The collector runs as another user.
        temp.replace(path)
    finally:
        temp.unlink(missing_ok=True)


def run(path: Path, name: str, command: list[str]) -> int:
    def record(failures, running):
        try:
            write(path, name, failures, running)
        except OSError as exc:
            print(f"run-streak: {name}: count not written ({type(exc).__name__})", file=sys.stderr)

    try:
        failures, unfinished = read(path, name)
    except (OSError, ValueError) as exc:
        print(f"run-streak: {name}: count unreadable ({type(exc).__name__}), starting at 0", file=sys.stderr)
        failures, unfinished = 0, False
    failures += unfinished
    record(failures, True)
    try:
        code = subprocess.run(command, check=False).returncode
    except OSError as exc:
        print(f"run-streak: {name}: cannot start: {exc.strerror}", file=sys.stderr)
        code = 127
    record(failures + 1 if code else 0, False)
    return 128 - code if code < 0 else code


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="chaski-run-streak", description=__doc__.splitlines()[0])
    add_version_argument(ap, "chaski-run-streak")
    ap.add_argument("--metrics", required=True, type=Path, help="absolute .prom path, one file per name")
    ap.add_argument("--name", required=True)
    ap.add_argument("command", nargs="+", metavar="COMMAND")
    args = ap.parse_args(argv)
    if not args.metrics.is_absolute() or args.metrics.suffix != ".prom":
        ap.error("--metrics must be an absolute .prom path")
    if not re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", args.name):
        ap.error("--name must be 1 to 64 letters, digits, dots, dashes or underscores")
    return run(args.metrics, args.name, args.command)


if __name__ == "__main__":
    raise SystemExit(main())
