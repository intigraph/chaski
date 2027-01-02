import re
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

import run_streak

HERE = Path(__file__).parent


def count(path, metric=run_streak.FAILURES):
    value, = re.findall(rf'^{metric}{{run="tick"}} ([0-9]+)$', path.read_text(), re.M)
    return int(value)


def go(path, code):
    return run_streak.main(["--metrics", str(path), "--name", "tick", "--",
                            sys.executable, "-c", f"raise SystemExit({code})"])


def test_failures_in_a_row_match_the_alert_fixture(tmp_path):
    path = tmp_path / "tick.prom"
    written = []
    for code in (0, 1, 1, 2, 1, 0, 1, 1, 1, 0):
        assert go(path, code) == code
        written.append(count(path))
        assert count(path, run_streak.RUNNING) == 0
    fixture = (HERE / "monitoring/chaski-alerts.test.yml").read_text()
    values, = re.findall(r'chaski_run_consecutive_failures\{run="tick"\}\'\s+values: \'([0-9 ]+)\'', fixture)
    assert written == [int(v) for v in values.split()] == [0, 1, 2, 3, 4, 0, 1, 2, 3, 0]
    assert path.stat().st_mode & 0o777 == 0o644 and list(tmp_path.iterdir()) == [path]


def test_killed_run_counts_when_the_next_one_starts(tmp_path):
    path = tmp_path / "tick.prom"
    go(path, 1)
    runner = subprocess.Popen([sys.executable, str(HERE / "run_streak.py"), "--metrics", str(path), "--name", "tick",
                               "--", sys.executable, "-c", "import time; time.sleep(5)"])
    for _ in range(200):
        if count(path, run_streak.RUNNING):
            break
        time.sleep(0.05)
    assert count(path) == 1  # a run in progress is no failure yet
    runner.send_signal(signal.SIGKILL)
    runner.wait()
    go(path, 1)
    assert count(path) == 3


def test_exit_codes_and_missing_command(tmp_path):
    path = tmp_path / "tick.prom"
    kill = "import os, signal; os.kill(os.getpid(), signal.SIGTERM)"
    base = ["--metrics", str(path), "--name", "tick", "--"]
    assert run_streak.main([*base, sys.executable, "-c", kill]) == 128 + signal.SIGTERM
    assert run_streak.main([*base, str(tmp_path / "missing")]) == 127
    assert count(path) == 2


@pytest.mark.parametrize("content", ["", "broken", f'{run_streak.FAILURES}{{run="tick"}} 5\n'])
def test_unreadable_count_starts_again(tmp_path, capsys, content):
    path = tmp_path / "tick.prom"
    path.write_text(content)
    go(path, 1)
    assert count(path) == 1 and "count unreadable" in capsys.readouterr().err


def test_unwritable_count_never_stops_the_command(tmp_path, capsys):
    marker = tmp_path / "ran"
    assert run_streak.main(["--metrics", str(tmp_path / "no" / "tick.prom"), "--name", "tick", "--",
                            sys.executable, "-c", f"open({str(marker)!r}, 'w')"]) == 0
    assert marker.exists() and "count not written" in capsys.readouterr().err


@pytest.mark.parametrize("args", [["--metrics", "tick.prom", "--name", "tick"],
                                  ["--metrics", "/tmp/tick.txt", "--name", "tick"],
                                  ["--metrics", "/tmp/tick.prom", "--name", 'a"b']])
def test_arguments_are_checked(args):
    with pytest.raises(SystemExit) as stop:
        run_streak.main([*args, "--", "true"])
    assert stop.value.code == 2


@pytest.mark.skipif(not shutil.which("promtool"), reason="promtool is not installed")
def test_alert_rules():
    result = subprocess.run(["promtool", "test", "rules", "chaski-alerts.test.yml"], cwd=HERE / "monitoring",
                            capture_output=True, text=True)
    assert result.returncode == 0, result.stdout + result.stderr
