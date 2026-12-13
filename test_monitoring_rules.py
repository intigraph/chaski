"""The shipped alert rules pass their promtool unit tests, both outcomes each."""
import pathlib
import shutil
import subprocess

import pytest

HERE = pathlib.Path(__file__).parent / 'monitoring'


@pytest.mark.skipif(shutil.which('promtool') is None, reason='promtool not installed')
def test_alert_rules_pass_their_unit_tests():
    out = subprocess.run(['promtool', 'test', 'rules', 'chaski-alerts.test.yml'], cwd=HERE,
                         capture_output=True, text=True, timeout=60)
    assert out.returncode == 0, out.stdout + out.stderr


def test_the_lag_rules_cover_a_stuck_and_an_unknown_consumer():
    rules = (HERE / 'chaski-alerts.yml').read_text()
    tests = (HERE / 'chaski-alerts.test.yml').read_text()
    for alert in ('ChaskiChangeLagging', 'ChaskiChangeLagUnknown'):
        assert f'alert: {alert}' in rules
        assert tests.count(f'alertname: {alert}') >= 2   # a silent and a firing evaluation
