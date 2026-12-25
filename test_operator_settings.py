"""Deployment names come from one file; the package itself stays neutral."""
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

import operator_settings as settings

ROOT = Path(__file__).resolve().parent
# The values that used to be constants. A deployment that sets them must see the same lists.
OLD = {"operator_names": ["stiwi"], "legacy_vocabulary": "http://aegis.gastown.local/ontology/"}
PROBE = """
import json, activity_copy, failure_family_adapter, github_routes, graph_sink
import pr_state_backstop, stale_blocker, stale_deadlines, stale_work
from operator_settings import SETTINGS
def refused(owner):
    try: failure_family_adapter.validate_policy({"default_threshold": 1, "window_seconds": 60, "default_owner": owner})
    except ValueError: return True
    return False
print(json.dumps({
    "addresses": sorted({activity_copy.AEGIS, github_routes.AEGIS, graph_sink.NS}),
    "firing": graph_sink.firing_iri("a", "b"), "pr_class": stale_deadlines.PR_CLASS,
    "backstop": sorted(pr_state_backstop.Settings().held_labels), "blocker": sorted(stale_blocker.SKIP),
    "deadlines": sorted(stale_deadlines.VETO_LABELS), "work": sorted(stale_work.HOLD_LABELS),
    "questions": SETTINGS.question_prefixes,
    "refused": [n for n in ("human", "stiwi", "operator", "crew") if refused(n)]}))
"""


def probe(path=None):
    env = {k: v for k, v in os.environ.items() if k != settings.ENV}
    if path is not None:
        env[settings.ENV] = str(path)
    return subprocess.run([sys.executable, "-c", PROBE], cwd=ROOT, env=env, text=True, capture_output=True, timeout=60)


def expected(name, address):
    held = {"hold", "held", "blocked", "parked", "decision", "desk", "operator-hold", "needs-" + name}
    return {"addresses": [address], "pr_class": address + "GitHubPullRequest",
            "backstop": sorted({"hold", "desk", "needs-" + name}), "deadlines": sorted(held), "work": sorted(held),
            "blocker": sorted((held - {"operator-hold"})
                              | {"external", "desk-card", "decision-needed", "gate", "human"}),
            "questions": ["ask " + name], "refused": ["human", name]}


def test_configured_deployment_keeps_every_old_value(tmp_path):
    path = tmp_path / "operator.yaml"
    path.write_text(json.dumps(OLD))
    run = probe(path)
    assert run.returncode == 0, run.stderr
    got = json.loads(run.stdout)
    assert got.pop("firing").startswith(OLD["legacy_vocabulary"])
    assert got == expected("stiwi", OLD["legacy_vocabulary"])


def test_package_defaults_are_neutral():
    run = probe()
    assert run.returncode == 0, run.stderr
    got = json.loads(run.stdout)
    assert got.pop("firing").startswith(settings.NEUTRAL_VOCABULARY)
    assert got == expected("operator", settings.NEUTRAL_VOCABULARY)


def test_named_but_missing_file_stops_the_process(tmp_path):
    run = probe(tmp_path / "absent.yaml")
    assert run.returncode != 0 and settings.ENV in run.stderr


@pytest.mark.parametrize("change", [
    {"operator_names": []}, {"operator_names": "sam"}, {"operator_names": ["Sam"]}, {"legacy_vocabulary": "ontology"},
    {"legacy_vocabulary": "http://example.org/x"}, {"legacy_vocabulary": "http://example.org/>x/"}, {"other": 1}])
def test_invalid_settings_are_refused(tmp_path, change):
    path = tmp_path / "operator.yaml"
    path.write_text(json.dumps({**OLD, **change}))
    with pytest.raises(settings.SettingsError):
        settings.load({settings.ENV: str(path)})


def test_an_empty_variable_is_not_treated_as_unset():
    with pytest.raises(settings.SettingsError):
        settings.load({settings.ENV: ""})
