"""The installed-wheel check must exercise discovery, not merely import it."""
import importlib.util
from pathlib import Path

import pytest

import reconcile

spec = importlib.util.spec_from_file_location(
    "discovery_release_smoke", Path(__file__).parent / "scripts/smoke-installed.py")
smoke = importlib.util.module_from_spec(spec)
spec.loader.exec_module(smoke)


def test_installed_discovery_progress_contract():
    smoke.check_discovery_progress()


@pytest.mark.parametrize("suffix", ["pages_total", "items_total", "last_success_timestamp_seconds", "complete"])
def test_release_check_refuses_missing_progress(monkeypatch, suffix):
    metrics = reconcile.Reconciler.metrics
    monkeypatch.setattr(reconcile.Reconciler, "metrics", lambda self, *args: [
        line for line in metrics(self, *args)
        if not line.startswith("chaski_reconcile_discover_" + suffix + "{")])
    with pytest.raises(RuntimeError, match="installed discovery progress differs"):
        smoke.check_discovery_progress()
