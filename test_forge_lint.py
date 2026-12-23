"""The same offline scan runs over callers and test fixtures in CI."""
from pathlib import Path
import subprocess
import sys

import pytest


LINT = Path(__file__).resolve().parent / "scripts" / "forge_lint.py"


def test_tracked_comparisons_fail(tmp_path):
    def lint():
        return subprocess.run([sys.executable, LINT], cwd=tmp_path, capture_output=True, text=True)

    subprocess.run(["git", "init", "-q"], cwd=tmp_path, check=True)
    caller = tmp_path / "caller.py"
    caller.write_text('forge = "github"\n# provider names in comments and data are fine\n')
    subprocess.run(["git", "add", "caller.py"], cwd=tmp_path, check=True)
    assert lint().returncode == 0
    caller.write_text('if forge == ' + '"GitHub": pass\n'
                      '"forgejo"' + ' != forge\n'
                      'match name:\n    case ' + '"gitlab": pass\n')
    result = lint()
    assert result.returncode == 1
    assert [row.split(":")[:2] for row in result.stdout.splitlines()] == [
        ["caller.py", str(line)] for line in (1, 2, 4)]


@pytest.mark.parametrize("forge", ["gitlab", "unconfigured", None, []])
def test_unknown_forge_never_borrows_a_client(forge, monkeypatch):
    import pr_lifecycle as pl

    monkeypatch.setattr(pl, "_github_merge_get", pytest.fail)
    monkeypatch.setattr(pl, "_forgejo_get", pytest.fail)
    with pytest.raises(pl.ConfigError, match="unsupported forge"):
        pl._merge_get(pl.Config(("owner/name",), forge=forge), "pulls")


@pytest.mark.parametrize("forge, reader", [("github", "_github_merge_get"), ("forgejo", "_forgejo_get")])
@pytest.mark.parametrize("allowed", [True, False])
def test_merge_read_never_retries_on_another_provider(forge, reader, allowed, monkeypatch):
    import pr_lifecycle as pl

    cfg = pl.Config(("owner/name",), forge=forge)
    monkeypatch.setenv(cfg.forgejo_token_env, "fixture")
    calls = []

    def read(config, path):
        calls.append((config, path))
        if not allowed:
            raise RuntimeError("refused")
        return ["result"]

    monkeypatch.setattr(pl, "_github_merge_get", pytest.fail)
    monkeypatch.setattr(pl, "_forgejo_get", pytest.fail)
    monkeypatch.setattr(pl, reader, read)
    if allowed:
        assert pl._merge_get(cfg, "pulls") == ["result"]
    else:
        with pytest.raises(RuntimeError, match="refused"):
            pl._merge_get(cfg, "pulls")
    assert calls == [(cfg, "pulls")]
