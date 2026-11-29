"""kpw6: finite pipes and credential-safe complete diagnostics, no live adapters."""
import json
import subprocess
import sys
import time

import pytest

import adapter_process as capture
import adapter_stderr as ae
import emitter
import incremental


@pytest.mark.parametrize("value", [
    '"FAKE_HEAD FAKE_SECRET_SUFFIX_9w2"',
    "'FAKE_HEAD FAKE_SECRET_SUFFIX_9w2'",
    r'"FAKE_HEAD \"escaped\" FAKE_SECRET_SUFFIX_9w2"',
    '"FAKE_HEAD\nFAKE_SECRET_SUFFIX_9w2"',
    '"FAKE_HEAD,; FAKE_SECRET_SUFFIX_9w2"',
    '"FAKE_HEAD FAKE_SECRET_SUFFIX_9w2',  # unterminated quotes refuse the rest
])
def test_quoted_secret_is_completely_redacted(value):
    text = f'password={value}'
    out = ae.stderr_diagnostic(text)
    assert "[REDACTED]" in out
    assert "FAKE_HEAD" not in out and "FAKE_SECRET_SUFFIX" not in out
    # Historical head-only behavior leaks this short whole value too; this
    # establishes a source counterexample, not a production-log exposure claim.
    assert "FAKE_SECRET_SUFFIX_9w2" in text[:150]


def test_benign_quoted_text_is_not_a_credential():
    text = 'message="ordinary multi word diagnostic" count=4'
    assert ae.stderr_diagnostic(text) == text


def test_redaction_work_is_capped_before_regex(monkeypatch):
    class NoRegex:
        def sub(self, replacement, text):
            pytest.fail("oversize input reached key regex")
    monkeypatch.setattr(ae, "_PATTERNS", [(NoRegex(), "")])
    assert ae.stderr_diagnostic("x" * (ae.MAX_STDERR_BYTES + 1)) == ae.SUPPRESSED
    assert ae.redact("x" * (ae.MAX_STDERR_BYTES + 1)) == ae.SUPPRESSED


@pytest.mark.parametrize("path", [emitter.run_adapter, incremental.call])
def test_real_pipes_redact_head_and_tail_credentials(path):
    secret = 'password="FAKE_HEAD FAKE_SECRET_SUFFIX_9w2"\n'
    script = "import sys; sys.stderr.write(" + repr(secret + "noise\n" * 2000 + secret) + "); sys.exit(1)"
    command = [sys.executable, "-c", script]
    e = emitter.Emitter(label="fixture", command=command, interval_s=60, owner="fixture", timeout_s=3)
    with pytest.raises(RuntimeError) as error:
        path(e)
    assert "FAKE_SECRET_SUFFIX" not in str(error.value)
    assert "FAKE_HEAD" not in str(error.value)
    assert "[REDACTED]" in str(error.value)
    assert "bytes elided" in str(error.value)


@pytest.mark.parametrize("stream,limit", [("stderr", "MAX_STDERR_BYTES"), ("stdout", "MAX_STDOUT_BYTES")])
def test_pipe_overflow_refuses_without_partial_output(monkeypatch, stream, limit):
    monkeypatch.setattr(capture, limit, 1024)
    script = f"import sys; sys.{stream}.write('FAKE_CAPTURE_SECRET ' * 1000)"
    with pytest.raises(RuntimeError, match=f"{stream} exceeds") as error:
        capture.run([sys.executable, "-c", script], timeout=3)
    assert "FAKE_CAPTURE_SECRET" not in str(error.value)


def test_valid_stdout_and_incremental_stdin_survive():
    script = "import sys,json; print(json.dumps(json.load(sys.stdin)))"
    result = capture.run([sys.executable, "-c", script], input='{"version":1}', timeout=3)
    assert result.returncode == 0 and json.loads(result.stdout) == {"version": 1}
    assert result.stderr == ""


def test_timeout_covers_blocked_stdin_and_descendant_held_pipes():
    scripts = [
        "import time; time.sleep(10)",
        "import subprocess,sys; subprocess.Popen([sys.executable,'-c','import time; time.sleep(10)'])",
    ]
    for script in scripts:
        begin = time.monotonic()
        with pytest.raises(subprocess.TimeoutExpired) as error:
            capture.run([sys.executable, "-c", script], input="x" * 100000, timeout=.2)
        assert error.value.output is None and error.value.stderr is None
        assert time.monotonic() - begin < 3


def test_long_plain_words_do_not_trigger_quadratic_secret_key_scan():
    # A generous deadline is a hang guard, not a noisy microbenchmark assertion.
    inputs = [f"('x'*{n})" for n in [1024, 2048, 4096, 65536]]
    # Invalid or empty values must not enter the greedy credential-key branch.
    inputs += [f"('token'*10000+{suffix!r})" for suffix in ["=", "=   ", "=;", "=&", "=,"]]
    script = "import adapter_stderr as a; " + "; ".join(
        f"assert a.stderr_diagnostic({value})" for value in inputs)
    proc = subprocess.run([sys.executable, "-c", script], timeout=3, capture_output=True)
    assert proc.returncode == 0


def test_larger_explicit_tail_still_obeys_hard_ceiling():
    text = "noise\n" * 16000
    assert len(ae.stderr_diagnostic(text, tail=10**9).encode()) < ae.MAX_TAIL_BYTES + ae.HEAD_BYTES + 80


@pytest.mark.parametrize("text", [
    'Authorization: Bearer FAKE_SECRET_SUFFIX_9w2',
    'Authorization="Bearer FAKE_SECRET_SUFFIX_9w2"',
    'token=Bearer FAKE_SECRET_SUFFIX_9w2',
])
def test_auth_scheme_and_quoted_credentials_are_one_secret(text):
    assert "FAKE_SECRET_SUFFIX" not in ae.stderr_diagnostic(text)
