"""Bounded, redacted stderr diagnostics for failed adapter runs (aegis-ztja.1).

A Python traceback names its exception on its LAST line, so keeping only the
head of a failing adapter's stderr hides the cause. The diagnostic keeps a short
head (which usually names the program) and a bounded tail, with an explicit
marker for the bytes elided between them. Credentials are redacted from the
whole text before it is cut, so a secret straddling a cut cannot leak a
fragment. The result goes into the exception message and the log only, never
into a metric label.
"""
from __future__ import annotations

import os
import re

HEAD_BYTES = 256
DEFAULT_TAIL_BYTES = 4096
MAX_TAIL_BYTES = 65536
MAX_STDERR_BYTES = 128 * 1024
SUPPRESSED = "[stderr exceeds capture limit; diagnostic suppressed]"
TAIL_ENV = "CHASKI_ADAPTER_STDERR_TAIL_BYTES"

_REDACTED = "[REDACTED]"
_PATTERNS = [
    # Authorization headers and bearer/basic credentials.
    (re.compile(r"(?i)\b(authorization\s*[:=]\s*)(\S+(?:\s+\S+)?)"), r"\1" + _REDACTED),
    (re.compile(r"(?i)\b(bearer|basic|token)\s+[A-Za-z0-9._~+/=-]{8,}"), r"\1 " + _REDACTED),
    # Credentials embedded in URLs: scheme://user:pass@host
    (re.compile(r"(?i)\b([a-z][a-z0-9+.-]*://)[^/\s:@]+:[^/\s@]+@"), r"\1" + _REDACTED + "@"),
    # Well-known token shapes.
    (re.compile(r"\b(?:gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,}"
                r"|sk-[A-Za-z0-9_-]{20,}|xox[abprs]-[A-Za-z0-9-]{10,}|AKIA[0-9A-Z]{16})\b"), _REDACTED),
    (re.compile(r"\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\b"), _REDACTED),
]


# One complete key token per boundary, rather than retrying a greedy secret-key
# pattern at every character of a long word (quadratic on plain stderr).
_KEY = re.compile(r"(?<![\w.-])[\"']?(?P<key>[\w.-]+)[\"']?\s*[:=]\s*")
_SECRET_KEY = re.compile(r"(?i)token|secret|passw(?:or)?d|api[_-]?key|credential|bearer|authorization")


def _redact_values(text: str) -> str:
    parts, cursor = [], 0
    for match in _KEY.finditer(text):
        if match.start() < cursor or not _SECRET_KEY.search(match["key"]):
            continue
        start = end = match.end()
        quote = text[start:start + 1]
        if quote in ("'", '\"'):
            end += 1
            while end < len(text):
                if text[end] == "\\":
                    end += 2
                elif text[end] == quote:
                    end += 1
                    break
                else:
                    end += 1
            replacement = quote + _REDACTED + (quote if end <= len(text) and text[end - 1:end] == quote else "")
        else:
            while end < len(text) and text[end] not in "\r\n,;&":
                end += 1
            replacement = _REDACTED
        parts.extend((text[cursor:start], replacement))
        cursor = min(end, len(text))
    parts.append(text[cursor:])
    return "".join(parts)


def redact(text: str) -> str:
    if len(text) > MAX_STDERR_BYTES or len(text.encode("utf-8")) > MAX_STDERR_BYTES:
        return SUPPRESSED
    text = _redact_values(text)
    for pattern, replacement in _PATTERNS:
        text = pattern.sub(replacement, text)
    return text


def tail_bytes() -> int:
    """The configured tail bound, clamped to [0, MAX_TAIL_BYTES]."""
    raw = os.environ.get(TAIL_ENV, "")
    try:
        value = int(raw) if raw.strip() else DEFAULT_TAIL_BYTES
    except ValueError:
        value = DEFAULT_TAIL_BYTES
    return max(0, min(value, MAX_TAIL_BYTES))


def stderr_diagnostic(stderr: str | bytes | None, tail: int | None = None,
                      head: int = HEAD_BYTES) -> str:
    """Redacted head + bounded tail of `stderr`, marking any elided middle."""
    if stderr is not None and len(stderr) > MAX_STDERR_BYTES:
        return SUPPRESSED
    if isinstance(stderr, bytes):
        stderr = stderr.decode("utf-8", errors="replace")
    stderr = stderr or ""
    # Public helper callers get the same hard pre-regex cap as real pipes.
    if len(stderr) > MAX_STDERR_BYTES or len(stderr.encode("utf-8")) > MAX_STDERR_BYTES:
        return SUPPRESSED
    data = redact(stderr.strip()).encode("utf-8")
    tail = tail_bytes() if tail is None else max(0, min(tail, MAX_TAIL_BYTES))
    if len(data) <= head + tail:
        return data.decode("utf-8", errors="replace")
    elided = len(data) - head - tail
    start = data[:head].decode("utf-8", errors="ignore")
    end = data[len(data) - tail:].decode("utf-8", errors="ignore") if tail else ""
    return f"{start}...[{elided} bytes elided]...{end}"


class RequestCapRefused(RuntimeError):
    """A known Camayoc cap refused its next request before sending it.

    required is a lower bound, never a measured successful item cost.
    """

    def __init__(self, message, cap, required):
        super().__init__(message)
        self.cap, self.required = cap, required


def adapter_failure(returncode: int, stderr: str | bytes | None) -> RuntimeError:
    message = f"adapter exited {returncode}: {stderr_diagnostic(stderr)}"
    raw = stderr.decode("utf-8", errors="replace") if isinstance(stderr, bytes) else (stderr or "")
    # Match the producer's complete diagnostic, not arbitrary 'cap' words in a
    # traceback or a transient error. Never put unredacted stderr in the exception.
    match = re.fullmatch(
        r"camayoc adapter: request budget exhausted: /query: request ([0-9]{1,9}) "
        r"refused, cap is ([0-9]{1,9})", raw.strip())
    if returncode == 3 and match:
        required, cap = map(int, match.groups())
        if cap >= 1 and required == cap + 1:
            return RequestCapRefused(message, cap, required)
    return RuntimeError(message)
