"""Finite adapter pipes: refuse overflow before exposing any partial diagnostic."""
from __future__ import annotations

import os
import selectors
import signal
import subprocess
import time

from adapter_stderr import MAX_STDERR_BYTES

MAX_STDOUT_BYTES = 16 * 1024 * 1024
CHUNK_BYTES = 4096


def run(command, *, input=None, timeout):
    """Capture bounded complete streams; stdout overflow is never partial JSON.

    A new process group belongs solely to this invocation. Timeout/overflow also
    closes descendant-held pipes; no reader thread or spill file can accumulate.
    """
    if input is not None and len(input) > MAX_STDOUT_BYTES:
        raise RuntimeError("adapter input exceeds byte limit")
    payload = input.encode() if input is not None else b""
    if len(payload) > MAX_STDOUT_BYTES:
        raise RuntimeError("adapter input exceeds byte limit")
    deadline = time.monotonic() + timeout
    with subprocess.Popen(command, stdin=subprocess.PIPE if input is not None else subprocess.DEVNULL,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          start_new_session=True) as proc, selectors.DefaultSelector() as poll:
        buffers = {"stdout": bytearray(), "stderr": bytearray()}
        for name in buffers:
            pipe = getattr(proc, name)
            os.set_blocking(pipe.fileno(), False)
            poll.register(pipe, selectors.EVENT_READ, name)
        sent = 0
        if input is not None:
            if payload:
                os.set_blocking(proc.stdin.fileno(), False)
                poll.register(proc.stdin, selectors.EVENT_WRITE, "stdin")
            else:
                proc.stdin.close()
        try:
            while poll.get_map():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    # Do not attach raw partial output to an exception the runner logs.
                    raise subprocess.TimeoutExpired(command, timeout)
                for key, _ in poll.select(min(remaining, .1)):
                    if key.data == "stdin":
                        try:
                            sent += os.write(key.fd, payload[sent:sent + CHUNK_BYTES])
                        except BrokenPipeError:
                            sent = len(payload)
                        except BlockingIOError:
                            continue
                        if sent == len(payload):
                            poll.unregister(key.fileobj)
                            key.fileobj.close()
                        continue
                    try:
                        data = os.read(key.fd, CHUNK_BYTES)
                    except BlockingIOError:
                        continue
                    if not data:
                        poll.unregister(key.fileobj)
                        continue
                    limit = MAX_STDERR_BYTES if key.data == "stderr" else MAX_STDOUT_BYTES
                    if len(buffers[key.data]) + len(data) > limit:
                        # Suppress the WHOLE field: a clipped credential can span
                        # any proposed ring boundary, so its suffix is unsafe.
                        raise RuntimeError(f"adapter {key.data} exceeds {limit}-byte capture limit; output suppressed")
                    buffers[key.data].extend(data)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise subprocess.TimeoutExpired(command, timeout)
            proc.wait(timeout=remaining)
        finally:
            # Even an exited parent can leave descendants holding its pipes open.
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            proc.wait()
        stdout = bytes(buffers["stdout"]).decode("utf-8")
        stderr = bytes(buffers["stderr"]).decode("utf-8", errors="replace")
        return subprocess.CompletedProcess(command, proc.returncode,
                                           stdout.replace("\r\n", "\n").replace("\r", "\n"), stderr)
