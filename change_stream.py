"""Bounded change-stream delivery; resume advances only after durable inbox commit."""
from __future__ import annotations

import logging
import queue
import threading
import urllib.request
# Compatibility imports remain available to callers and staging controls.
import shutil  # noqa: F401
import tempfile  # noqa: F401
import time

from emitter import ProtocolError
from change_frames import (  # noqa: F401
    ASSEMBLY_SECONDS, DISK_FLOOR_BYTES, FRAME_BYTES, MAX_CURSOR,
    MAX_TRANSACTION_BYTES, MAX_TRANSACTION_PARTS, StagedRecords,
)
from change_frames import frames as decoded_frames, ProtocolError as FrameError, RecordTooLarge

LOG = logging.getLogger("chaski.changes.stream")
BURST_PAGES = 64
BURST_SECONDS = 0.05


def frames(response):
    try:
        yield from decoded_frames(response)
    except RecordTooLarge:
        raise  # permanent at this cursor; the reader must not reconnect on it
    except FrameError as exc:
        raise ProtocolError(str(exc)) from exc


class ChangeStream:
    """One network reader, one queued frame; SQLite stays on the reactor thread."""
    # The transaction Quipu refuses to send. Once set, this reader has ended.
    refused_tx = None

    def __init__(self, quipu, cursor, budgeted=False):
        self.quipu, self.cursor = quipu, cursor
        # aegis-ssvr C1: under the global request budget each (re)connect is one
        # request, reserved by the reactor thread (SQLite stays on that thread):
        # the reader asks with want_connect and waits for permit.
        self.budgeted = budgeted
        self.want_connect = threading.Event()
        self.permit = threading.Event()
        self.connects = 0
        self.pending = queue.Queue(maxsize=1)
        self.errors = 0
        self.received = 0
        self.logged_first_commit = False
        self.stop = threading.Event()
        self.wakeup = threading.Event()
        self.thread = threading.Thread(target=self._read, daemon=True)
        self.thread.start()

    def _read(self):
        backoff = 1
        while not self.stop.is_set():
            if self.budgeted:
                self.want_connect.set()
                self.wakeup.set()
                while not self.permit.wait(1):
                    if self.stop.is_set():
                        return
                self.permit.clear()
            self.connects += 1
            try:
                req = urllib.request.Request(
                    self.quipu.base + '/changes/stream?since=' + str(self.cursor),
                    headers={'Accept': 'text/event-stream', 'X-Quipu-Client': 'chaski',
                             'Last-Event-ID': str(self.cursor)})
                # Heartbeats arrive every15s; a stalled connection reconnects boundedly.
                with urllib.request.urlopen(req, timeout=45) as response:
                    if response.headers.get_content_type() != 'text/event-stream':
                        raise ProtocolError('change stream has wrong content type')
                    for stream_id, page in frames(response):
                        try:
                            done = threading.Event()
                            self.pending.put((stream_id, page, done), timeout=45)
                            self.wakeup.set()
                            while not done.wait(1):
                                if self.stop.is_set():
                                    return
                            if stream_id != self.cursor:
                                raise ProtocolError('delivery was not durably applied')
                            backoff = 1
                        finally:
                            if isinstance(page.get('records'), StagedRecords):
                                page['records'].close()
                raise ProtocolError("change stream disconnected")
            except RecordTooLarge as exc:
                self.errors += 1
                if exc.tx <= self.cursor:
                    LOG.warning("change stream UNKNOWN; refusal of tx=%s is not after the applied cursor", exc.tx)
                else:
                    self.refused_tx = exc.tx
                    LOG.error("change stream STOPPED; applied cursor %s retained: %s. Reconnecting cannot help."
                              " Recovery: restart with --no-changes-stream until the cursor has passed tx=%s,"
                              " then restart with the stream", self.cursor, exc, exc.tx)
                    self.wakeup.set()
                    return
                if self.stop.wait(backoff):
                    return
                backoff = min(60, backoff * 2)
            except Exception as exc:
                self.errors += 1
                LOG.warning("change stream UNKNOWN; applied cursor retained: %s", exc)
                # No cursor advancement on transport, parser or consumer failure.
                if self.stop.wait(backoff):
                    return
                backoff = min(60, backoff * 2)

    def pump(self, feed, max_pages=BURST_PAGES, budget_s=BURST_SECONDS):
        """Drain a bounded burst, then give adapters/deadlines their reactor turn.

        One queued frame is retained. Briefly wait for the next acknowledged
        frame so a ready backlog does not consume one five-second tick per tx.
        """
        if max_pages <= 0 or budget_s <= 0:
            raise ValueError("stream burst budgets must be positive")
        self.wakeup.clear()
        deadline = time.monotonic() + budget_s
        applied = 0
        for index in range(max_pages):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            try:
                if index == 0:
                    stream_id, page, done = self.pending.get_nowait()
                else:
                    stream_id, page, done = self.pending.get(timeout=remaining)
            except queue.Empty:
                break
            # Receipt counts deliveries, including refusals and replay. It is
            # not an acknowledgement; only accept_page's commit advances cursor.
            self.received += 1
            try:
                feed.accept_page(page, self.cursor, stream_id=stream_id)
                # Successful return means SQLite committed both inbox and cursor.
                self.cursor = stream_id
                if not self.logged_first_commit:
                    LOG.info("stream path committed tx=%s", stream_id)
                    self.logged_first_commit = True
                applied += 1
            except Exception as exc:
                feed.errors += 1
                LOG.warning("change delivery UNKNOWN; applied cursor retained: %s", exc)
                return applied
            finally:
                done.set()
        return applied

    def wait(self, timeout):
        """Wake the owner thread when delivery arrives; no graph-read polling."""
        if not self.pending.empty():
            return True
        self.wakeup.clear()
        # A producer can enqueue between the first empty check and clear.
        if not self.pending.empty():
            return True
        return self.wakeup.wait(timeout)

    def grant(self, budget, now):
        """Reactor thread: reserve one request for a pending (re)connect."""
        if self.budgeted and self.want_connect.is_set():
            from reconcile import FEED
            if budget.try_reserve(FEED, 1, now):
                self.want_connect.clear()
                self.permit.set()

    def close(self):
        self.stop.set()
        self.permit.set()
        self.wakeup.set()
