"""Fill the activity copy from history: one short run, one connection at a time.

No command calls this yet, and it never starts or removes a copy: someone who
decides to calls `activity_copy.begin` first. `run` then reads the change stream
of one graph up to the copy's target transaction, applies the waiting facts and
ends. The normal follower goes on beside it.

It never retries. Each run ends with one outcome, and the next run goes on from
the stored position. `check` is asked before the first request and before every
page; a reason or an error from it ends the run. `activity_fill_check` has one.

What a busy or slow writer does to the position
-----------------------------------------------
The position `fill_tx` moves in the same SQLite transaction as the last facts of
a page, so it never says more than what is stored.

* The run waits for the write lock as long as its connection allows, then ends
  with `writer_busy`. Steps already committed stay, the position does not move,
  and the next run applies the page again from its start, with the same result.
* The follower that cannot get the lock commits neither its cursor nor its
  facts. It reads the same transaction again. No fact is lost or counted twice.
* A run that is killed is the same case as `writer_busy`.
* One step that held the lock over LOCK_SECONDS ends the run with
  `lock_too_long`. When only the time around a lock is known, and that is over
  LOCK_SECONDS, it ends with `lock_unknown`. No further step starts, also not to
  apply the waiting facts. Lock errors of the follower are for `check` to count.

Nothing starts the next run by itself: after any end, a person decides.

The lines say nothing about the memory of Quipu. See `server_memory`.
"""
from __future__ import annotations

import http.client
import json
import logging
import re
import resource
import secrets
import socket
import sqlite3
import time
import urllib.parse

import activity_copy
from change_frames import ProtocolError, RecordTooLarge, StagedRecords, frames

LOG = logging.getLogger("chaski.activity_fill")
READ_SECONDS = 45           # heartbeats arrive every 15 seconds
PAGE_PAUSE_SECONDS = 0.25   # between two pages: the fill must not be the heaviest reader
ANSWER_BYTES = 64 << 20     # most of one GET answer that is read
LOCK_SECONDS = 4.0          # one step that held the write lock longer ends the run; the follower waits 5
NAME = re.compile(r"[a-z0-9._-]{1,32}")  # Quipu changes or cuts any other client name


class _Quiet(Exception):
    """A heartbeat between two transactions: the server has nothing to send now."""


class EvidenceUnknown(Exception):
    """The caller's check cannot tell whether the run may go on."""


class _Stop(Exception):
    def __init__(self, outcome, detail=None):
        super().__init__(outcome)
        self.outcome, self.detail = outcome, detail


def client_name(case, number):
    """A name no other run has: Quipu's log finds the request by it, not by a number it sends."""
    name = f"cp-{case}-{number}-{secrets.token_hex(2)}"
    if not NAME.fullmatch(name):
        raise ValueError(f"Quipu would change the client name {name!r}")
    return name


class _Body:
    """The response as the frame decoder reads it, with a count and a clock."""
    def __init__(self, response):
        self.response, self.total = response, 0
        self.next_page()

    def next_page(self):
        self.bytes, self.first, self.start = 0, None, time.monotonic()

    def readline(self, limit):
        line = self.response.readline(limit)
        self.total += len(line)
        if line.startswith(b":") and self.first is None:
            raise _Quiet
        if line.strip():
            self.first = self.first or time.monotonic()
        self.bytes += len(line)
        return line


class _Request:
    """One GET on its own connection, always closed: Quipu writes its record only then."""
    def __init__(self, base, path, query, client, accept):
        url = urllib.parse.urlsplit(base)
        kind = {"http": http.client.HTTPConnection, "https": http.client.HTTPSConnection}[url.scheme]
        self.conn = kind(url.hostname, url.port, timeout=READ_SECONDS)
        self.target = f"{url.path.rstrip('/')}{path}?{urllib.parse.urlencode(query)}"
        self.headers = {"Accept": accept, "X-Quipu-Client": client}
        self.status = self.port = None

    def __enter__(self):
        try:
            self.conn.connect()
            self.port = self.conn.sock.getsockname()[1]
            self.conn.request("GET", self.target, headers=self.headers)
            self.response = self.conn.getresponse()
            self.status = self.response.status
        except BaseException:
            self.conn.close()
            raise
        return self

    def __exit__(self, *_):
        self.response.close()
        self.conn.close()


def _json(request):
    data = request.response.read(ANSWER_BYTES + 1)
    if len(data) > ANSWER_BYTES:
        raise ProtocolError("the answer is larger than this reader takes")
    page = json.loads(data)
    if (not isinstance(page, dict) or not isinstance(page.get("records"), list)
            or any(type(page.get(k)) is not int for k in ("next_tx", "watermark_tx"))):
        raise ProtocolError("the answer is not a change page")
    return page, len(data)


def _outcome(exc):
    """The one word a run ends with, and its detail."""
    if isinstance(exc, _Stop):
        return exc.outcome, exc.detail
    if isinstance(exc, RecordTooLarge):
        return "tx_too_large", exc.tx
    if isinstance(exc, activity_copy.CopyUnknown):
        return "copy_unknown", str(exc)
    if isinstance(exc, sqlite3.Error):
        code = getattr(exc, "sqlite_errorcode", None)
        busy = code is not None and code & 0xFF in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
        return "writer_busy" if busy else "storage_error", str(exc)
    if isinstance(exc, (socket.timeout, TimeoutError)):
        return "timeout", None
    if isinstance(exc, (OSError, http.client.HTTPException)):
        return "connection_error", type(exc).__name__
    if isinstance(exc, ValueError):  # ProtocolError and broken JSON are both this
        return "protocol_error", str(exc)
    return "error", type(exc).__name__


def _emit(line):
    LOG.info("%s", json.dumps(line, sort_keys=True))


class _Line(dict):
    """The line of a run. Durations use the monotonic clock; the time of day only finds log lines."""
    def __init__(self, event, client, graph, since, follower_connected, labels):
        super().__init__(
            labels or {}, event=event, client=client, graph=graph, predicates=None, since=since,
            requests=[], pages=0, records=0, bytes_received=0, outcome=None, detail=None,
            started_at=time.time(), follower_connected=follower_connected,
            server_memory="UNKNOWN: two requests at once" if follower_connected
            else "not measured here: Quipu's own record of this client name")
        self.clock = time.monotonic()

    def request(self, path, request):
        self["requests"].append({"path": path, "local_port": request.port, "status": request.status})

    def end(self, emit):
        self["ended_at"] = time.time()
        self["seconds"] = round(time.monotonic() - self.clock, 3)
        self["client_peak_rss_bytes"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss << 10
        emit(dict(self))


def _page_line(line, form, page, since, received, start, first, end):
    line["pages"] += 1
    line["records"] += len(page["records"])
    line["bytes_received"] += received
    return {
        "event": "change_page", "client": line["client"], "page": line["pages"], "form": form,
        "answer_complete": True, "since": since, "next_tx": page["next_tx"], "watermark_tx": page["watermark_tx"],
        "parts": page.get("parts"), "records": len(page["records"]), "bytes_received": received,
        # From our readiness, not from Quipu's work: it may have the page ready before.
        "first_byte_seconds": round((first or end) - start, 4), "complete_seconds": round(end - start, 4)}


def _stream(base, graph, since, client, line):
    """(page, its line) for each whole transaction after `since`. The caller closes this generator."""
    with _Request(base, "/changes/stream", {"since": since, "graph": graph}, client, "text/event-stream") as request:
        line.request("/changes/stream", request)
        if request.status != 200:
            raise _Stop("http_error", request.status)
        if request.response.headers.get_content_type() != "text/event-stream":
            raise ProtocolError("the change stream has the wrong content type")
        body = _Body(request.response)
        for tx, page in frames(body):
            end = time.monotonic()
            staged = isinstance(page.get("records"), StagedRecords)
            try:
                if (not staged and not isinstance(page.get("records"), list)
                        or type(page.get("watermark_tx")) is not int
                        or page.get("next_tx") != tx or not since < tx <= page["watermark_tx"]
                        or page.get("since") != since):
                    raise ProtocolError(f"the page after tx {since} does not follow it")
                yield page, _page_line(line, "split" if staged else "single", page, since, body.bytes,
                                       body.start, body.first, end)
            finally:
                if staged:
                    page["records"].close()
            since = tx
            body.next_page()
        raise _Stop("server_closed")


def _get(base, graph, since, client, line, limit=1):
    """One page of GET /changes and its line."""
    start = time.monotonic()
    query = {"since": since, "graph": graph, "limit": limit, "capture": "old_and_new_values"}
    with _Request(base, "/changes", query, client, "application/json") as request:
        line.request("/changes", request)
        if request.status != 200:
            raise _Stop("http_error", request.status)
        first = time.monotonic()
        page, size = _json(request)
        if (page.get("since") != since or page["next_tx"] < since or not page["records"] and page["next_tx"] != since
                or page["records"] and not since < page["next_tx"] <= page["watermark_tx"]):
            raise ProtocolError(f"the page after tx {since} does not follow it")
        return page, _page_line(line, "get", page, since, size, start, first, time.monotonic())


def _ask(check):
    try:
        reason = check()
    except EvidenceUnknown as exc:
        raise _Stop("evidence_unknown", str(exc)) from exc
    except Exception as exc:  # noqa: BLE001 — an unknown answer is not a yes
        raise _Stop("evidence_unknown", f"the check failed: {type(exc).__name__}") from exc
    if reason is not None:
        raise _Stop("stopped", str(reason))


def run(conn, base, client, check, *, follower_connected, max_seconds, emit=_emit, labels=None):
    """Continue the fill of the copy in `conn`; the line of this run.

    `conn` belongs to this run and is not the follower's. `check` returns None to
    go on, or the reason to stop. Outcome `complete` is the only success."""
    if not NAME.fullmatch(client):
        raise ValueError(f"Quipu would change the client name {client!r}")
    state = activity_copy.load(conn)
    if state is None or state["status"] != "filling":
        raise activity_copy.CopyUnknown("there is no activity copy to fill")
    graph, target, at = state["graph"], state["target_tx"], state["fill_tx"]
    line = _Line("change_fill", client, graph, at, follower_connected, labels)
    line.update(target_tx=target, store_id=state["store_id"], log_epoch=state["log_epoch"])

    longest = activity_copy._Step.longest

    def go_on():
        for kind, outcome in (("lock", "lock_too_long"), ("lock_unknown", "lock_unknown")):
            if longest[kind] > LOCK_SECONDS:
                raise _Stop(outcome, round(longest[kind], 2))
        _ask(check)
        if time.monotonic() - line.clock >= max_seconds:
            raise _Stop("time_limit")

    def write(page, page_line, through):
        nonlocal at
        start = time.monotonic()
        try:
            at = activity_copy.fill(conn, page["records"], at, through, page.get("source"), between=go_on)
        finally:
            page_line["write_seconds"] = round(time.monotonic() - start, 4)
            page_line["position"] = at
            emit(page_line)

    longest.update(dict.fromkeys(longest, 0.0))
    try:
        go_on()
        if at < target:
            pages = _stream(base, graph, at, client, line)
            try:
                for page, page_line in pages:
                    write(page, page_line, page["next_tx"])
                    if at >= target:
                        break
                    time.sleep(PAGE_PAUSE_SECONDS)
                    go_on()
            except _Quiet:
                pass
            finally:
                pages.close()  # before any other request: there is never a second one
        if at < target:
            # A quiet stream proves nothing: Quipu may be slow. An empty page does,
            # up to its watermark, which comes from the same snapshot.
            go_on()
            page, page_line = _get(base, graph, at, client, line)
            if page["records"] or page["watermark_tx"] < target:
                page_line.update(write_seconds=0.0, position=at)
                emit(page_line)
                raise _Stop("stalled", "the stream was quiet, but history goes on" if page["records"]
                            else f"the store ends at tx {page['watermark_tx']}, before the target")
            write(page, page_line, target)
        go_on()
        while not activity_copy.drain(conn):
            go_on()
        line["outcome"] = "complete"
    except Exception as exc:  # noqa: BLE001 — every end is one outcome, and none is retried
        line["outcome"], line["detail"] = _outcome(exc)
    finally:
        line.update({f"longest_{kind}_seconds": round(seconds, 3) for kind, seconds in longest.items()}, position=at)
        line["follower_wait"] = "UNKNOWN: only the follower can measure it"
        line["outcome"] = line["outcome"] or "interrupted"
        line.end(emit)
    return line


def measure(base, graph, since, client, form, *, follower_connected=False, limit=1, emit=_emit, labels=None):
    """Read one transaction from the stream, or one GET page, and store nothing.

    The stream client closes after the first whole transaction, as a follower does
    that has caught up. `answer_complete` is true only for an answer that passed
    every check; without it the run does not count."""
    if not NAME.fullmatch(client) or form not in ("stream", "get"):
        raise ValueError("a client name Quipu keeps, and the form stream or get")
    line = _Line("change_read", client, graph, since, follower_connected, labels)
    line["answer_complete"] = False
    try:
        if form == "get":
            _, page_line = _get(base, graph, since, client, line, limit)
        else:
            pages = _stream(base, graph, since, client, line)
            try:
                _, page_line = next(pages)
            finally:
                pages.close()
        line.update({k: v for k, v in page_line.items() if k not in ("event", "page")}, outcome="complete")
    except _Quiet:
        line["outcome"] = "quiet"
    except Exception as exc:  # noqa: BLE001 — the line says how it ended
        line["outcome"], line["detail"] = _outcome(exc)
    finally:
        line["outcome"] = line["outcome"] or "interrupted"
        line.end(emit)
    return line
