"""The caller's check at each of its limits, with made-up evidence, and once with the real run and follower."""
import json
import logging
import queue
import threading
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

import activity_copy as ac
import activity_fill_check as afc
from activity_fill import EvidenceUnknown
from change_stream import ChangeStream
from test_activity_copy import page, rec, room, steps_of_known_size  # noqa: F401
from test_activity_fill import go, quick, server, single, start, two  # noqa: F401

HOURLY = {"services": ["quipu"], "timezone": "UTC", "repeat": "hourly", "hosts": ["h"], "start_minute": 10,
          "end_minute": 20, "reason": "hourly"}
DAILY = {"services": ["quipu"], "timezone": "America/New_York", "start": "03:20", "end": "05:35", "reason": "backup",
         "release_after_success": "last_success"}
NIGHT = {"services": ["quipu"], "timezone": "America/New_York", "start": "22:15", "end": "01:00", "reason": "reindex"}
ONCE = {"services": ["quipu"], "from": "2026-12-26T10:45:00+00:00", "until": "2026-12-26T11:45:00+00:00",
        "reason": "single"}


def at(text):
    return datetime.fromisoformat(text).replace(tzinfo=timezone.utc).timestamp()


NOW = at("2026-12-24T12:00:00")


def evidence(**changes):
    good = {"health": {"observed_at": NOW, "query_p95_seconds": 0.2, "refused_total": 27},
            "deployment": {"observed_at": NOW, "running": False},
            "follower": {"observed_at": NOW, "covered_since": NOW - 3600, "lock_errors": []}}
    for key, value in changes.items():
        part, _, field = key.partition("__")
        if not field:
            good[part] = value
        elif value is None:
            del good[part][field]
        else:
            good[part][field] = value
    return good


def check(given=None, windows=(HOURLY, DAILY), now=NOW):
    return afc.Check(lambda: given if given is not None else evidence(), windows, service="quipu", clock=lambda: now)


def test_good_evidence_lets_the_run_go_on():
    assert check()() is None


@pytest.mark.parametrize("changes,reason", [
    ({"health__query_p95_seconds": 1.0}, None),
    ({"health__query_p95_seconds": 1.001}, "/query p95"),
    ({"deployment__running": True}, "deployment: one is running"),
    ({"follower__lock_errors": [NOW - 1]}, None),
    ({"follower__lock_errors": [NOW - 1, NOW - 1800]}, "2 lock errors in 30 minutes"),
    ({"follower__lock_errors": [NOW - 1, NOW - 1800.5]}, None),
    ({"follower__lock_errors": [NOW - 1, NOW - 2], "follower__covered_since": NOW - 60}, "2 lock errors"),
    ({"follower__covered_since": NOW - 1800}, None),
    ({"health__observed_at": NOW - 90, "deployment__observed_at": NOW + 5}, None),
])
def test_the_limits(changes, reason):
    answer = check(evidence(**changes))()
    assert answer is None if reason is None else reason in answer


@pytest.mark.parametrize("changes,name", [
    *[({part: None}, part) for part in ("health", "deployment", "follower")],
    *[({f"{part}__observed_at": when}, part) for part in ("health", "deployment", "follower")
      for when in (None, NOW - 90.5, NOW + 5.5, float("nan"), "now")],
    ({"health__query_p95_seconds": None}, "health"),
    ({"health__query_p95_seconds": float("nan")}, "health"),   # nobody asked /query: no p95
    ({"health__refused_total": None}, "health"),
    ({"health__refused_total": True}, "health"),
    ({"deployment__running": None}, "deployment"),
    ({"deployment__running": 0}, "deployment"),
    ({"follower__lock_errors": None}, "follower"),
    ({"follower__lock_errors": ["x"]}, "follower"),
    ({"follower__covered_since": None}, "follower"),
    ({"follower__covered_since": NOW - 1799}, "follower"),
])
def test_missing_stale_or_malformed_evidence_is_unknown(changes, name):
    with pytest.raises(EvidenceUnknown, match=name):
        check(evidence(**changes))()


def test_evidence_that_cannot_be_read_is_unknown():
    with pytest.raises(EvidenceUnknown, match="not read: ZeroDivisionError"):
        afc.Check(lambda: 1 / 0, [HOURLY], service="quipu", clock=lambda: NOW)()


def test_a_slow_read_makes_its_own_evidence_old():
    now = [NOW]

    def read():
        now[0] += 91
        return evidence()
    with pytest.raises(EvidenceUnknown, match="observed 91 s ago"):
        afc.Check(read, [HOURLY], service="quipu", clock=lambda: now[0])()


def test_a_known_reason_is_not_hidden_by_something_unknown():
    answer = check(evidence(health=None, deployment__running=True))()
    assert answer.startswith("deployment: one is running") and "UNKNOWN health" in answer


def test_refusals_count_from_the_start_of_the_run():
    given = evidence()
    ask = check(given)
    assert ask() is None and ask() is None                     # 27 old ones
    given["health"]["refused_total"] = 28
    assert "1 answers 408 or 503" in ask()
    given["health"]["refused_total"] = 3                       # Quipu started again
    with pytest.raises(EvidenceUnknown, match="began again"):
        ask()


@pytest.mark.parametrize("when,reason", [
    ("2026-12-24T12:09:59", None), ("2026-12-24T12:10:00", "hourly"),
    ("2026-12-24T12:19:59", "hourly"), ("2026-12-24T12:20:00", None),
    ("2026-12-24T08:20:00", "backup"), ("2026-12-24T10:34:59", "backup"), ("2026-12-24T10:35:00", None),
    ("2026-07-24T07:20:00", "backup"), ("2026-07-24T09:35:00", None),     # summer time
    ("2026-12-24T03:14:59", None), ("2026-12-24T03:15:00", "reindex"),
    ("2026-12-24T05:59:59", "reindex"), ("2026-12-24T06:00:00", None),    # over midnight
    ("2026-12-26T10:44:59", None), ("2026-12-26T10:45:00", "single"),
    ("2026-12-26T11:44:59", "single"), ("2026-12-26T11:45:00", None),
])
def test_closed_windows_begin_and_end_on_the_second(when, reason):
    windows = [HOURLY, DAILY, NIGHT, ONCE]
    if reason != "hourly" and 10 <= int(when[14:16]) < 20:
        windows.remove(HOURLY)
    assert afc.closed(windows, "quipu", at(when)) == reason


@pytest.mark.parametrize("windows", [
    [], [{**HOURLY, "services": ["other"]}], [{**HOURLY, "end_minute": 61}], [{**HOURLY, "start_minute": True}],
    [{**DAILY, "end": "03:20"}], [{**DAILY, "repeat": "weekly"}], [{**DAILY, "timezone": "Nowhere/None"}],
    [{**DAILY, "days": ["sat"]}], [{**ONCE, "until": "2026-12-26T11:45:00"}], [{**ONCE, "until": ONCE["from"]}],
    [{"services": ["quipu"], "timezone": "UTC", "reason": "x"}],
])
def test_windows_that_are_missing_or_not_understood_are_unknown(windows):
    with pytest.raises(EvidenceUnknown, match="closed window"):
        check(windows=windows)()


def journal(when, message):
    return json.dumps({"__REALTIME_TIMESTAMP": str(int(when * 1_000_000)), "MESSAGE": message})


def test_the_real_follower_writes_one_lock_error_for_each_lost_page(tmp_path, caplog):
    """The text comes from the follower itself, so a change of its log fails here."""
    f = start(tmp_path)
    f.conn.execute("PRAGMA busy_timeout=20")
    f.conn.execute("BEGIN IMMEDIATE")
    f.conn.execute("ROLLBACK")
    other = ac.sqlite3.connect(f.path, isolation_level=None)
    other.execute("BEGIN IMMEDIATE")
    stream = SimpleNamespace(cursor=10, pending=queue.Queue(), wakeup=threading.Event(), received=0,
                             logged_first_commit=False)
    stream.pending.put((11, page([rec(11, 0, "live")], 11), threading.Event()))
    caplog.set_level(logging.WARNING)
    assert ChangeStream.pump(stream, f.feed, budget_s=1) == 0 and f.cursor == 10
    f.feed.quipu = SimpleNamespace(_request=lambda *_: page([rec(11, 0, "live")], 11))
    f.feed._page()                                             # the way without a stream
    other.execute("ROLLBACK")
    lines = [journal(NOW - 5, r.getMessage()) for r in caplog.records]
    lines += [journal(NOW - 4, "change stream UNKNOWN; applied cursor retained: delivery was not durably applied"),
              journal(NOW - 3, "change delivery UNKNOWN; applied cursor retained: stale change delivery")]
    assert afc.follower_lock_errors(lines) == [NOW - 5, NOW - 5]


@pytest.mark.parametrize("line", ["{", "{}", json.dumps({"MESSAGE": [1, 2], "__REALTIME_TIMESTAMP": "1"})])
def test_a_log_that_cannot_be_read_is_no_empty_log(line):
    with pytest.raises((ValueError, KeyError, EvidenceUnknown)):
        afc.follower_lock_errors([line])


@pytest.mark.parametrize("change,outcome", [
    ({"follower__lock_errors": [NOW - 9, NOW - 8]}, "stopped"),
    ({"follower__observed_at": NOW - 91}, "evidence_unknown"),
])
def test_the_run_stops_keeps_its_position_and_goes_on_only_when_asked(tmp_path, server, change, outcome):  # noqa: F811
    """Two follower errors, or old evidence, after the first page: no further step."""
    f, given = start(tmp_path), [evidence(), evidence(**change)]
    f.take([rec(11, 0, "live")], 11)
    server.stream(single(0, 4, two(4, "a", "b")), single(4, 10, two(10, "x", "y")))
    line, _ = go(f, server, check=afc.Check(lambda: given.pop(0), [HOURLY], service="quipu", clock=lambda: NOW))
    assert (line["outcome"], line["position"], len(server.seen)) == (outcome, 4, 1) and "follower" in line["detail"]
    assert ac.load(f.conn)["fill_tx"] == 4 and ac.load(f.conn)["status"] == "filling"
    server.stream(single(4, 10, two(10, "x", "y")))
    line, _ = go(f, server, check=check())
    assert (line["outcome"], line["since"]) == ("complete", 4) and ac.current(f.conn) == 11
