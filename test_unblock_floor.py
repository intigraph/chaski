"""Exercise the offline proposal against a real refused call and restart."""
import json
import sqlite3
from contextlib import closing

import pytest

from scripts.unblock_floor import fingerprint, propose
from test_admission import due
from test_durable_adapter_cost import DeterministicAdapter, reopen


@pytest.fixture
def frozen(tmp_path, monkeypatch):
    path = tmp_path / 'snapshot.db'
    old = DeterministicAdapter(lambda _: 41)
    db, budget, runner = reopen(path, monkeypatch, old, cap=40)
    due(db, 'x')
    budget.tokens, budget.updated = 40, 0
    runner.tick(0)
    assert old.failed == [(40, 41)]
    db.close()

    adapter = tmp_path / 'adapter.json'
    adapter.write_text('{"x": 7, "y": 12}')
    costs = json.loads(adapter.read_text())
    cheaper = DeterministicAdapter(costs.__getitem__)
    db, budget, runner = reopen(path, monkeypatch, cheaper, cap=40)
    runner.tick(200)
    assert runner.not_admitted['cost_exceeds_cap'] and not cheaper.calls
    due(db, 'y')
    db.execute('INSERT INTO change_cursor VALUES (1,10)')
    db.execute('INSERT INTO change_inbox VALUES (?,?,?,?)', ('a', 10, 0, '{"entity":"z"}'))
    db.execute("INSERT INTO verdicts(emitter,item,verdict,generation,updated) VALUES ('a','x','BLOCKED',1,0)")
    db.execute("INSERT INTO outbox(event_id,emitter,item,generation,payload,created) VALUES ('e','a','x',1,'{}',0)")
    db.execute("INSERT INTO adapter_call_cost VALUES ('a','route',5,5),('b','evaluate',41,NULL)")
    db.commit()
    db.close()

    replay = {item: cheaper(runner.emitter, {'items': [item], 'budget': {'max_requests': 40}})
              ['cost']['quipu_requests'] for item in costs}
    evidence = tmp_path / 'review.json'
    evidence.write_text(json.dumps({'emitter': 'a', 'kind': 'evaluate', 'cap': 40,
                                    'snapshot_sha256': fingerprint(path), 'adapter_sha256': fingerprint(adapter),
                                    'successful_single_item_requests': replay}))
    return path, adapter, evidence


def test_proposal_preserves_entire_snapshot(frozen):
    path, adapter, evidence = frozen
    before = path.read_bytes()
    result = propose(path, adapter, evidence, 'a')
    assert result['dry_run'] and result['cap'] == 40
    assert (result['current_minimum'], result['proposed_minimum']) == (41, 12)
    assert path.read_bytes() == before
    assert not list(path.parent.glob('snapshot.db-*'))


@pytest.mark.parametrize('linked', [False, True])
def test_reject_deadline_in_snapshot_wal(frozen, linked):
    path, adapter, evidence = frozen
    snapshot = path
    if linked:
        snapshot = path.with_name('review.db')
        snapshot.symlink_to(path.name)

    with closing(sqlite3.connect(path)) as writer:
        due(writer, 'z')
        wal = path.with_name(path.name + '-wal')
        assert wal.stat().st_size > 0
        assert fingerprint(snapshot) == json.loads(evidence.read_text())['snapshot_sha256']
        before = path.read_bytes(), wal.read_bytes()
        with pytest.raises(ValueError, match='standalone offline snapshot'):
            propose(snapshot, adapter, evidence, 'a')
        assert (path.read_bytes(), wal.read_bytes()) == before


@pytest.mark.parametrize('change', [
    {'kind': 'route'}, {'emitter': 'b'}, {'cap': 41}, {'snapshot_sha256': ''},
    {'successful_single_item_requests': {'x': 7}},
    *[{'successful_single_item_requests': {'x': 7, 'y': cost}} for cost in (0, True, 41, None, 1.5)],
])
def test_reject_incomplete_or_mismatched_review(frozen, change):
    path, adapter, evidence = frozen
    evidence.write_text(json.dumps(json.loads(evidence.read_text()) | change))
    with pytest.raises(ValueError):
        propose(path, adapter, evidence, 'a')


def test_reject_drift_and_absent_evidence(frozen):
    path, adapter, evidence = frozen
    adapter.write_text('{"x": 41}')
    with pytest.raises(ValueError, match='adapter'):
        propose(path, adapter, evidence, 'a')
    evidence.unlink()
    with pytest.raises(FileNotFoundError):
        propose(path, adapter, evidence, 'a')


def test_refuse_to_replace_measurement_even_with_matching_snapshot(frozen):
    path, adapter, evidence = frozen
    db = sqlite3.connect(path)
    db.execute("UPDATE adapter_call_cost SET measured=14 WHERE emitter='a' AND kind='evaluate'")
    db.commit()
    db.close()
    evidence.write_text(json.dumps(json.loads(evidence.read_text()) | {'snapshot_sha256': fingerprint(path)}))
    with pytest.raises(ValueError, match='unmeasured'):
        propose(path, adapter, evidence, 'a')
