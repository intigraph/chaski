"""Propose an evaluate floor from a frozen snapshot and reviewed replay evidence."""
import argparse
from contextlib import closing
import hashlib
import json
from pathlib import Path
import sqlite3

CAP = 40


def fingerprint(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError('duplicate evidence field')
    return fields


def propose(snapshot, adapter, evidence, emitter):
    snapshot = snapshot.resolve(strict=True)
    if any(Path(str(snapshot) + suffix).exists() for suffix in ('-wal', '-shm', '-journal')):
        raise ValueError('requires a standalone offline snapshot')
    review = json.loads(evidence.read_text(encoding='utf-8'), object_pairs_hook=unique_fields)
    expected = {'emitter': emitter, 'kind': 'evaluate', 'cap': CAP,
                'snapshot_sha256': fingerprint(snapshot), 'adapter_sha256': fingerprint(adapter)}
    if (not emitter.strip() or not adapter.stat().st_size or not isinstance(review, dict)
            or review.keys() != expected.keys() | {'successful_single_item_requests'}
            or type(review['cap']) is not int or any(review[k] != v for k, v in expected.items())):
        raise ValueError('missing evidence or snapshot, adapter, scope or cap mismatch')

    uri = snapshot.as_uri() + '?mode=ro&immutable=1'
    with closing(sqlite3.connect(uri, uri=True)) as db:
        floors = db.execute("SELECT minimum, measured FROM adapter_call_cost "
                            "WHERE emitter=? AND kind='evaluate'", (emitter,)).fetchall()
        if floors != [(41, None)]:
            raise ValueError('expected only an unmeasured 41-request floor')
        items = {item for item, in db.execute('SELECT item FROM adapter_deadlines WHERE emitter=?', (emitter,))}

    costs = review['successful_single_item_requests']
    if (not items or not isinstance(costs, dict) or costs.keys() != items
            or any(type(cost) is not int or not 1 <= cost <= CAP for cost in costs.values())):
        raise ValueError('need one successful in-budget replay for every retained deadline')
    return {**expected, 'dry_run': True, 'current_minimum': 41, 'proposed_minimum': max(costs.values()),
            'replayed_items': len(items)}


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('--emitter', required=True)
    for name in ('snapshot', 'adapter', 'evidence'):
        parser.add_argument('--' + name, required=True, type=Path)
    try:
        print(json.dumps(propose(**vars(parser.parse_args())), sort_keys=True))
    except (ValueError, OSError, sqlite3.Error) as exc:
        parser.error(str(exc))


if __name__ == '__main__':
    main()
