"""Independent set oracles and corrupt-image controls for bounded page proofs."""
import sqlite3
import struct
import time

from hypothesis import given, strategies as st
import pytest

import source_epoch_pages as pages
import source_epoch_proof as proof
from test_source_epoch_proof import snapshots as snapshots


@st.composite
def exclusions(draw):
    count = draw(st.integers(min_value=1, max_value=300))
    excluded = draw(st.sets(st.integers(min_value=1, max_value=count)))
    return count, excluded


@given(exclusions())
def test_ranges_match_independent_set_oracle(case):
    count, excluded = case
    ranges = pages.application_ranges(count, excluded)
    observed = {p for first, last in ranges for p in range(first, last + 1)}
    assert observed == set(range(1, count + 1)) - excluded
    assert sum(last - first + 1 for first, last in ranges) == len(observed)
    assert all(a[1] + 1 < b[0] for a, b in zip(ranges, ranges[1:]))


def test_huge_range_does_not_allocate_per_page():
    assert pages.application_ranges(0xfffffffe, {1, 3}) == ((2, 2), (4, 0xfffffffe))


@given(st.lists(st.integers(min_value=3, max_value=1000), unique=True, max_size=100))
def test_freelist_valid_layout_and_mutations(leaves):
    raw = bytearray(512)
    struct.pack_into('>II', raw, 0, 0, len(leaves))
    for index, leaf in enumerate(leaves):
        struct.pack_into('>I', raw, 8 + 4 * index, leaf)
    def read(number):
        assert number == 2
        return raw
    assert pages.freelist_pages(read, 512, 1000, 2, len(leaves) + 1) == {2, *leaves}
    # A cycle, out-of-file leaf, alias to the trunk, and inconsistent count
    # must all fail; none depends on application-level SQL interpretation.
    struct.pack_into('>I', raw, 0, 2)
    with pytest.raises(ValueError):
        pages.freelist_pages(read, 512, 1000, 2, len(leaves) + 1)
    struct.pack_into('>II', raw, 0, 0, 1)
    for invalid in (2, 1001):
        struct.pack_into('>I', raw, 8, invalid)
        with pytest.raises(ValueError):
            pages.freelist_pages(read, 512, 1000, 2, 2)
    struct.pack_into('>II', raw, 0, 0, 0)
    with pytest.raises(ValueError):
        pages.freelist_pages(read, 512, 1000, 2, 2)


@pytest.mark.parametrize('field,value', [(18, 2), (20, 1), (52, 1), (64, 1), (72, 1)])
def test_unsupported_header_profiles_refuse(snapshots, field, value):
    before, after = snapshots
    with before.open('r+b') as stream:
        stream.seek(field)
        stream.write(bytes([value]))
    with pytest.raises((ValueError, sqlite3.Error)):
        proof.prove_initial_adoption(before, after)


def test_source_proof_does_not_use_logical_row_serialization(snapshots, monkeypatch):
    monkeypatch.setattr(proof, 'MAX_ROWS', 0)
    monkeypatch.setattr(proof, 'logical_state', lambda *a, **kw: pytest.fail('row scan'))
    result = proof.prove_initial_adoption(*snapshots)
    assert result['schema'] == pages.PROOF_SCHEMA
    pages.validate_history(result['history'], proof.MAX_FILE_BYTES)
    assert result['history']['bytes'] == result['history']['pages'] * result['history']['page_size']


@pytest.mark.parametrize('mutation', ['alias', 'free', 'missing', 'reserved', 'invalid'])
def test_allocated_coverage_refuses_corrupt_predecessor(mutation):
    count = 3
    rows = [(1, 'leaf'), (2, 'leaf'), (3, 'leaf')]
    free = frozenset()
    size = 512
    if mutation == 'alias':
        rows[-1] = rows[0]
    elif mutation == 'free':
        free = {2}
    elif mutation == 'missing':
        rows.pop()
    elif mutation == 'invalid':
        rows[-1] = (4, 'leaf')
    else:
        # Small synthetic page size makes the reserved locking page reachable.
        size = 0x40000000
    class Connection:
        def execute(self, _):
            return iter(rows)
    with pytest.raises(ValueError):
        pages._validate_allocated_coverage(Connection(), dict(count=count, free=free, page_size=size),
                                           time.monotonic() + 30)


def test_old_or_ambiguous_history_contract_refuses():
    for digest in ({'sha256': 'a' * 64, 'rows': 1, 'bytes': 512},
                   {'sha256': 'a' * 64, 'pages': 1, 'bytes': 513, 'page_size': 512},
                   {'sha256': 'a' * 64, 'pages': True, 'bytes': 512, 'page_size': 512}):
        with pytest.raises(ValueError):
            pages.validate_history(digest, proof.MAX_FILE_BYTES)


@pytest.mark.parametrize('sql', [
    'CREATE /*comment*/ VIRTUAL TABLE sample USING unknown()',
    'CREATE VIRTUAL TABLE "USING fts5" USING unknown()',
    'CREATE VIRTUAL TABLE sample USING unknown()',
])
def test_virtual_module_tokens_cannot_hide_in_names_or_comments(sql):
    class Connection:
        def execute(self, query):
            if query == 'PRAGMA table_list':
                return [('main', 'sample', 'virtual', 1, 0, 0)]
            return [(1, 'table', 'sample', 'sample', 0, sql)]
    with pytest.raises(ValueError, match='virtual-table'):
        pages._schema(Connection())


@pytest.mark.parametrize('name', ['sample', '"USING unknown"', '`USING unknown`', '[USING unknown]'])
def test_builtin_virtual_module_after_quoted_identifier_is_supported(name):
    class Connection:
        def execute(self, query):
            if query == 'PRAGMA table_list':
                return [('main', 'sample', 'virtual', 1, 0, 0)]
            return [(1, 'table', 'sample', 'sample', 0,
                     'CREATE VIRTUAL TABLE ' + name + ' USING fts5(body)')]
    assert len(pages._schema(Connection())) == 1
