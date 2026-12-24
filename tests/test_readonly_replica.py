"""
Tests for the DuckDB read-only replica mechanism, on temporary files only.

Verifies that:
1. The replica the collector makes is readable
2. The copy leaves no .tmp files
3. A failed copy cleans up partial files and leaves the old replica in place
4. A write lock on the primary does not block reads on the replica

Every path here is under pytest's tmp_path. An earlier version used the production paths,
and run without the .env (so the collector fell back to the empty data/aemo.duckdb) it cloned
that empty file over the live dashboard replica on 12 Dec 2026. test_production_replica_untouched
guards against that coming back.
"""

import sys
from pathlib import Path
from unittest import mock

import duckdb
import pytest

sys.path.insert(0, str(Path(__file__).parent.parent / 'src'))

PRODUCTION_DATA = Path('/Users/davidleitch/aemo_production/data')


@pytest.fixture
def collector(tmp_path, monkeypatch):
    """A DuckDBCollector whose every database path is under tmp_path."""
    for var in ('AEMO_DUCKDB_PATH', 'AEMO_BIDS_DUCKDB_PATH', 'AEMO_CONSTRAINTS_DUCKDB_PATH',
                'AEMO_DATA_PATH'):
        monkeypatch.delenv(var, raising=False)
    primary = tmp_path / 'aemo_test.duckdb'
    con = duckdb.connect(str(primary))
    con.execute('CREATE TABLE generation_5min AS SELECT range AS n FROM range(100)')
    con.close()

    from aemo_updater.collectors.unified_collector_duckdb import DuckDBCollector
    c = DuckDBCollector(config={
        'data_path': str(tmp_path),
        'duckdb_path': str(primary),
        'bids_duckdb_path': str(tmp_path / 'bids.duckdb'),
        'constraints_duckdb_path': str(tmp_path / 'constraints.duckdb'),
        'bid_file_state_path': str(tmp_path / 'bid_file_state.json'),
    })
    for p in (c.db_path, c.bids_db_path, c.constraints_db_path, c.bid_file_state_path):
        assert tmp_path in Path(p).parents, f'collector path escaped tmp_path: {p}'
    return c


def _replica(c):
    return c.db_path.parent / 'aemo_readonly.duckdb'


def test_replica_is_readable(collector):
    collector._copy_to_readonly()
    conn = duckdb.connect(str(_replica(collector)), read_only=True)
    try:
        assert conn.execute('SELECT COUNT(*) FROM generation_5min').fetchone()[0] == 100
    finally:
        conn.close()


def test_atomic_copy(collector):
    collector._copy_to_readonly()
    assert not (collector.db_path.parent / 'aemo_readonly.duckdb.tmp').exists()
    conn = duckdb.connect(str(_replica(collector)), read_only=True)
    try:
        assert 'generation_5min' in [t[0] for t in conn.execute('SHOW TABLES').fetchall()]
    finally:
        conn.close()


def test_cleanup_on_failure(collector):
    collector._copy_to_readonly()                      # a good replica first
    before = _replica(collector).read_bytes()
    with mock.patch('aemo_updater.collectors.unified_collector_duckdb.refresh_replica',
                    side_effect=OSError('Simulated disk error')):
        collector._copy_to_readonly()
    assert not (collector.db_path.parent / 'aemo_readonly.duckdb.tmp').exists()
    assert _replica(collector).read_bytes() == before  # old replica left in place


def test_no_lock_contention(collector):
    """A write lock on the primary does not block reads on the replica."""
    collector._copy_to_readonly()
    write_conn = duckdb.connect(str(collector.db_path))
    try:
        read_conn = duckdb.connect(str(_replica(collector)), read_only=True)
        try:
            assert read_conn.execute('SELECT COUNT(*) FROM generation_5min').fetchone()[0] == 100
        finally:
            read_conn.close()
    finally:
        write_conn.close()


def test_production_replica_untouched(collector):
    """Running the replica tests leaves the production replica exactly as it was."""
    prod = PRODUCTION_DATA / 'aemo_readonly.duckdb'
    if not prod.exists():
        return                                         # not on the collector host
    before = (prod.stat().st_ino, prod.stat().st_mtime_ns)
    collector._copy_to_readonly()
    after = (prod.stat().st_ino, prod.stat().st_mtime_ns)
    # The live collector may legitimately replace it between the two reads; allow that only if
    # the new file is not tiny (an empty DuckDB is ~12 KB).
    assert before == after or prod.stat().st_size > 1_000_000
