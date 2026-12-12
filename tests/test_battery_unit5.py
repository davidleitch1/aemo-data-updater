#!/usr/bin/env python3
"""Per-battery dispatch fields (DISPATCH.UNIT_SOLUTION IESS columns) -> battery_unit5.

Covers the parser (one pass for both frames), the store, the daily collector pass and the
backfill's --dispatch-only mode. Fixtures carry the columns used, in the real header order.
"""
import io
import sys
import zipfile
from pathlib import Path

import duckdb
import pandas as pd
import pytest

ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "scripts"))

from aemo_updater.collectors.bids_parser import (  # noqa: E402
    BATTERY_COLUMNS, parse_dispatch_battery, parse_dispatch_totalcleared,
    parse_dispatch_unit_solution,
)
from aemo_updater.collectors.bids_store import ensure_bids_tables, merge_battery  # noqa: E402
from aemo_updater.collectors import unified_collector_duckdb as ucd  # noqa: E402
import backfill_bids as bf  # noqa: E402

FIX = Path(__file__).parent / "fixtures"
NEW = (FIX / "dispatch_battery_new.csv").read_bytes()
OLD = (FIX / "dispatch_battery_old.csv").read_bytes()
DISPATCH_FILE = "PUBLIC_NEXT_DAY_DISPATCH_20261207_0000000552782556.zip"


# ---------------------------------------------------------------- parser

def test_battery_rows_and_columns():
    df = parse_dispatch_battery(NEW)
    assert list(df.columns) == BATTERY_COLUMNS
    assert set(df["duid"]) == {"BATT1"}            # wind has blank ENERGY_STORAGE
    assert len(df) == 2                             # intervention dropped, duplicate collapsed
    first = df[df["settlementdate"] == pd.Timestamp("2026-12-07 04:05")].iloc[0]
    assert (first.totalcleared, first.availability) == (-20.0, 100.0)
    assert (first.initial_energy_storage, first.energy_storage, first.min_availability) == (0.50, 0.45, 5.0)


def test_battery_duplicate_keeps_last():
    df = parse_dispatch_battery(NEW)
    last = df[df["settlementdate"] == pd.Timestamp("2026-12-07 04:10")].iloc[0]
    assert (last.totalcleared, last.energy_storage, last.min_availability) == (12.0, 0.38, 6.0)


def test_battery_dtypes():
    df = parse_dispatch_battery(NEW)
    assert pd.api.types.is_datetime64_any_dtype(df["settlementdate"])
    for c in BATTERY_COLUMNS[2:]:
        assert df[c].dtype == "float64"


def test_old_header_returns_empty_battery_but_dispatch_works():
    dispatch, bat = parse_dispatch_unit_solution(OLD)
    assert bat.empty and list(bat.columns) == BATTERY_COLUMNS
    assert set(dispatch["duid"]) == {"BATT1", "WIND1"}


def test_totalcleared_frame_unchanged():
    df = parse_dispatch_totalcleared(NEW)
    assert list(df.columns) == ["settlementdate", "duid", "totalcleared"]
    assert len(df) == 4                              # BATT1 x2, WIND1 x2; intervention gone
    vals = df.set_index(["settlementdate", "duid"])["totalcleared"]
    assert vals[(pd.Timestamp("2026-12-07 04:05"), "BATT1")] == -20.0
    assert vals[(pd.Timestamp("2026-12-07 04:10"), "BATT1")] == 12.0
    pd.testing.assert_frame_equal(parse_dispatch_unit_solution(NEW)[0], df)


def test_table_read_once(monkeypatch):
    import aemo_updater.collectors.bids_parser as bp
    calls = []
    orig = bp._read_mms_table
    monkeypatch.setattr(bp, "_read_mms_table", lambda c, t: (calls.append(t), orig(c, t))[1])
    bp.parse_dispatch_unit_solution(NEW)
    assert calls == ["UNIT_SOLUTION"]


# ---------------------------------------------------------------- store

def test_table_created_and_merge_idempotent():
    conn = duckdb.connect(":memory:")
    ensure_bids_tables(conn)
    cols = [r[0] for r in conn.execute("DESCRIBE battery_unit5").fetchall()]
    assert cols == BATTERY_COLUMNS
    df = parse_dispatch_battery(NEW)
    assert merge_battery(conn, df) == 2
    assert merge_battery(conn, df) == 2
    assert conn.execute("SELECT COUNT(*) FROM battery_unit5").fetchone()[0] == 2
    assert merge_battery(conn, pd.DataFrame(columns=BATTERY_COLUMNS)) == 0
    conn.close()


# ---------------------------------------------------------------- collector

def _collector(tmp_path):
    c = ucd.DuckDBCollector(config={"data_path": str(tmp_path)})
    c.get_latest_files = lambda url, pattern: (
        [DISPATCH_FILE] if pattern == "PUBLIC_NEXT_DAY_DISPATCH_" else [])
    c._download_zip_csv_bytes = lambda url, fn: NEW
    c._copy_bids_to_readonly = lambda: None
    return c


def test_collect_bid_dispatch_returns_both_frames(tmp_path):
    d, b = _collector(tmp_path).collect_bid_dispatch()
    assert len(d) == 4 and len(b) == 2


def test_one_pass_writes_both_tables(tmp_path):
    c = _collector(tmp_path)
    assert c.collect_and_store_bids() is True
    conn = duckdb.connect(str(c.bids_db_path), read_only=True)
    assert conn.execute("SELECT COUNT(*) FROM bid_dispatch").fetchone()[0] == 4
    assert conn.execute("SELECT COUNT(*) FROM battery_unit5").fetchone()[0] == 2
    conn.close()
    assert c.collect_and_store_bids() is False      # file remembered


# ---------------------------------------------------------------- backfill

def _zip(csv: bytes, name: str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr(name, csv)
    return buf.getvalue()


def test_ingest_dispatch_csv_writes_both():
    conn = duckdb.connect(":memory:")
    ensure_bids_tables(conn)
    assert bf.ingest_dispatch_csv(conn, NEW) == {"bid_dispatch": 4, "battery_unit5": 2}
    conn.close()


def _patch_http(monkeypatch, current_names, downloads):
    def fake_list(url, prefix=bf.BIDS_PREFIX):
        assert prefix == bf.DISPATCH_PREFIX, f"bid files listed: {url}"
        return current_names if "CURRENT" in url else []

    def fake_download(url, name, retries=3):
        assert "Bidmove" not in url, f"bid file fetched: {url}{name}"
        downloads.append(name)
        return _zip(NEW, name.replace(".zip", ".CSV"))

    monkeypatch.setattr(bf, "list_files", fake_list)
    monkeypatch.setattr(bf, "download", fake_download)


def test_dispatch_only_skip_check_uses_battery_table(tmp_path, monkeypatch):
    db = str(tmp_path / "bids.duckdb")
    day1 = "PUBLIC_NEXT_DAY_DISPATCH_20261207_1.zip"
    day2 = "PUBLIC_NEXT_DAY_DISPATCH_20261208_2.zip"
    # bid_dispatch already holds both days; battery_unit5 holds none of them
    conn = duckdb.connect(db)
    ensure_bids_tables(conn)
    conn.execute("INSERT INTO bid_dispatch VALUES ('2026-12-07 04:05:00', 'X', 1)")
    conn.execute("INSERT INTO bid_dispatch VALUES ('2026-12-08 04:05:00', 'X', 1)")
    conn.close()

    downloads = []
    _patch_http(monkeypatch, [day1, day2], downloads)
    bf.backfill(db, None, True, dispatch_only=True)
    assert downloads == [day1, day2]                 # not skipped despite bid_dispatch rows

    conn = duckdb.connect(db, read_only=True)
    assert conn.execute("SELECT COUNT(*) FROM battery_unit5").fetchone()[0] == 2
    conn.close()

    downloads.clear()                                # re-run: 2026-12-07 now in battery_unit5
    bf.backfill(db, None, True, dispatch_only=True)
    assert downloads == [day2]                       # day1 skipped before download
