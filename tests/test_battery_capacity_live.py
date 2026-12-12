"""Acceptance tests for measured battery capacity, run against the live read-only replicas.

These recompute key figures straight from the raw tables (battery_unit5, scada5) with SQL,
independently of aemo_updater.battery_capacity, and check them against outside anchors:
Origin's quoted size for Eraring stage 1, Hornsdale's reserved capacity, VBB's summer
reservation, and units known to be commissioning. Read-only: they open the replicas with
read_only=True and write nothing.
"""
from __future__ import annotations

from pathlib import Path

import duckdb
import pytest

DATA = Path('/Users/davidleitch/aemo_production/data')
AEMO = DATA / 'aemo_readonly.duckdb'
BIDS = DATA / 'bids_readonly.duckdb'

pytestmark = pytest.mark.skipif(not (AEMO.exists() and BIDS.exists()),
                                reason='live replicas only exist on the collector host')


@pytest.fixture(scope='module')
def con():
    c = duckdb.connect(str(AEMO), read_only=True)
    c.execute(f"ATTACH '{BIDS}' AS bids (READ_ONLY)")
    yield c
    c.close()


def one(con, sql, params=None):
    return con.execute(sql, params or []).fetchone()


# ------------------------------------------------------------------ data in place

def test_battery_unit5_has_every_trading_day(con):
    """No missing trading day since the backfill start, and no day where units drop out: each day
    has at least 95% of the most units seen in the previous seven days (the fleet grew from 47 units
    in Nov 2025, so a fixed floor would be wrong)."""
    first, last, n_days = one(con, """
        WITH d AS (SELECT DISTINCT CAST(settlementdate - INTERVAL '4 hours 5 minutes' AS DATE) td
                   FROM bids.battery_unit5)
        SELECT min(td), max(td), count(*) FROM d""")
    assert first == __import__('datetime').date(2025, 11, 1)
    assert n_days == (last - first).days + 1, 'a trading day is missing from battery_unit5'
    dropouts = con.execute("""
        WITH d AS (SELECT CAST(settlementdate - INTERVAL '4 hours 5 minutes' AS DATE) td,
                          count(DISTINCT duid) n
                   FROM bids.battery_unit5 GROUP BY 1),
        w AS (SELECT td, n, max(n) OVER (ORDER BY td ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING) prev
              FROM d)
        SELECT td, n, prev FROM w WHERE prev IS NOT NULL AND n < 0.95 * prev""").fetchall()
    assert dropouts == [], dropouts


def test_tables_and_registered_columns(con):
    assert one(con, 'SELECT count(*) FROM battery_capacity')[0] >= 60
    nulls = one(con, """SELECT count(*) FROM duid_mapping WHERE fuel = 'Battery Storage'
                        AND (capacity_mw_registered IS NULL OR storage_mwh_registered IS NULL)""")[0]
    assert nulls == 0


def test_mapping_carries_usable_values(con):
    """duid_mapping holds the current usable values for every measured / fallback unit."""
    bad = con.execute("""
        SELECT m.duid, m.capacity_mw, b.usable_mw, m.storage_mwh, b.usable_mwh
        FROM duid_mapping m JOIN battery_capacity b USING (duid)
        WHERE b.status IN ('measured', 'registered_fallback')
          AND (abs(m.capacity_mw - b.usable_mw) > 0.01 OR abs(m.storage_mwh - b.usable_mwh) > 0.01)
    """).fetchall()
    assert bad == []


def test_non_battery_rows_untouched(con):
    """Only battery rows carry registered values."""
    assert one(con, """SELECT count(*) FROM duid_mapping WHERE coalesce(fuel, '') <> 'Battery Storage'
                       AND (capacity_mw_registered IS NOT NULL OR storage_mwh_registered IS NOT NULL)""")[0] == 0


# ------------------------------------------------------------------ independent recomputation

def test_es_range_recomputed_independently(con):
    """ERB01's stored-energy range for November 2026, recomputed in SQL, matches the monthly table."""
    hi, lo = one(con, """
        SELECT quantile_cont(coalesce(initial_energy_storage, energy_storage), 0.995),
               quantile_cont(coalesce(initial_energy_storage, energy_storage), 0.005)
        FROM bids.battery_unit5
        WHERE duid = 'ERB01'
          AND CAST(settlementdate - INTERVAL '4 hours 5 minutes' AS DATE)
              BETWEEN DATE '2026-11-01' AND DATE '2026-11-30'""")
    stored = one(con, """SELECT es_range FROM battery_capacity_monthly
                         WHERE duid = 'ERB01' AND month = DATE '2026-11-01'""")[0]
    assert stored == pytest.approx(hi - max(lo, 0), rel=0.005)


def test_discharge_draws_stored_energy_one_for_one(con):
    """Across measured units the metered discharge per MWh of stored-energy drop is close to 1,
    which is why usable MWh needs no efficiency factor."""
    eta = [r[0] for r in con.execute("""SELECT eta_dis FROM battery_capacity
                                         WHERE status = 'measured' AND eta_dis IS NOT NULL""").fetchall()]
    eta.sort()
    assert 0.95 <= eta[len(eta) // 2] <= 1.10


def test_no_measured_unit_discharged_more_than_usable_in_one_run(con):
    """Longest continuous discharge in the unit's basis month and the two months before, from
    scada5, never exceeds usable MWh by more than 5%, except units the builder already flagged
    run_exceeds_es (where usable is the run). Commissioning months are left out, as the builder
    leaves them out. Runs are recomputed here in SQL, independently of the builder."""
    rows = con.execute("""
        WITH s AS (
            SELECT s.duid, s.settlementdate t, s.scadavalue v,
                   (s.scadavalue > 1)::INT a,
                   lag(s.settlementdate) OVER w AS pt, lag(s.scadavalue > 1) OVER w AS pa
            FROM scada5 s
            JOIN battery_capacity_monthly m
              ON m.duid = s.duid
             AND m.month = date_trunc('month', CAST(s.settlementdate - INTERVAL '4 hours 5 minutes' AS DATE))
             AND m.status <> 'commissioning'
            JOIN battery_capacity c ON c.duid = s.duid AND c.status = 'measured'
            WHERE m.month >= c.basis_month - INTERVAL 2 MONTH
            WINDOW w AS (PARTITION BY s.duid ORDER BY s.settlementdate)),
        r AS (SELECT *, sum(CASE WHEN a = 1 AND NOT (coalesce(pa, false) AND t - pt = INTERVAL 5 MINUTE)
                                 THEN 1 ELSE 0 END) OVER (PARTITION BY duid ORDER BY t) run_id
              FROM s),
        runs AS (SELECT duid, run_id, sum(v) / 12 mwh FROM r WHERE a = 1 GROUP BY 1, 2)
        SELECT runs.duid, max(mwh), any_value(b.usable_mwh)
        FROM runs JOIN battery_capacity b USING (duid)
        WHERE coalesce(b.flags, '') NOT LIKE '%run_exceeds_es%'
        GROUP BY 1 HAVING max(mwh) > 1.05 * any_value(b.usable_mwh)""").fetchall()
    assert rows == [], rows


# ------------------------------------------------------------------ outside anchors

def test_eraring_stage1_between_origin_and_registered(con):
    """Origin quotes 460 MW / 1,770 MWh for Eraring stage 1 (ERB01); AEMO registers 1,997 MWh."""
    mw, mwh, st = one(con, "SELECT usable_mw, usable_mwh, status FROM battery_capacity WHERE duid = 'ERB01'")
    assert st == 'measured'
    assert mw == pytest.approx(460, abs=5)
    assert 1770 * 0.98 <= mwh <= 1997


def test_hornsdale_reserved_capacity(con):
    """Hornsdale (HPR1) offers about half its 150 MW to the market."""
    mw = one(con, "SELECT usable_mw FROM battery_capacity WHERE duid = 'HPR1'")[0]
    assert 65 <= mw <= 90


def test_vbb_summer_reservation_is_seasonal(con):
    """VBB offers ~230-250 MW in spring and much less from November, when capacity is reserved."""
    sep = one(con, "SELECT usable_mw FROM battery_capacity_monthly WHERE duid = 'VBB1' AND month = DATE '2026-09-01'")[0]
    dec = one(con, "SELECT usable_mw FROM battery_capacity_monthly WHERE duid = 'VBB1' AND month = DATE '2026-12-01'")[0]
    assert sep >= 200
    assert dec <= 100


@pytest.mark.parametrize('duid', ['WOORB1', 'TB3B1'])
def test_commissioning_units_excluded(con, duid):
    st = one(con, 'SELECT status FROM battery_capacity WHERE duid = ?', [duid])[0]
    assert st == 'commissioning'
    n = one(con, """SELECT count(*) FROM battery_capacity_monthly
                    WHERE duid = ? AND usable_mwh IS NOT NULL""", [duid])[0]
    assert n == 0


def test_fleet_usable_close_to_registered_for_operating_units(con):
    """Measured units in aggregate are within 10% of their registered MWh: the measurement is not
    systematically biased, though individual units differ."""
    u, r = one(con, """SELECT sum(usable_mwh), sum(reg_mwh) FROM battery_capacity WHERE status = 'measured'""")
    assert 0.9 <= u / r <= 1.1
