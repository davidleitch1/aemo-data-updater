"""Tests for aemo_updater.battery_capacity and scripts/build_battery_capacity.py (synthetic data)."""
import importlib.util
import sys
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
import pytest

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / 'src'))
from aemo_updater import battery_capacity as bc  # noqa: E402

SPEC = importlib.util.spec_from_file_location('build_battery_capacity',
                                              REPO / 'scripts' / 'build_battery_capacity.py')
script = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(script)

START = pd.Timestamp('2025-01-01')


# ------------------------------------------------------------------ synthetic data

def gen_unit(duid, days, p_mw=50.0, e_mwh=100.0, eta=1.0, start=START, cycling=None,
             avail=None, dis_n=24, es_noise=0.0):
    """One unit, 5-min data from the trading day `start` for `days` days.

    cycling(day_index) -> bool decides whether the unit discharges that day (default: always).
    Discharge for dis_n intervals at p_mw (stored energy falls by metered/eta), then recharge
    over the next dis_n intervals back to full, then idle.
    avail(day_index) -> offered MW (default p_mw).
    Returns (bu, scada).
    """
    cycling = cycling or (lambda d: True)
    avail = avail or (lambda d: p_mw)
    bu_rows, sc_rows = [], []
    for d in range(days):
        day0 = start + pd.Timedelta(days=d, hours=4)     # trading day starts 04:00
        idx = np.arange(288)
        sd = day0 + (idx + 1) * pd.Timedelta(minutes=5)
        tc = np.zeros(288)
        delta = np.zeros(288)
        if cycling(d):
            tc[:dis_n] = p_mw
            delta[:dis_n] = -p_mw / 12.0 / eta
            tc[dis_n:2 * dis_n] = -p_mw
            delta[dis_n:2 * dis_n] = (p_mw * dis_n / 12.0 / eta) / dis_n
        es_start = e_mwh + np.concatenate([[0.0], np.cumsum(delta)[:-1]])
        es_end = es_start + delta
        bu_rows.append(pd.DataFrame({
            'settlementdate': sd, 'duid': duid, 'totalcleared': tc, 'availability': avail(d),
            'initial_energy_storage': es_start + es_noise, 'energy_storage': es_end}))
        sc_rows.append(pd.DataFrame({'settlementdate': sd, 'duid': duid, 'scadavalue': tc}))
    return pd.concat(bu_rows, ignore_index=True), pd.concat(sc_rows, ignore_index=True)


def reg_df(**kw):
    return pd.DataFrame([{'duid': k, 'reg_mw': v[0], 'reg_mwh': v[1]} for k, v in kw.items()])


# ------------------------------------------------------------------ operating_from

def test_operating_from_mid_month_start():
    reg = reg_df(U1=(50, 100))
    bu, sc = gen_unit('U1', 60, cycling=lambda d: d >= 20)
    daily = bc.daily_stats(bu, reg)
    opf = bc.operating_from(daily)['U1']
    # first window d..d+13 holding 10 operating days starts a few days before cycling begins
    assert START + pd.Timedelta(days=16) <= opf <= START + pd.Timedelta(days=20)
    m = bc.monthly_stats(bu, sc, reg)
    jan = m[m['month'] == pd.Timestamp('2025-01-01')].iloc[0]
    assert jan['operating_days'] == 11
    assert jan['status'] == 'operating'


def test_operating_from_ignores_sparse_early_days():
    reg = reg_df(U1=(50, 100))
    bu, _ = gen_unit('U1', 70, cycling=lambda d: d % 4 == 0 if d < 40 else True)
    opf = bc.operating_from(bc.daily_stats(bu, reg))['U1']
    assert START + pd.Timedelta(days=31) <= opf < START + pd.Timedelta(days=40)


def test_operating_from_never():
    reg = reg_df(U1=(50, 100))
    bu, sc = gen_unit('U1', 60, cycling=lambda d: False)
    assert pd.isna(bc.operating_from(bc.daily_stats(bu, reg))['U1'])
    m = bc.monthly_stats(bu, sc, reg)
    assert set(m['status']) == {'commissioning'}
    assert m['usable_mwh'].isna().all() and m['usable_mw'].isna().all()
    cur = bc.current_values(m, reg).iloc[0]
    assert cur['status'] == 'commissioning'
    assert cur['usable_mw'] == 50 and cur['usable_mwh'] == 100


def test_operating_threshold_without_registered_mwh():
    assert bc.operating_threshold(50, np.nan) == pytest.approx(10.0)
    assert bc.operating_threshold(50, 0) == pytest.approx(10.0)
    assert bc.operating_threshold(50, 200) == pytest.approx(20.0)


def test_trading_day_boundary():
    df = pd.DataFrame({'settlementdate': pd.to_datetime(['2025-01-01 04:00', '2025-01-01 04:05',
                                                         '2025-01-02 04:00'])})
    out = bc.add_trading_day(df)
    assert list(out['trading_day']) == [pd.Timestamp('2024-12-31'), pd.Timestamp('2025-01-01'),
                                        pd.Timestamp('2025-01-01')]


# ------------------------------------------------------------------ monthly stats

def test_monthly_percentiles_and_range():
    reg = reg_df(U1=(50, 100))
    bu, sc = gen_unit('U1', 40)
    m = bc.monthly_stats(bu, sc, reg)
    jan = m[m['month'] == pd.Timestamp('2025-01-01')].iloc[0]
    assert jan['data_days'] == 31
    assert jan['es_hi'] == pytest.approx(100.0)
    es = bu['initial_energy_storage'][bc.add_trading_day(bu)['month'] == pd.Timestamp('2025-01-01')]
    assert jan['es_lo'] == pytest.approx(np.quantile(es, 0.005))
    assert jan['es_range'] == pytest.approx(jan['es_hi'] - jan['es_lo'])
    assert jan['mw_offer'] == pytest.approx(50.0)


def test_es_lo_floored_at_zero_and_initial_fallback():
    reg = reg_df(U1=(50, 100))
    bu, sc = gen_unit('U1', 20, es_noise=-120.0)   # stored energy goes negative
    m = bc.monthly_stats(bu, sc, reg)
    assert (m['es_lo'] == 0).all()
    assert m['es_range'].iloc[0] == pytest.approx(max(m['es_hi'].iloc[0], 0))
    # initial null -> falls back to energy_storage
    bu2, sc2 = gen_unit('U1', 20)
    bu2['initial_energy_storage'] = np.nan
    m2 = bc.monthly_stats(bu2, sc2, reg)
    assert m2['es_hi'].iloc[0] == pytest.approx(100.0, abs=1.0)


def _monthly_frame(months, operating_days, es_range, opf='2025-01-01', reg_mw=100.0, reg_mwh=200.0,
                   mw_offer=None, eta=None, max_run=None):
    n = len(months)
    return pd.DataFrame({
        'duid': 'U1', 'month': pd.to_datetime(months), 'data_days': 30,
        'operating_days': operating_days, 'es_hi': es_range, 'es_lo': 0.0, 'es_range': es_range,
        'mw_offer': mw_offer if mw_offer is not None else [90.0] * n,
        'eta_dis': eta if eta is not None else [1.0] * n,
        'max_run_mwh': max_run if max_run is not None else [0.0] * n,
        'reg_mw': reg_mw, 'reg_mwh': reg_mwh,
        'operating_from': pd.Timestamp(opf) if opf else pd.NaT})


def test_rolling_three_month_max_low_use_and_commissioning():
    months = ['2024-11-01', '2024-12-01', '2025-01-01', '2025-02-01', '2025-03-01', '2025-04-01',
              '2025-05-01', '2025-06-01']
    f = _monthly_frame(months, [0, 3, 20, 20, 5, 20, 20, 20],
                       [10, 10, 100, 150, 140, 90, 80, 70])
    f['operating_from'] = pd.Timestamp('2025-01-01')
    out = bc.classify_and_roll(f).set_index('month')
    st = list(out['status'])
    assert st == ['commissioning', 'commissioning', 'operating', 'operating', 'low_use',
                  'operating', 'operating', 'operating']
    mwh = list(out['usable_mwh'])
    assert np.isnan(mwh[0]) and np.isnan(mwh[1])
    assert mwh[2:] == [100, 150, 150, 150, 90, 90]
    # April: window Feb..Apr, Mar is low_use and excluded -> max(150, 90)=150; May: Mar excluded
    # -> max(90,80)=90; June: max(90,80,70)=90


def test_low_use_before_any_operating_is_null():
    f = _monthly_frame(['2025-01-01', '2025-02-01'], [5, 20], [100, 120])
    out = bc.classify_and_roll(f)
    assert out['status'].tolist() == ['low_use', 'operating']
    assert np.isnan(out['usable_mwh'].iloc[0]) and np.isnan(out['usable_mw'].iloc[0])
    assert out['usable_mwh'].iloc[1] == 120


def test_no_mwh_clamp_above_registered_flag_only():
    f = _monthly_frame(['2025-01-01', '2025-02-01'], [20, 20], [260.0, 230.0], reg_mwh=200.0,
                       mw_offer=[500.0, 90.0])
    out = bc.classify_and_roll(f)
    assert out['usable_mwh'].tolist() == [260.0, 260.0]    # measured value kept
    assert 'es_above_registered' in out['flags'].iloc[0]
    assert out['usable_mw'].iloc[0] == pytest.approx(105.0)   # MW clamp (1.05 x reg) is unchanged
    cur = bc.current_values(out, reg_df(U1=(100, 200))).iloc[0]
    assert 'es_above_registered' in cur['flags']
    assert cur['usable_mwh'] == 260.0


def test_run_is_floor_on_usable_mwh_with_flag():
    f = _monthly_frame(['2025-01-01', '2025-02-01', '2025-03-01'], [20, 20, 20], [100.0, 100.0, 100.0],
                       max_run=[104.0, 150.0, 10.0])
    out = bc.classify_and_roll(f).set_index('month')
    jan, feb, mar = out.iloc[0], out.iloc[1], out.iloc[2]
    assert jan['usable_mwh'] == 104.0 and 'run_exceeds_es' not in jan['flags']   # 104 <= 1.05 x 100
    assert feb['usable_mwh'] == 150.0 and 'run_exceeds_es' in feb['flags']
    assert feb['max_run_roll'] == 150.0 and feb['es_range_roll'] == 100.0
    assert mar['usable_mwh'] == 150.0 and 'run_exceeds_es' in mar['flags']       # rolling 3-month max
    cur = bc.current_values(out.reset_index(), reg_df(U1=(100, 200))).iloc[0]
    assert cur['usable_mwh'] == 150.0 and 'run_exceeds_es' in cur['flags']
    assert cur['max_run_roll'] == 150.0 and cur['es_range_roll'] == 100.0


def test_run_floor_not_applied_to_non_operating_months():
    f = _monthly_frame(['2025-01-01', '2025-02-01'], [20, 5], [100.0, 100.0], max_run=[100.0, 400.0])
    out = bc.classify_and_roll(f)
    assert out['status'].tolist() == ['operating', 'low_use']
    assert out['usable_mwh'].tolist() == [100.0, 100.0]


def test_monthly_max_run_mwh_from_scada_assigned_to_start_month():
    reg = reg_df(U1=(50, 100))
    bu, sc = gen_unit('U1', 40)
    m = bc.monthly_stats(bu, sc, reg).set_index('month')
    assert m['max_run_mwh'].iloc[0] == pytest.approx(100.0)     # 24 x 50 MW / 12
    # a run starting 31 Jan 03:55 trading-day-wise belongs to January even if it ends in February
    t = pd.date_range('2025-02-01 03:00', periods=48, freq='5min')   # trading day 31 Jan
    extra = pd.DataFrame({'settlementdate': t, 'duid': 'U1', 'scadavalue': 60.0})
    sc2 = pd.concat([sc[~sc['settlementdate'].isin(t)], extra], ignore_index=True)
    m2 = bc.monthly_stats(bu, sc2, reg).set_index('month')
    assert m2['max_run_mwh'].iloc[0] == pytest.approx(48 * 60 / 12)


def test_fallback_uses_larger_run_than_registered():
    f = _monthly_frame(['2025-01-01'], [20], [100.0], reg_mwh=200.0, eta=[2.0], max_run=[250.0])
    cur = bc.current_values(bc.classify_and_roll(f), reg_df(U1=(100, 200))).iloc[0]
    assert cur['status'] == 'registered_fallback' and 'es_unreliable' in cur['flags']
    assert cur['usable_mwh'] == 250.0
    f2 = _monthly_frame(['2025-01-01'], [20], [100.0], reg_mwh=200.0, eta=[2.0], max_run=[150.0])
    cur2 = bc.current_values(bc.classify_and_roll(f2), reg_df(U1=(100, 200))).iloc[0]
    assert cur2['usable_mwh'] == 200.0


def test_seasonal_mw_vbb_like():
    reg = reg_df(V=(300, 450))
    bu1, sc1 = gen_unit('V', 30, p_mw=230, e_mwh=450, start=pd.Timestamp('2025-09-01'),
                        avail=lambda d: 230.0)
    bu2, sc2 = gen_unit('V', 30, p_mw=45, e_mwh=450, start=pd.Timestamp('2025-10-01'),
                        avail=lambda d: 45.0, dis_n=24)
    # fix the stored energy so it stays within the 450 range for both parts
    bu, sc = pd.concat([bu1, bu2], ignore_index=True), pd.concat([sc1, sc2], ignore_index=True)
    # Sep 2025 has 30 days, Oct data begins 1 Oct trading day
    m = bc.monthly_stats(bu, sc, reg)
    m = m[m['status'] != 'commissioning'].sort_values('month')
    assert m['usable_mw'].iloc[0] == pytest.approx(230.0)
    assert m['usable_mw'].iloc[1] == pytest.approx(45.0)
    cur = bc.current_values(bc.monthly_stats(bu, sc, reg), reg).iloc[0]
    assert cur['usable_mw'] == pytest.approx(45.0)
    assert cur['status'] == 'measured'


# ------------------------------------------------------------------ eta and current value

def test_eta_one_when_energy_falls_by_metered():
    reg = reg_df(U1=(50, 100))
    bu, sc = gen_unit('U1', 40)
    m = bc.monthly_stats(bu, sc, reg)
    assert m['eta_dis'].iloc[0] == pytest.approx(1.0, abs=1e-6)
    cur = bc.current_values(m, reg).iloc[0]
    assert cur['status'] == 'measured'
    assert cur['usable_mwh'] == pytest.approx(100.0, rel=0.06)


def test_eta_null_with_too_few_intervals():
    reg = reg_df(U1=(50, 100))
    bu, sc = gen_unit('U1', 5)
    m = bc.monthly_stats(bu, sc, reg)
    assert m['eta_dis'].isna().all()


def test_eta_two_gives_registered_fallback():
    reg = reg_df(U1=(50, 100))
    bu, sc = gen_unit('U1', 40, eta=0.5)   # drop is twice the metered MWh -> ratio 0.5
    m = bc.monthly_stats(bu, sc, reg)
    assert m['eta_dis'].iloc[0] == pytest.approx(0.5, abs=1e-6)
    bu2, sc2 = gen_unit('U1', 31, eta=2.0)  # drop is half the metered MWh -> ratio 2.0
    m2 = bc.monthly_stats(bu2, sc2, reg)
    assert m2['eta_dis'].iloc[0] == pytest.approx(2.0, abs=1e-6)
    cur = bc.current_values(m2, reg).iloc[0]
    assert cur['status'] == 'registered_fallback'
    assert 'es_unreliable' in cur['flags']
    assert cur['usable_mwh'] == 100.0
    assert cur['usable_mw'] == pytest.approx(50.0)


def test_flags_below_thresholds():
    f = _monthly_frame(['2025-01-01'], [20], [60.0], reg_mw=100.0, reg_mwh=200.0, mw_offer=[50.0])
    out = bc.classify_and_roll(f)
    cur = bc.current_values(out, reg_df(U1=(100, 200))).iloc[0]
    assert cur['flags'] == 'mwh_below_70pct,mw_below_90pct'
    assert cur['basis_month'] == pd.Timestamp('2025-01-01')


# ------------------------------------------------------------------ writers

def make_aemo_db(path, with_registered=False):
    con = duckdb.connect(str(path))
    con.execute("""CREATE TABLE duid_mapping (region VARCHAR, "site name" VARCHAR, owner VARCHAR,
                   duid VARCHAR, capacity_mw DOUBLE, storage_mwh DOUBLE, fuel VARCHAR)""")
    con.execute("""INSERT INTO duid_mapping VALUES
        ('NSW1','A','o','B1',50,100,'Battery Storage'),
        ('NSW1','B','o','B2',100,200,'Battery Storage'),
        ('NSW1','C','o','G1',500,NULL,'Coal')""")
    if with_registered:
        con.execute('ALTER TABLE duid_mapping ADD COLUMN capacity_mw_registered DOUBLE')
        con.execute('ALTER TABLE duid_mapping ADD COLUMN storage_mwh_registered DOUBLE')
    return con


def current_frame(rows):
    base = dict(es_range_roll=100.0, max_run_roll=100.0, eta_dis=1.0, operating_from=pd.Timestamp('2025-01-01'), flags='',
                basis_month=pd.Timestamp('2025-02-01'), built_at=pd.Timestamp('2025-03-01 02:00'))
    return pd.DataFrame([{**base, **r} for r in rows])[bc.CURRENT_COLS]


def test_write_capacity_tables_replaced(tmp_path):
    con = duckdb.connect(str(tmp_path / 'a.duckdb'))
    reg = reg_df(U1=(50, 100))
    bu, sc = gen_unit('U1', 40)
    m = bc.monthly_stats(bu, sc, reg)
    cur = bc.current_values(m, reg)
    bc.write_capacity_tables(con, m, cur)
    bc.write_capacity_tables(con, m, cur)   # replaced, not appended
    assert con.execute('SELECT count(*) FROM battery_capacity').fetchone()[0] == 1
    assert con.execute('SELECT count(*) FROM battery_capacity_monthly').fetchone()[0] == len(m)
    types = dict(con.execute('DESCRIBE battery_capacity_monthly').fetchall() and
                 [(r[0], r[1]) for r in con.execute('DESCRIBE battery_capacity_monthly').fetchall()])
    assert types['month'] == 'DATE'
    for col in ('max_run_mwh', 'es_range_roll', 'max_run_roll'):
        assert types[col] == 'DOUBLE'
    ccols = {r[0] for r in con.execute('DESCRIBE battery_capacity').fetchall()}
    assert {'es_range_roll', 'max_run_roll'} <= ccols
    assert con.execute('SELECT max_run_roll FROM battery_capacity').fetchone()[0] == pytest.approx(100.0)


def test_update_mapping_adds_registered_once_and_updates_batteries(tmp_path):
    con = make_aemo_db(tmp_path / 'a.duckdb')
    cur = current_frame([
        dict(duid='B1', usable_mw=40.0, usable_mwh=80.0, reg_mw=50.0, reg_mwh=100.0, status='measured'),
        dict(duid='B2', usable_mw=100.0, usable_mwh=200.0, reg_mw=100.0, reg_mwh=200.0,
             status='commissioning')])
    snap, n = bc.update_duid_mapping(con, cur, tmp_path, today=pd.Timestamp('2025-03-01'))
    assert snap == tmp_path / 'duid_mapping_history' / 'battery_capacity_snapshot_20250301.csv'
    assert snap.exists()
    snap_df = pd.read_csv(snap)
    assert set(snap_df['duid']) == {'B1', 'B2'}          # battery rows only
    assert snap_df.set_index('duid').loc['B1', 'capacity_mw'] == 50   # pre-update values
    rows = con.execute('SELECT duid, capacity_mw, storage_mwh, capacity_mw_registered, '
                       'storage_mwh_registered FROM duid_mapping ORDER BY duid').fetchall()
    assert rows == [('B1', 40.0, 80.0, 50.0, 100.0), ('B2', 100.0, 200.0, 100.0, 200.0),
                    ('G1', 500.0, None, None, None)]
    # second run: capacity_mw now holds usable values, registered must not be overwritten
    cur2 = current_frame([
        dict(duid='B1', usable_mw=45.0, usable_mwh=85.0, reg_mw=50.0, reg_mwh=100.0, status='measured'),
        dict(duid='B2', usable_mw=100.0, usable_mwh=200.0, reg_mw=100.0, reg_mwh=200.0,
             status='commissioning')])
    bc.update_duid_mapping(con, cur2, tmp_path, today=pd.Timestamp('2025-03-02'))
    rows = con.execute('SELECT duid, capacity_mw, storage_mwh, capacity_mw_registered, '
                       'storage_mwh_registered FROM duid_mapping ORDER BY duid').fetchall()
    assert rows[0] == ('B1', 45.0, 85.0, 50.0, 100.0)
    assert rows[2] == ('G1', 500.0, None, None, None)


def test_update_mapping_columns_exist_but_null_not_refilled_from_updated_capacity(tmp_path):
    con = make_aemo_db(tmp_path / 'a.duckdb', with_registered=True)
    con.execute("UPDATE duid_mapping SET capacity_mw_registered=60, storage_mwh_registered=120 "
                "WHERE duid='B1'")
    cur = current_frame([dict(duid='B1', usable_mw=40.0, usable_mwh=80.0, reg_mw=60.0, reg_mwh=120.0,
                              status='measured'),
                         dict(duid='B2', usable_mw=90.0, usable_mwh=150.0, reg_mw=100.0,
                              reg_mwh=200.0, status='measured')])
    bc.update_duid_mapping(con, cur, tmp_path, today=pd.Timestamp('2025-03-01'))
    r = dict((x[0], x[1:]) for x in con.execute(
        'SELECT duid, capacity_mw_registered, storage_mwh_registered, capacity_mw FROM duid_mapping').fetchall())
    assert r['B1'] == (60.0, 120.0, 40.0)       # untouched, not refilled from capacity_mw
    assert r['B2'][:2] == (100.0, 200.0)        # new battery row: taken from the run's registered values


def test_reg_from_mapping_prefers_registered_columns():
    m = pd.DataFrame({'duid': ['A', 'B'], 'capacity_mw': [10.0, 20.0], 'storage_mwh': [20.0, 40.0],
                      'capacity_mw_registered': [50.0, np.nan], 'storage_mwh_registered': [100.0, np.nan]})
    r = bc.reg_from_mapping(m).set_index('duid')
    assert r.loc['A', 'reg_mw'] == 50 and r.loc['B', 'reg_mw'] == 20 and r.loc['B', 'reg_mwh'] == 40
    m2 = m[['duid', 'capacity_mw', 'storage_mwh']]
    assert bc.reg_from_mapping(m2).set_index('duid').loc['A', 'reg_mw'] == 10


# ------------------------------------------------------------------ validation gate

def _gate_names(res):
    return {n: s for n, s, _ in res}


def test_discharge_runs_and_gap_breaks_run():
    t = pd.date_range('2025-01-01 05:00', periods=10, freq='5min')
    sc = pd.DataFrame({'settlementdate': t, 'duid': 'U', 'scadavalue': [12.0] * 4 + [0.5] + [24.0] * 5})
    runs = bc.discharge_runs(sc)
    assert runs['n'].tolist() == [4, 5]
    assert runs['energy_mwh'].tolist() == pytest.approx([4.0, 10.0])
    sc2 = sc.drop(index=[2])      # missing interval splits the first run
    assert bc.discharge_runs(sc2)['n'].tolist() == [2, 1, 5]


def test_validate_green_and_red_cases():
    cur = current_frame([
        dict(duid='B1', usable_mw=50.0, usable_mwh=100.0, reg_mw=50.0, reg_mwh=100.0, status='measured'),
        dict(duid='B2', usable_mw=90.0, usable_mwh=190.0, reg_mw=100.0, reg_mwh=200.0, status='measured')])
    res = bc.validate(cur, ['B1', 'B2'])
    assert bc.gate_passed(res), res
    # run_exceeds_es on 1 of 2 measured units (50%) -> red, unit named
    flagged = cur.copy()
    flagged.loc[0, 'flags'] = 'run_exceeds_es'
    res = bc.validate(flagged, ['B1', 'B2'])
    assert _gate_names(res)['3 run_exceeds_es fraction'] == 'red'
    assert 'B1' in dict((n, d) for n, _, d in res)['3 run_exceeds_es fraction']
    assert not bc.gate_passed(res)
    # 1 of 10 measured (10%) -> green
    many = current_frame([dict(duid=f'M{i}', usable_mw=50.0, usable_mwh=100.0, reg_mw=50.0,
                               reg_mwh=100.0, status='measured') for i in range(10)])
    many.loc[0, 'flags'] = 'run_exceeds_es'
    ok = bc.validate(many, list(many['duid']))
    assert _gate_names(ok)['3 run_exceeds_es fraction'] == 'green'
    assert 'M0' in dict((n, d) for n, _, d in ok)['3 run_exceeds_es fraction']
    # missing coverage
    assert _gate_names(bc.validate(cur, ['B1', 'B2', 'B3']))['1 coverage'] == 'red'
    # negative
    neg = cur.copy()
    neg.loc[0, 'usable_mwh'] = -1.0
    assert _gate_names(bc.validate(neg, ['B1', 'B2']))['2 no negative/NaN'] == 'red'
    # fleet median
    low = cur.copy()
    low['usable_mwh'] = [50.0, 100.0]
    assert _gate_names(bc.validate(low, ['B1', 'B2']))['4 fleet median usable/reg MWh'] == 'red'
    # fallback fraction
    fb = cur.copy()
    fb['status'] = 'registered_fallback'
    assert _gate_names(bc.validate(fb, ['B1', 'B2']))['5 fallback fraction'] == 'red'


# ------------------------------------------------------------------ end to end

def build_dbs(tmp_path, bad_run=False):
    reg = reg_df(B1=(50, 100), B2=(50, 100))
    bu1, sc1 = gen_unit('B1', 60)
    bu2, sc2 = gen_unit('B2', 60)
    bu, sc = pd.concat([bu1, bu2], ignore_index=True), pd.concat([sc1, sc2], ignore_index=True)
    if bad_run:
        # B2 discharges for 6 hours straight on one day while stored energy telemetry stays in range
        mask = (sc['duid'] == 'B2') & (sc['settlementdate'] >= '2025-02-10 06:00') & \
               (sc['settlementdate'] < '2025-02-10 12:00')
        sc.loc[mask, 'scadavalue'] = 50.0
    bids = tmp_path / 'bids.duckdb'
    c = duckdb.connect(str(bids))
    c.register('bu', bu)
    c.execute('CREATE TABLE battery_unit5 AS SELECT *, 0.0 AS min_availability FROM bu')
    c.close()
    read = tmp_path / 'aemo_read.duckdb'
    c = make_aemo_db(read)
    c.execute("UPDATE duid_mapping SET capacity_mw = 50, storage_mwh = 100 WHERE duid = 'B2'")
    c.register('sc', sc)
    c.execute('CREATE TABLE scada5 AS SELECT * FROM sc')
    c.close()
    write = tmp_path / 'aemo_write.duckdb'
    import shutil
    shutil.copy(read, write)
    return read, write, bids


def run_script(tmp_path, read, write, bids, *extra):
    return script.main(['--aemo-db', str(write), '--aemo-read-db', str(read), '--bids-db', str(bids),
                        '--data-dir', str(tmp_path), '--no-email', *extra])


def test_end_to_end_green_updates_mapping(tmp_path, capsys):
    read, write, bids = build_dbs(tmp_path)
    assert run_script(tmp_path, read, write, bids) == 0
    out = capsys.readouterr().out
    assert '\U0001F7E2 1 coverage' in out
    c = duckdb.connect(str(write))
    cap = c.execute('SELECT duid, status, usable_mw, usable_mwh FROM battery_capacity ORDER BY duid').fetchall()
    assert [r[:2] for r in cap] == [('B1', 'measured'), ('B2', 'measured')]
    assert cap[0][2] == pytest.approx(50.0)
    assert c.execute('SELECT count(*) FROM battery_capacity_monthly').fetchone()[0] >= 4
    assert c.execute("SELECT capacity_mw_registered FROM duid_mapping WHERE duid='B1'").fetchone()[0] == 50
    assert c.execute("SELECT storage_mwh FROM duid_mapping WHERE duid='B1'").fetchone()[0] == \
        pytest.approx(cap[0][3])
    assert c.execute("SELECT capacity_mw FROM duid_mapping WHERE duid='G1'").fetchone()[0] == 500
    c.close()
    assert list((tmp_path / 'duid_mapping_history').glob('battery_capacity_snapshot_*.csv'))
    # second run on the same DBs: read replica is stale (no registered columns); registered must hold
    assert run_script(tmp_path, read, write, bids) == 0
    c = duckdb.connect(str(write))
    assert c.execute("SELECT capacity_mw_registered, storage_mwh_registered FROM duid_mapping "
                     "WHERE duid='B1'").fetchone() == (50, 100)
    c.close()


def test_end_to_end_red_gate_writes_tables_but_not_mapping(tmp_path, capsys):
    read, write, bids = build_dbs(tmp_path, bad_run=True)
    assert run_script(tmp_path, read, write, bids) == 0
    out = capsys.readouterr().out
    assert '\U0001F534 3 run_exceeds_es fraction' in out
    c = duckdb.connect(str(write))
    assert c.execute('SELECT count(*) FROM battery_capacity').fetchone()[0] == 2
    cols = {r[0] for r in c.execute('DESCRIBE duid_mapping').fetchall()}
    assert 'capacity_mw_registered' not in cols
    assert c.execute("SELECT capacity_mw, storage_mwh FROM duid_mapping WHERE duid='B2'").fetchone() == (50, 100)
    c.close()


def test_end_to_end_dry_run_writes_nothing(tmp_path):
    read, write, bids = build_dbs(tmp_path)
    assert run_script(tmp_path, read, write, bids, '--dry-run') == 0
    c = duckdb.connect(str(write))
    tables = {r[0] for r in c.execute('SHOW TABLES').fetchall()}
    assert 'battery_capacity' not in tables
    c.close()
    assert not (tmp_path / 'duid_mapping_history').exists()


# ------------------------------------------------------------------ email policy

@pytest.mark.parametrize('policy,green,weekday,expected', [
    ('always', True, 2, True),
    ('always', False, 2, True),
    ('red', True, 2, False),
    ('red', False, 2, True),
    ('red-or-sunday', True, 2, False),
    ('red-or-sunday', False, 2, True),
    ('red-or-sunday', True, 6, True),
])
def test_should_email(policy, green, weekday, expected):
    import datetime as dt
    day = dt.date(2026, 12, 7) + dt.timedelta(days=weekday)   # 7 Dec 2026 is a Monday
    assert day.weekday() == weekday
    assert script.should_email(policy, green, day) is expected


def test_email_policy_red_skips_send_on_green(tmp_path, monkeypatch):
    read, write, bids = build_dbs(tmp_path)
    sent = []
    monkeypatch.setattr(script, 'send_email', lambda subj, body: sent.append(subj))
    assert script.main(['--aemo-db', str(write), '--aemo-read-db', str(read), '--bids-db', str(bids),
                        '--data-dir', str(tmp_path), '--email-policy', 'red']) == 0
    assert sent == []
