"""Practical (usable) MW and MWh of grid batteries, measured from AEMO dispatch data.

Pure functions on DataFrames, plus writers that take a duckdb connection.

Inputs
  bu     battery_unit5 rows: settlementdate (5-min interval end), duid, totalcleared,
         availability, initial_energy_storage, energy_storage
  scada  scada5 rows: settlementdate, duid, scadavalue
  reg    one row per DUID: duid, reg_mw, reg_mwh (registered values)

Trading day = (settlementdate - 4h05m).date(); month = calendar month of the trading day.
All month / day columns are pandas Timestamps at midnight (month: first of the month).
"""
import datetime as dt
import math
from pathlib import Path

import numpy as np
import pandas as pd

from .db import register

TRADING_DAY_OFFSET = pd.Timedelta(hours=4, minutes=5)
INTERVAL = pd.Timedelta(minutes=5)
OPERATING_FRACTION = 0.10          # of reg_mwh (or 2h of reg_mw) discharged per operating day
OPERATING_WINDOW_DAYS = 14
OPERATING_WINDOW_MIN = 10
MIN_OPERATING_DAYS_MONTH = 10
ES_HI_Q, ES_LO_Q = 0.995, 0.005
MW_OFFER_Q = 0.90
ES_ABOVE_REG = 1.15      # flag threshold only; the measured value is kept
RUN_EXCEEDS_ES = 1.05
MAX_RUN_EXCEEDS_FRACTION = 0.15
MW_CLAMP = 1.05
ETA_BOUNDS = (0.85, 1.20)
ETA_MIN_INTERVALS = 288
DISCHARGE_MW_MIN = 1.0

MONTHLY_COLS = ['duid', 'month', 'data_days', 'operating_days', 'es_hi', 'es_lo', 'es_range',
                'max_run_mwh', 'es_range_roll', 'max_run_roll', 'mw_offer', 'eta_dis', 'status', 'usable_mw', 'usable_mwh', 'reg_mw', 'reg_mwh',
                'flags']
CURRENT_COLS = ['duid', 'usable_mw', 'usable_mwh', 'reg_mw', 'reg_mwh', 'es_range_roll',
                'max_run_roll', 'eta_dis',
                'operating_from', 'status', 'flags', 'basis_month', 'built_at']


# ------------------------------------------------------------------ helpers

def _isnan(x):
    return x is None or (isinstance(x, float) and math.isnan(x)) or x is pd.NaT or \
        (not isinstance(x, (str, pd.Timestamp)) and pd.isna(x))


def add_trading_day(df, col='settlementdate'):
    out = df.copy()
    td = (out[col] - TRADING_DAY_OFFSET).dt.normalize()
    out['trading_day'] = td
    out['month'] = td.dt.to_period('M').dt.to_timestamp()
    return out


def _month_add(ts, n):
    return (pd.Timestamp(ts) + pd.DateOffset(months=n)).normalize()


def _month_end(ts):
    return _month_add(ts, 1) - pd.Timedelta(days=1)


def operating_threshold(reg_mw, reg_mwh):
    """MWh of daily discharge that makes an operating day."""
    if not _isnan(reg_mwh) and reg_mwh > 0:
        return OPERATING_FRACTION * reg_mwh
    if not _isnan(reg_mw):
        return OPERATING_FRACTION * 2 * reg_mw
    return np.nan


# ------------------------------------------------------------------ daily and operating_from

def daily_stats(bu, reg):
    """Per duid and trading day: discharge MWh, max availability, row count, operating flag."""
    d = add_trading_day(bu)
    d['dis'] = d['totalcleared'].clip(lower=0).fillna(0) / 12.0
    daily = (d.groupby(['duid', 'trading_day'])
             .agg(discharge_mwh=('dis', 'sum'), max_avail=('availability', 'max'),
                  n_rows=('dis', 'size'), month=('month', 'first'))
             .reset_index())
    r = reg[['duid', 'reg_mw', 'reg_mwh']].drop_duplicates('duid')
    daily = daily.merge(r, on='duid', how='left')
    thr = np.array([operating_threshold(a, b) for a, b in zip(daily['reg_mw'], daily['reg_mwh'])],
                   dtype=float)
    daily['threshold'] = thr
    daily['operating'] = (daily['discharge_mwh'].to_numpy() >= thr) & ~np.isnan(thr)
    return daily


def operating_from(daily):
    """First trading day d with >= 10 operating days in d..d+13. Series indexed by duid (NaT if none).

    Candidate days d are the trading days present in the data.
    """
    out = {}
    for duid, g in daily.groupby('duid'):
        g = g.sort_values('trading_day')
        days = g['trading_day'].to_numpy()
        ops = g.loc[g['operating'], 'trading_day'].to_numpy()
        res = pd.NaT
        if len(ops) >= OPERATING_WINDOW_MIN:
            lo = np.searchsorted(ops, days, side='left')
            hi = np.searchsorted(ops, days + np.timedelta64(OPERATING_WINDOW_DAYS - 1, 'D'),
                                 side='right')
            ok = np.nonzero(hi - lo >= OPERATING_WINDOW_MIN)[0]
            if len(ok):
                res = pd.Timestamp(days[ok[0]])
        out[duid] = res
    return pd.Series(out, name='operating_from', dtype='datetime64[ns]')


# ------------------------------------------------------------------ eta

def discharge_eta_parts(bu, scada):
    """Per duid and month: discharging intervals, metered MWh, drop in stored energy (MWh)."""
    cols = ['duid', 'settlementdate', 'initial_energy_storage']
    b = bu[cols].drop_duplicates(['duid', 'settlementdate'])
    nxt = b.rename(columns={'initial_energy_storage': 'es_next'}).copy()
    nxt['settlementdate'] = nxt['settlementdate'] - INTERVAL
    s = scada.loc[scada['scadavalue'] > DISCHARGE_MW_MIN, ['duid', 'settlementdate', 'scadavalue']]
    s = s.merge(b, on=['duid', 'settlementdate']).merge(nxt, on=['duid', 'settlementdate'])
    s = s.dropna(subset=['initial_energy_storage', 'es_next'])
    if s.empty:
        return pd.DataFrame(columns=['duid', 'month', 'n_dis', 'dis_mwh', 'drop_mwh'])
    s['drop'] = s['initial_energy_storage'] - s['es_next']
    s['mwh'] = s['scadavalue'] / 12.0
    s = add_trading_day(s)
    return (s.groupby(['duid', 'month'])
            .agg(n_dis=('mwh', 'size'), dis_mwh=('mwh', 'sum'), drop_mwh=('drop', 'sum'))
            .reset_index())


def eta_from_parts(parts):
    eta = pd.Series(np.nan, index=parts.index)
    ok = (parts['drop_mwh'] > 0) & (parts['n_dis'] >= ETA_MIN_INTERVALS)
    eta[ok] = parts.loc[ok, 'dis_mwh'] / parts.loc[ok, 'drop_mwh']
    return eta


# ------------------------------------------------------------------ monthly

def monthly_stats(bu, scada, reg):
    """Raw monthly stats, status and usable MW/MWh for every duid in bu.

    Returns MONTHLY_COLS plus operating_from.
    """
    daily = daily_stats(bu, reg)
    opf = operating_from(daily)

    dm = (daily.groupby(['duid', 'month'])
          .agg(data_days=('trading_day', 'size'), operating_days=('operating', 'sum'),
               mw_offer=('max_avail', lambda s: s.dropna().quantile(MW_OFFER_Q)
                         if s.notna().any() else np.nan))
          .reset_index())

    b = add_trading_day(bu)
    b['es'] = b['initial_energy_storage'].fillna(b['energy_storage'])
    g = b.groupby(['duid', 'month'])['es']
    es = pd.concat([g.quantile(ES_HI_Q).rename('es_hi'), g.quantile(ES_LO_Q).rename('es_lo')],
                   axis=1).reset_index()
    es['es_lo'] = es['es_lo'].clip(lower=0)
    es['es_range'] = (es['es_hi'] - es['es_lo']).clip(lower=0)

    m = dm.merge(es, on=['duid', 'month'], how='left')
    parts = discharge_eta_parts(bu, scada)
    if len(parts):
        parts['eta_dis'] = eta_from_parts(parts)
        m = m.merge(parts[['duid', 'month', 'eta_dis']], on=['duid', 'month'], how='left')
    else:
        m['eta_dis'] = np.nan
    mr = longest_runs(discharge_runs(scada))
    if len(mr):
        m = m.merge(mr[['duid', 'month', 'energy_mwh']].rename(columns={'energy_mwh': 'max_run_mwh'}),
                    on=['duid', 'month'], how='left')
    else:
        m['max_run_mwh'] = np.nan
    m = m.merge(reg[['duid', 'reg_mw', 'reg_mwh']].drop_duplicates('duid'), on='duid', how='left')
    m['operating_from'] = m['duid'].map(opf)
    m['operating_days'] = m['operating_days'].astype(int)
    m = classify_and_roll(m)
    return m


def _max_ignore_nan(vals):
    vals = [v for v in vals if not _isnan(v)]
    return max(vals) if vals else np.nan


def classify_and_roll(m):
    """Add status, rolling es_range / max_run, usable_mw, usable_mwh and flags.

    Needs operating_from, reg_*, es_range, mw_offer; max_run_mwh is optional.
    Operating month: usable_mwh = max(rolling-3-operating-month max of es_range, same for max_run_mwh).
    Flags: run_exceeds_es when the rolling max run > 1.05 x rolling es_range;
    es_above_registered when usable_mwh > 1.15 x reg_mwh (value is NOT clamped).
    """
    m = m.sort_values(['duid', 'month']).reset_index(drop=True)
    if 'max_run_mwh' not in m:
        m['max_run_mwh'] = np.nan
    out = {k: [] for k in ('status', 'usable_mw', 'usable_mwh', 'flags', 'es_range_roll', 'max_run_roll')}
    for duid, g in m.groupby('duid', sort=False):
        es_by, run_by = {}, {}    # operating months only
        last = dict(mw=np.nan, mwh=np.nan, flags='', es=np.nan, run=np.nan)
        for r in g.itertuples():
            opf = r.operating_from
            mflags = []
            es_roll = run_roll = np.nan
            if pd.isna(opf) or _month_end(r.month) < opf:
                st, mw, mwh = 'commissioning', np.nan, np.nan
            elif r.operating_days >= MIN_OPERATING_DAYS_MONTH:
                st = 'operating'
                es_by[r.month] = r.es_range
                run_by[r.month] = r.max_run_mwh
                win = [_month_add(r.month, -2), _month_add(r.month, -1), r.month]
                es_roll = _max_ignore_nan([es_by[k] for k in win if k in es_by])
                run_roll = _max_ignore_nan([run_by[k] for k in win if k in run_by])
                mwh = _max_ignore_nan([es_roll, run_roll])
                mw = r.mw_offer
                if not _isnan(mw) and not _isnan(r.reg_mw) and r.reg_mw > 0:
                    mw = min(mw, MW_CLAMP * r.reg_mw)
                if not _isnan(run_roll) and not _isnan(es_roll) and run_roll > RUN_EXCEEDS_ES * es_roll:
                    mflags.append('run_exceeds_es')
                if not _isnan(mwh) and not _isnan(r.reg_mwh) and r.reg_mwh > 0 \
                        and mwh > ES_ABOVE_REG * r.reg_mwh:
                    mflags.append('es_above_registered')
                last = dict(mw=mw, mwh=mwh, flags=','.join(mflags), es=es_roll, run=run_roll)
            else:
                st, mw, mwh = 'low_use', last['mw'], last['mwh']
                es_roll, run_roll = last['es'], last['run']
                if last['flags']:
                    mflags.append(last['flags'])
            out['status'].append(st)
            out['usable_mw'].append(mw)
            out['usable_mwh'].append(mwh)
            out['flags'].append(','.join(mflags))
            out['es_range_roll'].append(es_roll)
            out['max_run_roll'].append(run_roll)
    for k, v in out.items():
        m[k] = v
    return m


# ------------------------------------------------------------------ current value per duid

def current_values(monthly, reg, built_at=None):
    """One row per duid (all duids in reg that appear in monthly, plus none others)."""
    built_at = built_at or dt.datetime.now().replace(microsecond=0)
    rows = []
    r_idx = reg.drop_duplicates('duid').set_index('duid')
    for duid, g in monthly.groupby('duid'):
        reg_mw = r_idx['reg_mw'].get(duid, np.nan)
        reg_mwh = r_idx['reg_mwh'].get(duid, np.nan)
        opf = g['operating_from'].iloc[0] if 'operating_from' in g else pd.NaT
        ok = g[g['status'].isin(['operating', 'low_use']) & g['usable_mwh'].notna()
               & g['usable_mw'].notna()].sort_values('month')
        flags = []
        es_roll = run_roll = np.nan
        if ok.empty:
            status, mw, mwh, basis, eta = 'commissioning', reg_mw, reg_mwh, pd.NaT, np.nan
            eta_all = g.sort_values('month')['eta_dis'].dropna()
            eta = eta_all.iloc[-1] if len(eta_all) else np.nan
        else:
            last = ok.iloc[-1]
            mw, mwh, basis, eta = last['usable_mw'], last['usable_mwh'], last['month'], last['eta_dis']
            es_roll, run_roll = last['es_range_roll'], last['max_run_roll']
            status = 'measured'
            if last['flags']:
                flags.extend(last['flags'].split(','))
            if not _isnan(eta) and not (ETA_BOUNDS[0] <= eta <= ETA_BOUNDS[1]):
                # stored energy is unreliable: registered MWh, unless a demonstrated run is larger
                status = 'registered_fallback'
                flags = [f for f in flags if f not in ('run_exceeds_es', 'es_above_registered')]
                flags.append('es_unreliable')
                fb = _max_ignore_nan([reg_mwh, run_roll])
                if not _isnan(fb):
                    mwh = fb
                if not _isnan(mwh) and not _isnan(reg_mwh) and reg_mwh > 0 \
                        and mwh > ES_ABOVE_REG * reg_mwh:
                    flags.append('es_above_registered')
        if status != 'commissioning':
            if not _isnan(mwh) and not _isnan(reg_mwh) and mwh < 0.7 * reg_mwh:
                flags.append('mwh_below_70pct')
            if not _isnan(mw) and not _isnan(reg_mw) and mw < 0.9 * reg_mw:
                flags.append('mw_below_90pct')
        flags = list(dict.fromkeys(flags))
        rows.append(dict(duid=duid, usable_mw=mw, usable_mwh=mwh, reg_mw=reg_mw, reg_mwh=reg_mwh,
                         es_range_roll=es_roll, max_run_roll=run_roll, eta_dis=eta, operating_from=opf, status=status, flags=','.join(flags),
                         basis_month=basis, built_at=built_at))
    return pd.DataFrame(rows, columns=CURRENT_COLS)


# ------------------------------------------------------------------ discharge runs and validation

def discharge_runs(scada):
    """Continuous discharge runs (consecutive 5-min intervals with scadavalue > 1 MW).

    Returns duid, start, end, n, energy_mwh, month (trading-day month of the start).
    """
    cols = ['duid', 'start', 'end', 'n', 'energy_mwh', 'month']
    if scada.empty:
        return pd.DataFrame(columns=cols)
    s = scada.sort_values(['duid', 'settlementdate']).reset_index(drop=True)
    active = s['scadavalue'] > DISCHARGE_MW_MIN
    cont = (active.shift(1, fill_value=False)
            & (s['duid'] == s['duid'].shift(1))
            & ((s['settlementdate'] - s['settlementdate'].shift(1)) == INTERVAL))
    new_run = active & ~cont
    s['run'] = new_run.cumsum()
    a = s[active].copy()
    a['mwh'] = a['scadavalue'] / 12.0
    runs = (a.groupby('run')
            .agg(duid=('duid', 'first'), start=('settlementdate', 'min'),
                 end=('settlementdate', 'max'), n=('mwh', 'size'), energy_mwh=('mwh', 'sum'))
            .reset_index(drop=True))
    runs['month'] = ((runs['start'] - TRADING_DAY_OFFSET).dt.normalize()
                     .dt.to_period('M').dt.to_timestamp())
    return runs[cols]


def longest_runs(runs):
    """Keep the longest (by energy) run per duid and month."""
    if runs.empty:
        return runs
    idx = runs.groupby(['duid', 'month'])['energy_mwh'].idxmax()
    return runs.loc[idx].reset_index(drop=True)


def validate(current, battery_duids_with_data):
    """Validation gate. Returns list of (name, 'green'|'red', detail)."""
    out = []
    cur = current.copy()

    # 1 coverage
    missing = sorted(set(battery_duids_with_data) - set(cur['duid']))
    out.append(('1 coverage', 'red' if missing else 'green',
                f'{len(missing)} battery DUIDs with data lack a battery_capacity row: '
                f'{", ".join(missing[:15])}' if missing else
                f'all {len(set(battery_duids_with_data))} battery DUIDs with data covered'))

    # 2 sanity
    chk = cur[cur['status'].isin(['measured', 'registered_fallback'])]
    bad = chk[chk['usable_mw'].isna() | chk['usable_mwh'].isna()
              | (chk['usable_mw'] < 0) | (chk['usable_mwh'] < 0)]
    out.append(('2 no negative/NaN', 'red' if len(bad) else 'green',
                f'{len(bad)} bad rows: {", ".join(bad["duid"].tolist()[:15])}' if len(bad) else
                f'{len(chk)} measured/fallback rows clean'))

    # 3 demonstrated discharge exceeding the stored-energy range
    meas = cur[cur['status'] == 'measured']
    ex = meas[meas['flags'].fillna('').str.contains('run_exceeds_es')]
    frac = len(ex) / len(meas) if len(meas) else 0.0
    names = ', '.join(ex['duid'].tolist())
    out.append(('3 run_exceeds_es fraction', 'green' if frac <= MAX_RUN_EXCEEDS_FRACTION else 'red',
                f'{len(ex)} of {len(meas)} measured units ({frac:.0%}, allowed <= 15%)'
                + (f': {names}' if names else '')))

    # 4 fleet median
    m = meas[meas['reg_mwh'] > 0]
    if len(m):
        med = float((m['usable_mwh'] / m['reg_mwh']).median())
        out.append(('4 fleet median usable/reg MWh', 'green' if 0.85 <= med <= 1.10 else 'red',
                    f'median {med:.3f} over {len(m)} measured units (allowed 0.85 to 1.10)'))
    else:
        out.append(('4 fleet median usable/reg MWh', 'red', 'no measured units'))

    # 5 fallback fraction
    n = len(cur)
    nf = int((cur['status'] == 'registered_fallback').sum())
    frac = nf / n if n else 0.0
    out.append(('5 fallback fraction', 'green' if frac <= 0.20 else 'red',
                f'{nf} of {n} units registered_fallback ({frac:.0%}, allowed <= 20%)'))
    return out


def gate_passed(results):
    return all(s == 'green' for _, s, _ in results)


def format_gate(results):
    icon = {'green': '\U0001F7E2', 'red': '\U0001F534'}
    return '\n'.join(f'{icon[s]} {n}: {d}' for n, s, d in results)


# ------------------------------------------------------------------ registered values

def reg_from_mapping(mapping):
    """reg_mw / reg_mwh per duid from a duid_mapping frame (battery rows)."""
    m = mapping.copy()
    cap = m['capacity_mw_registered'] if 'capacity_mw_registered' in m else pd.Series(np.nan, index=m.index)
    sto = m['storage_mwh_registered'] if 'storage_mwh_registered' in m else pd.Series(np.nan, index=m.index)
    m['reg_mw'] = cap.fillna(m['capacity_mw'])
    m['reg_mwh'] = sto.fillna(m['storage_mwh'])
    return m[['duid', 'reg_mw', 'reg_mwh']].drop_duplicates('duid').reset_index(drop=True)


# ------------------------------------------------------------------ writers

def write_capacity_tables(con, monthly, current):
    """Replace battery_capacity_monthly and battery_capacity in one transaction."""
    mo = monthly[MONTHLY_COLS].copy()
    mo['month'] = pd.to_datetime(mo['month'])
    cu = current[CURRENT_COLS].copy()
    cu['operating_from'] = pd.to_datetime(cu['operating_from'])
    cu['basis_month'] = pd.to_datetime(cu['basis_month'])
    register(con, '_bcm', mo)
    register(con, '_bcc', cu)
    con.execute('BEGIN TRANSACTION')
    try:
        con.execute('DROP TABLE IF EXISTS battery_capacity_monthly')
        con.execute("""CREATE TABLE battery_capacity_monthly (
            duid VARCHAR, month DATE, data_days INTEGER, operating_days INTEGER,
            es_hi DOUBLE, es_lo DOUBLE, es_range DOUBLE, max_run_mwh DOUBLE,
            es_range_roll DOUBLE, max_run_roll DOUBLE, mw_offer DOUBLE, eta_dis DOUBLE,
            status VARCHAR, usable_mw DOUBLE, usable_mwh DOUBLE, reg_mw DOUBLE, reg_mwh DOUBLE,
            flags VARCHAR)""")
        con.execute("""INSERT INTO battery_capacity_monthly
            SELECT duid, CAST(month AS DATE), data_days, operating_days, es_hi, es_lo, es_range,
                   max_run_mwh, es_range_roll, max_run_roll, mw_offer, eta_dis, status, usable_mw, usable_mwh, reg_mw, reg_mwh, flags
            FROM _bcm""")
        con.execute('DROP TABLE IF EXISTS battery_capacity')
        con.execute("""CREATE TABLE battery_capacity (
            duid VARCHAR, usable_mw DOUBLE, usable_mwh DOUBLE, reg_mw DOUBLE, reg_mwh DOUBLE,
            es_range_roll DOUBLE, max_run_roll DOUBLE, eta_dis DOUBLE, operating_from DATE, status VARCHAR, flags VARCHAR,
            basis_month DATE, built_at TIMESTAMP)""")
        con.execute("""INSERT INTO battery_capacity
            SELECT duid, usable_mw, usable_mwh, reg_mw, reg_mwh, es_range_roll, max_run_roll, eta_dis,
                   CAST(operating_from AS DATE), status, flags, CAST(basis_month AS DATE), built_at
            FROM _bcc""")
        con.execute('COMMIT')
    except Exception:
        con.execute('ROLLBACK')
        raise
    finally:
        con.unregister('_bcm')
        con.unregister('_bcc')


BATTERY_FUEL = 'Battery Storage'


def write_mapping_snapshot(con, data_dir, date):
    d = Path(data_dir) / 'duid_mapping_history'
    d.mkdir(parents=True, exist_ok=True)
    path = d / f'battery_capacity_snapshot_{date:%Y%m%d}.csv'
    df = con.execute('SELECT * FROM duid_mapping WHERE fuel = ?', [BATTERY_FUEL]).df()
    df['snapshot_ts'] = dt.datetime.now().isoformat(timespec='seconds')
    df.to_csv(path, mode='a', header=not path.exists(), index=False)
    return path


def update_duid_mapping(con, current, data_dir, today=None):
    """Snapshot battery rows to CSV, then in one transaction add/fill the registered columns once
    and set capacity_mw / storage_mwh from the capacity result. Returns (snapshot_path, n_rows)."""
    today = today or dt.date.today()
    snap = write_mapping_snapshot(con, data_dir, today)
    cols = {r[0] for r in con.execute('DESCRIBE duid_mapping').fetchall()}
    tgt = current[['duid', 'status', 'usable_mw', 'usable_mwh', 'reg_mw', 'reg_mwh']].copy()
    use_meas = tgt['status'].isin(['measured', 'registered_fallback'])
    tgt['new_mw'] = np.where(use_meas, tgt['usable_mw'], tgt['reg_mw'])
    tgt['new_mwh'] = np.where(use_meas, tgt['usable_mwh'], tgt['reg_mwh'])
    register(con, '_bct', tgt)
    n = 0
    # ALTER TABLE cannot share a transaction with later updates of the same table in DuckDB, so the
    # (empty) columns are added first. The fill below happens only when they were just added, or
    # when no battery row has a registered value yet (an earlier run died between the two steps).
    first = False
    for col, src in (('capacity_mw_registered', 'capacity_mw'), ('storage_mwh_registered', 'storage_mwh')):
        if col not in cols:
            con.execute(f'ALTER TABLE duid_mapping ADD COLUMN {col} DOUBLE')
            first = True
        elif con.execute(f'SELECT count({col}) FROM duid_mapping WHERE fuel = ?',
                         [BATTERY_FUEL]).fetchone()[0] == 0:
            first = True
    con.execute('BEGIN TRANSACTION')
    try:
        if first:
            con.execute('UPDATE duid_mapping SET capacity_mw_registered = capacity_mw '
                        'WHERE fuel = ? AND capacity_mw_registered IS NULL', [BATTERY_FUEL])
            con.execute('UPDATE duid_mapping SET storage_mwh_registered = storage_mwh '
                        'WHERE fuel = ? AND storage_mwh_registered IS NULL', [BATTERY_FUEL])
        # Battery rows added after the columns (registered still NULL, capacity_mw still the
        # registered value): take the registered values used in this run. Never overwrites.
        con.execute("""UPDATE duid_mapping SET capacity_mw_registered = t.reg_mw FROM _bct t
                       WHERE duid_mapping.duid = t.duid AND duid_mapping.fuel = ?
                         AND duid_mapping.capacity_mw_registered IS NULL
                         AND t.reg_mw IS NOT NULL AND NOT isnan(t.reg_mw)""", [BATTERY_FUEL])
        con.execute("""UPDATE duid_mapping SET storage_mwh_registered = t.reg_mwh FROM _bct t
                       WHERE duid_mapping.duid = t.duid AND duid_mapping.fuel = ?
                         AND duid_mapping.storage_mwh_registered IS NULL
                         AND t.reg_mwh IS NOT NULL AND NOT isnan(t.reg_mwh)""", [BATTERY_FUEL])
        con.execute("""UPDATE duid_mapping SET capacity_mw = t.new_mw FROM _bct t
                       WHERE duid_mapping.duid = t.duid AND duid_mapping.fuel = ?
                         AND t.new_mw IS NOT NULL AND NOT isnan(t.new_mw)""", [BATTERY_FUEL])
        con.execute("""UPDATE duid_mapping SET storage_mwh = t.new_mwh FROM _bct t
                       WHERE duid_mapping.duid = t.duid AND duid_mapping.fuel = ?
                         AND t.new_mwh IS NOT NULL AND NOT isnan(t.new_mwh)""", [BATTERY_FUEL])
        n = con.execute("""SELECT count(*) FROM duid_mapping m JOIN _bct t USING (duid)
                           WHERE m.fuel = ?""", [BATTERY_FUEL]).fetchone()[0]
        con.execute('COMMIT')
    except Exception:
        con.execute('ROLLBACK')
        raise
    finally:
        con.unregister('_bct')
    return snap, n
