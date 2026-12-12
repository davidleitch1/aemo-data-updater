#!/usr/bin/env python3
"""Nightly: measure each grid battery's usable MW and MWh from AEMO dispatch data.

Reads battery_unit5 (bids DB) and scada5 + duid_mapping (aemo readonly DB), computes monthly and
current usable capacity in pandas, writes battery_capacity_monthly and battery_capacity to the aemo
write DB, and updates duid_mapping (capacity_mw, storage_mwh) only if the validation gate is green.
Rules and definitions: aemo_updater.battery_capacity.

Usage:
  build_battery_capacity.py              compute, write tables, gated duid_mapping update, email
  build_battery_capacity.py --dry-run    compute, validate, print; no writes, no email
  build_battery_capacity.py --no-email
"""
import argparse
import datetime as dt
import html
import os
import smtplib
import sys
import time
import traceback
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from pathlib import Path

import duckdb
import pandas as pd
from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / 'src'))
from aemo_updater import battery_capacity as bc  # noqa: E402
from aemo_updater import duid_registry as dr  # noqa: E402

DATA_DIR = Path('/Users/davidleitch/aemo_production/data')
BATCH = 4
BU_COLS = ('settlementdate, duid, totalcleared, availability, initial_energy_storage, '
           'energy_storage')


def _read_only(path, tries=5):
    for i in range(tries):
        try:
            return duckdb.connect(str(path), read_only=True)
        except duckdb.IOException:
            if i == tries - 1:
                raise
            time.sleep(3)


def read_mapping(path):
    con = _read_only(path)
    try:
        return con.execute('SELECT * FROM duid_mapping WHERE fuel = ?', [bc.BATTERY_FUEL]).df()
    finally:
        con.close()


def compute(reg, duids, bids_db, aemo_read_db, log=print):
    """Monthly stats for duids, in batches (the data is large)."""
    monthly = []
    bcon = _read_only(bids_db)
    scon = _read_only(aemo_read_db)
    try:
        for i in range(0, len(duids), BATCH):
            batch = duids[i:i + BATCH]
            bu = bcon.execute(f'SELECT {BU_COLS} FROM battery_unit5 WHERE duid IN '
                              f'(SELECT unnest(?))', [batch]).df()
            if bu.empty:
                continue
            lo, hi = bu['settlementdate'].min(), bu['settlementdate'].max()
            sc = scon.execute('SELECT settlementdate, duid, scadavalue FROM scada5 WHERE duid IN '
                              '(SELECT unnest(?)) AND settlementdate BETWEEN ? AND ?',
                              [batch, lo.to_pydatetime(), hi.to_pydatetime()]).df()
            log(f'  {", ".join(batch)}: {len(bu):,} battery rows, {len(sc):,} scada rows')
            monthly.append(bc.monthly_stats(bu, sc, reg))
    finally:
        bcon.close()
        scon.close()
    if not monthly:
        return pd.DataFrame(columns=bc.MONTHLY_COLS + ['operating_from'])
    return pd.concat(monthly, ignore_index=True)


def duids_with_data(bids_db):
    con = _read_only(bids_db)
    try:
        return {r[0] for r in con.execute('SELECT DISTINCT duid FROM battery_unit5').fetchall()}
    finally:
        con.close()


# ------------------------------------------------------------------ report / email

def summary_text(current, gate):
    counts = current['status'].value_counts().to_dict()
    flagged = current[current['flags'] != '']
    L = ['Status counts: ' + ', '.join(f'{k} {v}' for k, v in sorted(counts.items()))]
    L.append('\nValidation gate:\n' + bc.format_gate(gate))
    L.append(f'\nFlagged units ({len(flagged)}):')
    for r in flagged.itertuples():
        L.append(f'  {r.duid}: {r.status} mw {r.usable_mw:.1f}/{r.reg_mw:.1f} '
                 f'mwh {r.usable_mwh:.1f}/{r.reg_mwh:.1f} [{r.flags}]')
    return '\n'.join(L)


def html_report(current, gate, notes):
    colour = {'green': '#2e7d32', 'red': '#c62828'}
    icon = {'green': '\U0001F7E2', 'red': '\U0001F534'}
    p = ['<div style="font-family:-apple-system,Segoe UI,sans-serif;font-size:14px">']
    for n in notes:
        p.append(f'<p><b>{html.escape(n)}</b></p>')
    rows = ''.join(
        f'<tr><td style="padding:4px 10px">{icon[s]}</td><td style="padding:4px 10px">'
        f'{html.escape(n)}</td><td style="padding:4px 10px;color:{colour[s]}">'
        f'{html.escape(d)}</td></tr>' for n, s, d in gate)
    p.append(f'<table style="border-collapse:collapse">{rows}</table>')
    counts = current['status'].value_counts().to_dict()
    p.append('<p>' + html.escape(', '.join(f'{k} {v}' for k, v in sorted(counts.items()))) + '</p>')
    flagged = current[current['flags'] != '']
    if len(flagged):
        body = ''.join(
            f'<tr><td>{r.duid}</td><td>{r.status}</td><td>{r.usable_mw:.1f} / {r.reg_mw:.1f}</td>'
            f'<td>{r.usable_mwh:.1f} / {r.reg_mwh:.1f}</td><td>{html.escape(r.flags)}</td></tr>'
            for r in flagged.itertuples())
        p.append('<h4>Flagged units</h4><table cellpadding="4"><tr><th>duid</th><th>status</th>'
                 '<th>MW usable/reg</th><th>MWh usable/reg</th><th>flags</th></tr>'
                 f'{body}</table>')
    p.append('</div>')
    return '\n'.join(p)


def load_env():
    for p in (REPO_ROOT.parent / 'aemo-energy-dashboard2' / '.env', REPO_ROOT / '.env'):
        if Path(p).exists():
            load_dotenv(p, override=False)


def send_email(subject, body_html):
    load_env()
    server = os.getenv('EMAIL_SMTP_SERVER') or os.getenv('SMTP_SERVER', 'smtp.mail.me.com')
    port = int(os.getenv('EMAIL_SMTP_PORT') or os.getenv('SMTP_PORT', '587'))
    from_addr = (os.getenv('REPORT_FROM_EMAIL') or os.getenv('EMAIL_ADDRESS')
                 or os.getenv('ALERT_EMAIL'))
    login = os.getenv('EMAIL_LOGIN') or from_addr
    password = os.getenv('EMAIL_PASSWORD')
    to_addr = os.getenv('RECIPIENT_EMAIL') or from_addr
    if not all([from_addr, password, to_addr]):
        print('  email credentials not configured, not sent')
        return False
    msg = MIMEMultipart('alternative')
    msg['Subject'] = subject
    msg['From'] = f'ITK Battery Capacity <{from_addr}>'
    msg['To'] = to_addr
    msg.attach(MIMEText(body_html, 'html'))
    try:
        with smtplib.SMTP(server, port) as s:
            s.starttls()
            s.login(login, password)
            s.sendmail(from_addr, to_addr, msg.as_string())
        print(f'  emailed {to_addr}: {subject}')
        return True
    except Exception as e:
        print(f'  EMAIL FAILED: {e}')
        return False


# ------------------------------------------------------------------ main

def should_email(policy, gate_green, today):
    """always: every run. red: only when the gate is red. red-or-sunday: red, or any Sunday."""
    if policy == 'always':
        return True
    if policy == 'red':
        return not gate_green
    if policy == 'red-or-sunday':
        return (not gate_green) or today.weekday() == 6
    raise ValueError(f'unknown email policy {policy!r}')


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--aemo-db', default=str(DATA_DIR / 'aemo_test.duckdb'),
                    help='write target (default aemo_test.duckdb)')
    ap.add_argument('--aemo-read-db', default=str(DATA_DIR / 'aemo_readonly.duckdb'),
                    help='scada5 and duid_mapping source')
    ap.add_argument('--bids-db', default=str(DATA_DIR / 'bids_readonly.duckdb'))
    ap.add_argument('--data-dir', default=str(DATA_DIR), help='snapshots go to <data-dir>/duid_mapping_history')
    ap.add_argument('--dry-run', action='store_true', help='compute, validate, print; no writes, no email')
    ap.add_argument('--no-email', action='store_true')
    ap.add_argument('--email-policy', choices=['always', 'red', 'red-or-sunday'], default='always',
                    help='when to email the run summary (failures always email)')
    args = ap.parse_args(argv)
    notes = []
    today = dt.date.today()

    mapping = read_mapping(args.aemo_read_db)
    reg = bc.reg_from_mapping(mapping)
    with_data = duids_with_data(args.bids_db)
    battery_duids = sorted(set(mapping['duid']) & with_data)
    print(f'{len(set(mapping["duid"]))} battery DUIDs in duid_mapping, '
          f'{len(battery_duids)} with battery_unit5 rows')
    monthly = compute(reg, battery_duids, args.bids_db, args.aemo_read_db)
    current = bc.current_values(monthly, reg)
    gate = bc.validate(current, battery_duids)

    con = None
    if not args.dry_run:
        con = dr.connect_with_retry(args.aemo_db, interval=5, timeout=300)
        # The readonly replica may lag the write DB (registered columns added by an earlier run).
        # Registered values in the write DB are authoritative; recompute if they differ.
        wmap = con.execute('SELECT * FROM duid_mapping WHERE fuel = ?', [bc.BATTERY_FUEL]).df()
        wreg = bc.reg_from_mapping(wmap)
        a = reg.set_index('duid').sort_index()
        b = wreg.set_index('duid').reindex(a.index)
        if not (a.fillna(-1).round(6).equals(b.fillna(-1).round(6))):
            print('Registered values in the write DB differ from the read replica; recomputing.')
            reg = wreg
            monthly = compute(reg, battery_duids, args.bids_db, args.aemo_read_db)
            current = bc.current_values(monthly, reg)
            gate = bc.validate(current, battery_duids)

    print()
    print(summary_text(current, gate))
    applied = False
    try:
        if not args.dry_run:
            bc.write_capacity_tables(con, monthly, current)
            print('\nWrote battery_capacity_monthly and battery_capacity.')
            if bc.gate_passed(gate):
                snap, n = bc.update_duid_mapping(con, current, args.data_dir, today)
                applied = True
                notes.append(f'duid_mapping updated for {n} battery rows. Snapshot: {snap}')
            else:
                notes.append('Validation gate RED: duid_mapping NOT updated '
                             '(capacity tables were written).')
            print(notes[-1])
    finally:
        if con is not None:
            con.close()

    if not args.dry_run and not args.no_email and \
            should_email(args.email_policy, bc.gate_passed(gate), today):
        counts = current['status'].value_counts().to_dict()
        subj = (f'Battery capacity: gate {"GREEN" if bc.gate_passed(gate) else "RED"}, '
                f'{counts.get("measured", 0)} measured, {counts.get("registered_fallback", 0)} fallback, '
                f'{counts.get("commissioning", 0)} commissioning'
                + ('' if applied else ', duid_mapping unchanged'))
        send_email(subj, html_report(current, gate, notes))
    return 0


if __name__ == '__main__':
    try:
        sys.exit(main())
    except SystemExit:
        raise
    except Exception:
        tb = traceback.format_exc()
        print(tb)
        if '--dry-run' not in sys.argv and '--no-email' not in sys.argv:
            send_email('Battery capacity build FAILED', f'<pre>{html.escape(tb)}</pre>')
        sys.exit(1)
