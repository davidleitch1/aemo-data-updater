#!/usr/bin/env python3
"""Refresh network_outagedetail / network_outageconstraintset from the newest PUBLIC_NETWORK file.

Since 3 Dec 2026 the collector does this every cycle (aemo_updater/network_outages.py, in its
constraints step) and the :07/:37 cron job is retired, so this script is for manual runs only.
Running it while the collector runs makes a second writer of constraints.duckdb; it retries on a
lock conflict.

Takes the newest PUBLIC_NETWORK_*.zip and applies its OUTAGEDETAIL and OUTAGECONSTRAINTSET rows
with constraints_store.upsert_outages (revised end times and statuses replace the stored rows of
that outage; outages absent from the file are kept). The last file name processed is kept in
network_outages_last.txt beside the database; an unchanged name exits quietly.

    .venv/bin/python scripts/refresh_network_outages.py [--db PATH]
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from aemo_updater import constraints_store as store  # noqa: E402
from aemo_updater.network_outages import (  # noqa: E402,F401  (re-exported for tests)
    DIR_URL, STATE_NAME, UA, fetch_pending, http_get, mark_applied, newest_name, parse_network_csv,
)


def main(argv=None, *, get=http_get, log=None) -> int:
    log = log or (lambda s: print(s, flush=True))
    ap = argparse.ArgumentParser(description="Refresh network outage tables from nemweb")
    ap.add_argument("--db", type=Path, default=None)
    args = ap.parse_args(argv)
    db = args.db or store.default_db_path()
    state = db.parent / STATE_NAME

    try:
        p = fetch_pending(state, get=get)
    except ValueError as e:
        log(str(e))
        return 1
    if p is None:
        return 0                                           # unchanged: quiet no-op
    if not p.detail and not p.sets:
        log(f"{p.name}: no OUTAGEDETAIL or OUTAGECONSTRAINTSET rows, state not updated")
        return 1
    con = store.connect_with_retry(db, log=log)
    try:
        store.ensure_tables(con)
        res = store.upsert_outages(con, p.detail, p.sets)
    finally:
        con.close()
    store.refresh_readonly(db)
    mark_applied(state, p.name)
    log(f"{p.name}: " + "; ".join(f"{t} new {n}, already present {q}" for t, (n, q) in res.items())
        + f" (file held {len(p.detail)} detail, {len(p.sets)} constraint-set rows)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
