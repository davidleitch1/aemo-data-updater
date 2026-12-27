#!/usr/bin/env python3
"""
DuckDB-backed Unified AEMO Data Collector

Subclass of UnifiedAEMOCollector that writes to a DuckDB database
instead of parquet files. Provides:
  - merge_and_save_duckdb(): DELETE+INSERT pattern (replaces 60-line merge_and_save)
  - collect_30min_scada(): SQL aggregation (replaces full scada5 read into pandas)
  - collect_30min_trading(): SQL aggregation from prices5/transmission5, replacing
    the inherited file-pool version that wrote the instantaneous half-hour price
    instead of the 30-minute average (see that method's docstring)
  - demand_less_snsg: SQL UPDATE (replaces merge+combine_first pattern)

Usage:
  python -m aemo_updater.collectors.unified_collector_duckdb              # continuous
  python -m aemo_updater.collectors.unified_collector_duckdb --once       # single cycle
  python -m aemo_updater.collectors.unified_collector_duckdb --backfill 200 --once  # backfill
"""

import logging
import os
import time
from datetime import datetime, timedelta
from pathlib import Path
import shutil
from typing import Dict, List, Optional

import duckdb
import pandas as pd

from ..db import register
from .unified_collector import UnifiedAEMOCollector, classify_duid_fuel
from ..replica import refresh_replica
from .. import bid_file_state
from .. import network_outages
from ..alerts import build_default_dispatcher

logger = logging.getLogger(__name__)

# Log file path (used by main() for dual logging)
LOG_FILE = Path('/Users/davidleitch/aemo_production/aemo-data-updater/logs/duckdb_collector.log')


class DuckDBCollector(UnifiedAEMOCollector):
    """DuckDB-backed AEMO collector. Inherits all collection methods,
    replaces only the storage layer."""

    # Minimum time between alerts for the same issue (seconds).
    # Used by lock-conflict and unexpected-error SMS paths;
    # data-freshness alerts now flow through the alert dispatcher.
    ALERT_COOLDOWN = 3600  # 1 hour

    def __init__(self, config=None):
        super().__init__(config)

        # DuckDB database path
        db_path = self.config.get(
            'duckdb_path',
            os.getenv('AEMO_DUCKDB_PATH',
                       str(self.data_path / 'aemo.duckdb'))
        )
        self.db_path = Path(db_path)
        self.conn = None
        logger.info(f"DuckDB database: {self.db_path}")

        # Bids live in a SEPARATE DuckDB file. Bid data updates ~daily, so keeping
        # it out of the main DB avoids bloating the 4.5-min readonly copy.
        bids_db_path = self.config.get(
            'bids_duckdb_path',
            os.getenv('AEMO_BIDS_DUCKDB_PATH', str(self.data_path / 'bids.duckdb'))
        )
        self.bids_db_path = Path(bids_db_path)
        logger.info(f"Bids DuckDB database: {self.bids_db_path}")

        # Which daily bid files have been merged, kept across restarts (bid_file_state.py);
        # without it a restart re-processes every daily file on CURRENT for ~7 hours.
        self.bid_file_state_path = Path(self.config.get(
            'bid_file_state_path', str(self.bids_db_path.parent / 'bid_file_state.json')))
        for key, names in bid_file_state.load(self.bid_file_state_path).items():
            self.last_files[key].update(names)
        logger.info(f"Bid file state: {len(self.last_files['bids'])} bid, "
                    f"{len(self.last_files['bid_dispatch'])} dispatch files already merged")

        # Network-constraint data likewise lives in its own file (constraints.duckdb).
        constraints_db_path = self.config.get(
            'constraints_duckdb_path',
            os.getenv('AEMO_CONSTRAINTS_DUCKDB_PATH', str(self.data_path / 'constraints.duckdb'))
        )
        self.constraints_db_path = Path(constraints_db_path)
        self._constraints_attempts = {}   # filename -> failed store attempts
        # PUBLIC_NETWORK outage files are applied in the constraints step (network_outages.py),
        # so the collector is the only regular writer of constraints.duckdb.
        # 30 s like the other nemweb listings, so a hung request cannot stall a cycle for long
        self._network_get = lambda url: network_outages.http_get(url, timeout=30)
        self._network_empty_name = None   # newest file had no rows; do not re-download it
        logger.info(f"Constraints DuckDB database: {self.constraints_db_path}")

        # Verify tables exist (temporary connection)
        self._open_conn()
        tables = {t[0] for t in self.conn.execute("SHOW TABLES").fetchall()}
        expected = set(self.output_files.keys()) | {'duid_mapping'}
        missing = expected - tables - {'demand_less_snsg'}  # demand_less_snsg is a column, not table
        if missing:
            logger.warning(f"Missing DuckDB tables: {missing}")
            logger.warning("Run migrate_to_duckdb.py first to create the database")
        self._close_conn()

        # Table name mapping (output_files key -> DuckDB table name)
        # They're the same names, but we keep the mapping explicit
        self.table_names = {k: k for k in self.output_files}

        # Alert dispatcher: built once, run_cycle() called once per
        # merge cycle (see end of collect_all_data). Plugin-based —
        # see aemo_updater/alerts/__init__.py and
        # aemo-energy-dashboard2/docs/alerts_plugin_architecture.md.
        try:
            self.dispatcher = build_default_dispatcher()
        except Exception:
            logger.exception('Failed to build alert dispatcher; alerts disabled')
            self.dispatcher = None

        # Health monitoring state
        self._last_alert_times = {}  # {issue_key: datetime}
        self._twilio_client = None

    def _init_twilio(self):
        """Lazy-init Twilio client for collector health alerts."""
        if self._twilio_client is not None:
            return self._twilio_client
        try:
            from twilio.rest import Client
            sid = os.getenv('TWILIO_ACCOUNT_SID')
            token = os.getenv('TWILIO_AUTH_TOKEN')
            if sid and token:
                self._twilio_client = Client(sid, token)
                return self._twilio_client
        except Exception as e:
            logger.warning(f"Could not initialize Twilio for health alerts: {e}")
        self._twilio_client = False  # sentinel: tried and failed
        return None

    def _send_collector_alert(self, message: str, issue_key: str = 'general'):
        """Send SMS alert for collector health issues with cooldown."""
        now = datetime.now()
        last_alert = self._last_alert_times.get(issue_key)
        if last_alert and (now - last_alert).total_seconds() < self.ALERT_COOLDOWN:
            logger.debug(f"Alert suppressed (cooldown): {issue_key}")
            return

        client = self._init_twilio()
        if not client:
            logger.error(f"Cannot send alert (no Twilio): {message}")
            return

        from_number = os.getenv('TWILIO_PHONE_NUMBER')
        to_number = os.getenv('MY_PHONE_NUMBER')
        if not from_number or not to_number:
            logger.error("Missing TWILIO_PHONE_NUMBER or MY_PHONE_NUMBER")
            return

        try:
            client.messages.create(body=message, from_=from_number, to=to_number)
            self._last_alert_times[issue_key] = now
            logger.info(f"Health alert SMS sent: {message}")
        except Exception as e:
            logger.error(f"Failed to send health alert SMS: {e}")

    def merge_and_save(self, df: pd.DataFrame, output_file: Path,
                       key_columns: List[str]) -> bool:
        """DuckDB replacement for merge_and_save. Uses DELETE+INSERT pattern.

        Args:
            df: New data to merge
            output_file: Path object (used to derive table name from self.output_files)
            key_columns: Key columns for deduplication
        Returns:
            True on success
        """
        if df.empty:
            return False

        # Derive table name from output_file path
        table_name = output_file.stem  # e.g., prices5.parquet -> prices5

        try:
            key_list = ', '.join(key_columns)

            # Use explicit column list to handle schema mismatches
            # (e.g., demand30 table has demand_less_snsg but collector doesn't supply it)
            col_list = ', '.join(df.columns)

            # A column the table has but this df does not must be carried across the
            # DELETE, or the re-inserted row comes back NULL. demand_less_snsg arrives
            # on its own AEMO feed and was being wiped every time demand30 re-merged;
            # collect_30min_demand_less_snsg() only refills new_files[-3:], so the loss
            # was permanent for everything older. (Found 9-Aug-2026.)
            table_cols = [r[0] for r in
                          self.conn.execute(f"DESCRIBE {table_name}").fetchall()]
            carried = [c for c in table_cols if c not in df.columns]

            register(self.conn, '_new_data', df)
            try:
                self.conn.execute('BEGIN TRANSACTION')

                if carried:
                    on = ' AND '.join(f'o.{k} = n.{k}' for k in key_columns)
                    sel_new = ', '.join(f'n.{c}' for c in df.columns)
                    sel_old = ', '.join(f'o.{c}' for c in carried)
                    self.conn.execute(f"""
                        CREATE OR REPLACE TEMP TABLE _merged AS
                        SELECT {sel_new}, {sel_old}
                        FROM _new_data n
                        LEFT JOIN {table_name} o ON {on}
                    """)
                    full_list = ', '.join(list(df.columns) + carried)
                    self.conn.execute(f"""
                        DELETE FROM {table_name}
                        WHERE ({key_list}) IN (SELECT {key_list} FROM _merged)
                    """)
                    self.conn.execute(
                        f"INSERT INTO {table_name} ({full_list}) "
                        f"SELECT {full_list} FROM _merged")
                    self.conn.execute("DROP TABLE IF EXISTS _merged")
                else:
                    # Delete existing rows matching new data's keys
                    self.conn.execute(f"""
                        DELETE FROM {table_name}
                        WHERE ({key_list}) IN (SELECT {key_list} FROM _new_data)
                    """)

                    # Insert new rows into matching columns only
                    self.conn.execute(f"INSERT INTO {table_name} ({col_list}) SELECT {col_list} FROM _new_data")

                self.conn.execute('COMMIT')

                logger.info(f"DuckDB: merged {len(df)} rows into {table_name}")
                return True

            except Exception as e:
                self.conn.execute('ROLLBACK')
                raise e
            finally:
                self.conn.unregister('_new_data')

        except Exception as e:
            logger.error(f"Error merging to DuckDB table {table_name}: {e}")
            return False

    # Recompute this many hours of 30-min endpoints each cycle, so an endpoint
    # self-heals as soon as a late-arriving 5-min interval completes its window.
    TRADING_LOOKBACK_HOURS = 6

    MAIN_REGIONS = ('NSW1', 'QLD1', 'SA1', 'TAS1', 'VIC1')

    def collect_30min_trading(self) -> Dict[str, pd.DataFrame]:
        """Aggregate prices30 and transmission30 from the 5-min DuckDB tables.

        Overrides the inherited file-pool implementation, which derived its 30-min
        endpoints from whatever 5-min intervals happened to be in the last-20-files
        pool and averaged them without checking there were six. In steady state that
        pool holds one new file, so the "average" collapsed to the instantaneous
        price at the half-hour. Measured on 7-Aug-2026: 233 of 240 prices30 rows
        equalled the 5-min price at the label, only 1 equalled the true average.
        Mean absolute error over May-Aug 2026 was $6-11/MWh, worst case $7,587/MWh
        on a spike interval.

        Aggregating in SQL from prices5/transmission5 -- the pattern
        collect_30min_scada() already uses -- makes the 30-min value the mean of the
        six dispatch intervals by construction, which is the settlement definition.

        AEMO convention: the label is the END of the interval, so 12:30 is the mean
        of 12:05, 12:10, 12:15, 12:20, 12:25, 12:30. Endpoints without all six
        intervals are skipped rather than written as a partial average.
        """
        cutoff = (datetime.now() - timedelta(hours=self.TRADING_LOOKBACK_HOURS)
                  ).strftime('%Y-%m-%d %H:%M:%S')
        out = {'prices30': pd.DataFrame(), 'transmission30': pd.DataFrame()}

        try:
            regions = ", ".join(f"'{r}'" for r in self.MAIN_REGIONS)
            out['prices30'] = self.conn.execute(f"""
                SELECT e.endpoint AS settlementdate, s.regionid, AVG(s.rrp) AS rrp
                FROM (SELECT DISTINCT settlementdate AS endpoint FROM prices5
                      WHERE EXTRACT(MINUTE FROM settlementdate) IN (0, 30)
                        AND settlementdate > TIMESTAMP '{cutoff}') e
                JOIN prices5 s
                  ON s.settlementdate > e.endpoint - INTERVAL '30 minutes'
                 AND s.settlementdate <= e.endpoint
                WHERE s.regionid IN ({regions})
                GROUP BY e.endpoint, s.regionid
                HAVING count(DISTINCT s.settlementdate) = 6
                ORDER BY 1, 2
            """).df()
            n_ep = (out['prices30']['settlementdate'].nunique()
                    if len(out['prices30']) else 0)
            logger.info(f"prices30: aggregated {len(out['prices30'])} rows from "
                        f"prices5 ({n_ep} complete 30-min endpoints)")
        except Exception as e:
            logger.error(f"Error aggregating prices30 from prices5: {e}")

        try:
            out['transmission30'] = self.conn.execute(f"""
                SELECT e.endpoint AS settlementdate, s.interconnectorid,
                       AVG(s.meteredmwflow) AS meteredmwflow,
                       AVG(s.mwflow) AS mwflow,
                       AVG(s.mwlosses) AS mwlosses,
                       AVG(s.exportlimit) AS exportlimit,
                       AVG(s.importlimit) AS importlimit
                FROM (SELECT DISTINCT settlementdate AS endpoint FROM transmission5
                      WHERE EXTRACT(MINUTE FROM settlementdate) IN (0, 30)
                        AND settlementdate > TIMESTAMP '{cutoff}') e
                JOIN transmission5 s
                  ON s.settlementdate > e.endpoint - INTERVAL '30 minutes'
                 AND s.settlementdate <= e.endpoint
                GROUP BY e.endpoint, s.interconnectorid
                HAVING count(DISTINCT s.settlementdate) = 6
                ORDER BY 1, 2
            """).df()
            logger.info(f"transmission30: aggregated {len(out['transmission30'])} "
                        f"rows from transmission5")
        except Exception as e:
            logger.error(f"Error aggregating transmission30 from transmission5: {e}")

        return out

    def collect_30min_scada(self) -> pd.DataFrame:
        """Collect 30-min SCADA by aggregating scada5 in DuckDB.

        This replaces the pandas-based method that reads the entire scada5
        parquet file (72M rows, 236MB) into memory. The SQL version queries
        only recent data directly from the DuckDB table.
        """
        try:
            # Find the latest scada30 timestamp
            result = self.conn.execute(
                "SELECT MAX(settlementdate) FROM scada30"
            ).fetchone()
            last_30min_time = result[0] if result and result[0] else None

            if last_30min_time:
                logger.info(f"Last scada30 timestamp: {last_30min_time}")
                time_filter = f"AND settlementdate > '{last_30min_time}'"
            else:
                logger.info("No existing scada30 data, processing all scada5")
                time_filter = ""

            # Find 30-minute endpoints in new data
            endpoints = self.conn.execute(f"""
                SELECT DISTINCT settlementdate
                FROM scada5
                WHERE EXTRACT(MINUTE FROM settlementdate) IN (0, 30)
                {time_filter}
                ORDER BY settlementdate
            """).fetchall()

            if not endpoints:
                logger.debug("No 30-minute endpoints found in new data")
                return pd.DataFrame()

            logger.info(f"Found {len(endpoints)} potential 30-minute endpoints")

            # Aggregate: for each 30-min endpoint, average the 6 intervals
            # (endpoint-25min, endpoint-20min, ..., endpoint) for each DUID
            result_df = self.conn.execute(f"""
                SELECT
                    e.endpoint AS settlementdate,
                    s.duid,
                    AVG(s.scadavalue) AS scadavalue
                FROM (
                    SELECT DISTINCT settlementdate AS endpoint
                    FROM scada5
                    WHERE EXTRACT(MINUTE FROM settlementdate) IN (0, 30)
                    {time_filter}
                ) e
                JOIN scada5 s ON
                    s.settlementdate > (e.endpoint - INTERVAL '30 minutes')
                    AND s.settlementdate <= e.endpoint
                GROUP BY e.endpoint, s.duid
                ORDER BY e.endpoint, s.duid
            """).df()

            if result_df.empty:
                logger.info("No complete 30-minute periods found")
                return pd.DataFrame()

            logger.info(f"Aggregated {len(result_df)} records for {len(endpoints)} endpoints")
            return result_df

        except Exception as e:
            logger.error(f"Error in DuckDB collect_30min_scada: {e}")
            return pd.DataFrame()

    def run_single_update(self) -> Dict[str, bool]:
        """Run a single update cycle. Overrides parent to handle
        demand_less_snsg via SQL UPDATE instead of parquet merge."""
        logger.info("=== Starting DuckDB update cycle ===")
        start_time = datetime.now()

        # Downloaded files are cached for the length of one cycle only, so a
        # later cycle always re-reads from nemweb rather than trusting a body
        # fetched minutes ago.
        self.clear_file_cache()

        results = {}

        # ----- 5-minute collections -----
        logger.info("Collecting 5-minute data...")

        for data_type, collect_fn, keys in [
            ('prices5', self.collect_5min_prices, ['settlementdate', 'regionid']),
            ('scada5', self.collect_5min_scada, ['settlementdate', 'duid']),
            ('transmission5', self.collect_5min_transmission, ['settlementdate', 'interconnectorid']),
            ('curtailment5', self.collect_5min_curtailment, ['settlementdate', 'duid']),
            ('curtailment_regional5', self.collect_5min_regional_curtailment, ['settlementdate', 'regionid']),
            ('curtailment_duid5', self.collect_5min_duid_curtailment, ['settlementdate', 'duid']),
            ('bdu5', self.collect_5min_bdu, ['settlementdate', 'regionid']),
        ]:
            try:
                df = collect_fn()
                results[data_type] = self.merge_and_save(
                    df, self.output_files[data_type], keys
                )
                # Check for new DUIDs on scada
                if data_type == 'scada5' and not df.empty:
                    new_duids = self._check_new_duids(df)
                    if new_duids:
                        logger.info(f"Discovered {len(new_duids)} new DUIDs")
                # Price alerts now run via the alert dispatcher at the
                # end of the cycle (see PriceBreachPlugin); the per-row
                # check that used to live here was moved to a clean
                # plugin in step 4 of the alerts migration.
            except Exception as e:
                logger.error(f"Error collecting {data_type}: {e}")
                results[data_type] = False

        # ----- 30-minute collections -----
        self.cycle_count += 1
        logger.info("Collecting 30-minute data...")

        # Trading data (prices30 + transmission30)
        try:
            trading_data = self.collect_30min_trading()
            results['prices30'] = self.merge_and_save(
                trading_data['prices30'],
                self.output_files['prices30'],
                ['settlementdate', 'regionid']
            )
            results['transmission30'] = self.merge_and_save(
                trading_data['transmission30'],
                self.output_files['transmission30'],
                ['settlementdate', 'interconnectorid']
            )
        except Exception as e:
            logger.error(f"Error collecting 30-min trading: {e}")
            results['prices30'] = False
            results['transmission30'] = False

        # SCADA 30-min aggregation (optimized SQL version)
        try:
            scada30_df = self.collect_30min_scada()
            results['scada30'] = self.merge_and_save(
                scada30_df,
                self.output_files['scada30'],
                ['settlementdate', 'duid']
            )
        except Exception as e:
            logger.error(f"Error collecting 30-min SCADA: {e}")
            results['scada30'] = False

        # Rooftop, demand
        for data_type, collect_fn, keys in [
            ('rooftop30', self.collect_30min_rooftop, ['settlementdate', 'regionid']),
            ('demand30', self.collect_30min_demand, ['settlementdate', 'regionid']),
        ]:
            try:
                df = collect_fn()
                results[data_type] = self.merge_and_save(
                    df, self.output_files[data_type], keys
                )
            except Exception as e:
                logger.error(f"Error collecting {data_type}: {e}")
                results[data_type] = False

        # demand_less_snsg — SQL UPDATE instead of parquet merge
        try:
            demand_less_snsg_df = self.collect_30min_demand_less_snsg()
            if not demand_less_snsg_df.empty:
                register(self.conn, '_snsg_data', demand_less_snsg_df)
                try:
                    self.conn.execute("""
                        UPDATE demand30
                        SET demand_less_snsg = _snsg_data.demand_less_snsg
                        FROM _snsg_data
                        WHERE demand30.settlementdate = _snsg_data.settlementdate
                          AND demand30.regionid = _snsg_data.regionid
                    """)
                    logger.info(f"Updated {len(demand_less_snsg_df)} demand_less_snsg records")
                    results['demand_less_snsg'] = True
                finally:
                    self.conn.unregister('_snsg_data')
            else:
                results['demand_less_snsg'] = True
        except Exception as e:
            logger.error(f"Error collecting demand_less_snsg: {e}")
            results['demand_less_snsg'] = False

        # Predispatch
        try:
            predispatch_df = self.collect_predispatch()
            if not predispatch_df.empty:
                results['predispatch'] = self.merge_and_save(
                    predispatch_df,
                    self.output_files['predispatch'],
                    ['run_time', 'settlementdate', 'regionid']
                )
            else:
                results['predispatch'] = True
        except Exception as e:
            logger.error(f"Error collecting predispatch: {e}")
            results['predispatch'] = False

        # Bids -> separate bids.duckdb (only downloads when a new daily file appears)
        try:
            results['bids'] = self.collect_and_store_bids()
        except Exception as e:
            logger.error(f"Error collecting bids: {e}")
            results['bids'] = False

        # Network constraints -> separate constraints.duckdb (DispatchIS CONSTRAINT / LOCAL_PRICE)
        try:
            results['constraints'] = self.collect_and_store_constraints()
        except Exception as e:
            logger.error(f"Error collecting constraints: {e}")
            results['constraints'] = False

        # Summary
        duration = (datetime.now() - start_time).total_seconds()
        success_count = sum(results.values())
        total_collections = len(results)

        logger.info(f"=== DuckDB update cycle complete in {duration:.1f}s ===")
        if self._file_cache_hits:
            logger.info(f"File cache: {self._file_cache_hits} downloads avoided "
                        f"({len(self._file_cache)} files held)")
        logger.info(f"Results: {success_count}/{total_collections} successful")
        for data_type, success in results.items():
            status = "+" if success else "o"
            logger.info(f"  {data_type}: {status}")

        return results

    def _open_conn(self, max_retries=5, base_delay=2.0):
        """Open DuckDB connection with retry on lock conflict."""
        for attempt in range(max_retries):
            try:
                self.conn = duckdb.connect(str(self.db_path))
                self.conn.execute("PRAGMA force_compression='Dictionary'")
                return
            except duckdb.IOException as e:
                if attempt < max_retries - 1:
                    wait = base_delay * (2 ** attempt)
                    logger.warning(
                        f"DuckDB lock conflict (attempt {attempt + 1}/{max_retries}), "
                        f"retrying in {wait:.0f}s: {e}"
                    )
                    time.sleep(wait)
                else:
                    logger.error(f"DuckDB lock conflict after {max_retries} attempts: {e}")
                    self._send_collector_alert(
                        f"AEMO collector BLOCKED: Cannot acquire DuckDB lock after "
                        f"{max_retries} attempts. Another process may be holding an "
                        f"exclusive connection. Check dashboard processes.",
                        issue_key='lock_conflict'
                    )
                    raise

    def _close_conn(self):
        """Close DuckDB connection, releasing file lock for other processes."""
        if self.conn:
            self.conn.close()
            self.conn = None

    def _copy_to_readonly(self):
        """Copy the DuckDB file to a read-only replica for dashboard access.

        Uses replica.refresh_replica (APFS clone to .tmp, then atomic rename) so readers
        never see a partially-written file; falls back to a byte copy if cloning fails.
        """
        readonly_path = self.db_path.parent / 'aemo_readonly.duckdb'
        tmp_path = self.db_path.parent / 'aemo_readonly.duckdb.tmp'

        try:
            start = time.time()
            method = refresh_replica(self.db_path, readonly_path)
            elapsed = time.time() - start
            logger.info(f'Copied DB to read-only replica in {elapsed:.1f}s ({method})')
        except Exception as e:
            logger.error(f'Failed to copy read-only replica: {e}')
            # Clean up partial copy
            if tmp_path.exists():
                try:
                    tmp_path.unlink()
                except OSError:
                    pass

    def collect_and_store_bids(self) -> bool:
        """Collect bids and merge into the separate bids.duckdb, then refresh
        its readonly replica. Returns True if any rows were written this cycle.

        Uses its own short-lived connection to bids.duckdb (a different file from
        self.conn's aemo DB), so it composes with the main cycle without lock
        contention.
        """
        from .bids_store import merge_bids, merge_dispatch, merge_battery

        vol_df, price_df = self.collect_bids()
        dispatch_df, battery_df = self.collect_bid_dispatch()

        have_bids = (vol_df is not None and not vol_df.empty) or (
            price_df is not None and not price_df.empty
        )
        have_dispatch = dispatch_df is not None and not dispatch_df.empty
        have_battery = battery_df is not None and not battery_df.empty
        if not have_bids and not have_dispatch and not have_battery:
            return False

        bids_conn = duckdb.connect(str(self.bids_db_path))
        try:
            bids_conn.execute("PRAGMA force_compression='Dictionary'")
            if have_bids:
                logger.info(f"DuckDB: merged bids {merge_bids(bids_conn, vol_df, price_df)}")
            if have_dispatch:
                n = merge_dispatch(bids_conn, dispatch_df)
                logger.info(f"DuckDB: merged bid_dispatch {n} rows")
            if have_battery:
                n = merge_battery(bids_conn, battery_df)
                logger.info(f"DuckDB: merged battery_unit5 {n} rows")
        finally:
            bids_conn.close()

        # Only after a successful merge: a failed merge is retried after a restart.
        try:
            bid_file_state.save(self.bid_file_state_path, self.last_files)
        except Exception as e:
            logger.warning(f"Could not save bid file state: {e}")

        self._copy_bids_to_readonly()
        return True

    def _copy_bids_to_readonly(self):
        """Atomically refresh bids_readonly.duckdb for the bids app to read."""
        readonly_path = self.bids_db_path.parent / 'bids_readonly.duckdb'
        tmp_path = self.bids_db_path.parent / 'bids_readonly.duckdb.tmp'
        try:
            start = time.time()
            method = refresh_replica(self.bids_db_path, readonly_path)
            logger.info(f'Copied bids DB to read-only replica in {time.time() - start:.1f}s ({method})')
        except Exception as e:
            logger.error(f'Failed to copy bids read-only replica: {e}')
            if tmp_path.exists():
                try:
                    tmp_path.unlink()
                except OSError:
                    pass

    MAX_CONSTRAINT_ATTEMPTS = 5

    def collect_and_store_constraints(self) -> bool:
        """Store the binding constraints and local prices of each new DispatchIS file in
        constraints.duckdb, then refresh its readonly replica. Returns True if any file was
        stored this cycle.

        File bytes come through _fetch_csv_bytes, so files already fetched this cycle for
        prices5 are served from the cache. A file that fails to store, or all unprocessed
        files if the database cannot be opened, is removed from the 'constraints5' seen-set so
        the next cycle retries it (up to MAX_CONSTRAINT_ATTEMPTS per file; after that
        scripts/constraints_repair.py is the route).
        """
        from .. import constraints_store as cstore

        url = self.current_urls['prices5']
        files = self.get_latest_files(url, 'PUBLIC_DISPATCHIS_')
        batch = self._select_new_files('constraints5', files)
        outages = self._pending_network_outages()   # network fetch, before taking the lock
        if not batch and outages is None:
            return False

        seen = self.last_files['constraints5']

        def retry_later(filename):
            n = self._constraints_attempts.get(filename, 0) + 1
            self._constraints_attempts[filename] = n
            if n < self.MAX_CONSTRAINT_ATTEMPTS:
                seen.discard(filename)
            else:
                logger.error(f"constraints: giving up on {filename} after {n} attempts")

        try:
            conn = cstore.connect_with_retry(self.constraints_db_path, log=logger.warning)
        except Exception as e:
            logger.error(f"constraints: cannot open {self.constraints_db_path}: {e}")
            for filename in batch:
                retry_later(filename)
            return False   # outages: state not updated, so the next cycle retries

        stored = 0
        applied = None
        try:
            cstore.ensure_tables(conn)
            if outages is not None:
                try:
                    applied = cstore.upsert_outages(conn, outages.detail, outages.sets)
                except Exception as e:
                    logger.error(f"network outages: failed to store {outages.name}: {e}")
            for filename in batch:
                try:
                    content = self._fetch_csv_bytes(url, filename)
                    if content is None:
                        raise ValueError("no CSV in zip")
                    res = cstore.store_dispatchis(conn, content)
                    stored += 1
                    logger.debug(f"constraints: {filename} {res}")
                except Exception as e:
                    logger.error(f"constraints: failed to store {filename}: {e}")
                    retry_later(filename)
        except Exception as e:
            logger.error(f"constraints: store error: {e}")
            for filename in batch:
                retry_later(filename)
        finally:
            conn.close()

        if stored:
            logger.info(f"DuckDB: stored constraints for {stored} DispatchIS files")
        if applied is not None:
            network_outages.mark_applied(self._network_state_path(), outages.name)
            logger.info(f"network outages: {outages.name}: " + "; ".join(
                f"{t} new {n}, already present {q}" for t, (n, q) in applied.items()))
        if stored or applied is not None:
            self._copy_constraints_to_readonly()
        return stored > 0 or applied is not None

    def _network_state_path(self) -> Path:
        return self.constraints_db_path.parent / network_outages.STATE_NAME

    def _pending_network_outages(self):
        """The newest PUBLIC_NETWORK file's rows if not yet applied, else None. A network error
        or an empty file is logged and skipped; the next cycle tries again (an empty file is
        not re-downloaded until a newer one is listed)."""
        try:
            p = network_outages.fetch_pending(self._network_state_path(), get=self._network_get,
                                              skip=self._network_empty_name)
        except Exception as e:
            logger.warning(f"network outages: cannot fetch: {e}")
            return None
        if p is not None and not p.detail and not p.sets:
            logger.warning(f"network outages: {p.name} has no OUTAGEDETAIL or "
                           f"OUTAGECONSTRAINTSET rows; skipped")
            self._network_empty_name = p.name
            return None
        return p

    def _copy_constraints_to_readonly(self):
        """Atomically refresh constraints_readonly.duckdb for readers."""
        readonly_path = self.constraints_db_path.parent / 'constraints_readonly.duckdb'
        tmp_path = self.constraints_db_path.parent / 'constraints_readonly.duckdb.tmp'
        try:
            start = time.time()
            method = refresh_replica(self.constraints_db_path, readonly_path)
            logger.info(f'Copied constraints DB to read-only replica in {time.time() - start:.1f}s ({method})')
        except Exception as e:
            logger.error(f'Failed to copy constraints read-only replica: {e}')
            if tmp_path.exists():
                try:
                    tmp_path.unlink()
                except OSError:
                    pass

    def _check_new_duids(self, df: pd.DataFrame) -> List[str]:
        """Check for new DUIDs and auto-insert classified ones into duid_mapping."""
        new_duids = super()._check_new_duids(df)
        if new_duids and self.conn:
            self._auto_insert_duid_mapping(new_duids)
        return new_duids

    def _auto_insert_duid_mapping(self, new_duids: List[str]):
        """Insert auto-classified DUIDs into duid_mapping table."""
        rows = []
        for duid in new_duids:
            fuel, confidence = classify_duid_fuel(duid)
            if fuel in ('Unknown', 'Rooftop Solar', 'Distributed Gen'):
                continue
            if confidence == 'low':
                continue
            rows.append({
                'region': '',
                'site name': f'[auto-classified {datetime.now().strftime("%Y-%m-%d")}]',
                'owner': '',
                'duid': duid,
                'capacity_mw': 0.0,
                'storage_mwh': 0.0,
                'fuel': fuel,
            })

        if not rows:
            return

        insert_df = pd.DataFrame(rows)
        try:
            register(self.conn, '_new_duids', insert_df)
            try:
                col_list = ', '.join(f'"{c}"' for c in insert_df.columns)
                self.conn.execute(
                    f"INSERT INTO duid_mapping ({col_list}) "
                    f"SELECT {col_list} FROM _new_duids"
                )
                logger.info(
                    f"Auto-inserted {len(rows)} classified DUIDs into duid_mapping: "
                    + ", ".join(r['duid'] for r in rows)
                )
            finally:
                self.conn.unregister('_new_duids')
        except Exception as e:
            logger.error(f"Failed to auto-insert DUIDs into duid_mapping: {e}")

    def run_continuous(self, update_interval_minutes: float = 4.5):
        """Run continuous collection, releasing the DB lock between cycles.

        DuckDB holds an exclusive file lock while a write connection is open.
        By closing the connection during the sleep period, the dashboard and
        comparison scripts can read the database concurrently.
        """
        logger.info("Starting DuckDB continuous collection...")
        logger.info(f"Update interval: {update_interval_minutes} minutes")

        update_interval_seconds = update_interval_minutes * 60
        cycle_count = 0

        while True:
            try:
                cycle_count += 1
                logger.info(f"--- Cycle {cycle_count} ---")

                self._open_conn()
                results = self.run_single_update()

                if any(results.values()):
                    successful_types = [k for k, v in results.items() if v]
                    logger.info(f"Updated: {', '.join(successful_types)}")

            except duckdb.IOException as e:
                logger.error(f"DuckDB lock error in cycle {cycle_count}: {e}")
                # _open_conn already sent an alert if retries exhausted
            except Exception as e:
                logger.error(f"Error in monitoring loop: {e}")
                self._send_collector_alert(
                    f"AEMO collector unexpected error in cycle {cycle_count}: {e}",
                    issue_key='unexpected_error'
                )
            finally:
                self._close_conn()
                self._copy_to_readonly()

            # Alert plugins run once per cycle, AFTER the readonly
            # replica has been refreshed so plugins query a stable
            # snapshot via the readonly file (avoids DuckDB's "can't
            # mix read-only + read-write connections to the same
            # file" error). Dispatcher isolates exceptions itself,
            # but wrap in try/except for belt-and-braces.
            if self.dispatcher is not None:
                try:
                    readonly_path = self.db_path.parent / 'aemo_readonly.duckdb'
                    self.dispatcher.run_cycle(
                        db_path=str(readonly_path),
                        data_dir=self.data_path,
                    )
                except Exception:
                    logger.exception('Alert dispatcher cycle failed')

            logger.info(f"Waiting {update_interval_minutes} minutes for next cycle...")
            time.sleep(update_interval_seconds)

    def close(self):
        """Close DuckDB connection."""
        self._close_conn()
        logger.info("DuckDB connection closed")


def main():
    """Run the DuckDB collector."""
    import argparse

    # Set up dual logging: stdout + file
    log_format = '%(asctime)s %(levelname)s %(message)s'
    logging.basicConfig(level=logging.INFO, format=log_format)

    # Add file handler so logs persist regardless of how collector is started
    LOG_FILE.parent.mkdir(parents=True, exist_ok=True)
    file_handler = logging.FileHandler(str(LOG_FILE))
    file_handler.setFormatter(logging.Formatter(log_format))
    logging.getLogger().addHandler(file_handler)

    parser = argparse.ArgumentParser(description='DuckDB-backed AEMO collector')
    parser.add_argument('--once', action='store_true', help='Run single cycle then exit')
    parser.add_argument('--backfill', type=int, default=0,
                        help='Backfill mode: download last N files per type (default 5)')
    args = parser.parse_args()

    config = {}
    if args.backfill > 0:
        config['max_files_per_cycle'] = args.backfill
        logger.info(f"Backfill mode: downloading last {args.backfill} files per type")

    collector = DuckDBCollector(config=config)

    if args.once or args.backfill > 0:
        collector._open_conn()
        try:
            collector.run_single_update()
        finally:
            collector._close_conn()
            collector._copy_to_readonly()
        # Single-shot also fires the dispatcher cycle so manual runs
        # exercise the same code path as continuous mode.
        if collector.dispatcher is not None:
            try:
                readonly_path = collector.db_path.parent / 'aemo_readonly.duckdb'
                collector.dispatcher.run_cycle(
                    db_path=str(readonly_path),
                    data_dir=collector.data_path,
                )
            except Exception:
                logger.exception('Alert dispatcher cycle failed')
    else:
        collector.run_continuous()

    collector.close()


if __name__ == '__main__':
    main()
