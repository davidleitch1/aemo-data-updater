"""Network outages from the newest PUBLIC_NETWORK file on nemweb.

Reads https://nemweb.com.au/Reports/Current/Network/, takes the newest PUBLIC_NETWORK_*.zip and
parses its D,NETWORK,OUTAGEDETAIL and D,NETWORK,OUTAGECONSTRAINTSET rows for
constraints_store.upsert_outages. The last file name applied is kept in network_outages_last.txt
beside constraints.duckdb.

Since 3 Dec 2026 the collector applies new files in its constraints step (fetching here, outside
the database lock, then writing in the same connection as the DispatchIS rows), so it is the only
regular writer of constraints.duckdb. scripts/refresh_network_outages.py remains for manual runs.
"""
from __future__ import annotations

import csv
import io
import re
import ssl
import urllib.request
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, List, Optional

import certifi

DIR_URL = "https://nemweb.com.au/Reports/Current/Network/"
UA = "Mozilla/5.0"
STATE_NAME = "network_outages_last.txt"


def http_get(url: str, timeout: float = 120) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    # certifi's roots: the system bundle lacks the root nemweb has used since 15 Dec 2026
    ctx = ssl.create_default_context(cafile=certifi.where())
    with urllib.request.urlopen(req, timeout=timeout, context=ctx) as r:
        return r.read()


def newest_name(listing_html: str) -> Optional[str]:
    names = sorted(set(re.findall(r"(PUBLIC_NETWORK_[A-Za-z0-9_]+\.zip)", listing_html, flags=re.I)))
    return names[-1] if names else None


def parse_network_csv(content: bytes) -> tuple[list[dict], list[dict]]:
    """(detail_rows, constraintset_rows) as dicts with lowercase keys; empty strings become None."""
    cols: dict[str, list[str]] = {}
    out = {"OUTAGEDETAIL": [], "OUTAGECONSTRAINTSET": []}
    for rec in csv.reader(io.StringIO(content.decode("utf-8", errors="replace"))):
        if len(rec) < 4 or rec[1] != "NETWORK" or rec[2] not in out:
            continue
        if rec[0] == "I":
            cols[rec[2]] = [c.lower() for c in rec[4:]]
        elif rec[0] == "D" and rec[2] in cols:
            out[rec[2]].append({c: (v if v != "" else None) for c, v in zip(cols[rec[2]], rec[4:])})
    return out["OUTAGEDETAIL"], out["OUTAGECONSTRAINTSET"]


@dataclass
class Pending:
    name: str
    detail: List[dict]
    sets: List[dict]


def last_applied(state_path: Path) -> Optional[str]:
    return state_path.read_text().strip() if state_path.exists() else None


def mark_applied(state_path: Path, name: str) -> None:
    state_path.write_text(name + "\n")


def fetch_pending(state_path: Path, get: Callable[[str], bytes] = http_get,
                  skip: Optional[str] = None) -> Optional[Pending]:
    """The newest file and its rows if it differs from the last applied (and from ``skip``);
    None if there is nothing new. Network errors raise. Never touches the database."""
    name = newest_name(get(DIR_URL).decode("latin1"))
    if name is None:
        raise ValueError("no PUBLIC_NETWORK file listed")
    if name == last_applied(Path(state_path)) or name == skip:
        return None
    blob = get(DIR_URL + name)
    with zipfile.ZipFile(io.BytesIO(blob)) as z:
        csv_name = next(n for n in z.namelist() if n.lower().endswith(".csv"))
        detail, sets = parse_network_csv(z.read(csv_name))
    return Pending(name, detail, sets)
