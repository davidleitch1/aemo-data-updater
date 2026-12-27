"""DuckDB 2.0 refuses register() while an earlier result on the connection is part-read; and
nemweb's certificate chain needs certifi's roots (the system bundle lacks its root since 15 Dec 2026)."""
import re
import ssl
from pathlib import Path

import certifi
import duckdb
import pandas as pd

from aemo_updater import network_outages as no
from aemo_updater.db import register

ROOT = Path(__file__).resolve().parent.parent
REAL_HTTP_GET = no.http_get      # conftest replaces the attribute for each test


def test_register_after_part_read_result():
    con = duckdb.connect()
    con.execute("CREATE TABLE z AS SELECT range a FROM range(5000)")
    con.execute("SELECT * FROM z").fetchone()
    register(con, "d", pd.DataFrame({"a": [1, 2]}))
    assert con.execute("SELECT sum(a) FROM d").fetchall() == [(3,)]


def test_register_inside_transaction_keeps_it_open():
    con = duckdb.connect()
    con.execute("CREATE TABLE z (a INTEGER)")
    con.execute("BEGIN")
    con.execute("INSERT INTO z VALUES (1)")
    con.execute("SELECT count(*) FROM z").fetchone()
    register(con, "d", pd.DataFrame({"a": [2]}))
    con.execute("ROLLBACK")
    assert con.execute("SELECT count(*) FROM z").fetchall() == [(0,)]


def test_no_direct_register_calls():
    bad = []
    for d in ("src", "scripts"):
        for p in (ROOT / d).rglob("*.py"):
            if p.name == "db.py":
                continue
            bad += [f"{p.name}:{i}" for i, l in enumerate(p.read_text().split("\n"), 1)
                    if re.search(r"\b(con|conn)\.register\(", l)]
    assert bad == []


def test_http_get_uses_certifi_roots(monkeypatch):
    seen = {}

    class R:
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def read(self): return b"x"

    def fake(req, timeout=None, context=None):
        seen["ctx"] = context
        return R()

    monkeypatch.setattr(no.urllib.request, "urlopen", fake)
    assert REAL_HTTP_GET("https://example.invalid/") == b"x"
    want = ssl.create_default_context(cafile=certifi.where()).cert_store_stats()["x509_ca"]
    assert isinstance(seen["ctx"], ssl.SSLContext)
    assert seen["ctx"].cert_store_stats()["x509_ca"] == want
    assert seen["ctx"].verify_mode == ssl.CERT_REQUIRED
