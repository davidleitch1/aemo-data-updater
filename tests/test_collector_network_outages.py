"""The collector loads PUBLIC_NETWORK outage files itself, in its constraints step, so it is the
only regular writer of constraints.duckdb (the :07/:37 cron job collided with it about once a
day). Network and databases are faked / tmp files."""
import io
import sys
import zipfile
from pathlib import Path

import duckdb
import pytest

ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT / "src"))

from aemo_updater import network_outages as nout  # noqa: E402
from aemo_updater import constraints_store as cs  # noqa: E402
from aemo_updater.collectors import unified_collector_duckdb as ucd  # noqa: E402

NAME1 = "PUBLIC_NETWORK_20261124010000_0000000001.zip"
NAME2 = "PUBLIC_NETWORK_20261124020000_0000000002.zip"
T = "2026/11/24 00:00:00"


def netcsv(end1):
    return "\n".join([
        "C,NEMP.WORLD,NETWORK",
        "I,NETWORK,OUTAGEDETAIL,2,OUTAGEID,SUBSTATIONID,EQUIPMENTTYPE,EQUIPMENTID,STARTTIME,ENDTIME,OUTAGESTATUSCODE",
        f'D,NETWORK,OUTAGEDETAIL,2,"1","SS","LINE","L1","{T}","{end1}","APPR"',
        f'D,NETWORK,OUTAGEDETAIL,2,"2","SS","LINE","L2","{T}",,"APPR"',
        "I,NETWORK,OUTAGECONSTRAINTSET,1,OUTAGEID,GENCONSETID,STARTINTERVAL,ENDINTERVAL",
        f'D,NETWORK,OUTAGECONSTRAINTSET,1,"1","S1","{T}","{T}"',
        "C,END OF REPORT,9"])


def zipped(text):
    b = io.BytesIO()
    with zipfile.ZipFile(b, "w") as z:
        z.writestr("x.CSV", text)
    return b.getvalue()


class FakeNet:
    def __init__(self):
        self.names = [NAME1]
        self.files = {NAME1: zipped(netcsv("2026/11/25 00:00:00"))}
        self.urls = []
        self.fail = False

    def __call__(self, url):
        self.urls.append(url)
        if self.fail:
            raise OSError("nemweb down")
        if url == nout.DIR_URL:
            return "".join(f'<A HREF="/x/{n}">{n}</A>' for n in self.names).encode()
        return self.files[url.rsplit("/", 1)[-1]]


def make(tmp_path):
    c = ucd.DuckDBCollector(config={"data_path": str(tmp_path)})
    net = FakeNet()
    c._network_get = net
    c.get_latest_files = lambda url, pattern: []          # no new DispatchIS files
    return c, net


def q(db, sql):
    con = duckdb.connect(str(db), read_only=True)
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


def test_loads_new_outage_file_and_refreshes_replica(tmp_path):
    c, net = make(tmp_path)
    assert c.collect_and_store_constraints() is True
    assert q(c.constraints_db_path, "select count(*) from network_outagedetail") == [(2,)]
    assert (tmp_path / nout.STATE_NAME).read_text().strip() == NAME1
    ro = tmp_path / "constraints_readonly.duckdb"
    assert q(ro, "select count(*) from network_outageconstraintset") == [(1,)]


def test_unchanged_file_does_not_open_db(tmp_path):
    c, net = make(tmp_path)
    c.collect_and_store_constraints()
    mtime, n = c.constraints_db_path.stat().st_mtime_ns, len(net.urls)
    assert c.collect_and_store_constraints() is False
    assert c.constraints_db_path.stat().st_mtime_ns == mtime
    assert net.urls[n:] == [nout.DIR_URL]                  # listing only, no download


def test_newer_file_replaces_that_outage(tmp_path):
    c, net = make(tmp_path)
    c.collect_and_store_constraints()
    net.names.append(NAME2)
    net.files[NAME2] = zipped(netcsv("2026/11/30 00:00:00"))
    assert c.collect_and_store_constraints() is True
    assert q(c.constraints_db_path,
             "select day(endtime) from network_outagedetail where outageid = 1") == [(30,)]
    assert (tmp_path / nout.STATE_NAME).read_text().strip() == NAME2


def test_network_error_is_quiet_and_retried(tmp_path):
    c, net = make(tmp_path)
    net.fail = True
    assert c.collect_and_store_constraints() is False
    assert not (tmp_path / nout.STATE_NAME).exists()
    net.fail = False
    assert c.collect_and_store_constraints() is True


def test_failed_upsert_is_retried_next_cycle(tmp_path, monkeypatch):
    c, net = make(tmp_path)

    def boom(*a, **k):
        raise RuntimeError("write failed")

    monkeypatch.setattr(cs, "upsert_outages", boom)
    assert c.collect_and_store_constraints() is False
    assert not (tmp_path / nout.STATE_NAME).exists()
    monkeypatch.undo()
    assert c.collect_and_store_constraints() is True
    assert (tmp_path / nout.STATE_NAME).read_text().strip() == NAME1


def test_empty_file_not_redownloaded_every_cycle(tmp_path):
    c, net = make(tmp_path)
    net.files[NAME1] = zipped("C,nothing")
    assert c.collect_and_store_constraints() is False
    n = len(net.urls)
    assert c.collect_and_store_constraints() is False
    assert net.urls[n:] == [nout.DIR_URL]
    assert not (tmp_path / nout.STATE_NAME).exists()


def test_script_and_module_share_state_name():
    sys.path.insert(0, str(ROOT / "scripts"))
    import refresh_network_outages as rn
    assert rn.STATE_NAME == nout.STATE_NAME and rn.DIR_URL == nout.DIR_URL
