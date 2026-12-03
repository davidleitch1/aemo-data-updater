"""Shared test fixtures."""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))


@pytest.fixture(autouse=True)
def _no_live_network_outages(monkeypatch):
    """Collectors built in tests must not fetch PUBLIC_NETWORK from nemweb. Tests that exercise
    outages set collector._network_get or pass get= explicitly."""
    from aemo_updater import network_outages

    def offline(url):
        raise OSError("network disabled in tests")

    monkeypatch.setattr(network_outages, "http_get", offline)
