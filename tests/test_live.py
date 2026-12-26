"""Read-only checks against the real sources in .env. Run with: pytest -m live

They print no data and write nothing to the sources.
"""

import warnings
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from conformance import check_asset, check_discovery, discover_all
from dotenv import dotenv_values

from datyvia.core.errors import SourceDenied
from datyvia.core.models import Limits, SearchRequest
from datyvia.plugins.astra import AstraPlugin
from datyvia.plugins.postgres import PostgresPlugin

pytestmark = pytest.mark.live
ENV = dotenv_values(Path(__file__).parent.parent / ".env", interpolate=False)
SOURCES = {
    "postgres": (PostgresPlugin, {"dsn": "NEON_DATABASE_URL"}),
    "astra": (AstraPlugin, {"endpoint": "ASTRA_DB_API_ENDPOINT", "token": "ASTRA_DB_APPLICATION_TOKEN"}),
}


@pytest.fixture(scope="module", params=SOURCES)
def live(request):
    make, names = SOURCES[request.param]
    if not all(ENV.get(n) for n in names.values()):
        pytest.skip("not configured in .env")
    plugin = make()
    session = plugin.connect({}, {k: ENV[n] for k, n in names.items()})
    yield plugin, session, discover_all(session)
    session.close()


def test_live_conformance(live):
    plugin, session, assets = live
    session.check()
    check_discovery(plugin, assets)
    readable = [a for a in assets if "read" in plugin.capabilities(a)]
    assert readable
    # Assets are independent, and sessions must be thread-safe, so check a few at once.
    with ThreadPoolExecutor(5) as pool:
        jobs = [(a, pool.submit(check_asset, plugin, session, a)) for a in readable]
    results = {"/".join(a.path): j.exception() for a, j in jobs}
    denied = [name for name, e in results.items() if isinstance(e, SourceDenied)]
    if denied:  # a real limit of the configured account, not a plug-in fault
        warnings.warn(f"the source account may not read: {', '.join(denied)}", stacklevel=1)
    assert not {n: str(e) for n, e in results.items() if e and n not in denied}
    assert len(denied) < len(readable)


def test_live_vector_search(live):
    plugin, session, assets = live
    vector = [a for a in assets if "vector" in getattr(plugin.capabilities(a).get("search"), "modes", [])]
    if not vector:
        pytest.skip("no vector collections")
    for asset in vector:
        size = plugin.capabilities(asset)["search"].vector_dimension
        page = session.search(asset, SearchRequest(mode="vector", vector=[0.01] * size, limit=3), Limits())
        assert len(page.rows) <= 3 and all(isinstance(r[-1], (int, float)) for r in page.rows)
