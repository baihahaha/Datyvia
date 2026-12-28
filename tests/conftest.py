import os
import shutil
import subprocess
import tempfile
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from memory_plugin import MemoryPlugin

from datyvia.api.app import create_app
from datyvia.connector.registry import PluginRegistry
from datyvia.core.models import AssetDescriptor
from datyvia.platform.runtime import Runtime

SECRET = "hunter2-very-secret"


class World:
    """A running platform with one administrator and the memory plug-in."""

    def __init__(self, home, plugins=None):
        self.plugin = MemoryPlugin()
        env = home / "test.env"
        env.write_text(f"MEM_PASSWORD='{SECRET}'\n")
        self.rt = Runtime(home / "state", env, PluginRegistry(plugins or {"memory": self.plugin}))
        self.http = TestClient(create_app(self.rt, scheduler=False))
        _, self.admin = self.rt.identity.create("root", "user", is_admin=True)

    def call(self, method, path, token=None, status=200, **kw):
        r = self.http.request(method, "/v1" + path, headers={"Authorization": f"Bearer {token or self.admin}",
                                                              **kw.pop("headers", {})}, **kw)
        assert r.status_code == status, r.text
        return r.json() if r.content else None

    def source(self, *assets, name="mem"):
        self.plugin.assets = [AssetDescriptor(kind="container", path=["s"]), *assets]
        sid = self.call("POST", "/sources", status=201, json={
            "name": name, "plugin": "memory", "secrets": {"password": "env:MEM_PASSWORD"}})["source_id"]
        self.call("POST", f"/sources/{sid}/scan")
        return sid

    def id(self, *path, source="mem"):
        return self.call("POST", "/resolve", json={"source": source, "path": list(path)})["asset_id"]

    def principal(self, name, kind="service"):
        r = self.call("POST", "/principals", status=201, json={"name": name, "kind": kind})
        return r["principal_id"], r["token"]

    def grant(self, principal, privilege, target, status=201):
        return self.call("POST", "/grants", status=status, json={
            "principal_id": principal, "privilege": privilege, "target_id": target})

    def events(self, after=0):
        return [c["type"] for c in self.call("GET", f"/changes?after={after}")["changes"]]


@pytest.fixture
def world(tmp_path):
    w = World(tmp_path)
    yield w
    w.rt.close()


@pytest.fixture(scope="session")
def pg_dsn():
    """A throwaway Postgres server on a private socket, with no network port."""
    if not shutil.which("initdb"):
        # CI sets this, so a missing server fails there instead of hiding the tests.
        if os.environ.get("DATYVIA_REQUIRE_POSTGRES"):
            pytest.fail("Postgres server binaries are required here but not installed")
        pytest.skip("Postgres server binaries are not installed")
    home = Path(tempfile.mkdtemp(prefix="dty", dir="/tmp"))  # socket paths must be short
    data = home / "d"
    subprocess.run(["initdb", "-D", data, "-U", "owner", "-A", "trust", "--no-sync", "-E", "UTF8", "--locale=C"],
                   check=True, capture_output=True)
    subprocess.run(["pg_ctl", "-D", data, "-w", "-o", f"-k {home} -c listen_addresses='' -F", "-l", home / "log", "start"],
                   check=True, capture_output=True)
    try:
        yield f"postgresql://owner@/postgres?host={home}"
    finally:
        subprocess.run(["pg_ctl", "-D", data, "-m", "immediate", "stop"], capture_output=True)
        shutil.rmtree(home)
