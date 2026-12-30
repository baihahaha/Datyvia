"""A throwaway Trino server in a container, reachable from this machine only.

It keeps Iceberg tables in its own temporary folder. `owner` may do anything;
`reader` may only read, and cannot see `shop.hidden`.
"""

import json
import subprocess
import time
from contextlib import contextmanager

import httpx

IMAGE = "trinodb/trino:484"
FILES = {
    "config.properties": "coordinator=true\nnode-scheduler.include-coordinator=true\nhttp-server.http.port=8080\n"
                         "discovery.uri=http://localhost:8080\nquery.max-memory=400MB\n",
    "node.properties": "node.environment=test\nnode.data-dir=/data/trino\n",
    "jvm.config": "-server\n-Xmx1G\n-XX:+UseG1GC\n-XX:TieredStopAtLevel=1\n-Djdk.attach.allowAttachSelf=true\n",
    "log.properties": "io.trino=WARN\n",
    "access-control.properties": "access-control.name=file\nsecurity.config-file=/etc/dty/rules.json\n",
    "catalog/lake.properties": "connector.name=iceberg\niceberg.catalog.type=TESTING_FILE_METASTORE\n"
                               "hive.metastore.catalog.dir=local:///\nfs.local.enabled=true\nlocal.location=/tmp\n",
    "catalog/other.properties": "connector.name=memory\n",
    "rules.json": json.dumps({
        "catalogs": [{"user": "owner", "allow": "all"}, {"user": "reader", "allow": "read-only"}],
        "schemas": [{"user": "owner", "owner": True}, {"owner": False}],
        "tables": [{"user": "owner", "privileges": ["SELECT", "INSERT", "DELETE", "UPDATE", "OWNERSHIP", "GRANT_SELECT"]},
                   {"user": "reader", "catalog": "lake", "schema": "shop", "table": "hidden", "privileges": []},
                   {"user": "reader", "privileges": ["SELECT"]}]}),
}


def _docker(*args):
    return subprocess.run(["docker", *args], check=True, capture_output=True, text=True).stdout.strip()


def missing():
    """Why the server cannot run here, or None. The image is large, so tests never download it."""
    try:
        _docker("image", "inspect", IMAGE)
    except FileNotFoundError:
        return "Docker is not installed"
    except subprocess.CalledProcessError:
        return f"Docker is not running, or {IMAGE} was not pulled"
    return None


def execute(address, *statements):
    """Run statements as the owner."""
    rows = []
    with httpx.Client(headers={"X-Trino-User": "owner", "X-Trino-Catalog": "lake"}, timeout=60) as http:
        for text in statements:
            rows, page = [], http.post(f"http://{address}/v1/statement", content=text.encode()).json()
            while True:
                assert "error" not in page, f"{text}: {page['error']['message']}"
                rows += page.get("data") or []
                if "nextUri" not in page:
                    break
                page = http.get(page["nextUri"]).json()
    return rows


@contextmanager
def running(home):
    """Yield the address."""
    for name, text in FILES.items():
        file = home / "etc" / name
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(text)
        file.chmod(0o644)
    container = _docker("create", "--memory", "2g", "-p", "127.0.0.1::8080", "--label", "datyvia-test", IMAGE,
                        "/usr/lib/trino/bin/launcher", "run", "--etc-dir", "/etc/dty")
    try:
        _docker("cp", str(home / "etc"), f"{container}:/etc/dty")
        _docker("start", container)
        address, deadline = "127.0.0.1:" + _docker("port", container, "8080").splitlines()[0].rsplit(":", 1)[1], time.monotonic() + 90
        while True:
            try:
                if httpx.get(f"http://{address}/v1/info", timeout=2).json()["starting"] is False:
                    execute(address, "SELECT 1")
                    break
            except (httpx.HTTPError, ValueError, AssertionError):
                pass
            if time.monotonic() > deadline:
                raise RuntimeError("Trino did not start: " + _docker("logs", "--tail", "40", container))
            time.sleep(0.3)
        yield address
    finally:
        _docker("rm", "-f", container)
