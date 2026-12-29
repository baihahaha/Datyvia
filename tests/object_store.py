"""A throwaway S3-compatible server (SeaweedFS), reachable from this machine only."""

import json
import socket
import subprocess
import time
from contextlib import contextmanager
from pathlib import Path

import botocore.session
from botocore.config import Config

READER = {"access_key_id": "reader", "secret_access_key": "reader-secret"}
OWNER = {"access_key_id": "owner", "secret_access_key": "owner-secret"}


def client(endpoint, who):
    return botocore.session.Session().create_client(
        "s3", endpoint_url=endpoint, region_name="us-east-1", aws_access_key_id=who["access_key_id"],
        aws_secret_access_key=who["secret_access_key"],
        config=Config(s3={"addressing_style": "path"}, retries={"total_max_attempts": 1}))


def _ports(n):
    """Free ports whose usual gRPC partner, 10000 higher, is free as well."""
    held, ports = [], []
    while len(ports) < n:
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        held.append(s)
        ports.append(s.getsockname()[1])
    for s in held:
        s.close()
    return ports


@contextmanager
def running(binary, home):
    """Yield the endpoint. `reader` may only list and read, as Datyvia's account should."""
    identity = lambda name, who, actions: {"name": name, "actions": actions, "credentials": [
        {"accessKey": who["access_key_id"], "secretKey": who["secret_access_key"]}]}
    (home / "s3.json").write_text(json.dumps({"identities": [
        identity("owner", OWNER, ["Admin", "Read", "Write", "List"]), identity("reader", READER, ["Read", "List"])]}))
    (home / "data").mkdir()
    names = ("master.port", "master.port.grpc", "volume.port", "volume.port.grpc", "filer.port", "filer.port.grpc",
             "s3.port", "s3.port.grpc")
    ports = dict(zip(names, _ports(len(names))))
    with open(home / "log", "wb") as log:
        process = subprocess.Popen(
            [binary, "server", "-s3", "-ip=127.0.0.1", "-ip.bind=127.0.0.1", f"-dir={home / 'data'}",
             f"-s3.config={home / 's3.json'}", "-s3.port.iceberg=0", "-s3.port.lance=0", "-volume.max=20",
             "-master.volumeSizeLimitMB=64", *(f"-{k}={v}" for k, v in ports.items())],
            cwd=home, stdout=log, stderr=log)
    try:
        endpoint = f"http://127.0.0.1:{ports['s3.port']}"
        owner, deadline = client(endpoint, OWNER), time.monotonic() + 40
        while True:
            try:
                owner.create_bucket(Bucket="ready")
                owner.put_object(Bucket="ready", Key="x", Body=b"x")
                break
            except Exception:
                if process.poll() is not None or time.monotonic() > deadline:
                    raise RuntimeError("SeaweedFS did not start: " + (home / "log").read_text()[-2000:])
                time.sleep(0.2)
        yield endpoint
    finally:
        process.kill()  # nothing here is worth a slow, clean shutdown
        process.wait()
        for port in ports.values():  # it leaves its sockets behind
            for left in Path("/tmp").glob(f"seaweedfs-*-{port}.sock"):
                left.unlink()
