"""Object stores with the S3 interface: AWS S3, SeaweedFS and similar."""

from __future__ import annotations

import hashlib
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any
from urllib.parse import urlsplit

import botocore.session
from botocore.config import Config
from botocore.exceptions import (BotoCoreError, ClientError, ConnectionError, ConnectTimeoutError, HTTPClientError,
                                 ReadTimeoutError)

from ..core.errors import (DatyviaError, InvalidRequest, LimitExceeded, NotFound, SourceDenied, SourceError,
                           SourceTimeout, SourceUnavailable, StaleMetadata)
from ..core.models import (AssetDescriptor, Capabilities, Content, DiscoveryPage, Item, ItemPage, ItemRequest, Limits,
                           ListItemsRequest, OperationCapability, ResolvedAsset, plain_key)
from ..core.plugin import Manifest, Plugin, Session

CHUNK = 64 * 1024
MAX_SCOPES = 200
DENIED = {"AccessDenied", "403", "InvalidAccessKeyId", "SignatureDoesNotMatch", "ExpiredToken", "InvalidToken",
          "AllAccessDisabled", "AccountProblem"}
AFTER_ALL = chr(0x10FFFF)  # sorts after nearly every key that continues a prefix


class S3Plugin(Plugin):
    manifest = Manifest(
        name="s3", version="0.1.0", contract_version=3, description="S3-compatible object stores",
        secrets={"access_key_id": "Access key ID", "secret_access_key": "Secret access key"},
        config={"scopes": "What to catalog, separated by commas: a bucket, or bucket/prefix/ for part of one",
                "endpoint": "Server address. Leave out for AWS",
                "region": "Region, us-east-1 by default"},
        capabilities={"list": OperationCapability(pagination=True, max_results=1000),
                      "stat": OperationCapability(), "download": OperationCapability()})

    def validate_config(self, config: dict[str, Any]) -> None:
        _scopes(config)
        _endpoint(config)

    def target(self, config: dict[str, Any], secrets: dict[str, str]) -> Any:
        return _server(_endpoint(config), config.get("region") or "us-east-1")

    def connect(self, config: dict[str, Any], secrets: dict[str, str]) -> Session:
        return S3Session(_scopes(config), _endpoint(config), config.get("region") or "us-east-1", secrets)

    def capabilities(self, asset: AssetDescriptor) -> Capabilities:
        return dict(self.manifest.capabilities) if "storage" in asset.facets else {}


def _scopes(config: dict[str, Any]) -> dict[str, list[str]]:
    """Prefixes per bucket, sorted, so an outer prefix comes before those inside it."""
    given = config.get("scopes") or ""
    parts = [s.strip() for s in given.split(",")] if isinstance(given, str) else given
    if not isinstance(parts, list) or not parts or not all(isinstance(p, str) and p for p in parts):
        raise InvalidRequest("scopes must name at least one bucket, or bucket/prefix/")
    if len(parts) > MAX_SCOPES:
        raise InvalidRequest(f"at most {MAX_SCOPES} scopes are supported")
    result: dict[str, set[str]] = {}
    for part in parts:
        bucket, _, prefix = part.partition("/")
        if not bucket or (prefix and (not prefix.endswith("/") or plain_key(prefix) != prefix)):
            raise InvalidRequest(f"'{part}' is not valid. Use bucket or bucket/prefix/, ending with a slash")
        result.setdefault(bucket, set()).add(prefix)
    return {b: sorted(p) for b, p in sorted(result.items())}


def _endpoint(config: dict[str, Any]) -> str | None:
    endpoint = config.get("endpoint") or None
    if endpoint is None:
        return None
    url = urlsplit(endpoint) if isinstance(endpoint, str) else None
    if url is None or url.username or not url.hostname or not (
            url.scheme == "https" or (url.scheme == "http" and url.hostname in ("127.0.0.1", "localhost", "::1"))):
        raise InvalidRequest("the endpoint must start with https://. Plain http:// is allowed on this computer only")
    return endpoint


def _server(endpoint: str | None, region: str) -> str:
    return endpoint or f"aws:{region}"


@contextmanager
def _errors() -> Iterator[None]:
    try:
        yield
    except ClientError as e:
        code = str(e.response.get("Error", {}).get("Code", ""))
        status = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0)
        if code == "NoSuchBucket":
            raise StaleMetadata("the bucket no longer exists. Rescan the source.",
                                details={"reason": "source_changed"}) from e
        if code == "NoSuchKey" or status == 404:
            raise NotFound("no such item") from e
        if code in DENIED or status == 403:
            raise SourceDenied("the configured access key may not do this") from e
        if status == 412:
            raise StaleMetadata("the item has changed since it was listed", details={"reason": "item_changed"}) from e
        if code in ("SlowDown", "Throttling", "TooManyRequests") or status == 429:
            raise LimitExceeded("the object store asks for fewer requests", retry_after=10) from e
        if status == 503:
            raise SourceUnavailable("the object store is not available", retry_after=10) from e
        if 400 <= status < 500:
            raise InvalidRequest(f"the object store rejected the request: {code}") from e
        raise SourceError(f"object store error: {code or status}") from e
    except (ReadTimeoutError, ConnectTimeoutError) as e:
        raise SourceTimeout("the object store did not answer in time") from e
    except (HTTPClientError, ConnectionError) as e:
        raise SourceUnavailable("the connection to the object store failed", retry_after=10) from e
    except BotoCoreError as e:
        raise SourceError(f"object store client error: {type(e).__name__}") from e


class S3Session(Session):
    def __init__(self, scopes: dict[str, list[str]], endpoint: str | None, region: str, secrets: dict[str, str]):
        self._scopes = scopes
        # Part of each native ID, so the same bucket name on another server is another asset.
        self._server = hashlib.sha256(_server(endpoint, region).encode()).hexdigest()[:12]
        self._s3 = botocore.session.Session().create_client(
            "s3", endpoint_url=endpoint, region_name=region, aws_access_key_id=secrets["access_key_id"],
            aws_secret_access_key=secrets["secret_access_key"],
            config=Config(connect_timeout=10, read_timeout=Limits().timeout_seconds, retries={"total_max_attempts": 2},
                          response_checksum_validation="when_required",
                          s3={"addressing_style": "path" if endpoint else "auto"}))

    def close(self) -> None:
        self._s3.close()

    # --- metadata ---

    def check(self) -> dict[str, Any]:
        reachable = sum(self._reachable(b, p) for b, prefixes in self._scopes.items() for p in prefixes)
        return {"scopes_found": reachable,
                "warnings": ["Datyvia cannot tell whether this key can also write. Use one that can only list and read."]}

    def _reachable(self, bucket: str, prefix: str) -> bool:
        """One request, however many objects there are. An empty prefix still counts."""
        try:
            with _errors():
                self._s3.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1)
            return True
        except StaleMetadata:
            return False

    def discover(self, cursor: str | None) -> DiscoveryPage:
        """Buckets and prefixes that were configured. Objects are never cataloged."""
        assets = []
        for bucket, prefixes in self._scopes.items():
            if not all([self._reachable(bucket, p) for p in prefixes]):
                continue  # the bucket is gone, so its assets become missing
            if "" not in prefixes:
                assets.append(AssetDescriptor(kind="container", path=[bucket], native_id=self._id(bucket)))
            for prefix in prefixes:
                outer = [p for p in prefixes if p and prefix.startswith(p)]
                assets.append(AssetDescriptor(
                    kind="object_group" if prefix else "object_store", path=[bucket, *outer],
                    native_id=self._id(bucket, prefix), facets={"storage": {"container": bucket, "prefix": prefix}}))
        return DiscoveryPage(assets=assets)

    def _id(self, bucket: str, prefix: str = "") -> str:
        return f"{self._server}:{bucket}/{prefix}"

    # --- items ---

    def list_items(self, asset: ResolvedAsset, req: ListItemsRequest, limits: Limits) -> ItemPage:
        """The cursor is the last key returned. S3 lists keys in order, so a
        reserved prefix is skipped in one step, however many keys it holds."""
        storage = asset.facets["storage"]
        prefix, after, items = req.prefix or storage["prefix"], req.cursor or "", []
        while True:
            with _errors():
                page = self._s3.list_objects_v2(
                    Bucket=storage["container"], Prefix=prefix, MaxKeys=min(1000, req.limit + 1),
                    **({"StartAfter": after} if after else {}))
            found = page.get("Contents", [])
            for entry in found:
                key = entry["Key"]
                if asset.owns(key):
                    if len(items) == req.limit:
                        return ItemPage(items=items, next_cursor=items[-1].key)
                    items.append(_item(key, entry, entry.get("Size")))
                if key <= after:  # or this could go on forever
                    raise SourceError("the object store does not list keys in order")
                after = key
                hidden = next((r for r in asset.reserved if key.startswith(r)), None)
                # A key can sort even after that, if it continues with the last character there is.
                if hidden is not None and key < hidden + AFTER_ALL:
                    after = hidden + AFTER_ALL
                    break
            else:
                if not page.get("IsTruncated") or not found:
                    return ItemPage(items=items)

    def stat_item(self, asset: ResolvedAsset, req: ItemRequest, limits: Limits) -> Item:
        with _errors():
            head = self._s3.head_object(**self._target(asset, req))
        return _item(req.key, head, head.get("ContentLength"))

    def open_item(self, asset: ResolvedAsset, req: ItemRequest, limits: Limits) -> Content:
        with _errors():
            found = self._s3.get_object(**self._target(asset, req))
        body = found["Body"]

        def chunks() -> Iterator[bytes]:
            try:
                with _errors():
                    yield from body.iter_chunks(CHUNK)
            except DatyviaError:
                raise
            except Exception as e:
                raise SourceUnavailable("the connection to the object store broke off") from e
        return Content(_item(req.key, found, found.get("ContentLength")), chunks(), body.close)

    @staticmethod
    def _target(asset: ResolvedAsset, req: ItemRequest) -> dict[str, str]:
        return {"Bucket": asset.facets["storage"]["container"], "Key": req.key,
                **({"IfMatch": req.version} if req.version else {})}


def _item(key: str, facts: dict[str, Any], size: int | None) -> Item:
    modified = facts.get("LastModified")
    return Item(key=key, size=size, modified_at=modified.isoformat() if modified else None,
                version=facts.get("ETag"), content_type=facts.get("ContentType"))
