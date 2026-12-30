"""The connector plug-in contract (architecture section 5.2).

A plug-in is two classes. `Plugin` describes the source type and works out what
each asset supports. `Session` is an open connection that does the work.

Plug-ins never make permission decisions. They must reject what they cannot do,
because silently ignoring a filter would return wrong data.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any, ClassVar

from pydantic import BaseModel

from .errors import UnsupportedCapability
from .models import (
    AssetDescriptor,
    Capabilities,
    Content,
    DiscoveryPage,
    Item,
    ItemPage,
    ItemRequest,
    Limits,
    LineagePair,
    ListItemsRequest,
    NativeQueryRequest,
    ProfileRequest,
    ReadRequest,
    ResolvedAsset,
    ResultPage,
    RetrieveRequest,
    SampleRequest,
    SearchRequest,
)

# 2: native properties must be declared, and standard facets are validated.
# 3: facet values must have the exact type, a plug-in's own facets are refused,
#    and `verify_identity` asks a plug-in to notice a replaced asset.
CONTRACT_VERSION = 3


class Manifest(BaseModel):
    name: str
    version: str
    # The version the plug-in was written for. It has no default, because one
    # would always match and hide an outdated plug-in.
    contract_version: int
    description: str
    # Names a source registration must supply, with a short explanation of each.
    secrets: dict[str, str]
    config: dict[str, str] = {}
    # Native properties that discovery may return. Everyone who may browse an
    # asset can see them, so they must not hold values from the data.
    native_properties: dict[str, str] = {}
    # The most that any asset of this source type can support.
    capabilities: Capabilities


class Session(ABC):
    """An open connection to one source. Must be safe to use from many threads."""

    @abstractmethod
    def check(self) -> dict[str, Any]:
        """Test the connection. Return facts and warnings about the account."""

    @abstractmethod
    def discover(self, cursor: str | None) -> DiscoveryPage:
        """Return one page of assets, parents before children. Raise on any
        failure, so that a partial scan is never mistaken for a complete one."""

    def close(self) -> None:
        pass

    def extract_lineage(self) -> list[LineagePair]:
        return []

    def read(self, asset: AssetDescriptor, req: ReadRequest, limits: Limits) -> ResultPage:
        raise UnsupportedCapability("read is not supported")

    def search(self, asset: AssetDescriptor, req: SearchRequest, limits: Limits) -> ResultPage:
        raise UnsupportedCapability("search is not supported")

    def retrieve(self, asset: AssetDescriptor, req: RetrieveRequest, limits: Limits) -> ResultPage:
        raise UnsupportedCapability("retrieve is not supported")

    def sample(self, asset: AssetDescriptor, req: SampleRequest, limits: Limits) -> ResultPage:
        raise UnsupportedCapability("sample is not supported")

    def profile(self, asset: AssetDescriptor, req: ProfileRequest, limits: Limits) -> ResultPage:
        raise UnsupportedCapability("profile is not supported")

    # Object stores. `asset.owns(key)` decides which items belong to the asset:
    # a listing must leave out all others, including from its cursor.

    def list_items(self, asset: ResolvedAsset, req: ListItemsRequest, limits: Limits) -> ItemPage:
        raise UnsupportedCapability("list is not supported")

    def stat_item(self, asset: ResolvedAsset, req: ItemRequest, limits: Limits) -> Item:
        raise UnsupportedCapability("stat is not supported")

    def open_item(self, asset: ResolvedAsset, req: ItemRequest, limits: Limits) -> Content:
        """Open the item without reading its content yet."""
        raise UnsupportedCapability("download is not supported")

    def native_query(self, req: NativeQueryRequest, limits: Limits) -> ResultPage:
        raise UnsupportedCapability("native_query is not supported")


class Plugin(ABC):
    manifest: ClassVar[Manifest]

    def validate_config(self, config: dict[str, Any]) -> None:
        """Raise InvalidRequest for settings that can never work. Must not contact the source."""

    def target(self, config: dict[str, Any], secrets: dict[str, str]) -> Any:
        """The place these settings lead to, as JSON values, without what may change
        there, such as a password. If it differs, every asset counts as replaced.

        By default any change is a new place, which is safe but strict. Must not
        contact the source. Only a hash of the answer is kept."""
        return [config, secrets]

    @abstractmethod
    def connect(self, config: dict[str, Any], secrets: dict[str, str]) -> Session:
        """Create a session. Should not contact the source until it is used."""

    @abstractmethod
    def capabilities(self, asset: AssetDescriptor) -> Capabilities:
        """What this asset supports, judged from what discovery recorded.

        Must not contact the source: consumers ask this often, and a suspended
        source should not wake up just to answer it.
        """
