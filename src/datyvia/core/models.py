"""Shared contracts: assets, capabilities, requests and results.

Every plug-in and consumer depends on this module, so it knows nothing about
any particular source.
"""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

FilterOp = Literal["eq", "ne", "gt", "gte", "lt", "lte", "in", "is_null"]
MAX_PAGE = 1000


class Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


# --- Assets -----------------------------------------------------------------


class AssetDescriptor(BaseModel):
    """What a plug-in reports about one asset during discovery.

    This is metadata only. Anyone who may browse the asset can see all of it, so
    it must never hold values from the data itself. `core.metadata` checks every
    scan against the contract.
    """

    kind: str
    path: list[str]
    native_id: str | None = None
    facets: dict[str, dict[str, Any]] = Field(default_factory=dict)
    native_properties: dict[str, Any] = Field(default_factory=dict)

    @property
    def name(self) -> str:
        return self.path[-1]

    def schema_fields(self) -> list[dict[str, Any]] | None:
        """Declared fields, or None when the source declares no schema."""
        schema = self.facets.get("schema")
        return schema["fields"] if schema and schema.get("origin") == "declared" else None

    def primary_key(self) -> list[str]:
        return self.facets.get("constraints", {}).get("primary_key", [])


class ResolvedAsset(AssetDescriptor):
    """A cataloged asset, with the lifecycle state known when it was resolved."""

    asset_id: str
    status: str
    generation: int
    schema_version: int
    # Set for sensitive assets. The plug-in must then compare `native_id` with
    # what it actually read, if the source allows it, and raise StaleMetadata on
    # a mismatch. Otherwise a replacement stays readable until the next scan.
    verify_identity: bool = False


class DiscoveryPage(BaseModel):
    assets: list[AssetDescriptor]
    next_cursor: str | None = None


class LineagePair(BaseModel):
    upstream: list[str]
    downstream: list[str]


# --- Capabilities -----------------------------------------------------------


class OperationCapability(BaseModel):
    filter_operators: list[str] = Field(default_factory=list)
    sort: bool = False
    pagination: bool = False
    max_results: int | None = None
    # search only
    modes: list[str] = Field(default_factory=list)
    query_input: list[str] = Field(default_factory=list)
    vector_dimension: int | None = None
    metric: str | None = None


Capabilities = dict[str, OperationCapability]


def narrow(outer: Capabilities, inner: Capabilities) -> Capabilities:
    """Combine two levels. The inner level can only remove abilities."""
    result: Capabilities = {}
    for name, a in outer.items():
        b = inner.get(name)
        if b is None:
            continue
        caps = [c for c in (a.max_results, b.max_results) if c is not None]
        result[name] = OperationCapability(
            filter_operators=[o for o in b.filter_operators if o in a.filter_operators],
            sort=a.sort and b.sort,
            pagination=a.pagination and b.pagination,
            max_results=min(caps) if caps else None,
            modes=[m for m in b.modes if m in a.modes],
            query_input=[q for q in b.query_input if q in a.query_input],
            vector_dimension=b.vector_dimension,
            metric=b.metric,
        )
    return result


# --- Requests ---------------------------------------------------------------


class Condition(Strict):
    field: str
    op: FilterOp
    value: Any = None


class Sort(Strict):
    """Empty values come last in both directions."""

    field: str
    direction: Literal["asc", "desc"] = "asc"


class _Versioned(Strict):
    """What the caller's saved reference was made for. A different current
    version fails the request instead of returning data with another meaning."""

    expected_generation: int | None = Field(None, ge=1)
    expected_schema_version: int | None = Field(None, ge=1)


class _Filtered(_Versioned):
    fields: list[str] | None = None
    # One condition, or a list of conditions that must all hold.
    filter: Condition | list[Condition] | None = None

    def conditions(self) -> list[Condition]:
        if self.filter is None:
            return []
        return self.filter if isinstance(self.filter, list) else [self.filter]


class ReadRequest(_Filtered):
    sort: list[Sort] = Field(default_factory=list)
    limit: int = Field(50, ge=1, le=MAX_PAGE)
    cursor: str | None = None


class SearchRequest(_Filtered):
    mode: Literal["vector", "keyword"]
    vector: list[float] | None = None
    text: str | None = None
    limit: int = Field(10, ge=1, le=MAX_PAGE)


class RetrieveRequest(_Versioned):
    key: dict[str, Any]
    fields: list[str] | None = None


class SampleRequest(_Versioned):
    fields: list[str] | None = None
    limit: int = Field(20, ge=1, le=200)


class ProfileRequest(_Versioned):
    fields: list[str] | None = None


class NativeQueryRequest(Strict):
    query: str = Field(min_length=1)
    limit: int = Field(100, ge=1, le=MAX_PAGE)


# --- Results ----------------------------------------------------------------


class ResultField(BaseModel):
    name: str
    type: str


class AssetVersion(BaseModel):
    generation: int
    schema_version: int


class ResultPage(BaseModel):
    fields: list[ResultField]
    rows: list[list[Any]]
    next_cursor: str | None = None
    # True when more data exists but this result cannot be continued.
    truncated: bool = False
    # Facts about how the result was made, such as the sampling method.
    notes: dict[str, Any] = Field(default_factory=dict)
    # Which version of the asset this came from. Set by the core, and empty for native queries.
    asset_version: AssetVersion | None = None


class Limits(BaseModel):
    timeout_seconds: float = 30
