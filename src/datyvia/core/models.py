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
    it must never hold values from the data itself. `check_metadata_only`
    enforces what can be checked.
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


class DiscoveryPage(BaseModel):
    assets: list[AssetDescriptor]
    next_cursor: str | None = None


class LineagePair(BaseModel):
    upstream: list[str]
    downstream: list[str]


STANDARD_FACETS = {"schema", "constraints", "vector", "storage", "statistics"}


def check_metadata_only(asset: AssetDescriptor, declared: dict[str, str]) -> str | None:
    """Return a problem if a descriptor breaks the metadata contract.

    Native properties must be declared in the manifest and be simple values, so
    records cannot slip into metadata unnoticed.
    """
    if extra := sorted(set(asset.native_properties) - set(declared)):
        return f"undeclared native properties: {', '.join(extra)}"
    simple = (str, int, float, bool, type(None))
    for name, value in asset.native_properties.items():
        if not (isinstance(value, simple) or
                (isinstance(value, list) and all(isinstance(v, simple) for v in value))):
            return f"native property '{name}' must be a simple value or a list of simple values"
    # `profile` is missing on purpose: it holds real values and needs READ.
    if extra := sorted(f for f in asset.facets if f not in STANDARD_FACETS and "." not in f):
        return f"unknown facets: {', '.join(extra)}. A plug-in's own facet needs a prefix, such as acme.{extra[0]}"
    return None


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
    field: str
    direction: Literal["asc", "desc"] = "asc"


class _Filtered(Strict):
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


class RetrieveRequest(Strict):
    key: dict[str, Any]
    fields: list[str] | None = None


class SampleRequest(Strict):
    fields: list[str] | None = None
    limit: int = Field(20, ge=1, le=200)


class ProfileRequest(Strict):
    fields: list[str] | None = None


class NativeQueryRequest(Strict):
    query: str = Field(min_length=1)
    limit: int = Field(100, ge=1, le=MAX_PAGE)


# --- Results ----------------------------------------------------------------


class ResultField(BaseModel):
    name: str
    type: str


class ResultPage(BaseModel):
    fields: list[ResultField]
    rows: list[list[Any]]
    next_cursor: str | None = None
    # True when more data exists but this result cannot be continued.
    truncated: bool = False
    # Facts about how the result was made, such as the sampling method.
    notes: dict[str, Any] = Field(default_factory=dict)


class Limits(BaseModel):
    timeout_seconds: float = 30
