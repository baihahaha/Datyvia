"""The metadata contract: what a plug-in may report, checked on every scan.

A malformed descriptor fails the whole scan. Storing it would hand consumers
metadata they cannot rely on.
"""

from __future__ import annotations

from typing import Any, Literal

from pydantic import Field, ValidationError, model_validator

from .models import AssetDescriptor, Strict, plain_key

FieldType = Literal[
    "int32", "int64", "decimal", "float64", "string", "boolean", "date", "time", "timestamp", "timestamptz",
    "json", "binary", "uuid", "vector", "array", "other"]
KINDS = {"container", "table", "view", "collection", "object_store", "object_group", "object", "topic",
         "api_resource"}


class Facet(Strict):
    """Within a version, only optional members may be added. Any other change
    needs a new version number, which consumers can check."""

    version: Literal[1] = 1


class SchemaField(Strict):
    name: str = Field(min_length=1)
    type: FieldType
    native_type: str
    nullable: bool | None = None
    description: str | None = None


class SchemaFacet(Facet):
    # `inferred` means derived from a sample, so the sample size must be stated.
    origin: Literal["declared", "inferred"]
    sample_size: int | None = Field(None, ge=1)
    fields: list[SchemaField]

    @model_validator(mode="after")
    def consistent(self) -> "SchemaFacet":
        if (self.origin == "inferred") != (self.sample_size is not None):
            raise ValueError("sample_size is required for an inferred schema, and only then")
        if len({f.name for f in self.fields}) != len(self.fields):
            raise ValueError("field names must be unique")
        return self


class Reference(Strict):
    path: list[str] = Field(min_length=1)
    fields: list[str] = Field(min_length=1)


class ForeignKey(Strict):
    name: str | None = None
    fields: list[str] = Field(min_length=1)
    references: Reference

    @model_validator(mode="after")
    def paired(self) -> "ForeignKey":
        if len(self.fields) != len(self.references.fields):
            raise ValueError("both sides of a foreign key need the same number of fields")
        return self


class ConstraintsFacet(Facet):
    primary_key: list[str] = Field(default_factory=list)
    unique: list[list[str]] = Field(default_factory=list)
    foreign_keys: list[ForeignKey] = Field(default_factory=list)


class VectorFacet(Facet):
    dimension: int = Field(ge=1)
    metric: str
    # Set when the source can turn text into vectors by itself.
    embedding_service: str | None = None


class StatisticsFacet(Facet):
    estimated_rows: int = Field(ge=0)


class StorageFacet(Facet):
    """Where an object store asset keeps its items: every key that starts with `prefix`."""

    container: str = Field(min_length=1)
    prefix: str = ""

    @model_validator(mode="after")
    def clear_boundary(self) -> "StorageFacet":
        # Without the slash, `hr` would also cover `hr2/`.
        if self.prefix and (not self.prefix.endswith("/") or plain_key(self.prefix) != self.prefix):
            raise ValueError("a prefix must end with / and have no empty, . or .. parts")
        return self


# `profile` is not here on purpose: it holds real values and needs READ. Custom
# facets are refused too, because nothing could check what they expose.
FACETS: dict[str, type[Facet]] = {
    "schema": SchemaFacet, "constraints": ConstraintsFacet, "vector": VectorFacet, "statistics": StatisticsFacet,
    "storage": StorageFacet}


def validate_scan(assets: list[AssetDescriptor], native_properties: dict[str, str]) -> str | None:
    """Check a complete scan and add facet versions. Return the first problem."""
    seen: set[tuple[str, ...]] = set()
    for asset in assets:
        path = tuple(asset.path)
        if not path or not all(path):
            return "an asset has an empty path"
        problem = _problem(asset, native_properties)
        if path in seen:
            problem = "it was reported twice"
        elif len(path) > 1 and path[:-1] not in seen:
            problem = "its parent was not reported before it"
        if problem:
            return f"{'/'.join(path)}: {problem}"
        seen.add(path)
    return None


def _problem(asset: AssetDescriptor, declared: dict[str, str]) -> str | None:
    if asset.kind not in KINDS and "." not in asset.kind:
        return f"unknown kind '{asset.kind}'. A plug-in's own kind needs a prefix, such as acme.{asset.kind}"
    if problem := _native_problem(asset.native_properties, declared):
        return problem
    for name, value in asset.facets.items():
        model = FACETS.get(name)
        if model is None:
            return f"unknown facet '{name}'. Use one of: {', '.join(FACETS)}"
        try:
            facet = model.model_validate(value, strict=True)  # "12" is not a number
        except ValidationError as e:
            # Location and rule only. The offending value could be data.
            first = e.errors(include_input=False, include_url=False, include_context=False)[0]
            where = ".".join(str(p) for p in ("facets", name, *first["loc"]))
            return f"{where}: {first['msg']}"
        asset.facets[name] = {"version": facet.version, **facet.model_dump(exclude_unset=True)}
    return _key_problem(asset)


def _native_problem(properties: dict[str, Any], declared: dict[str, str]) -> str | None:
    """Properties must be declared and simple, so records cannot slip in."""
    if extra := sorted(set(properties) - set(declared)):
        return f"undeclared native properties: {', '.join(extra)}"
    simple = (str, int, float, bool, type(None))
    for name, value in properties.items():
        if not all(isinstance(v, simple) for v in (value if isinstance(value, list) else [value])):
            return f"native property '{name}' must be a simple value or a list of simple values"
    return None


def _key_problem(asset: AssetDescriptor) -> str | None:
    """Keys must point at declared fields. Without a declared schema there is nothing to compare."""
    fields = asset.schema_fields()
    keys = asset.facets.get("constraints")
    if fields is None or keys is None:
        return None
    used = {*keys.get("primary_key", []), *(f for u in keys.get("unique", []) for f in u),
            *(f for k in keys.get("foreign_keys", []) for f in k["fields"])}
    unknown = sorted(used - {f["name"] for f in fields})
    return f"constraints name unknown fields: {', '.join(unknown)}" if unknown else None
