"""Astra plug-in against a small imitation of the Data API."""

import json

import httpx
import pytest
from conformance import check_asset, check_discovery, discover_all

from datyvia.core.errors import (InvalidRequest, LimitExceeded, SourceDenied, SourceError, SourceUnavailable, StaleMetadata)
from datyvia.core.models import Limits, ReadRequest, SearchRequest
from datyvia.plugins.astra import AstraPlugin, AstraSession

DOCS = [{"_id": f"d{i}", "text": f"t{i}", "meta": {"page": i}} for i in range(23)]
ROWS = [{"id": i, "big": 2**60 + i, "price": 1.5} for i in range(11)]


def server(request):
    path = request.url.path.removeprefix("/api/json/v1").strip("/").split("/")
    command, body = next(iter(json.loads(request.content).items()))
    if command == "findKeyspaces":
        return httpx.Response(200, json={"status": {"keyspaces": ["b", "a"]}})
    if command == "findCollections":
        return httpx.Response(200, json={"status": {"collections": [] if path[0] == "b" else [
            {"name": "docs", "options": {"vector": {"dimension": 3, "metric": "cosine"}, "lexical": {"enabled": True}}}]}})
    if command == "listTables":
        return httpx.Response(200, json={"status": {"tables": [] if path[0] == "a" else [
            {"name": "rows", "definition": {"columns": {"id": {"type": "int"}, "big": {"type": "bigint"}, "price": {"type": "decimal"}},
                                            "primaryKey": {"partitionBy": ["id"], "partitionSort": {}}}}]}})
    data, size = (DOCS, 5) if path[1] == "docs" else (ROWS, 4)
    for field, ops in body["filter"].items():
        assert list(ops) == ["$eq"]
        data = [d for d in data if d.get(field) == ops["$eq"]]
    options = body["options"]
    if "sort" in body:
        out = [{**d, "$similarity": 0.9} for d in data[:options["limit"]]]
        return httpx.Response(200, json={"data": {"documents": out, "nextPageState": None}})
    start = int(options.get("pageState", 0))
    page = data[start:start + size]
    if want := body.get("projection"):
        page = [{k: v for k, v in d.items() if k in want or k == "_id"} for d in page]
    more = str(start + size) if start + size < len(data) else None
    return httpx.Response(200, json={"data": {"documents": page, "nextPageState": more}})


def session(handler=server):
    s = AstraSession("https://x", "t")
    s._http = httpx.Client(base_url="https://x/api/json/v1", transport=httpx.MockTransport(handler))
    return s


def assets():
    return {a.path[-1]: a for a in discover_all(session())}


def test_conformance():
    plugin, found = AstraPlugin(), assets()
    check_discovery(plugin, list(found.values()))
    for name in ("docs", "rows"):
        for size in (1, 3, 4, 5, 7):  # around the source's own page sizes
            check_asset(plugin, session(), found[name], size)


def test_paging_returns_every_row_once():
    s, docs = session(), assets()["docs"]
    seen, cursor = [], None
    while True:
        page = s.read(docs, ReadRequest(limit=3, cursor=cursor), Limits())
        seen += [r[0] for r in page.rows]
        cursor = page.next_cursor
        if not cursor:
            break
    assert seen == [d["_id"] for d in DOCS]


def test_values():
    s, found = session(), assets()
    assert s.read(found["rows"], ReadRequest(limit=1), Limits()).rows == [[0, str(2**60), "1.5"]]
    assert s.read(found["docs"], ReadRequest(limit=1, fields=["meta.page", "none"]), Limits()).fields[0].name == "meta.page"
    with pytest.raises(InvalidRequest):
        s.read(found["rows"], ReadRequest(filter={"field": "id", "op": "eq", "value": "x"}), Limits())


def test_search_capability_and_score():
    docs = assets()["docs"]
    cap = AstraPlugin().capabilities(docs)["search"]
    assert (cap.vector_dimension, cap.query_input, cap.max_results, cap.pagination) == (3, ["vector"], 1000, False)
    page = session().search(docs, SearchRequest(mode="vector", vector=[1, 2, 3], limit=2), Limits())
    assert page.fields[-1].name == "_score" and [r[-1] for r in page.rows] == [0.9, 0.9]


@pytest.mark.parametrize("response,error", [
    (httpx.Response(503, text="resuming"), SourceUnavailable), (httpx.Response(429), LimitExceeded),
    (httpx.Response(500, text="<html>"), SourceError),
    (httpx.Response(401, json={"errors": [{"errorCode": "X", "message": "token t is bad"}]}), SourceDenied),
    (httpx.Response(200, json={"errors": [{"errorCode": "UNKNOWN_COLLECTION_OR_TABLE", "message": "gone"}]}), StaleMetadata),
    (httpx.Response(200, json={"errors": [{"errorCode": "INVALID_VECTOR_LENGTH", "message": "no"}]}), InvalidRequest)])
def test_errors(response, error):
    with pytest.raises(error):
        session(lambda _: response).read(assets()["docs"], ReadRequest(), Limits())
