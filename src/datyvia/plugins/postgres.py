"""Postgres plug-in. Works with any Postgres server, including Neon.

Every statement runs in a read-only transaction.
"""

from __future__ import annotations

from collections import defaultdict
from contextlib import contextmanager
from typing import Any, Iterator

import psycopg
from psycopg import errors as pg
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict
from psycopg_pool import ConnectionPool, PoolTimeout

from ..core.errors import (DatyviaError, InvalidRequest, SourceDenied, SourceError, SourceTimeout, SourceUnavailable,
                           StaleMetadata, UnsupportedCapability)
from ..core.models import (AssetDescriptor, Capabilities, Condition, DiscoveryPage, Limits, LineagePair,
                           NativeQueryRequest, OperationCapability, ProfileRequest, ReadRequest, ResolvedAsset, ResultField,
                           ResultPage, RetrieveRequest, SampleRequest, Sort)
from ..core.plugin import Manifest, Plugin, Session
from ..core.values import encode

OPERATORS = {"eq": "=", "ne": "<>", "gt": ">", "gte": ">=", "lt": "<", "lte": "<="}
KINDS = {"r": "table", "p": "table", "f": "table", "v": "view", "m": "view"}
TYPES = {
    "bigint": "int64", "integer": "int32", "smallint": "int32", "numeric": "decimal",
    "double precision": "float64", "real": "float64", "text": "string", "character varying": "string",
    "character": "string", "boolean": "boolean", "date": "date", "timestamp without time zone": "timestamp",
    "timestamp with time zone": "timestamptz", "json": "json", "jsonb": "json", "bytea": "binary",
    "uuid": "uuid", "vector": "vector",
}
WIRE_TYPES = {"int8": "int64", "int4": "int32", "int2": "int32", "numeric": "decimal", "float8": "float64",
              "float4": "float64", "text": "string", "varchar": "string", "bpchar": "string", "name": "string",
              "bool": "boolean", "date": "date", "timestamp": "timestamp", "timestamptz": "timestamptz",
              "json": "json", "jsonb": "json", "bytea": "binary", "uuid": "uuid"}
ORDERED = {"int64", "int32", "decimal", "float64", "string", "date", "timestamp", "timestamptz"}
SAMPLE_WINDOW = 10_000
PROFILE_WINDOW = 100_000

SCHEMAS = """
SELECT oid::text, nspname, obj_description(oid, 'pg_namespace') FROM pg_namespace
WHERE nspname NOT LIKE 'pg\\_%%' AND nspname <> 'information_schema' AND nspname > %s
ORDER BY nspname LIMIT 1"""
RELATIONS = """
SELECT c.oid::text, c.relname, c.relkind::text, c.reltuples::bigint, obj_description(c.oid, 'pg_class'),
       has_schema_privilege(n.oid, 'USAGE') AND has_table_privilege(c.oid, 'SELECT')
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = %s AND c.relkind IN ('r','p','f','v','m') AND NOT c.relispartition ORDER BY c.relname"""
COLUMNS = """
SELECT a.attrelid::text, a.attname, format_type(a.atttypid, a.atttypmod), format_type(a.atttypid, NULL),
       NOT a.attnotnull, col_description(a.attrelid, a.attnum)
FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = %s AND c.relkind IN ('r','p','f','v','m') AND a.attnum > 0 AND NOT a.attisdropped
ORDER BY a.attrelid, a.attnum"""
CONSTRAINTS = """
SELECT k.conrelid::text, k.contype::text, k.conname,
  ARRAY(SELECT a.attname::text FROM unnest(k.conkey) WITH ORDINALITY u(n, i)
        JOIN pg_attribute a ON a.attrelid = k.conrelid AND a.attnum = u.n ORDER BY u.i),
  fn.nspname, fc.relname,
  ARRAY(SELECT a.attname::text FROM unnest(k.confkey) WITH ORDINALITY u(n, i)
        JOIN pg_attribute a ON a.attrelid = k.confrelid AND a.attnum = u.n ORDER BY u.i)
FROM pg_constraint k JOIN pg_class c ON c.oid = k.conrelid JOIN pg_namespace n ON n.oid = c.relnamespace
LEFT JOIN pg_class fc ON fc.oid = k.confrelid LEFT JOIN pg_namespace fn ON fn.oid = fc.relnamespace
WHERE n.nspname = %s AND k.contype IN ('p','u','f') ORDER BY k.conname"""
VIEW_SOURCES = """
SELECT DISTINCT un.nspname, u.relname, dn.nspname, v.relname
FROM pg_depend d JOIN pg_rewrite r ON r.oid = d.objid
JOIN pg_class v ON v.oid = r.ev_class JOIN pg_namespace dn ON dn.oid = v.relnamespace
JOIN pg_class u ON u.oid = d.refobjid JOIN pg_namespace un ON un.oid = u.relnamespace
WHERE d.classid = 'pg_rewrite'::regclass AND d.refclassid = 'pg_class'::regclass
  AND dn.nspname NOT LIKE 'pg\\_%' AND dn.nspname <> 'information_schema'
  AND v.relkind IN ('v','m') AND u.relkind IN ('r','p','f','v','m') AND u.oid <> v.oid"""
CAN_WRITE = """
SELECT current_setting('server_version'),
  (SELECT rolsuper FROM pg_roles WHERE rolname = current_user) OR EXISTS (
    SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE c.relkind IN ('r','p') AND n.nspname NOT LIKE 'pg\\_%%' AND n.nspname <> 'information_schema'
      AND has_table_privilege(c.oid, 'INSERT, UPDATE, DELETE, TRUNCATE'))"""


def _normalize(base: str) -> str:
    return "array" if base.endswith("[]") else TYPES.get(base.split(".")[-1], "other")


class PostgresPlugin(Plugin):
    manifest = Manifest(
        name="postgres", version="0.1.0", contract_version=3, description="Postgres databases, including Neon",
        secrets={"dsn": "Connection string, starting with postgresql://"},
        native_properties={"comment": "Comment set in Postgres", "relkind": "Postgres relation kind",
                           "readable": "Whether the source account can read it"},
        capabilities={
            "read": OperationCapability(filter_operators=[*OPERATORS, "in", "is_null"], sort=True, pagination=True),
            "retrieve": OperationCapability(), "sample": OperationCapability(), "profile": OperationCapability(),
            "native_query": OperationCapability(max_results=1000),
        })

    def target(self, config: dict[str, Any], secrets: dict[str, str]) -> Any:
        try:
            parts = conninfo_to_dict(secrets["dsn"])
        except psycopg.Error:
            raise InvalidRequest("the Postgres connection string is not valid") from None  # it may hold a password
        # Postgres falls back to the user's name for the database. A hosted
        # service may choose the server by an option.
        return [parts.get("host"), parts.get("hostaddr"), str(parts.get("port") or 5432),
                parts.get("dbname") or parts.get("user"), parts.get("options"), parts.get("service")]

    def connect(self, config: dict[str, Any], secrets: dict[str, str]) -> Session:
        return PostgresSession(secrets["dsn"])

    def capabilities(self, asset: AssetDescriptor) -> Capabilities:
        if asset.kind not in ("table", "view") or not asset.native_properties.get("readable"):
            return {}
        caps = {k: v for k, v in self.manifest.capabilities.items() if k != "native_query"}
        if not asset.primary_key():
            # Without a unique order, pages could repeat or skip rows.
            caps["read"] = caps["read"].model_copy(update={"pagination": False})
            del caps["retrieve"]
        return caps


class PostgresSession(Session):
    def __init__(self, dsn: str):
        def configure(conn: psycopg.Connection) -> None:
            conn.read_only = True
            conn.prepare_threshold = None  # safe behind transaction-pooling proxies
        # No idle connections are held, so a serverless database can suspend.
        self._pool = ConnectionPool(dsn, min_size=0, max_size=5, max_idle=30, open=False, configure=configure,
                                    kwargs={"connect_timeout": 15, "application_name": "datyvia"},
                                    check=ConnectionPool.check_connection, reconnect_timeout=15)

    def close(self) -> None:
        self._pool.close()

    @contextmanager
    def _transaction(self, limits: Limits, *, native: bool = False) -> Iterator[psycopg.Connection]:
        try:
            self._pool.open()
            with self._pool.connection(timeout=20) as conn:
                conn.execute("SELECT set_config('statement_timeout', %s, true)",
                             (str(int(limits.timeout_seconds * 1000)),))
                yield conn
                conn.rollback()
        except DatyviaError:
            raise
        except (PoolTimeout, pg.AdminShutdown, pg.CannotConnectNow, pg.TooManyConnections) as e:
            raise SourceUnavailable("Postgres did not accept a connection; it may be suspended, busy or"
                                    " misconfigured", retry_after=10) from e
        except pg.QueryCanceled as e:
            raise SourceTimeout(f"Postgres did not finish within {limits.timeout_seconds:g} seconds") from e
        except (pg.UndefinedTable, pg.UndefinedColumn) as e:
            text = e.diag.message_primary or "object not found"
            raise (InvalidRequest(text) if native else StaleMetadata(
                f"{text}. Rescan the source.", details={"reason": "source_changed"})) from e
        except pg.InsufficientPrivilege as e:
            raise SourceDenied(f"the source account is not allowed: {e.diag.message_primary}") from e
        except (psycopg.DataError, psycopg.ProgrammingError, psycopg.NotSupportedError,
                pg.ReadOnlySqlTransaction, pg.ActiveSqlTransaction) as e:
            raise InvalidRequest(f"Postgres rejected the request: {e.diag.message_primary or type(e).__name__}") from e
        except psycopg.OperationalError as e:
            raise SourceUnavailable("the Postgres connection failed", retry_after=10) from e
        except psycopg.Error as e:
            raise SourceError(f"Postgres error: {e.diag.message_primary or type(e).__name__}") from e

    # --- metadata ---

    def check(self) -> dict[str, Any]:
        with self._transaction(Limits()) as conn:
            version, writable = conn.execute(CAN_WRITE.replace("%%", "%")).fetchone()
        warnings = ["This account can write to the source. Use a read-only account."] if writable else []
        return {"server_version": version, "warnings": warnings}

    def discover(self, cursor: str | None) -> DiscoveryPage:
        """One page per schema."""
        with self._transaction(Limits(timeout_seconds=60)) as conn:
            row = conn.execute(SCHEMAS, (cursor or "",)).fetchone()
            if not row:
                return DiscoveryPage(assets=[])
            oid, schema, comment = row
            relations = conn.execute(RELATIONS, (schema,)).fetchall()
            columns, keys = defaultdict(list), defaultdict(dict)
            for rel, name, native, base, nullable, note in conn.execute(COLUMNS, (schema,)):
                field = {"name": name, "type": _normalize(base), "native_type": native, "nullable": nullable}
                columns[rel].append({**field, "description": note} if note else field)
            for rel, type_, name, cols, f_schema, f_table, f_cols in conn.execute(CONSTRAINTS, (schema,)):
                if type_ == "p":
                    keys[rel]["primary_key"] = cols
                elif type_ == "u":
                    keys[rel].setdefault("unique", []).append(cols)
                else:
                    keys[rel].setdefault("foreign_keys", []).append(
                        {"name": name, "fields": cols, "references": {"path": [f_schema, f_table], "fields": f_cols}})

        assets = [AssetDescriptor(kind="container", path=[schema], native_id=f"schema:{oid}",
                                  native_properties={"comment": comment} if comment else {})]
        for rel, name, relkind, estimate, note, readable in relations:
            facets: dict[str, Any] = {"schema": {"origin": "declared", "fields": columns[rel]}}
            if keys[rel]:
                facets["constraints"] = keys[rel]
            if estimate >= 0 and relkind != "v":
                facets["statistics"] = {"estimated_rows": estimate}
            assets.append(AssetDescriptor(
                kind=KINDS[relkind], path=[schema, name], native_id=f"relation:{rel}", facets=facets,
                native_properties={"relkind": relkind, "readable": readable, **({"comment": note} if note else {})}))
        return DiscoveryPage(assets=assets, next_cursor=schema)

    def extract_lineage(self) -> list[LineagePair]:
        with self._transaction(Limits(timeout_seconds=60)) as conn:
            rows = conn.execute(VIEW_SOURCES).fetchall()
        return [LineagePair(upstream=[a, b], downstream=[c, d]) for a, b, c, d in rows]

    # --- data ---

    def read(self, asset: AssetDescriptor, req: ReadRequest, limits: Limits) -> ResultPage:
        columns = _columns(asset, req.fields)
        where, params = _where(req.conditions())
        key = asset.primary_key()
        order = _order([*req.sort, *(Sort(field=k) for k in key if k not in {s.field for s in req.sort})],
                       {f["name"] for f in asset.schema_fields() or [] if f.get("nullable") is False})
        offset = int(req.cursor or 0)
        query = sql.SQL("SELECT {} FROM {}{}{} LIMIT {} OFFSET {}").format(
            _list(columns), _table(asset), where, order, req.limit + 1, offset)
        with self._transaction(limits) as conn:
            rows = _fetch(conn, asset, query, params)
        more = len(rows) > req.limit
        page = _page(columns, rows[:req.limit])
        if more and key:
            page.next_cursor = str(offset + req.limit)
        page.truncated = more and not key
        return page

    def retrieve(self, asset: AssetDescriptor, req: RetrieveRequest, limits: Limits) -> ResultPage:
        columns = _columns(asset, req.fields)
        where, params = _where([Condition(field=k, op="eq", value=v) for k, v in req.key.items()])
        with self._transaction(limits) as conn:
            rows = _fetch(conn, asset, sql.SQL("SELECT {} FROM {}{}").format(
                _list(columns), _table(asset), where), params)
        return _page(columns, rows)

    def sample(self, asset: AssetDescriptor, req: SampleRequest, limits: Limits) -> ResultPage:
        columns = _columns(asset, req.fields)
        query = sql.SQL("SELECT * FROM (SELECT {} FROM {} LIMIT {}) t ORDER BY random() LIMIT {}").format(
            _list(columns), _table(asset), SAMPLE_WINDOW, req.limit)
        with self._transaction(limits) as conn:
            page = _page(columns, _fetch(conn, asset, query, []))
        page.notes = {"method": f"random rows from the first {SAMPLE_WINDOW}"}
        return page

    def profile(self, asset: AssetDescriptor, req: ProfileRequest, limits: Limits) -> ResultPage:
        columns = _columns(asset, req.fields)
        parts: list[sql.Composable] = [sql.SQL("count(*)")]
        for i, c in enumerate(columns):
            col = _name(f"c{i}")
            ordered = c["type"] in ORDERED
            parts.append(sql.SQL("count({})").format(col))
            parts.append(sql.SQL("count(DISTINCT {})" if ordered else "NULL").format(col))
            parts.append(sql.SQL("min({})::text" if ordered else "NULL").format(col))
            parts.append(sql.SQL("max({})::text" if ordered else "NULL").format(col))
        inner = sql.SQL(", ").join(sql.SQL("{} AS {}").format(_name(c["name"]), _name(f"c{i}"))
                                   for i, c in enumerate(columns))
        query = sql.SQL("SELECT {} FROM (SELECT {} FROM {} LIMIT {}) t").format(
            sql.SQL(", ").join(parts), inner, _table(asset), PROFILE_WINDOW)
        with self._transaction(limits) as conn:
            total, *stats = _fetch(conn, asset, query, [])[0]
        rows = [[c["name"], total - stats[i * 4], *stats[i * 4 + 1:i * 4 + 4]] for i, c in enumerate(columns)]
        fields = [ResultField(name=n, type=t) for n, t in (
            ("field", "string"), ("nulls", "int32"), ("distinct", "int32"), ("min", "string"), ("max", "string"))]
        return ResultPage(fields=fields, rows=rows, notes={"rows_profiled": total, "exact": total < PROFILE_WINDOW})

    def native_query(self, req: NativeQueryRequest, limits: Limits) -> ResultPage:
        # A cursor accepts one SELECT or VALUES statement and nothing else, so
        # the caller cannot end the read-only transaction and start another.
        text = req.query.strip().rstrip(";")
        with self._transaction(limits, native=True) as conn:
            _declare(conn, text)
            with conn.cursor() as cur:
                cur.execute(f"FETCH {req.limit + 1} FROM datyvia_query")
                rows = cur.fetchall()
                columns = []
                for d in cur.description or []:
                    info = conn.adapters.types.get(d.type_code)
                    name = info.name if info else ""
                    columns.append({"name": d.name, "type": WIRE_TYPES.get(name, "other")})
        page = _page(columns, rows[:req.limit])
        page.truncated = len(rows) > req.limit
        return page


def _fetch(conn: psycopg.Connection, asset: AssetDescriptor, query: sql.Composable, params: list[str]) -> list[tuple]:
    """Run a query, then make sure a sensitive asset is still the one cataloged.

    The check comes second on purpose. Our query holds a lock on the table until
    the transaction ends, so its name cannot move to another table any more.
    """
    rows = conn.execute(query, params).fetchall()
    if isinstance(asset, ResolvedAsset) and asset.verify_identity:
        name = sql.Identifier(*asset.path).as_string()
        oid = conn.execute("SELECT to_regclass(%s)::oid::text", (name,)).fetchone()[0]
        if asset.native_id != f"relation:{oid}":
            raise StaleMetadata(f"'{asset.name}' was replaced in the source since the last scan. Rescan the source.",
                                details={"reason": "source_changed"})
    return rows


def _declare(conn: psycopg.Connection, text: str) -> None:
    """Declare the cursor with the extended protocol, which refuses more than
    one statement in a single message."""
    result = conn.pgconn.exec_params(b"DECLARE datyvia_query NO SCROLL CURSOR FOR " + text.encode(), None)
    if result.status != psycopg.pq.ExecStatus.COMMAND_OK:
        raise pg.error_from_result(result)


def _name(*parts: str) -> sql.Composable:
    """A quoted identifier. Percent signs are doubled because every data query
    is sent with parameters, where a single one would start a placeholder."""
    return sql.SQL(sql.Identifier(*parts).as_string().replace("%", "%%"))


def _table(asset: AssetDescriptor) -> sql.Composable:
    return _name(*asset.path)


def _columns(asset: AssetDescriptor, wanted: list[str] | None) -> list[dict[str, Any]]:
    declared = asset.schema_fields() or []
    if wanted is None:
        columns = declared
    else:
        by_name = {f["name"]: f for f in declared}
        columns = [by_name[w] for w in wanted]
    if not columns:
        raise UnsupportedCapability(f"'{asset.name}' has no fields to read")
    return columns


def _list(columns: list[dict[str, Any]]) -> sql.Composable:
    return sql.SQL(", ").join(_name(c["name"]) for c in columns)


def _where(conditions: list[Condition]) -> tuple[sql.Composable, list[str]]:
    """Values are sent untyped, so Postgres reads each one as its column's type."""
    parts, params = [], []
    text = lambda v: str(v).lower() if isinstance(v, bool) else str(v)
    for c in conditions:
        col = _name(c.field)
        if c.op == "is_null":
            parts.append(sql.SQL("{} IS NOT NULL" if c.value is False else "{} IS NULL").format(col))
        elif c.op == "in":
            parts.append(sql.SQL("{} IN ({})").format(col, sql.SQL(", ").join(sql.Placeholder() * len(c.value))))
            params += [text(v) for v in c.value]
        else:
            parts.append(sql.SQL("{} {} {}").format(col, sql.SQL(OPERATORS[c.op]), sql.Placeholder()))
            params.append(text(c.value))
    return (sql.SQL(" WHERE ") + sql.SQL(" AND ").join(parts) if parts else sql.SQL("")), params


def _order(sort: list[Sort], never_empty: set[str]) -> sql.Composable:
    """Empty values come last either way. Postgres would put them first when descending."""
    if not sort:
        return sql.SQL("")
    return sql.SQL(" ORDER BY ") + sql.SQL(", ").join(
        sql.SQL("{} ASC" if s.direction == "asc" else "{} DESC" if s.field in never_empty
                else "{} DESC NULLS LAST").format(_name(s.field)) for s in sort)


def _page(columns: list[dict[str, Any]], rows: list[tuple]) -> ResultPage:
    types = [c["type"] for c in columns]
    return ResultPage(fields=[ResultField(name=c["name"], type=c["type"]) for c in columns],
                      rows=[[encode(v, t) for v, t in zip(row, types)] for row in rows])
