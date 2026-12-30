# Datyvia

Datyvia helps applications, AI agents and ontology platforms find enterprise data and read it where it lives.

- **Data Catalog:** what data exists, what it looks like, who may use it, and where it came from.
- **Data Connector:** reads data directly from each source through plug-ins.

This is a first, read-only prototype with plug-ins for Postgres (including Neon), Astra DB and S3-compatible object stores. It is meant for local use, not production.

- [Architecture](docs/architecture.md)
- [Using Datyvia from another product](docs/consumer-guide.md)
- [Decisions and open questions](docs/decisions.md)

## Start

You need [uv](https://docs.astral.sh/uv/) and a `.env` file with the source credentials:

```
NEON_DATABASE_URL=postgresql://...
ASTRA_DB_API_ENDPOINT=https://...
ASTRA_DB_APPLICATION_TOKEN=...
```

```sh
uv sync
uv run datyvia init        # prints the administrator token once
uv run datyvia add-source neon postgres --secret dsn=env:NEON_DATABASE_URL
uv run datyvia add-source astra astra \
  --secret endpoint=env:ASTRA_DB_API_ENDPOINT --secret token=env:ASTRA_DB_APPLICATION_TOKEN
uv run datyvia serve
```

Open http://127.0.0.1:8080 and sign in with the token. API documentation is at http://127.0.0.1:8080/docs.

If you lose the token, `uv run datyvia token admin` creates a new one.

Administrators can see every asset but need a `READ` grant to see its data. Open an asset, choose **Manage**, and grant it.

## Add an object store

Name the buckets and folders to catalog. A folder ends with a slash. Datyvia never catalogs single files; it lists them when asked.

```sh
uv run datyvia add-source files s3 \
  --config endpoint=https://s3.example.com --config scopes=docs,docs/hr/ \
  --secret access_key_id=env:S3_ACCESS_KEY_ID --secret secret_access_key=env:S3_SECRET_ACCESS_KEY
```

- Leave out `endpoint` for AWS, and add `--config region=...` if needed. Use a key that can only list and read.
- Here, files in `docs/hr/` belong to that folder only. They cannot be listed or opened through the bucket, so you can mark the folder sensitive.
- To change the folders later, use `uv run datyvia configure files --config scopes=...`. Grants and marks are kept.
- Downloads are limited to 25 MB. Set `DATYVIA_MAX_DOWNLOAD_MB` to allow up to 100.

## Use it from an agent

Create a service, then grant it access to a source or asset. Never give an agent an administrator token.

```sh
API=http://127.0.0.1:8080/v1
curl -X POST $API/principals -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H 'Content-Type: application/json' -d '{"name": "my-agent"}'
curl -X POST $API/grants -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"principal_id": "prn_...", "privilege": "READ", "target_id": "ast_..."}'
```

### Through MCP

`datyvia serve` also answers [MCP](https://modelcontextprotocol.io) at `http://127.0.0.1:8080/mcp`. Add it to any MCP client that supports HTTP and custom headers. The names in the settings file vary by client; many use this form:

```json
{
  "mcpServers": {
    "datyvia": {
      "type": "http",
      "url": "http://127.0.0.1:8080/mcp",
      "headers": { "Authorization": "Bearer dty_..." }
    }
  }
}
```

The agent gets 11 read-only tools to find, describe and read data. Permissions, limits and the audit trail are the same as in the REST API. There are no tools for native queries or administration.

### Through the REST API

The agent finds an asset, then reads it:

```sh
curl "$API/assets?q=revenue" -H "Authorization: Bearer $AGENT_TOKEN"
curl -X POST $API/assets/ast_.../read -H "Authorization: Bearer $AGENT_TOKEN" \
  -H 'Content-Type: application/json' -d '{"limit": 10}'
```

## Add a source type

1. Implement `Plugin` and `Session` from [src/datyvia/core/plugin.py](src/datyvia/core/plugin.py).
2. Declare the class under the `datyvia.plugins` entry point in your package.
3. Run the checks in [tests/conformance.py](tests/conformance.py) against it.

The core does not change. [tests/memory_plugin.py](tests/memory_plugin.py) is a small example.

## Test

```sh
uv run pytest -n 4           # local; see below for the servers it needs
uv run pytest -m live -n 2   # read-only checks against the sources in .env
```

The local tests start their own servers and skip what is not installed: Postgres needs its server binaries, and S3 needs [SeaweedFS](https://github.com/seaweedfs/seaweedfs/releases) as `weed` on the `PATH`, or its location in `DATYVIA_SEAWEEDFS`.

GitHub runs the local tests for every pull request and every push to `main`. It never contacts a real source.
