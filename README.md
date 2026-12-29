# Datyvia

Datyvia helps applications, AI agents and ontology platforms find enterprise data and read it where it lives.

- **Data Catalog:** what data exists, what it looks like, who may use it, and where it came from.
- **Data Connector:** reads data directly from each source through plug-ins.

This is a first, read-only prototype with plug-ins for Postgres (including Neon) and Astra DB. It is meant for local use, not production.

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

## Use it from an agent

Create a service, then grant it access to a source or asset:

```sh
API=http://127.0.0.1:8080/v1
curl -X POST $API/principals -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H 'Content-Type: application/json' -d '{"name": "my-agent"}'
curl -X POST $API/grants -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"principal_id": "prn_...", "privilege": "READ", "target_id": "ast_..."}'
```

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
uv run pytest -n 4           # local; Postgres tests need the Postgres server binaries
uv run pytest -m live -n 2   # read-only checks against the sources in .env
```

GitHub runs the local tests for every pull request and every push to `main`. It never contacts a real source.
