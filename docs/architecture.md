# Datyvia Architecture

Status: version 0.1, 2026-12-26. A first prototype implements this design for Postgres and Astra DB. [decisions.md](decisions.md) records what was decided, what is still open, and the known limits of the prototype.

Datyvia is an independent, vendor-neutral product that lets applications, AI agents and ontology platforms find enterprise data and read it where it lives. It has two modules:

- **Data Catalog** is the metadata and governance layer. It records what data exists, what it looks like, how to refer to it, who may use it, and where it came from.
- **Data Connector** is the access layer. It reads data directly from each source through plug-ins.

The central design goal is that **adding a new kind of data source means adding a plug-in, without changing the core**.

Section 11 lists the main architectural decisions with their alternatives. Technology choices are kept separately in [decisions.md](decisions.md), because the design does not depend on them.

## Contents

1. [Scope and principles](#1-scope-and-principles)
2. [Overall architecture](#2-overall-architecture)
3. [Shared core](#3-shared-core)
4. [Data Catalog](#4-data-catalog)
5. [Data Connector](#5-data-connector)
6. [Security](#6-security)
7. [Public interface](#7-public-interface)
8. [Walkthroughs: Postgres and Astra DB](#8-walkthroughs-postgres-and-astra-db)
9. [Deployment](#9-deployment)
10. [Version 1 scope and roadmap](#10-version-1-scope-and-roadmap)
11. [Decisions for review](#11-decisions-for-review)
12. [Open questions](#12-open-questions)

## 1. Scope and principles

### What version 1 covers

| Area | Version 1 | Later |
|---|---|---|
| Discovery | Scheduled and on-demand scans, search, schema history, change feed | Event-driven updates from sources |
| Governance | Owners, tags, sensitivity marks, asset-level permissions, access audit | Row and column permissions, dynamic masking |
| Lineage | Asset-level, extracted from sources or reported by external systems | Column-level, automatic SQL parsing |
| Data access | Read, search, retrieve, sample, profile, native query. List and download files | Mutation, subscription, cross-source queries |
| Sources | Neon Postgres, Astra DB, S3-compatible object stores, Iceberg through Trino | watsonx.data, others |

### What Datyvia does not do

- Store business data as a system of record, or build its own database or compute engine.
- Define business objects, business rules or semantic mappings. Those belong to Ontyvia or a similar platform.
- Provide ETL development, an agent framework or business applications.
- Run enterprise governance processes such as stewardship workflows, policy attestation or regulatory reporting. Datyvia governs the assets it catalogs and the access that passes through it.

### Principles

1. **Data stays at the source.** Datyvia stores metadata, configuration and audit records.
2. **Sources differ, and the design says so.** Each plug-in declares what it can do. Unsupported requests fail clearly.
3. **Every read is authorized and audited.** No public path to data bypasses the Catalog's permission check.
4. **No consumer is special.** Ontyvia, agents and applications use the same public interface.
5. **The core works without AI.** Nothing in the core calls an LLM or an embedding model.

### Relationship to Unity Catalog

Unity Catalog is the reference point for the Data Catalog. Datyvia adopts its main ideas: governed objects in a hierarchy, inherited grants, tags, lineage and audit ([overview](https://docs.databricks.com/aws/en/data-governance/unity-catalog/)).

It differs in two ways:

- **No managed storage.** Unity Catalog can manage the storage of its tables. Datyvia only describes and governs external assets.
- **No fixed three-level namespace.** Unity Catalog names most assets as `catalog.schema.object`. Datyvia keeps each source's own hierarchy, because buckets, topics and vector collections do not fit three levels.

## 2. Overall architecture

```mermaid
flowchart TB
    consumers["Consumers: Ontyvia, agents, applications, tools"]
    api["Public interface"]
    subgraph datyvia["Datyvia"]
        catalog["Data Catalog<br/>metadata, governance, lineage"]
        connector["Data Connector<br/>capabilities, execution"]
        core["Shared core<br/>references, asset model, capability model"]
        plugins["Connector plug-ins"]
    end
    sources["Data sources: Postgres, Astra DB, S3, Iceberg, others"]

    consumers --> api
    api --> catalog
    api --> connector
    connector -->|"resolve and authorize"| catalog
    catalog -->|"discover metadata"| connector
    catalog -.-> core
    connector -.-> core
    connector --> plugins
    plugins --> sources
```

### Who owns what

Each responsibility has exactly one owner.

| Responsibility | Owner |
|---|---|
| Registered sources, assets, schemas, change history | Catalog |
| Owners, tags, sensitivity marks, grants, permission decisions | Catalog |
| Lineage graph and stored profile results | Catalog |
| Installed plug-ins and their versions | Connector |
| Connections, pooling, timeouts, cancellation | Connector |
| Executing reads and computing profiles | Connector |
| Reference format, asset model, capability model, error codes | Shared core |
| Identity verification, secrets, audit storage, monitoring | Platform services |

### How the modules depend on each other

The Catalog needs plug-ins to discover metadata, and the Connector needs the Catalog to resolve references and check permissions. To keep this from becoming a tangle, each module calls the other through one narrow internal contract:

- **Catalog to Connector:** `discover` and `extract_lineage`. These run as a system identity that may only perform metadata operations.
- **Connector to Catalog:** `resolve_and_authorize`. It takes a caller, an operation and an asset reference. It returns either a denial or the asset's location and connection.

Neither module reads the other's storage.

## 3. Shared core

These three contracts determine whether Datyvia is truly pluggable. They should be reviewed most carefully, because every plug-in and consumer will depend on them.

### 3.1 Resource reference

An asset has two identifiers:

| Identifier | Example | Purpose |
|---|---|---|
| **Asset ID** | `ast_7f3k9` | Opaque and stable. Consumers store this one. |
| **Locator** | source `sales-pg`, path `["public", "orders"]` | Says where the asset is now. It can change. |

A path is a list of segments, so names containing dots or slashes are unambiguous.

A plug-in can also supply a **native ID**, such as a Postgres OID or the storage location of an Iceberg table. After each scan, assets are matched in this order:

1. **Same locator:** it is the same asset. If the native ID changed, the asset was recreated, and its generation goes up.
2. **New locator, but the native ID of an asset that has disappeared:** the asset was renamed. It keeps its asset ID.
3. **Neither matches:** it is a new asset.

The locator comes first because many data pipelines rebuild a table by creating a replacement and swapping names. If the native ID came first, every rebuild would break consumer references.

If two tables exchange names between scans, their identities are also exchanged.

An asset ID alone does not say whether the asset has changed, so each asset also has two version numbers:

| Number | Goes up when | Tells a consumer |
|---|---|---|
| **Generation** | The physical asset behind the ID was replaced | The data may be different |
| **Schema version** | Fields, constraints or vector settings changed | A mapping may need checking |

A consumer that stores a reference, such as an Ontyvia mapping, should store the asset ID, field names and both numbers. If either number has changed, it should check the mapping again.

Some sources, such as Astra DB, give no native ID. There, an asset counts as replaced if it changed kind, or vanished and came back. A replacement between two scans cannot be detected.

**What a change does to access:**

- **Ordinary assets keep their grants.** Many pipelines rebuild tables every night, so asking for approval each time would lock consumers out.
- **Sensitive assets pause** when they are replaced *or gain a field*. Nobody can read them until someone with `MANAGE` approves the new version. A new field matters as much as a replacement, because an old grant would expose it.

Approval names the generation, the schema version and the review that were seen, so a later change is never approved unseen. The review has its own ID because a view can start to show other sensitive data without changing itself.

**What a change of settings or secrets does:** no data is read until a scan with the new ones has succeeded, because the catalog still describes what the old ones led to. The plug-in says which place they lead to. If it is another place, such as another database, every asset counts as replaced, even with the same names and native IDs: a copied database has both. A new password for the same place changes no version.

When one physical table is reachable through two sources, Datyvia records two assets. An administrator can link them as `same_as`. The link is informational and does not share grants.

### 3.2 Asset model

Every asset has the same small envelope plus optional **facets**. This avoids forcing files or vector collections into a table shape.

```json
{
  "asset_id": "ast_7f3k9",
  "source_id": "src_sales_pg",
  "parent_id": "ast_public",
  "kind": "table",
  "name": "orders",
  "locator": { "path": ["public", "orders"] },
  "native_id": "16423",
  "generation": 1,
  "schema_version": 1,
  "status": "active",
  "last_seen_at": "2026-12-26T09:00:00Z",
  "facets": {
    "schema": {
      "version": 1,
      "origin": "declared",
      "fields": [
        { "name": "id", "type": "int64", "native_type": "bigint", "nullable": false },
        { "name": "total", "type": "decimal", "native_type": "numeric(12,2)", "nullable": true }
      ]
    },
    "constraints": { "version": 1, "primary_key": ["id"] }
  },
  "native_properties": {}
}
```

**Kinds.** The initial set is `container`, `table`, `view`, `collection`, `object_store`, `object_group`, `object`, `topic` and `api_resource`. A plug-in can add a namespaced kind, such as `acme.graph`. Consumers that do not recognize a kind can still use the envelope and facets.

**Facets.** The standard facets are `schema`, `constraints`, `vector`, `statistics`, `storage` and `profile`. Each has a fixed format and its own `version`. Within a version, only optional members may be added.

Plug-ins cannot add facets of their own yet. The core could not check what such a facet exposes, and everyone who may browse the asset would see it. If a real source needs one, it will come with a registered format.

**Validation.** The core checks every scan against this contract: known kinds, facets and exact types, unique paths, parents before children, and keys that point at declared fields. One malformed asset fails the whole scan, and the catalog keeps its previous state. The formats are defined in `src/datyvia/core/metadata.py`.

**Types.** Each field carries a normalized type and the exact native type. If no normalized type fits, the value is `other`, and the native type is still available.

**Metadata only.** Everyone who may browse an asset can see its descriptor, so it must never contain values from the data. The core rejects a scan that returns native properties the plug-in has not declared, or nested values in them. Plug-ins cannot supply the `profile` facet, because profiles hold real values and need `READ`.

**Schema origin.** A Postgres schema is `declared`. A document collection may have no declared schema, so any structure derived from a sample is marked `inferred`, along with the sample size.

**Large object stores.** A bucket may hold billions of objects. Datyvia catalogs only the buckets and prefixes (`object_group`) named in the source settings, and lists individual objects live on request. Discovery sends one request per scope, however many objects there are.

**Who governs an object.** Prefixes overlap, so each object belongs to exactly one asset: the most specific cataloged prefix that contains it.

- An object cannot be listed or opened through any other asset, even by a caller who may read both. The answer is the same as for an object that does not exist.
- Some stores treat `/hr//x` or `hr\x` as `hr/x`. The core therefore checks each key as given and in its plain form, and both must belong to the asset.
- If a prefix is removed from the settings, its objects return to the asset around it, unless the prefix is marked sensitive. Then they stay closed until a person clears the mark.
- Object keys can reveal private information, so listing needs `READ`.

### 3.3 Capability model

Capabilities tell a consumer what it can do with an asset before it tries. They are worked out at three levels, and each level can only narrow the one above:

1. **Plug-in:** what the code supports.
2. **Connection:** what this server version and account support, as recorded during discovery.
3. **Asset:** what this specific asset supports.

They are answered from stored metadata, so asking never wakes a suspended source.

```json
{
  "asset_id": "ast_products_vec",
  "operations": {
    "read": {
      "filter_operators": ["eq", "in", "gt", "lt"],
      "sort": false,
      "pagination": true
    },
    "search": {
      "modes": ["vector"],
      "query_input": ["vector"],
      "vector_dimension": 1024,
      "metric": "cosine",
      "max_results": 1000,
      "pagination": false
    }
  }
}
```

An operation that is not listed is not supported. Capabilities describe what is technically possible, while grants describe what is allowed. A caller needs both.

## 4. Data Catalog

### 4.1 Components

| Component | Responsibility |
|---|---|
| Source registry | Registers sources, their owners, scan scope and schedule |
| Discovery | Runs scans, matches assets, detects changes |
| Asset store | Holds current assets and their schema history |
| Search | Finds assets by name, description, tag, kind or field name |
| Governance | Manages owners, tags, sensitivity and grants, and makes permission decisions |
| Lineage | Stores and queries relationships between assets |

### 4.2 Discovery and freshness

The Catalog keeps a stored copy of technical metadata, because search, history and change detection need one. Scans keep it current, on a schedule or on request. Each asset shows when it was last seen, so consumers can judge freshness.

Rules for scans:

- **Incomplete scans change nothing.** Results are applied only after the whole scan succeeds, so an asset is never marked `missing` by mistake.
- **A scan counts only for the settings and secrets it used.** If the settings change while it runs, its result is discarded. If a secret changes, data stays closed until the next scan.
- **A newer scan wins.** If two scans overlap, results from the one that started first are discarded once the other has finished.
- **Missing assets cannot be read.** Their metadata and history stay visible, but data operations fail with `STALE_METADATA` until a scan finds the asset again.
- **Missing assets are kept for a retention period.** Their descriptions, grants and lineage return if the asset does.
- **Discovery does not read business data.** Inferring a schema from documents is a separate operation that must be turned on for the source.

Each detected change goes into an ordered **change feed**: `created`, `schema_changed`, `renamed`, `recreated`, `missing`, `restored`, `review_required` or `sensitivity_kept`. Consumers read the feed from their last position. Ontyvia, for example, can use it to find mappings affected by a schema change.

### 4.3 Three kinds of metadata

| Kind | Written by | Example |
|---|---|---|
| Technical | Scans | Columns, types, constraints |
| Curated | People or authorized systems | Description, owner, tags, sensitivity |
| Derived | Profiling | Null rate, distinct count |

They are stored separately. A scan never overwrites curated metadata.

A curated description explains a technical asset, such as "one row per order line". Defining what an "Order" means to the business is Ontyvia's role.

### 4.4 Permissions

Grants connect a user, group or service to a privilege on a source, container or asset. They are inherited downward, and access is denied by default.

| Privilege | Allows |
|---|---|
| `BROWSE` | Find the asset and see its technical and curated metadata |
| `READ` | Read, search, retrieve, sample and profile data, and see profile results |
| `NATIVE_QUERY` | Send source-native queries. Can only be granted on a whole source |
| `MANAGE` | Edit curated metadata and grants |
| `WRITE` | Reserved for future mutation |

- **Sensitive assets need a direct grant.** If an asset or any of its fields is marked sensitive, an inherited `READ` is not enough. This gives the mark a real effect before column-level permissions exist. Assets inside a sensitive container, and views over a sensitive asset, are treated the same way.
- **Views wait for their tables.** While a changed sensitive asset awaits approval, every view that draws on it is paused too, directly or through other views. Approving the asset resumes them all. A view that starts drawing on other sensitive data needs its own approval. Only extracted lineage counts, because reported lineage describes copies made in the past.
- **A scan never removes protection.** If a rename, a move or a new view definition would make a sensitive asset ordinary, it is marked sensitive itself, and only a person can clear the mark. This also covers a table that is renamed away while a new one takes its place.
- **Administrators need `READ` too.** They can browse and manage everything, but reading data takes an explicit grant.
- **Profiles need `READ`.** Minimums, maximums and frequent values are real data. A stored profile is shown only while the source is read with the settings and secrets that made it, and only if the asset still supports profiles.
- **Search results are filtered.** Callers do not see assets they cannot browse, including in result counts and lineage graphs.

**Native queries are the main governance gap.** Datyvia cannot reliably tell which tables a SQL statement touches, because views and functions hide them. `NATIVE_QUERY` therefore gives a caller everything the connection's account can read, including sensitive assets. It should be granted rarely, and most consumers should use the portable read operation.

**Governance applies only to access through Datyvia.** Anyone who holds a source's own credentials can bypass it, so source-side permissions remain necessary.

### 4.5 Lineage

A lineage edge says that one asset is derived from another. Each edge records where the information came from and when it was last confirmed.

| Origin | How it arrives |
|---|---|
| `extracted` | A plug-in reads it from the source, such as Postgres view definitions |
| `reported` | An external pipeline sends it through the public interface |
| `manual` | A person with `MANAGE` on the downstream asset enters it |

Reported lineage should accept [OpenLineage](https://openlineage.io/docs/spec/object-model) events. Its model of jobs, runs and datasets fits this need, and tools that already emit it could then integrate without custom work. Datasets are matched to assets by locator. Unmatched datasets are kept as external nodes, so the graph shows the gap.

Reporting systems must be authorized for the assets they report on. Foreign keys are stored as constraints, not lineage. Reads through Datyvia appear in the audit log, not in lineage.

**Lineage will be incomplete** wherever a pipeline runs outside Datyvia and does not report. The interface must present it as known lineage, not as proof that no other dependency exists.

## 5. Data Connector

### 5.1 Components

| Component | Responsibility |
|---|---|
| Plug-in registry | Records installed plug-ins, versions and contract compatibility |
| Connection manager | Opens, pools, checks and closes connections |
| Capability resolver | Combines plug-in, connection and asset capabilities |
| Executor | Authorizes, validates, runs, limits and audits each operation |

### 5.2 Plug-in contract

Every plug-in must implement:

| Function | Purpose |
|---|---|
| `describe` | Return its identity, contract version, configuration schema and capabilities |
| `check` | Test a connection and report clear errors |
| `capabilities` | Report the capabilities of an asset, without contacting the source |
| `discover` | Return assets in pages, and say whether the scan completed |

It may also implement `read`, `search`, `retrieve`, `sample`, `profile`, `native_query` and `extract_lineage`, and for object stores `list_items`, `stat_item` and `open_item`. `mutate` and `subscribe` are reserved names.

It should implement `target`, which names the place its settings lead to, without the account. Without it, every change of a setting or password counts as another place.

Rules for plug-ins:

- They never make permission decisions, and they receive only the credentials for their own connection.
- They must reject what they cannot do. Silently ignoring a filter would return wrong data.
- They translate source errors into the shared error codes and keep the original message for diagnosis.
- For sensitive assets, they compare the native ID with what they actually read, if the source allows it, and fail with `STALE_METADATA` on a mismatch.
- They honour the limits, timeouts and cancellation they are given.
- They must pass a shared conformance test suite, which checks that declared capabilities match actual behaviour.

### 5.3 Operations

| Operation | Meaning |
|---|---|
| `read` | Select fields from one asset, with optional filter, sort and limit |
| `search` | Rank results by keyword or vector similarity |
| `retrieve` | Fetch a record or object by its key |
| `sample` | Return a small number of records, with the sampling method stated |
| `profile` | Compute statistics, reporting whether they are exact or estimated |
| `native_query` | Run a query in the source's own language |
| `list` | List the objects of a bucket or prefix, in pages |
| `stat` | Return the size, time, type and version of one object |
| `download` | Stream the content of one object |

`read` is deliberately small. It has no joins or aggregation, so it can mean the same thing on every source. More complex work uses `native_query`, and the caller then accepts a dependency on that source's language.

**Vector search takes a vector from the caller.** Some sources can create the embedding themselves. A plug-in can declare this by adding `text` to `query_input`, but the core never depends on it.

**Downloads pass through Datyvia.** Handing out a temporary link to the store would be faster, but Datyvia could then neither record the transfer nor end it. Content is streamed in small pieces and never held in memory as a whole. The size limit counts real bytes, because a stated size can be missing or wrong. Every download ends with one audit record: complete, failed, timed out or cancelled. If a download fails midway, the connection is closed before the promised length, so the caller can tell.

### 5.4 Execution flow

```mermaid
sequenceDiagram
    participant C as Consumer
    participant X as Data Connector
    participant K as Data Catalog
    participant A as Audit
    participant P as Plug-in
    C->>X: read(asset_id, fields, filter, limit)
    X->>K: resolve_and_authorize(caller, read, asset_id)
    K-->>X: allowed, with locator and connection
    X->>X: validate against capabilities
    X->>A: record start
    X->>P: read(locator, request, limits)
    P-->>X: rows and cursor
    X->>A: record outcome
    X-->>C: result
```

- **Permission and asset version are read together.** A scan that finishes in between cannot swap in a version that nobody checked. A request that has already been allowed is completed, even if access is revoked while it runs.
- **Denied requests are also audited.**
- **Audit comes before access.** If the start record cannot be written, the read does not run. A start without an outcome shows that something failed midway.
- **Results are paged.** Each page carries a cursor if more data is available. A cursor is tied to the caller, the request and the asset version, and permission is checked again for every page.
- **Truncation is explicit.** If a limit cut the result short, the response says so.
- **Values keep their precision.** Large integers and decimals must survive encoding.

### 5.5 Errors

| Code | Meaning | Retry? |
|---|---|---|
| `INVALID_REQUEST` | The request is malformed | No |
| `UNAUTHENTICATED` | The caller's identity could not be verified | No |
| `NOT_FOUND` | The asset does not exist, or the caller may not browse it | No |
| `PERMISSION_DENIED` | The caller can browse the asset but not do this | No |
| `UNSUPPORTED_CAPABILITY` | The asset cannot do this | No |
| `STALE_METADATA` | The source no longer matches the Catalog | After a rescan |
| `SOURCE_UNAVAILABLE` | The source is down, suspended or waking up. With the reason `secret_unavailable`, an administrator must repair its secret first | Yes, with delay |
| `LIMIT_EXCEEDED` | A Datyvia or source limit was reached | Depends on the limit |
| `TIMEOUT` | The operation took too long | Yes, for reads |
| `SOURCE_DENIED` | Datyvia allowed the request, but the source account may not do it | No |
| `SOURCE_ERROR` | Any other source failure | No |

## 6. Security

**Caller identity.** Users and services authenticate through an external identity provider. Datyvia does not manage passwords.

**Source identity.** In version 1, each source connection uses one configured account, and Datyvia applies its own permissions on top. That account should be read-only and limited to the intended scope, because it sets the maximum possible exposure. The plug-in contract includes an optional caller identity, so passing users through to the source can be added later.

**Agents acting for people.** An agent authenticates as itself and can state which user it acts for. In version 1 that statement is recorded in the audit log but does not affect permissions, because Datyvia cannot yet verify it. An agent should therefore have only the access that all of its users may share.

**Credentials.** Configuration holds references to a secret store, never the secrets themselves. Secrets must not appear in metadata, logs, errors or audit records.

**Audit.** Each record contains the caller, stated user, operation, asset, decision, time, duration and row count. Returned data is never recorded. Filter values and native query text can contain personal data, so recording them is configurable.

**Plug-in trust.** A plug-in handles credentials and data, so version 1 runs only first-party plug-ins. The contract passes only serializable data, which allows third-party plug-ins to run in isolated processes later.

## 7. Public interface

The operations below are independent of any protocol. REST and MCP are thin layers over them, and a Python SDK would be another. MCP offers agents only the operations that read.

| Group | Operations |
|---|---|
| Sources | Register, change settings, remove, check, scan |
| Discovery | Search assets, get asset with its generation and schema version, list children, get schema history |
| References | Resolve a locator to an asset ID, and the reverse |
| Capabilities | Get the capabilities of an asset |
| Data | Read, search, retrieve, sample, profile, native query. List, inspect and download objects |
| Governance | Manage descriptions, owners, tags, sensitivity and grants. Approve changed sensitive assets. Query audit records |
| Lineage | Get upstream and downstream assets, report lineage |
| Changes | Read the change feed from a position |

Example read request and response:

```json
{
  "operation": "read",
  "asset_id": "ast_7f3k9",
  "fields": ["id", "total"],
  "filter": { "field": "total", "op": "gt", "value": "100.00" },
  "limit": 50
}
```

```json
{
  "fields": [
    { "name": "id", "type": "int64" },
    { "name": "total", "type": "decimal" }
  ],
  "rows": [["9007199254740993", "129.50"]],
  "next_cursor": "c_81ab",
  "truncated": false
}
```

A request can also name the generation and schema version it expects, and fails with `STALE_METADATA` if the asset has moved on. [consumer-guide.md](consumer-guide.md) explains how a product can store references to assets and keep them valid.

The interface is versioned. Within a major version, changes can only add optional elements, and consumers must ignore fields they do not recognize.

## 8. Walkthroughs: Postgres and Astra DB

These two sources are deliberately different. If both fit the same contracts without special cases in the core, the plug-in design is sound.

| | Neon Postgres | Astra DB |
|---|---|---|
| Hierarchy | schema → table or view | keyspace → collection or table |
| Schema | Declared | Declared for tables, may be absent for collections |
| Main operations | `read`, `sample`, `profile`, `native_query` | `read`, `search` (vector), `retrieve` |
| Extracted lineage | View definitions | None planned |
| Native ID | Table OID | None assumed, so a rename appears as a missing asset plus a new one |

### 8.1 Postgres: find and read orders

1. An administrator registers `sales-pg` with a read-only account and a secret reference. `check` confirms the connection.
2. A scan reads the Postgres system catalogs and returns schemas, tables, columns, keys and view dependencies.
3. The Catalog stores `public.orders` as `ast_7f3k9`. It also records that the view `public.daily_sales` is derived from it.
4. The owner adds a description and grants `READ` to the service `sales-agent`.
5. The agent searches for "orders", gets `ast_7f3k9`, and checks its schema and capabilities.
6. The agent sends the read request from section 7. The Connector authorizes it, and the plug-in turns it into parameterized SQL.
7. The agent receives rows, and the audit log records the access.

Postgres system catalogs can list tables that the account cannot read. The plug-in must report those assets without the `read` capability.

### 8.2 Astra DB: find similar products

1. An administrator registers `product-vectors` with an API endpoint and a read-only token reference.
2. A scan finds the collection `products`. Its `vector` facet records the dimension and similarity metric. It has no `schema` facet, because no schema is declared.
3. The agent finds the asset and sees that it supports vector search with 1,024 dimensions.
4. The agent creates an embedding with its own model and sends it:

```json
{
  "operation": "search",
  "asset_id": "ast_products_vec",
  "mode": "vector",
  "vector": "<1024 numbers>",
  "filter": { "field": "category", "op": "eq", "value": "shoes" },
  "limit": 10
}
```

5. The plug-in translates this into an Astra Data API request and returns matches with similarity scores.

If the vector has the wrong dimension, the Connector rejects the request before contacting Astra DB. Datyvia cannot detect a vector made with the wrong model, so the owner should record the embedding model in the asset's curated metadata.

### 8.3 What the free tiers require

| Fact | Effect on the design |
|---|---|
| Neon Free suspends compute after 5 minutes idle and includes 100 CU-hours per project per month ([plans](https://neon.com/docs/introduction/plans)) | Scan daily or on request. Scanning every few minutes would keep a 0.25 CU compute running all month, using about 180 CU-hours |
| Astra DB Free hibernates after two days without activity. The first request then fails with a 503, and waking takes a few minutes ([statuses](https://docs.datastax.com/en/astra-db-serverless/databases/database-statuses.html)) | Report `SOURCE_UNAVAILABLE` with a retry delay. Never treat this as missing assets |
| A hibernated Astra DB Free database is deleted if not resumed within 30 days (same page) | Do not keep the only copy of test data there |
| Astra vector search returns at most 1,000 results, without paging ([limits](https://docs.datastax.com/en/astra-db-serverless/api-reference/dataapi-limits.html)) | Declare `max_results: 1000` and `pagination: false` |

These limits were checked in December 2026 and may change. They belong in plug-ins and configuration, not in the core.

## 9. Deployment

Version 1 is **one deployable application** containing both modules, plus:

- a metadata store for the Catalog, audit records and change feed
- an external secret store
- an external identity provider
- a background worker for scans and profiling

The modules communicate only through the contracts in section 2, so they can be split into separate services later. The likely reason to split would be running the Connector inside a private network close to the data.

Each deployment serves one organization. Development, test and production use separate deployments.

If the Catalog is unavailable, data access stops, because permissions cannot be checked. If a source is unavailable, its metadata can still be browsed.

## 10. Version 1 scope and roadmap

| Milestone | Delivers | Done when |
|---|---|---|
| **0. Contract review** | Agreed decisions in section 11, detailed core contracts, technology choices | Both walkthroughs and an Iceberg example work on paper |
| **1. Catalog on Postgres** | Registration, scanning, search, schema history, change feed | Renames, rebuilds and failed scans behave as described |
| **2. Governance** | Identity, grants, tags, sensitivity, audit | Denied and hidden assets are not visible anywhere |
| **3. Data access on Postgres** | `read`, `sample`, `profile`, `native_query` | Every access is authorized and audited, and the conformance suite passes |
| **4. Astra DB** | Second plug-in with vector search | **It is added without changing the core** |
| **5. Lineage** | Postgres extraction and reported lineage | An external pipeline's lineage appears next to extracted lineage |

Version 1 is complete after milestone 5. Governance comes before data access so that no ungoverned read path is ever built. Milestone 4 is the real test of the architecture. If the core has to change, the contracts need revision before more plug-ins are written.

After version 1, the order is:

1. **S3-compatible object stores**, to test files and very large asset counts. Built, and tested against SeaweedFS.
2. **Iceberg with an open query engine.** Built, and tested against Trino.
3. **watsonx.data**, over the same kind of Iceberg data.

Iceberg is a table format, so querying it needs a catalog and an engine. Testing it with an open engine first shows that Datyvia does not depend on IBM products.

## 11. Decisions for review

These are adopted for the prototype and can still be changed.

| # | Decision | Main alternative | Why, and what it costs |
|---|---|---|---|
| D1 | Governance and lineage are core Catalog functions | Metadata only, with governance left to other tools | Agents need controlled access. Cost: a larger version 1 |
| D2 | Store metadata and refresh it by scanning | Always read metadata live | Enables search, history and lineage. Cost: metadata can be out of date |
| D3 | Opaque asset IDs, matched by locator first | Use the source path as the ID, or match by native ID first | References survive renames and rebuilds. Cost: consumers must check the generation, and sensitive assets need approval after a change |
| D4 | Small portable `read`, plus `native_query` | One full query language for all sources, or native queries only | Simple and predictable. Cost: joins need native queries |
| D5 | `NATIVE_QUERY` is granted per source | Parse SQL to check each table | Honest about what can be enforced. Cost: broad access for those who have it |
| D6 | One configured account per source | Pass each user's identity to the source | Works with every source. Cost: Datyvia alone enforces per-user rules |
| D7 | Version 1 is read-only | Include mutation | Lower risk. Cost: Ontyvia's write actions must wait |
| D8 | One application with strict module boundaries | Two services from the start | Simpler to build and run. Cost: modules cannot scale separately at first |
| D9 | First-party plug-ins only in version 1 | Isolated third-party plug-ins | Avoids building a sandbox early. Cost: no external ecosystem yet |
| D10 | Accept OpenLineage events for reported lineage | A Datyvia-specific format | Reuses an existing standard. Cost: dataset names must be mapped to locators |

D3, D4 and D6 are the hardest to change once consumers and plug-ins exist.

## 12. Open questions

Open questions and the current answer to each are in [decisions.md](decisions.md#open-questions).
