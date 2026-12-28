# Datyvia: Recommended Next Steps

**Date:** 2026-12-28 (SGT)
**Code state:** `main` at `c66d308`
**Status:** proposal. Nothing described here has been built yet.

## 1. Recommendation

**Build an S3 object storage plug-in next, and test it against SeaweedFS instead of MinIO.**

Postgres and Astra DB both return rows. Object storage holds files, and a bucket can contain billions of them. It is the best remaining test of whether the core really works for any kind of source.

The product target stays the same: the plug-in uses the standard S3 API, so it is meant to work with AWS S3, MinIO and similar stores. Only the test server changes.

**Why not MinIO:** its free edition is [archived and marked "no longer maintained"](https://github.com/minio/minio). It is distributed as source code only, and its last release was in October 2025. [SeaweedFS](https://github.com/seaweedfs/seaweedfs) is actively maintained, uses the Apache 2.0 licence and supports the S3 API. Its suitability for our tests still has to be confirmed in step A.

## 2. Where the project stands

| Area | State |
|---|---|
| Data Catalog | Discovery, search, schema history, permissions, sensitivity, lineage and audit work |
| Data Connector | Postgres and Astra DB plug-ins work, read-only |
| Contract hardening | Asset generation, schema version, metadata validation and plug-in version checks are done |
| Tests | 105 pass locally and on GitHub, on Python 3.12 and 3.14 |
| Not ready | Use by several people: sign-in, secret storage and scale are still basic |

Two points from the ChatGPT review remain partly open:

- **References to fields.** Ontyvia can store an asset ID, generation and schema version, but there is no agreed format for pointing to one field. See step C.
- **Connection-level capabilities.** They are still folded into each asset's capabilities. Object storage will show whether they need their own level.

## 3. Step A: the S3 plug-in

### What it should do

| Need | Proposed behaviour |
|---|---|
| Discovery | Catalog the buckets and prefixes named in the source settings. Never catalog individual files |
| List files | `read` on a bucket or prefix lists files live, page by page: key, size, modified time, ETag |
| File details | `retrieve` returns the same facts for one file |
| File content | A new operation, `download`, streams one file with a size limit |
| Not supported | Filters, sorting, search, profiling, native queries and writing |

Prefixes are configured by the owner. Datyvia should not guess them, because a prefix can be a dataset, a date or just part of a file name.

### Expected core changes

The original goal was that a new source needs no core change. **Object storage will need some**, and this is the time to find out. Each change must be generic, with no S3-specific condition in the core.

1. **Streaming content.** Every current operation returns rows, so none can carry a file. `download` needs a plug-in method, a REST endpoint and audit records that cover the whole transfer, including one that stops halfway.
2. **Keys for live items.** `retrieve` currently requires an asset's declared primary key. A bucket has no such constraint, so its key fields need another way to be declared.
3. **A `storage` facet.** It should describe only what is common to object stores, such as whether versioning is on.

### The main security risk

Prefixes overlap. If `hr/` is sensitive, someone with `READ` on the whole bucket could still open `hr/salaries.csv` **through the bucket**. Today, sensitivity passes from a container down to its contents, but does not restrict access through the container.

**Proposed rule:** a file belongs to the most specific cataloged prefix that contains it. Reading it always requires permission on that prefix, whichever asset the request names. Listing the parent leaves out files that belong to a cataloged child prefix.

File names can themselves reveal private information, so listing needs `READ`, not only `BROWSE`.

### Why not give out temporary download links

S3 can create signed links that let a consumer download directly. They are faster for large files, but Datyvia could not record what was actually downloaded or withdraw permission before the link expires. Start with streaming through Datyvia, and reconsider if large files become a real need.

### Done when

- A fresh S3 source can be registered, scanned, listed and downloaded from, using a read-only account.
- The core contains no S3-specific logic, and the Postgres and Astra DB tests still pass.
- Tests prove that a sensitive prefix cannot be listed or downloaded through its bucket.
- Discovery makes the same number of requests however many files a prefix contains.
- An interrupted or oversized download ends cleanly and is recorded in the audit trail.
- The tests run on GitHub without any cloud account or password.

## 4. What comes after

| Step | What | Why in this order |
|---|---|---|
| **B** | MCP adapter | Agents could use Datyvia directly. It is a thin layer over existing operations, so it carries little design risk |
| **C** | Ontyvia trial on one real use case | Shows which field references and multi-table queries are needed, before we design them |
| **D** | Iceberg with Trino | Builds on object storage and proves that Datyvia works with an open query engine |
| **E** | watsonx.data | Reuses what step D establishes |

**Difference from the ChatGPT review:** it puts the Ontyvia trial last. I would run a small one before Iceberg, because a real consumer can expose contract mistakes while they are still cheap to fix.

**Before anyone else uses Datyvia,** whichever step we are on: real sign-in (Q1), verified agent identity (Q2), a secret manager (Q6) and a load test (Q3). The question numbers refer to [decisions.md](../docs/decisions.md).

## 5. What I would not do now

- **More relational databases.** They would teach us little about the design.
- **Writing to sources.** It needs its own design for approvals and conflicts.
- **Our own SQL or cross-source query engine.** Existing engines such as Trino do this.
- **Row and column permissions.** Wait for a real case. Marking a field sensitive already protects its whole table.

## 6. Decisions for you

I would follow the suggested answer unless you say otherwise.

| # | Question | Suggested answer |
|---|---|---|
| 1 | Test with SeaweedFS instead of MinIO? | Yes |
| 2 | Should agents be able to download file content, or only list files? | Allow it, with `READ` and a size limit |
| 3 | What size limit per download? | 100 MB, adjustable |
| 4 | May files under a cataloged child prefix be read through the parent? | No, always use the child's permissions |
| 5 | Run a small Ontyvia trial before Iceberg? | Yes |

## 7. A safety task on your side

The Neon account Datyvia uses can also write. Datyvia only reads, but a read-only database account would add protection if Datyvia ever had a bug. This does not block step A.
