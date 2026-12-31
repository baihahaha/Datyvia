# Using Datyvia from Another Product

This guide is for developers of a product that stores links to enterprise data, such as an ontology platform. It uses only the public HTTP interface. A working example is in [examples/ontology_provider.py](../examples/ontology_provider.py).

## 1. Save a reference

Find the asset once, then store a reference next to your mapping. It contains no credentials.

`POST /v1/resolve` with `{"source": "crm", "path": ["shop", "customer"]}` returns the asset ID, its generation, its schema version and its status. To refer to one field, add its path:

```json
{
  "asset_id": "ast_7f3k9",
  "generation": 1,
  "schema_version": 4,
  "field_path": ["customer_id"]
}
```

- `generation` changes when the asset is replaced by another one with the same name.
- `schema_version` changes when its fields, types or keys change. A changed comment or row estimate does not count.
- `field_path` is a list, because a field can be named `a.b`, which is not the same as `b` inside `a`. Datyvia does not use the path itself. In requests, a field is its name as shown in the schema.

## 2. Read with the version you expect

Every data request on an asset accepts two optional members:

```json
{ "fields": ["customer_id"], "expected_generation": 1, "expected_schema_version": 4 }
```

If either differs, the request fails with HTTP 409 and the source is not contacted:

```json
{
  "error": {
    "code": "STALE_METADATA",
    "message": "'customer' has changed: schema version 4 was expected, but it is now 5.",
    "retry_after": null,
    "details": { "reason": "version_changed", "generation": 1, "schema_version": 5 }
  }
}
```

| `reason` | Meaning | What to do |
|---|---|---|
| `version_changed` | The asset changed since you saved the reference | Review the mapping |
| `missing` | The last scan did not find the asset | Wait for it to return, or remap |
| `source_changed` | The source, or the settings that lead to it, changed and Datyvia has not scanned it yet | Ask for a scan, then review |

Successful results include `asset_version`, so you can record where a value came from. Leave the expected versions out when exploring.

The version is the one Datyvia last **observed**. A change made since the last scan can go unnoticed, unless the asset is sensitive and its source can prove its identity.

## 3. Review a changed asset

`GET /v1/assets/{id}/history` returns the fields of every version. Compare what your mapping relies on: the fields you use, whether they can be empty, the primary key, the fields that must be unique and the links to other assets.

- **None of that changed, same generation:** move the reference to the new version.
- **A field is gone, has another type or can now be empty:** a person should correct the mapping.
- **The primary key changed, or a field you use is no longer unique:** a person should check it. For the primary key, do so even if you do not use it. The table may now hold the same object twice.
- **The old version is not in the history, or never had the field:** a person should check it.
- **New generation:** a person should confirm that it still holds the same kind of data, even if every field looks the same.

To notice changes early, read `GET /v1/changes` from your last position.

## 4. Rules that are easy to miss

- **Follow `next_cursor` until it is empty.** If `truncated` is true, more rows exist that you cannot page to. Treat the answer as incomplete. Iceberg tables have pages only when you sort by a field and leave out nested fields.
- **Ask what an asset supports.** `GET /v1/assets/{id}/capabilities` lists its filter operators and whether it can sort. Astra DB cannot sort, exclude values or compute profiles.
- **Exact numbers are text.** `int64` and `decimal` values arrive as strings, because JSON numbers would lose digits.
- **Empty values sort last**, in both directions.
- **Text order depends on the source.** Do not assume that two sources order text the same way.
- **`SOURCE_UNAVAILABLE` with the reason `secret_unavailable` is not your mistake.** An administrator must repair the source's secret, so do not retry quickly.
- **`BROWSE` shows metadata only.** Reading data, samples and profiles needs `READ`.

## 5. Files

Buckets and prefixes are assets. The files in them are not, so refer to a file by its asset and key:

| Request | Result |
|---|---|
| `POST /v1/assets/{id}/items/list` with `prefix`, `limit`, `cursor` | Keys, sizes, times and versions |
| `POST /v1/assets/{id}/items/stat` with `key` | The same facts and the content type of one file |
| `POST /v1/assets/{id}/items/download` with `key` | The content |

- **Use the asset that governs the file.** A file in `docs/hr/` is not found through `docs` if `docs/hr/` is an asset of its own.
- **Use keys exactly as listed.** Do not encode or clean them up.
- **Send `version` from the listing** to get HTTP 409 with the reason `item_changed` if the file has changed since.
- **Compare the received bytes with `Content-Length`.** A failure midway closes the connection early. Most HTTP clients report this as an error. If the header is missing, look for a connection error.
- **Do not trust the content type.** It is whatever the uploader claimed.

## 6. What the Ontyvia trial showed

On 2026-12-29, Ontyvia's own data engine ran on Datyvia through the example, without changes to Ontyvia. It used Neon and Astra DB, read-only.

| Check | Result |
|---|---|
| Load customers from Neon | 14 of 14 found |
| Follow customers to their purchases in Astra DB | 200 links, complete |
| Mark a mapped table as replaced (simulated in a catalog copy) | Refused with `STALE_METADATA` |

It led to these changes in Datyvia: expected versions, error details that programs can read, a defined place for empty values, and comments that no longer count as schema changes.

It also showed what is still missing:

| Gap | Effect | Suggestion |
|---|---|---|
| Astra DB cannot sort, and Ontyvia always asks for an order | The example reads up to 10,000 matching rows and sorts them itself. A 20-row page took 11 seconds | Let Ontyvia skip sorting when order does not matter |
| No profiles for Astra DB | Ontyvia cannot use profiles to suggest a mapping there | Profile a stated sample, if a real mapping needs it |
| No queries across tables | Ontyvia joins small results itself, which was enough here | Wait for a case that is too large for this |

The trial did not cover documents, writing, Ontyvia's AI features or many users at once.
