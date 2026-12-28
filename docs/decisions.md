# Datyvia Decisions and Open Questions

Last updated: 2026-12-28

This file records what was decided for the first prototype, and what is still open. The design itself is in [architecture.md](architecture.md), and decisions D1 to D10 are explained in its section 11.

The product owner asked for the prototype to go ahead on recommended defaults. Every decision below can still be changed. The last column says how hard that would be.

## Decisions

### Architecture

| # | Decision | Status in the prototype | Hard to change? |
|---|---|---|---|
| D1 | Governance and lineage are part of the Data Catalog | Built | Medium |
| D2 | Metadata is stored and refreshed by scanning | Built, daily by default | Medium |
| D3 | Assets have stable IDs, matched by location first | Built | **Hard** |
| D4 | One small portable `read`, plus native queries | Built | **Hard** |
| D5 | `NATIVE_QUERY` is granted on a whole source | Built | Easy |
| D6 | One configured account per source | Built | **Hard** |
| D7 | Read-only | Built | Medium |
| D8 | One application with strict module boundaries | Built | Medium |
| D9 | First-party plug-ins only | Built, with no isolation | Medium |
| D10 | Reported lineage uses OpenLineage events | Built for completed runs | Easy |

### Technology

| # | Decision | Why | Hard to change? |
|---|---|---|---|
| T1 | Python 3.12 or later | Mature drivers for every planned source | **Hard** |
| T2 | REST API with FastAPI | Works with any consumer and documents itself at `/docs` | Easy: it is a thin adapter |
| T3 | SQLite for the catalog and audit trail | No server to install, and nothing is written to your sources | Medium: a shared deployment needs Postgres |
| T4 | Plug-ins are Python packages found through the `datyvia.plugins` entry point | A separate package can add a source without changing the core | Medium |
| T5 | Astra DB is called over HTTP, without its SDK | Fewer dependencies and direct control of paging and errors | Easy |
| T6 | A single-page web interface with no build step | Owners need a way to manage tags and access | Easy |

### Behaviour settled while building

| # | Decision | Reason |
|---|---|---|
| B1 | An incomplete scan changes nothing at all | This is simpler and safer than applying part of a scan |
| B2 | Administrators can manage everything but need a grant to read data | Their data access is explicit and audited |
| B3 | A view over a sensitive asset is treated as sensitive | An inherited grant could otherwise read the table through the view |
| B4 | Capabilities come from stored metadata, without contacting the source | Asking what an asset can do should not wake a suspended database |
| B5 | Postgres tables without a primary key are not paged | Without a unique order, pages could repeat or skip rows |
| B6 | Documents without a declared schema are returned whole, unless fields are requested | Guessing columns would give unstable results |
| B7 | A new error, `SOURCE_DENIED`, means Datyvia allowed a request but the source account may not do it | Real testing showed that these cases need different fixes |
| B8 | Each asset has a generation and a schema version | Consumers can tell that a table was replaced or changed, even though its ID stays the same |
| B9 | A sensitive asset that is replaced or gains a field cannot be read until someone with `MANAGE` approves it | Old grants would otherwise expose new data. Ordinary assets keep working, so nightly rebuilds lock nobody out |
| B10 | Missing assets can be browsed but not read | The core must not depend on each source to refuse |
| B11 | When scans overlap, the one that started later wins | A slow old scan could otherwise mark existing tables as missing |
| B12 | Plug-ins must declare every native property they return | Anyone who may browse can see them, so data must not slip in |
| B13 | One malformed asset fails the whole scan | Consumers never see metadata that breaks the contract. The cost is that a faulty plug-in blocks updates for its source |
| B14 | Plug-ins must state the contract version they were written for, now 2 | An outdated plug-in is refused at startup instead of failing later |

## Open questions

Each question has a current answer that the prototype follows.

### Needs an answer before other people use it

| # | Question | Current answer |
|---|---|---|
| Q1 | Which identity provider should handle sign-in? | Datyvia issues its own access tokens. Replace them with OpenID Connect |
| Q2 | How should an agent prove which user it acts for? | The user's name is recorded in the audit trail but not verified, so it grants nothing |
| Q3 | How many sources, assets and simultaneous users must be supported? | Designed for one team and up to a few thousand assets. Not load-tested |
| Q4 | How long are audit records kept, and who may read them? | Kept forever, visible to administrators only |
| Q5 | May the audit trail store the text of native queries? | Yes, because it helps investigations. It can contain personal data, so `DATYVIA_AUDIT_QUERY_TEXT=0` turns it off |
| Q6 | Where will it run, and where will secrets be kept? | On one computer, with secrets in `.env`. Use a secret manager when deployed |

### Affects the next features

| # | Question | Current answer |
|---|---|---|
| Q7 | Is a daily scan fresh enough? | Yes, plus scanning on request. Frequent scans would keep Neon awake and use up its free quota |
| Q8 | Should a rebuilt table keep its permissions? | Yes, unless it is sensitive. See B9 |
| Q9 | When does Ontyvia need to write data? | Not before version 2. It needs its own design for approval, repeated requests and conflicts |
| Q10 | Should `read` support joins or totals? | No. Use native queries until a real need appears |
| Q11 | Should agents connect through MCP? | Yes, as the next adapter over the same operations |
| Q12 | Are row and column permissions needed? | Later. For now, marking one field sensitive protects the whole table |
| Q13 | Should Datyvia detect sensitive data by itself? | Not yet. It could suggest marks for an owner to confirm |
| Q14 | Which source comes third? | MinIO, then Iceberg with Trino, then watsonx.data |

## Known limits of the prototype

- **Native queries can read everything the source account can read**, including sensitive assets.
- **Astra DB does not report token permissions.** A table the token cannot read still appears readable, and the read then fails with `SOURCE_DENIED`.
- **Keyword search may return nothing.** Astra DB reports that keyword search is enabled, but not whether the documents contain keyword content.
- **Data changing during paging** can cause rows to be repeated or missed in Postgres.
- **Vector search on Astra DB tables** is not supported yet. Collections are.
- **A paused sensitive asset can still be read through a native query**, because native queries bypass asset permissions.
- **New content without a declared field goes unnoticed.** This affects document collections, and Astra DB tables replaced between two scans.
- **Missing assets are never purged**, and asset search checks every asset in turn.
- **Lineage has gaps** wherever a pipeline does not report to Datyvia.
