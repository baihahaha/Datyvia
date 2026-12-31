# Datyvia Decisions and Open Questions

Last updated: 2026-12-31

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
| T7 | The S3 plug-in uses `botocore`, the core of the AWS SDK | Request signing is security code that should not be rewritten. It is lighter than the full SDK | Easy |
| T8 | SeaweedFS is the S3 test server | MinIO's free edition is no longer maintained. The plug-in itself uses only the standard interface | Easy |
| T9 | MCP uses the official Python library, version 2 | It supports the current protocol and older clients. Its lower-level interface is used, because the simpler one ignores misspelled arguments | Easy |
| T10 | Trino is called over HTTP, without its Python library | The protocol is small, and Datyvia needs control of time limits, cancelling and errors | Easy |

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
| B14 | Plug-ins must state the contract version they were written for, now 3 | An outdated plug-in is refused at startup instead of failing later |
| B15 | A view is paused while a sensitive asset it draws on awaits approval | The view itself does not change, yet it would show the new data. Approving the asset resumes its views |
| B16 | A scan can add sensitivity but never remove it | Renaming a table away or redefining a view would otherwise expose its data. The cost is that an owner must sometimes clear a mark by hand |
| B17 | Every read of a sensitive Postgres table checks that it is still the cataloged one | Scans run daily, so a replacement could otherwise be read for hours. The cost is one small extra query |
| B18 | Plug-ins cannot add their own facets for now | Nothing could check what they expose, and no plug-in needs one |
| B19 | `can_read` means the caller can read the asset right now | It is false for missing and paused assets and for sources that need a scan (`source_ready` is false), and their stored profile is hidden |
| B20 | Data requests can name the asset version they expect | A saved mapping must not read data that now means something else. It is optional, so exploring stays simple |
| B21 | A changed comment is not a new schema version | It would end every saved reference for no reason |
| B22 | Empty values sort last in both directions | Sources differ, so consumers need one rule |
| B23 | An object belongs to the most specific cataloged prefix, and only that asset can open it | A grant on a bucket must not open a protected folder inside it |
| B24 | Object keys are checked as given and in plain form | The test server opened `hr/x` for `/hr/x` and `hr\x`, which would have bypassed B23 |
| B25 | Removing a sensitive prefix from the settings does not open its objects | A settings change is not a decision to share |
| B26 | Downloads pass through Datyvia, up to 25 MB by default and 100 MB at most | Temporary links could not be audited or ended |
| B27 | A source's settings can change without registering it again | Registering again would lose all grants and marks |
| B28 | Agents connect through MCP on the same server, at `/mcp`, with the same tokens | It is a second thin adapter, so permissions and audit cannot differ from REST |
| B29 | MCP offers no native queries, administration or writing | A native query bypasses asset permissions, and an agent can be misled by text it reads |
| B30 | An MCP result over 60,000 characters is refused, not cut | Agents have little room for text, and a silent cut would look complete |
| B31 | MCP returns only text files, up to 50 KB | Larger and other files need the REST download |
| B32 | One Trino source is one catalog | Each catalog has its own owner, account and permissions |
| B33 | Iceberg results have pages only when sorted | A page needs an order, and ordering a whole table by default would be slow. Every page comes from the same snapshot |
| B34 | A Trino view is not readable if Trino does not tell what it reads | It could show sensitive data, and nobody would know |
| B35 | A table that Trino cannot describe fails the scan | Recording it without fields would look like a real change. The `schemas` setting can leave it out |

| B36 | After a source's settings or secrets change, nothing is read until a scan succeeds | Old permissions would otherwise apply to data nobody has cataloged. Secrets are read again for every request, so this also holds for a running server. The cost is a short pause, also after a new password. The server scans by itself within about a minute, unless the source is scanned by hand only |
| B37 | A source that leads to another place has all its assets replaced | A copied database has the same names and native IDs. Ordinary assets keep their grants, and sensitive ones wait for approval, as in B9 |
| B38 | An approval names the review it answers | A view can switch to other sensitive data without a new version, and an old approval would have covered it |
| B39 | A stored profile belongs to the settings and secrets that made it | Another source account may not be allowed to see its values. After a new password, profiles must be computed again |
| B40 | A secret that is missing or cannot be read is reported as `SOURCE_UNAVAILABLE`, with the reason `secret_unavailable` | The caller's request was fine, and an administrator must act. Metadata stays visible, and other sources are still scanned |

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
| Q11 | How should agents sign in to MCP? | With a Datyvia token in a header. Clients that only support browser sign-in cannot connect until Q1 is answered |
| Q12 | Are row and column permissions needed? | Later. For now, marking one field sensitive protects the whole table |
| Q13 | Should Datyvia detect sensitive data by itself? | Not yet. It could suggest marks for an owner to confirm |
| Q14 | Which source comes next? | None for now. A first real use through Ontyvia comes next, and watsonx.data waits until someone needs it |

## Known limits of the prototype

- **Native queries can read everything the source account can read**, including sensitive assets.
- **Astra DB does not report token permissions.** A table the token cannot read still appears readable, and the read then fails with `SOURCE_DENIED`.
- **Keyword search may return nothing.** Astra DB reports that keyword search is enabled, but not whether the documents contain keyword content.
- **Data changing during paging** can cause rows to be repeated or missed in Postgres.
- **Vector search on Astra DB tables** is not supported yet. Collections are.
- **A paused sensitive asset can still be read through a native query**, because native queries bypass asset permissions.
- **New content without a declared field goes unnoticed.** This affects document collections, and Astra DB tables replaced between two scans.
- **A redefined Postgres view goes unnoticed until the next scan**, because `CREATE OR REPLACE VIEW` keeps the view's identity.
- **Views that read through a function have incomplete lineage**, so a changed table behind the function does not pause them.
- **S3 permissions are not reported.** Datyvia cannot tell whether an access key can also write.
- **A bucket that is deleted and created again** between two scans looks the same as before.
- **The same bucket registered twice** has separate permissions in each source, so a protected prefix in one is not protected in the other.
- **File names that differ only in upper and lower case** count as different. A store that ignores case could open a protected file under another spelling.
- **MCP answers only on this computer.** Requests to any other host name are refused, and clients that can only start a local program (stdio) are not supported.
- **Text in the data can try to mislead an agent.** Datyvia tells agents to treat it as data, but cannot enforce that. Limit what an agent may read.
- **A replaced Iceberg table goes unnoticed if it reuses the old storage location.** Trino gives every new table its own location by default, but other tools may not.
- **A Trino view over another catalog** has no link to that catalog's tables, so a sensitive mark there does not protect it. The same holds for tables the source account cannot see.
- **Trino sign-in** supports a user with or without a password, not OAuth or certificates.
- **Missing assets are never purged**, and asset search checks every asset in turn.
- **Lineage has gaps** wherever a pipeline does not report to Datyvia.
