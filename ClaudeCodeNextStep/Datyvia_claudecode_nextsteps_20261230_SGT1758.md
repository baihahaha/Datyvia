# Datyvia: Next Step, First Real Use through Ontyvia

**Date:** 2026-12-30 (SGT)
**Code read:** Datyvia `047ac87`, Ontyvia `569869c`
**Status:** proposal. Nothing described here has been built, and Ontyvia has not been changed.
**Replaces:** the proposal of 2026-12-28. Its steps are done, except watsonx.data, which is postponed.

## 1. Recommendation

**Build one Ontyvia feature that gets all its data through Datyvia: a company credit overview.**

A user opens a company in Ontyvia and sees its loans and its credit limit. Ontyvia then answers one question: *do the loans stay within the limit?*

The data is already in the Neon database that Datyvia catalogs. This feature gives both products their first real use, and no new source is needed.

## 2. Why this feature

I compared the topics in the current catalog, using table and column names only. I did not look at the data for this.

| Topic | For | Against |
|---|---|---|
| **Company credit** (Neon) | Three small, clearly related tables. A rule that people really check. Sorting and paging work | Needs someone who knows what the amounts mean |
| Customers and purchases (Neon and Astra DB) | Uses two sources | Personal data. Astra DB cannot sort, and a 20-row page took 11 seconds in the earlier trial |
| Ontyvia's banking example | Ready to use | Invented data in local files, so it would prove little |

It also fits Ontyvia's own plan of 2026-12-30, which asks for one narrow pilot topic with real tables and a rule. That plan says the pilot must not wait for Datyvia. This proposal keeps to that: if another topic is chosen, only step C changes.

## 3. What the first version contains

| Part | Content |
|---|---|
| Company | Name and stock code, with its credit limit, the limit's currency and its end date |
| Loan | Type, amount, currency, start date and due date |
| Link | A company has loans |
| Rule 1 | Every loan is in the same currency as the limit |
| Rule 2 | The loans add up to no more than the limit |

Rule 1 matters because Ontyvia treats money as a plain number and would add different currencies together. If rule 1 fails, the result of rule 2 must not be shown as an answer.

**Not included:** changing data, documents, internal ratings, AI-generated definitions, Astra DB and shared use by several people. Ratings and documents are the natural next additions.

## 4. How the products connect

```mermaid
flowchart LR
    User --> Ontyvia[Ontyvia<br/>meaning and rules]
    Ontyvia -->|public HTTP interface<br/>own access token| Datyvia[Datyvia<br/>permissions and audit]
    Datyvia -->|read-only requests| Neon[(Neon)]
```

- **Ontyvia never receives the database password.** It holds only a Datyvia token.
- **Datyvia learns nothing about Ontyvia.** Any other product could make the same calls.
- **Datyvia stays optional for Ontyvia.** Its local file sources keep working.

## 5. The work

### Step A: Prepare Datyvia

No code change is expected.

1. Back up the local catalog. It was last scanned on 2026-12-26 and is still in an older format, which Datyvia upgrades when it starts.
2. Scan Neon again.
3. Create a service named `ontyvia` with `READ` on the three tables and nothing else.

**Done when:** the service can read the three tables and is refused everything else.

### Step B: Let Ontyvia use Datyvia as a source

Ontyvia already reads all data through one replaceable interface, so its rules and queries should not need to change. The working example in [examples/ontology_provider.py](../examples/ontology_provider.py) is the starting point.

| # | Change in Ontyvia | Why |
|---|---|---|
| 1 | Allow a source to have settings other than a file path | `Environment.load` accepts only a file today |
| 2 | Add an optional Datyvia source, based on the example | It uses only public HTTP calls. Ontyvia already includes the HTTP library |
| 3 | Add a command that saves and reviews table references | A mapping then names the exact table version it was made for |
| 4 | Report "the table has changed" and "access denied" separately from "the source is unavailable" | They need different fixes, but the example reports all three the same way |
| 5 | Reload when a mapping or reference changes | Ontyvia reloads only when a new ontology version is published, so a corrected mapping would need a restart |

**Done when:** all existing Ontyvia tests still pass, and the new source is tested against a real Datyvia server with made-up data.

### Step C: Build the credit overview

1. Write the small ontology, the mapping and the two rules by hand. This tests the connection, not Ontyvia's AI.
2. Keep this project folder out of Git, because it describes a private database.
3. Ask the person who knows the data to confirm what the amounts mean (see section 8).

**Done when:** a company can be opened in Ontyvia's Explorer, and both rules give an answer.

### Step D: Check it

| Check | Expected result |
|---|---|
| Compare every company with a direct, read-only database query | Same loans, limits and rule results |
| Stop Datyvia | Ontyvia says it cannot answer. It never shows "no loans" |
| Remove the service's permission | Refused on the next request, with a clear reason |
| Change a mapped column | Refused until someone reviews the mapping |
| Read the audit trail | Every data request appears, under the service `ontyvia` |
| Open one company while the database is awake | Under 2 seconds. This is a first target, to be adjusted after measuring |

The column change is tested on a throwaway database, never on Neon.

### Step E: Use it

Use the overview for two weeks on real questions. Record what is missing, slow, wrong or confusing. **This list decides what Datyvia builds next.**

## 6. A limit to accept for now

**Datyvia sees one caller, Ontyvia, not the person behind it.** Everyone who can open Ontyvia could see whatever its service may read. Ontyvia has no login yet, and Datyvia records a stated user name without verifying it.

This is acceptable for one person on one computer with three tables. It is not acceptable for a team, so step F must come before anyone else uses it.

## 7. What comes after

| Step | What | Start when |
|---|---|---|
| **F** | **Team use:** company sign-in, verified users behind Ontyvia and agents, a secret manager, Postgres for the catalog, backups and a load test | The overview proved useful and a second person needs it |
| **G** | **A better catalog for people:** business descriptions, clear owners, better search and suggested sensitivity marks | Step E or the first team shows what people look for |
| **H** | **A real AI agent** using the same data through MCP | Any time after step D. It is small and tests the main idea: people, apps and agents under the same permissions |

**Not now:**

- **watsonx.data or other new sources:** wait until a real user needs one.
- **Writing data:** it needs its own design for approvals and conflicts.
- **Queries across sources:** this feature uses only one source.
- **Row and column permissions:** nothing here needs them yet.

## 8. Decisions for the owner

| # | Question | Suggestion |
|---|---|---|
| 1 | Is company credit the right first topic? | Yes |
| 2 | May this data be used for the trial? | Only you can confirm this. If not, use made-up data with the same structure |
| 3 | Is a loan's amount the original sum or what is still owed? | Must be answered before rule 2 can be trusted |
| 4 | Do loans past their due date, or limits past their end date, count? | Show them, but leave them out of the calculation |
| 5 | May Ontyvia's code be changed for step B? | Yes, limited to the five changes listed |

Questions 1, 2 and 5 are needed to start. Questions 3 and 4 can wait until step C.

## 9. When to stop and rethink

- **Datyvia needs a change that helps only Ontyvia:** the interface between them is wrong. Fix the design instead of adding a special case.
- **Reading through Datyvia is too slow for normal use:** measure where the time goes before building anything else.
- **Nobody uses the overview during the two weeks:** choose another topic before investing in team use.
