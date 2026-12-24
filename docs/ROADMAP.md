# Roadmap: approv + FlashDuck

**Goal:** download one repository, run one command, and get a workflow system with
single sign-on, role-based access, reporting and AI agents. Data lives in S3 (or a
local folder) and is queryable with SQL. There is no database server to run.

Status: draft for review. Section 3 lists the proposals to agree or disagree with.

## 1. Decisions already made

| Topic | Decision |
|---|---|
| Audience | Self-hosted, one organisation, up to a few hundred users |
| Storage | DuckLake, wrapped by FlashDuck |
| Catalog (DuckLake's index of the data) | Local file, copied to S3 |
| Workflow engine | Extend approv's own YAML engine; BPMN import/export later |
| App shape | Streamlit for people; an API and a worker started by the same command |
| Repositories | Two. FlashDuck is a Python package that approv installs |
| First sign-in provider | Microsoft Entra ID, over standard OpenID Connect |
| AI | Prompt-to-workflow, agent steps, MCP server, questions over data |

## 2. Where things stand

This is the assessment made before Phase 0. Phase 0 fixes the data-loss and access
defects listed here and adds tests for them.

**approv** has a usable base: a UI-independent engine, a FastAPI backend, YAML forms
and Streamlit pages. It stores data in SQLite, not DuckDB. It runs one active step at
a time, has no tests, and has no SSO, timers, parallel steps or workflow versions.

**FlashDuck** can load Parquet/JSON files and query them. It is not yet a database:

- Updates and deletes fail on tables loaded from files.
- A failed upload still deletes the pending change.
- The first S3 sync against an empty bucket deletes the local data files.
- The S3 sync is not connected to the engine, and the SMB sync is a stub.
- The 9 existing tests pass, but none covers these paths.

DuckLake replaces most of this code, so the plan is to rebuild it rather than patch it.

### DuckLake test results

Measured with DuckDB 2.0.0 on a local disk, without S3, using 300 workflow-style saves
(one case change plus one audit row):

| Check | Result | What it means |
|---|---|---|
| Save time | About 27 ms, steady over 300 saves | Fast enough for this audience |
| Read time | About 9 ms | Fine for task lists; larger volumes untested |
| Copy the live SQLite catalog | 3 ms, 232 KB | Copying after each save is realistic |
| Open the copied catalog | All 300 audit rows present | The restore approach works |
| Parquet files written | None | Small saves stay in the catalog until flushed, so **the catalog copy is the data**, not just an index |
| 3 threads changing one row, SQLite catalog | Hung until timeout | All writes must go through one queue |
| Same test, DuckDB catalog | 31 saved, 14 rejected, none lost | Conflicts are detected and need a retry |

Measured in Phase 1, with the S3 copy, against MinIO on the same machine (no real network
delay): about 75 ms per save, 150 ms at the 95th percentile. Each save uploads the whole
catalog, which stays near 300 KB over 800 saves and grows slowly, so `compact` should run
regularly. AWS S3 has not been measured yet.

DuckLake also has no unique keys, foreign keys or indexes. FlashDuck has to enforce
rules such as "one user per email" inside its write queue.

## 3. Proposals to agree or disagree with

Reply with the IDs you disagree with. Anything else is taken as agreed.

### Storage

| ID | Proposal | Reason and trade-off |
|---|---|---|
| S1 | Use SQLite as the catalog file format | It can be copied safely while in use. The cost is that one process must own all writes, which the app shape already gives us |
| S2 | By default, confirm a save only after its S3 copy succeeds | An approval shown as saved survives losing the machine. Each save waits for S3; a faster mode that can lose the last few seconds is a setting |
| S3 | Support local folders and S3-compatible storage only in 1.0 | Remove the Azure, Google Cloud, Dropbox, Google Drive and SMB sync code. Six half-tested options are worse than two reliable ones |
| S4 | Replace folder watching with an explicit `flashduck import` | Files appearing in a folder cannot be validated or audited |
| S5 | Require Python 3.11+ and DuckDB 2.0 | DuckDB is pinned below 1.1 today, which rules DuckLake out |
| S6 | Store attachments as files beside the data, with a checksum | Keeps large files out of tables |

### Workflows

| ID | Proposal | Reason and trade-off |
|---|---|---|
| W1 | Published workflow versions never change | Running cases finish on the version they started with |
| W2 | Make tasks their own records, several per case | Needed for parallel approvals, claiming, due dates and reassignment |
| W3 | Run emails, API calls and agents in the worker, with retries | A slow service no longer blocks a user's click, and failures become visible |
| W4 | New YAML format, with a converter for the current one | Cleaner than stretching today's format |
| W5 | Designer: live diagram plus form-based editing first, drag-and-drop later | Streamlit is weak at drag-and-drop; a canvas needs a custom component |
| W6 | Ship five templates: purchase, leave, expense, supplier onboarding, IT access | Replaces the nuclear strike sample and gives new users a real start |

### Access

| ID | Proposal | Reason and trade-off |
|---|---|---|
| A1 | Roles at two levels: whole system and per workflow | "Finance approver" on purchases should not grant access to HR cases |
| A2 | Map Entra app roles to approv roles at each sign-in | Joiners and leavers are handled in Entra |
| A3 | Keep one local admin account for setup and emergencies | The app works before SSO is configured; its password is generated on first run |
| A4 | Block people from approving their own requests, by default | Common audit requirement; a workflow can switch it off |
| A5 | Chain audit records so later edits are detectable | Useful evidence for auditors at little cost |

### Agents

| ID | Proposal | Reason and trade-off |
|---|---|---|
| G1 | Each agent has its own identity, roles and audit entries | Agents follow the same rules as people |
| G2 | Agents recommend and people approve, unless a workflow allows otherwise | Safe default; low-risk steps can be automated explicitly |
| G3 | Prompt-to-workflow creates drafts only | It must pass validation and a test run, then a person publishes it |
| G4 | Claude first, behind a small provider interface | Without an API key the AI features are off and everything else works |
| G5 | Data questions run read-only on views limited to what the user may see | Stops a question from exposing another team's cases |

### Not in 1.0

Multiple organisations in one install, full BPMN 2.0 execution, a mobile app, and more
than one app server at a time.

## 4. Target design

```
Browser ──> Streamlit ──┐
Outside agents ──> MCP ─┼──> API: sign-in, permissions, engine ──> FlashDuck write queue
Worker: timers, email,  │                                              │
API calls, agents ──────┘                                              v
                                              DuckLake: local catalog file + Parquet
                                                                       │
                                                                       v
                                                        S3: Parquet + catalog copies
```

- Only the API process writes. Streamlit, the worker and MCP all go through it.
- Data files are uploaded before the catalog copy that refers to them. Old data files
  are kept at least as long as any catalog copy that needs them.
- A lock object in S3, taken with a conditional write, stops two servers from using the
  same bucket path.

## 5. Phases

Size is relative effort. Each phase ends with something usable.

| Phase | State |
|---|---|
| 0 to 3 | Merged (FlashDuck #27, approv #7 and #8) |
| 4 | Merged (approv #9). The worker runs as a thread of the API process, which keeps one writer. Service calls are made at least once and carry an `Idempotency-Key` |
| 5 | Merged (approv #10) |
| 6 | Merged (approv #11) |
| 7 | Merged (approv #12) |
| 8 | Merged (approv #13; FlashDuck #28, #29). Not done: BPMN import/export, and publishing FlashDuck to PyPI |

Still unverified: AWS S3, a real Entra tenant, a real mail server and calls to a live AI model.

### Phase 0: Make both projects safe to build on (small)
- Fix permission, audit and data-loss defects; add regression tests for each.
- approv: add tests and CI. FlashDuck: add a licence file, `.gitignore` and one package
  definition; remove `dump.rdb`, the Redis-era documents and sample data.

**Done when:** every known defect has a test that failed before and passes now.

### Phase 1: FlashDuck 1.0 (large)
- DuckLake storage for local folders and S3, with a small API: `transaction`, `insert`,
  `update`, `delete`, `query`, `history`, `backup`, `restore`.
- Write queue with unique-key checks, version checks and retries.
- Catalog copy, server lock, flush and compaction, schema migrations.
- Commands: `init`, `sql`, `import`, `backup`, `restore`, `doctor`.
- A way to install the DuckDB extensions where their download site is blocked.

**Done when:** killing the process at random points during writes, then restoring on a
clean machine from S3 alone, loses no confirmed save. Tested on AWS S3 and one other
S3-compatible service.

### Phase 2: approv on FlashDuck, one command (medium)
- Move approv's data layer to FlashDuck, with a one-time import from existing SQLite files.
- `approv start` runs the API, worker and Streamlit. Also provide a Docker image.
- First-run setup page: organisation name, storage, admin account.

**Done when:** a new user goes from download to a completed sample approval using only
the README.

### Phase 3: Single sign-on and roles (medium)
- Entra ID sign-in through Streamlit; the API verifies the identity token itself.
- System roles, workflow roles, Entra role mapping, access checks on every endpoint.
- Admin pages for users, roles and "why can this person see this?".

**Done when:** an automated test covers every endpoint against every role, and removing a
person's Entra role removes their access at next sign-in.

### Phase 4: Real workflow engine (large)
- New workflow format, versions, task records, and a converter.
- Parallel branches and joins, any-of/all-of approvals, sub-workflows, send-back, cancel.
- Timers, due dates, reminders, escalation, working calendars.
- Safe condition expressions and decision tables; retries and a failed-job screen.

**Done when:** all five templates run end to end, including restarts mid-timer and
mid-parallel step.

### Phase 5: Everyday use (large)
- Inbox with claim, reassign, delegate and out-of-office; case page with timeline,
  comments and attachments.
- Forms: sections, show/hide rules, repeating rows, lookups, per-step field access.
- Designer with live diagram, validation, test run and publish.
- Email notifications with links to the task.

**Done when:** someone who does not write YAML can build and publish a purchase approval.

### Phase 6: Reporting and operations (medium)
- Ready-made views: cycle time, bottlenecks, overdue tasks, workload.
- Dashboards, saved SQL reports, CSV/Parquet export, state "as of" a past date.
- Health page, scheduled backups, restore drill, retention rules.

**Done when:** an administrator can restore a backup and answer "where do requests get
stuck?" without code.

### Phase 7: Agents (large)
1. **MCP server:** list tasks, start a case, act on a task.
2. **Prompt to workflow:** draft, validate, test, then a person publishes.
3. **Agent steps:** extract, classify, draft or recommend; low confidence goes to a person.
   Inputs, outputs, model and cost are recorded on the case.
4. **Questions over data:** plain language to read-only SQL, with the SQL shown.

**Done when:** each feature has a scored test set, and tests confirm that instructions
hidden in a form or attachment cannot make an agent exceed its role.

### Phase 8: Release 1.0 (medium)
- Security review, load test at 300 users, upgrade test from each earlier version.
- Admin, author and developer guides; FlashDuck on PyPI; BPMN import/export if still wanted.

**Order:** 0 → 1 → 2 → 3 → 4, then 5 and 6 in either order. The MCP server in Phase 7
needs only Phase 4 and can move forward; the other agent work benefits from Phase 5.

## 6. Main risks

| Risk | Response |
|---|---|
| Save time on AWS S3 is unmeasured | Fine against local MinIO; measure on AWS. If too slow, batch saves or reconsider S2 |
| DuckLake is young and its gaps affect us | Keep it behind FlashDuck's API so approv never calls it directly |
| Losing the catalog loses recent data | Versioned copies in S3, restore tests on every build |
| Streamlit limits the designer | Form-based editing first; build a canvas component only if needed |
| Scope is large for a small team | Phases 0 to 3 already form a useful product; pause and review there |

## Sources

- [DuckLake 1.0 announcement](https://ducklake.select/2026/04/13/ducklake-10/)
- [DuckLake constraints](https://ducklake.select/docs/stable/duckdb/advanced_features/constraints) and [conflict resolution](https://ducklake.select/docs/stable/duckdb/advanced_features/conflict_resolution)
- [Streamlit authentication](https://docs.streamlit.io/develop/concepts/connections/authentication)
- [S3 conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html)
