# FlashDuck

A small database with no server: [DuckLake](https://ducklake.select) tables in a
folder, copied to S3, queried with SQL.

It is built for applications with modest write volume that must not lose data,
such as the [approv](https://github.com/mze3e/approv) workflow system.

## Install

Python 3.11 or later.

```bash
pip install -e ".[extensions]"
flashduck doctor
```

`[extensions]` installs the DuckDB extensions from PyPI. Without it, DuckDB
downloads them from `extensions.duckdb.org` on first use. To supply the files
yourself, set `FLASHDUCK_EXTENSION_DIR`.

## Use

```python
from flashduck import Store

with Store.open("data", "s3://my-bucket/app") as store:
    if "cases" not in store.tables():
        store.create_table(
            "cases",
            {"id": "INTEGER", "ref": "VARCHAR", "status": "VARCHAR", "form": "JSON"},
            key="id",
            unique=["ref"],
        )

    store.insert("cases", {"id": 1, "ref": "PO-1", "status": "open", "form": {"amount": 90}})

    # Saved together or not at all.
    with store.transaction() as tx:
        case = tx.get("cases", 1)
        tx.update("cases", 1, {"status": "approved"}, expected_version=case["_version"])

    store.query("SELECT status, count(*) AS n FROM cases GROUP BY status")
    store.history("cases", 1)  # every change to this row
```

| Call | What it does |
|---|---|
| `insert`, `update`, `delete`, `get` | Change or read rows by key. Every row has a `_version` |
| `transaction()` | Several reads and writes as one save |
| `query`, `query_df` | One `SELECT`. It cannot change data or read other files |
| `history` | Changes to one row |
| `migrate` | Apply schema changes once each |
| `backup`, `Store.restore` | Copy to another folder or bucket, and rebuild from it |
| `compact` | Shrink the store and drop history older than 30 days |

Keys and unique values are checked by FlashDuck, because DuckLake has no such
constraints. Pass `expected_version` to refuse a change to a row that someone
else changed first (`VersionConflictError`).

## Command line

```bash
flashduck init data --remote s3://my-bucket/app
flashduck import data people.csv --table people --key id
flashduck sql data "SELECT * FROM people"
flashduck backup data /mnt/backups/app
flashduck copies s3://my-bucket/app
flashduck restore new-folder s3://my-bucket/app
flashduck compact data
flashduck doctor --remote s3://my-bucket/app
```

## How data stays safe

- One process writes to a store. A second process on the same folder, or a
  second server on the same bucket path, is refused.
- By default a save returns only after it is in S3. If the upload fails you get
  `NotConfirmedError`: the change is saved on this machine, so **do not repeat
  it**; it is uploaded with the next save or `flush()`.
- `durability="async"` uploads in the background. Saves are faster, and losing
  the machine can lose the last few seconds.
- A restore checks every file against its recorded checksum.
- S3 keeps the newest 50 copies plus the last copy of each of 30 days.

After a server is killed, its lock on the bucket lasts 60 seconds. The same
folder can reopen at once. A different machine must wait, or run
`flashduck unlock s3://...` once you are sure the old one has stopped.

## S3 and compatible services

Credentials and region come from the usual AWS settings. For other services pass
`--endpoint-url` (or `endpoint_url=`). The service must support conditional
writes; `flashduck doctor --remote` checks that. Turning on bucket encryption is
recommended: FlashDuck does not encrypt files itself.

## Save time

Measured on one machine with MinIO running locally, so without real network
delay: about 75 ms per save (150 ms at the 95th percentile) for two-row saves.
Expect S3 round trips to add to that. Without a remote, about 60 ms.

## Reading often

Every query reads the DuckLake catalog first, which costs a few milliseconds
(about 10 on the machine this was measured on). A program that reads many times
per request can keep the current rows in memory instead:

```python
store = Store.open("data", cache=True)   # pip install "flashduck[cache]"
```

`query`, `query_df`, `get` and reads inside a transaction then come from memory,
where the same lookups took about 1 ms, and readers no longer wait for a save in
progress. Saves are written to both and cost the same. `history` still reads the
store. The data has to fit in memory, it is loaded when the store opens, and
queries cannot use the `lake.` prefix.

## Limits

- One writer. Saves run one at a time.
- Small saves live in the catalog until `compact` moves them into data files.
  Each save uploads the catalog, so run `compact` regularly (daily is plenty).
- A query may see a change that is still uploading.

## Upgrading from 0.1

Version 1.0 replaces the file-watching engine. `FlashDuckEngine`, the folder
monitor and the old sync classes are gone. Load existing files with
`flashduck import`.

## Develop

```bash
pip install -e ".[extensions,dev]"
pytest
```

S3 tests use an in-process stand-in unless `FLASHDUCK_TEST_S3_URL` (and, for
services other than AWS, `FLASHDUCK_TEST_S3_ENDPOINT`) name a real one.
`FLASHDUCK_CRASH_ROUNDS` sets how many times the crash test kills the writer.

A browser demo: `pip install -e ".[demo]" && streamlit run example/app.py`.
