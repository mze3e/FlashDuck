# Getting started

## Install

Python 3.11 or later.

```bash
pip install "flashduck[extensions]"
flashduck doctor
```

`[extensions]` installs the DuckDB extensions from PyPI. Without it, DuckDB
downloads them from `extensions.duckdb.org` on first use. To supply the files
yourself, set `FLASHDUCK_EXTENSION_DIR`. For the read cache, add the `cache` extra.

## Open a store

```python
from flashduck import Store

store = Store.open("data")                              # local only
store = Store.open("data", "s3://my-bucket/app")        # copied to S3
```

A store is a folder. The remote is remembered in it, so later opens need only the
path. Opening an empty folder against a remote that already holds a store
restores it first. Close the store, or use it in a `with` block.

## Create tables

```python
store.create_table(
    "cases",
    {"id": "INTEGER", "ref": "VARCHAR", "status": "VARCHAR", "form": "JSON"},
    key="id",
    unique=["ref"],
)
```

Names are letters, digits and underscores. Column types are `BOOLEAN`, `TINYINT`,
`SMALLINT`, `INTEGER`, `BIGINT`, `HUGEINT`, `FLOAT`, `DOUBLE`, `DECIMAL(p,s)`,
`VARCHAR`, `BLOB`, `DATE`, `TIME`, `TIMESTAMP`, `TIMESTAMPTZ`, `UUID` and `JSON`,
each also as a list (`VARCHAR[]`).

For applications, create and change tables with `migrate`, which applies each
change once:

```python
store.migrate([
    ("create-tasks", lambda tx: tx.create_table("tasks", {"id": "VARCHAR", "title": "VARCHAR"}, "id")),
    ("add-done", lambda tx: tx.add_column("tasks", "done", "BOOLEAN")),
])
```

## Change rows

```python
store.insert("cases", {"id": 1, "ref": "PO-1", "status": "open", "form": {"amount": 90}})
store.update("cases", 1, {"status": "approved"})
store.delete("cases", 1)
```

Every row has a `_version`. Pass `expected_version` to refuse a change to a row
that someone else changed first:

```python
with store.transaction() as tx:
    case = tx.get("cases", 1)
    tx.update("cases", 1, {"status": "approved"}, expected_version=case["_version"])
```

Everything in a `transaction()` block is saved together, or not at all.

## Query

```python
store.query("SELECT status, count(*) AS n FROM cases WHERE status <> ? GROUP BY status", ["draft"])
store.query_df("SELECT * FROM cases")   # a pandas DataFrame
store.get("cases", 1)
store.history("cases", 1)               # every saved change to one row
```

`query` runs one `SELECT`. It cannot change data or read other files.

## A browser demo

From a clone of the repository:

```bash
pip install -e ".[extensions,demo]"
streamlit run example/app.py
```
