<div align="center">

# 🦆 FlashDuck

**A small database with no server: DuckLake tables in a folder, copied to S3, queried with SQL.**

[![Tests](https://github.com/mze3e/FlashDuck/actions/workflows/python-package.yml/badge.svg)](https://github.com/mze3e/FlashDuck/actions/workflows/python-package.yml)
[![CodeQL](https://github.com/mze3e/FlashDuck/actions/workflows/codeql.yml/badge.svg)](https://github.com/mze3e/FlashDuck/actions/workflows/codeql.yml)
[![PyPI](https://img.shields.io/pypi/v/flashduck)](https://pypi.org/project/flashduck/)
[![Python](https://img.shields.io/pypi/pyversions/flashduck)](https://pypi.org/project/flashduck/)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/mze3e/FlashDuck/blob/main/LICENSE)

[Documentation](https://mze3e.github.io/FlashDuck/) ·
[Getting started](https://mze3e.github.io/FlashDuck/getting-started/) ·
[API](https://mze3e.github.io/FlashDuck/api/) ·
[Changelog](https://github.com/mze3e/FlashDuck/blob/main/CHANGELOG.md)

</div>

FlashDuck is for applications with modest write volume that must not lose data.
It keeps [DuckLake](https://ducklake.select) tables on local disk, copies every
save to S3 (or another folder), and lets you query them with DuckDB SQL. There is
nothing to run, patch or back up separately. It is the storage behind the
[approv](https://github.com/mze3e/approv) workflow engine.

```mermaid
flowchart LR
  app[Your application] -->|insert / update| store[(FlashDuck<br/>local folder)]
  app -->|SQL| store
  store -->|every save| s3[(S3 bucket<br/>or folder)]
  s3 -.->|restore| new[(New server)]
```

## Features

- **SQL over your data**, including history: every change to a row is kept.
- **Safe saves.** A save returns once it is in S3, and a restore checks every file's checksum.
- **One writer, enforced.** A second process or server is refused, not merged.
- **Keys, unique values and optimistic locking**, which DuckLake itself does not offer.
- **Transactions and migrations** across several tables.
- **Optional in-memory cache** for reads of about a millisecond.
- **A command line** for import, SQL, backup, restore and health checks.

## Install

Python 3.11 or later.

```bash
pip install "flashduck[extensions]"
flashduck doctor
```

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

## Command line

```bash
flashduck init data --remote s3://my-bucket/app
flashduck import data people.csv --table people --key id
flashduck sql data "SELECT * FROM people"
flashduck backup data /mnt/backups/app
flashduck restore new-folder s3://my-bucket/app
```

## Is it for you?

| Good fit | Poor fit |
|---|---|
| Internal tools, workflows, admin apps | Many servers writing at once |
| Hundreds of users, a few saves a second | Thousands of saves a second |
| "No database to look after" | Data far larger than one disk |
| SQL reporting over the same data | Sub-millisecond writes |

A save takes about 75 ms with S3 emulated on the same machine, plus your real
network. See [performance and limits](https://mze3e.github.io/FlashDuck/operations/).

## Contributing

See [CONTRIBUTING.md](https://github.com/mze3e/FlashDuck/blob/main/CONTRIBUTING.md).
Report security problems [privately](https://github.com/mze3e/FlashDuck/blob/main/SECURITY.md).

## License

[MIT](https://github.com/mze3e/FlashDuck/blob/main/LICENSE) © Ahmed Muzammil
