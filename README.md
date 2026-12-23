# 🚀 FlashDuck: Real-Time Data Sync & Query Engine
## ⚡ Flash-fast sync. Duck-simple queries.


**High-performance data management powered by DuckDB**

FlashDuck is a lightweight data management solution built on DuckDB. It keeps a local DuckDB cache synchronized with source files so you can query fresh data instantly—perfect for real-time applications and analytics.

Real-time sync: Folder-based or application-level changes are captured and reflected in the DuckDB cache.

Single-file Parquet consolidation: Updates are automatically consolidated into a clean Parquet file (`consolidated/<table>.parquet` in the database folder) for downstream use.

Embedded queries: DuckDB runs SQL directly against the cached tables for sub-second analytics without batch ETL.

Lightweight & embeddable: Runs anywhere—no external services or clusters required.

Flexible integration: Use it as a cache, an analytics engine, or both. Ingest files, query with standard SQL, export with Parquet.

FlashDuck is designed for developers and analysts who want the simplicity of DuckDB with automatic synchronization—without the overhead of a full data warehouse or lakehouse.

## Requirements

- Python 3.11 or later
- DuckDB 2.0

## Status

FlashDuck is being rebuilt as a DuckLake-based store. See the [roadmap](docs/ROADMAP.md).

## 🚀 Features

- **High-Performance Querying**: Execute SQL queries on cached data using DuckDB
- **Real-time File Monitoring**: Automatic detection and processing of file changes
- **DuckDB Caching**: Persistent local cache with configurable formats
- **Parquet Export**: Consolidated Parquet file generation with compression
- **Schema Evolution**: Flexible handling of changing data structures
- **Write Operations**: Queue-based upsert/delete operations tracked via local Parquet files
- **CLI Interface**: Command-line tools for common operations
- **Streamlit Demo**: Interactive web interface showcasing all features

## 📦 Installation

```bash
git clone https://github.com/mze3e/FlashDuck
cd FlashDuck
pip install -e ".[demo,dev]"
pytest
cd example && streamlit run app.py
```

## Writes and SQL

`upsert` and `delete` are saved as partition files in the database folder, so they
survive a restart. SQL is limited to `SELECT`, and queries cannot read files or
reach the network.

## S3

`S3SyncManager` uploads pending writes and new files and downloads missing ones. A
local file is deleted only after it was synced earlier and then removed from the
bucket. Copies of queued writes are stored under `_pending_writes/` and are never
downloaded; copies that earlier versions left at the top of the bucket are
skipped.
