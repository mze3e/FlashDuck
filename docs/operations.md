# Performance and limits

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

## Compaction

`store.compact(keep_days=30)`, or `flashduck compact data`, merges small files and
drops history older than `keep_days`. Copies already in the remote keep the files they need.

## Upgrading from 0.1

Version 1.0 replaces the file-watching engine. `FlashDuckEngine`, the folder
monitor and the old sync classes are gone. Load existing files with
`flashduck import`.
