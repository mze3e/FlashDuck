# FlashDuck

A small database with no server: [DuckLake](https://ducklake.select) tables in a
folder, copied to S3, queried with SQL.

It is built for applications with modest write volume that must not lose data,
such as the [approv](https://github.com/mze3e/approv) workflow engine.

- [Getting started](getting-started.md): install, create tables, save and query.
- [How data stays safe](safety.md): the writer lock, uploads, restores and S3 setup.
- [Performance and limits](operations.md): save times, the read cache and compaction.
- [Command line](cli.md) and [API reference](api.md).
