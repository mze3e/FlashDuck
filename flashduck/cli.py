"""Command line tools."""

from __future__ import annotations

import sys
import tempfile
import uuid
from functools import wraps
from pathlib import Path

import click
import duckdb

from .errors import FlashDuckError
from .remote import Exists, open_remote
from .store import Store


def _errors(command):
    @wraps(command)
    def run(*args, **kwargs):
        try:
            return command(*args, **kwargs)
        except (FlashDuckError, duckdb.Error, OSError, ValueError) as exc:
            click.echo(f"Error: {exc}", err=True)
            sys.exit(1)

    return run


endpoint = click.option("--endpoint-url", help="S3-compatible server, if not AWS.")
store_path = click.argument("path", type=click.Path(file_okay=False))


@click.group()
def cli():
    """FlashDuck: tables in a folder, copied to S3."""


@cli.command()
@store_path
@click.option("--remote", help="s3://bucket/prefix or a folder to copy the store to.")
@endpoint
@_errors
def init(path, remote, endpoint_url):
    """Create a store in PATH."""
    Store.open(path, remote, endpoint_url=endpoint_url).close()
    click.echo(f"Store ready in {path}")


@cli.command()
@store_path
@click.argument("query")
@click.option("--format", "output", type=click.Choice(["table", "json", "csv"]), default="table")
@_errors
def sql(path, query, output):
    """Run one SELECT against the store in PATH."""
    with Store.open(path, read_only=True) as store:
        frame = store.query_df(query)
    if output == "json":
        click.echo(frame.to_json(orient="records", date_format="iso"))
    elif output == "csv":
        click.echo(frame.to_csv(index=False), nl=False)
    else:
        click.echo(frame.to_string(index=False) if len(frame) else "No rows")


@cli.command("import")
@store_path
@click.argument("file", type=click.Path(exists=True, dir_okay=False))
@click.option("--table", required=True)
@click.option("--key", help="Key column, needed to create a new table.")
@_errors
def import_file(path, file, table, key):
    """Add the rows of a CSV, Parquet or JSON FILE to a table, all or none."""
    readers = {".csv": "read_csv", ".parquet": "read_parquet", ".json": "read_json"}
    reader = readers.get(Path(file).suffix.lower())
    if reader is None:
        raise FlashDuckError("FILE must be .csv, .parquet or .json")
    with duckdb.connect() as conn:
        relation = conn.execute(f"SELECT * FROM {reader}(?)", [file])
        names = [c[0] for c in relation.description]
        types = [str(c[1]).replace("TIMESTAMP WITH TIME ZONE", "TIMESTAMPTZ") for c in relation.description]
        rows = [dict(zip(names, row)) for row in relation.fetchall()]
    with Store.open(path) as store:
        with store.transaction() as tx:
            if table not in tx.tables():
                if not key:
                    raise FlashDuckError(f"Table {table!r} is new: give --key")
                tx.create_table(table, dict(zip(names, types)), key)
            count = tx.insert(table, rows)
    click.echo(f"Imported {count} rows into {table}")


@cli.command()
@store_path
@click.argument("destination")
@endpoint
@_errors
def backup(path, destination, endpoint_url):
    """Copy the store in PATH to DESTINATION (folder or s3://)."""
    with Store.open(path) as store:
        number = store.backup(destination, endpoint_url)
    click.echo(f"Backup {number} written to {destination}")


@cli.command()
@store_path
@click.argument("source")
@click.option("--copy", type=int, help="An older copy number; see 'copies'.")
@click.option("--remote", help="Where the restored store should copy itself.")
@endpoint
@_errors
def restore(path, source, copy, remote, endpoint_url):
    """Rebuild a store in the empty folder PATH from SOURCE."""
    Store.restore(path, source, copy=copy, remote=remote, endpoint_url=endpoint_url)
    click.echo(f"Restored into {path}")


@cli.command()
@click.argument("source")
@endpoint
@_errors
def copies(source, endpoint_url):
    """List the copies held at SOURCE."""
    from . import replica

    remote = open_remote(source, endpoint_url)
    for number in replica.sequences(remote):
        click.echo(f"{number}\t{replica.read_manifest(remote, number)['created_at']}")


@cli.command()
@store_path
@click.option("--keep-days", default=30.0, show_default=True, help="History to keep.")
@_errors
def compact(path, keep_days):
    """Shrink the store and drop old history."""
    with Store.open(path) as store:
        store.compact(keep_days)
    click.echo("Compacted")


@cli.command()
@click.argument("remote")
@endpoint
@_errors
def unlock(remote, endpoint_url):
    """Remove the lock a stopped server left at REMOTE."""
    from .replica import RemoteLock

    open_remote(remote, endpoint_url).delete(RemoteLock.KEY)
    click.echo("Unlocked. Make sure the other server is not still running.")


@cli.command()
@click.option("--remote", help="Also check an s3:// URL or folder.")
@endpoint
@_errors
def doctor(remote, endpoint_url):
    """Check that FlashDuck can run here and can use the remote."""
    with tempfile.TemporaryDirectory() as temp:
        with Store.open(temp) as store:
            store.create_table("t", {"id": "INTEGER"}, "id")
            store.insert("t", {"id": 1})
    click.echo(f"ok    DuckDB {duckdb.__version__} with DuckLake")
    if not remote:
        return
    target = open_remote(remote, endpoint_url)
    key = f"doctor-{uuid.uuid4().hex}"
    try:
        etag = target.put(key, b"1", if_absent=True)
        for check, options in (("create-if-absent", {"if_absent": True}),
                               ("replace-if-unchanged", {"if_match": '"0"'})):
            try:
                target.put(key, b"2", **options)
            except Exists:
                click.echo(f"ok    {check}")
            else:
                raise FlashDuckError(f"{remote} ignores {check} writes; it cannot be used")
        target.put(key, b"3", if_match=etag)
        if target.get(key) != b"3" or key not in target.list("doctor-"):
            raise FlashDuckError(f"{remote} did not return what was written")
        click.echo(f"ok    read, write and list at {remote}")
    finally:
        target.delete(key)


if __name__ == "__main__":
    cli()
