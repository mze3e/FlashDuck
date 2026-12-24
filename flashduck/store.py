"""The store: DuckLake on local disk, with one writer and a copy elsewhere."""

from __future__ import annotations

import json
import logging
import os
import re
import sqlite3
import threading
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Iterable

import duckdb

from . import extensions, replica
from .errors import (
    DivergedError,
    FencedError,
    FlashDuckError,
    NotConfirmedError,
    SchemaError,
    UniqueError,
    VersionConflictError,
)
from .remote import FolderRemote, open_remote

log = logging.getLogger(__name__)

SETTINGS = "flashduck.json"
STATE = "state.json"
TABLES = "_flashduck_tables"
MIGRATIONS = "_flashduck_migrations"
VERSION = "_version"
CHUNK = 500

_NAME = re.compile(r"^[A-Za-z][A-Za-z0-9_]{0,62}$")
_TYPE = re.compile(
    r"^(BOOLEAN|TINYINT|SMALLINT|INTEGER|BIGINT|HUGEINT|FLOAT|DOUBLE|VARCHAR|BLOB|DATE|TIME|"
    r"TIMESTAMP|TIMESTAMPTZ|UUID|JSON|DECIMAL\(\d{1,2}, ?\d{1,2}\))(\[\])?$",
    re.IGNORECASE,
)


def _quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _literal(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def _check_name(name: str) -> str:
    if not isinstance(name, str) or not _NAME.match(name):
        raise SchemaError(f"Invalid name {name!r}: use letters, digits and underscores")
    return name


def _check_type(kind: str) -> str:
    if not isinstance(kind, str) or not _TYPE.match(kind):
        raise SchemaError(f"Unsupported column type {kind!r}")
    return kind.upper()


def _rows(cursor) -> list[dict]:
    names = [column[0] for column in cursor.description]
    return [dict(zip(names, row)) for row in cursor.fetchall()]


def _check_select(conn, sql: str) -> None:
    statements = conn.extract_statements(sql)
    if len(statements) != 1 or statements[0].type != duckdb.StatementType.SELECT:
        raise FlashDuckError("Only a single SELECT statement is allowed")


def _connect(path: Path, read_only: bool) -> duckdb.DuckDBPyConnection:
    """A DuckDB connection that can reach this store's files and nothing else."""
    conn = duckdb.connect(
        config={"autoinstall_known_extensions": False, "autoload_known_extensions": False}
    )
    try:
        extensions.load(conn)
        data = f"{path / replica.DATA}{os.sep}"
        options = [f"DATA_PATH {_literal(data)}", "OVERRIDE_DATA_PATH true"]
        if read_only:
            options.append("READ_ONLY")
        conn.execute(
            f"ATTACH {_literal('ducklake:sqlite:' + str(path / replica.CATALOG))} "
            f"AS lake ({', '.join(options)})"
        )
        conn.execute("USE lake")
        conn.execute("SET TimeZone = 'UTC'")
        conn.execute(f"SET allowed_directories = [{_literal(data)}]")
        conn.execute("SET enable_external_access = false")
        conn.execute("SET lock_configuration = true")
    except BaseException:
        conn.close()
        raise
    return conn


class _FileLock:
    """Keeps a second process off the same store folder."""

    def __init__(self, path: Path):
        self._handle = open(path, "a+b")
        try:
            if os.name == "nt":
                import msvcrt

                self._handle.seek(0)
                msvcrt.locking(self._handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(self._handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            self._handle.close()
            from .errors import LockedError

            raise LockedError(f"Another process has {path.parent} open") from None

    def release(self) -> None:
        self._handle.close()


def _write_json(path: Path, value: dict) -> None:
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(value))
    os.replace(temp, path)


def _read_json(path: Path) -> dict:
    try:
        return json.loads(path.read_text())
    except FileNotFoundError:
        return {}


class _Cache:
    """The current rows of every table, held in memory to answer reads.

    A DuckLake query reads its catalog first, which costs milliseconds each
    time. There is one writer, so a copy written alongside it stays right.
    """

    def __init__(self, lake: duckdb.DuckDBPyConnection):
        self.conn = duckdb.connect(
            config={"autoinstall_known_extensions": False, "autoload_known_extensions": False}
        )
        tables = lake.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_catalog = 'lake'"
        ).fetchall()
        for (table,) in tables:
            columns = lake.execute(f"DESCRIBE {_quote(table)}").fetchall()
            definitions = ", ".join(f"{_quote(c[0])} {c[1]}" for c in columns)
            self.conn.execute(f"CREATE TABLE {_quote(table)} ({definitions})")
            rows = lake.sql(f"SELECT * FROM {_quote(table)}").to_arrow_table()
            self.conn.register("_flashduck_loading", rows)
            self.conn.execute(f"INSERT INTO {_quote(table)} SELECT * FROM _flashduck_loading")
            self.conn.unregister("_flashduck_loading")
        self.conn.execute("SET TimeZone = 'UTC'")
        self.conn.execute("SET enable_external_access = false")
        self.conn.execute("SET lock_configuration = true")
        self._local = threading.local()

    def reader(self) -> duckdb.DuckDBPyConnection:
        """This thread's cursor. It sees what was committed, whatever a writer is doing."""
        cursor = getattr(self._local, "cursor", None)
        if cursor is None:
            cursor = self._local.cursor = self.conn.cursor()
        return cursor


class Transaction:
    """Reads and writes that are saved together or not at all."""

    def __init__(self, conn: duckdb.DuckDBPyConnection, cache: duckdb.DuckDBPyConnection | None = None):
        self._conn = conn
        self._cache = cache
        self._reads = conn if cache is None else cache
        self._specs: dict[str, dict] = {}

    def _write(self, sql: str, params: list | None = None) -> None:
        self._conn.execute(sql, params)
        if self._cache is not None:
            self._cache.execute(sql, params)

    # Schema

    def spec(self, table: str) -> dict:
        _check_name(table)
        if table not in self._specs:
            found = self._reads.execute(
                f"SELECT spec FROM {TABLES} WHERE name = ?", [table]
            ).fetchall()
            if not found:
                raise SchemaError(f"No table named {table!r}")
            self._specs[table] = json.loads(found[0][0])
        return self._specs[table]

    def tables(self) -> list[str]:
        return [r[0] for r in self._reads.execute(f"SELECT name FROM {TABLES} ORDER BY name").fetchall()]

    def create_table(
        self,
        name: str,
        columns: dict[str, str],
        key: str | Iterable[str],
        unique: Iterable[str | Iterable[str]] = (),
    ) -> None:
        _check_name(name)
        if name.startswith("_") or name in self.tables():
            raise SchemaError(f"Table {name!r} already exists")
        columns = {_check_name(c): _check_type(t) for c, t in columns.items()}
        key = [key] if isinstance(key, str) else list(key)
        groups = [[g] if isinstance(g, str) else list(g) for g in unique]
        unknown = [c for group in [key, *groups] for c in group if c not in columns]
        if not key or unknown:
            raise SchemaError(f"Key and unique columns must be columns of {name!r}: {unknown}")
        definitions = [
            f"{_quote(c)} {t}{' NOT NULL' if c in key else ''}" for c, t in columns.items()
        ]
        definitions.append(f"{_quote(VERSION)} BIGINT NOT NULL")
        self._write(f"CREATE TABLE {_quote(name)} ({', '.join(definitions)})")
        spec = {"columns": columns, "key": key, "unique": groups}
        self._write(f"INSERT INTO {TABLES} VALUES (?, ?)", [name, json.dumps(spec)])
        self._specs[name] = spec

    def add_column(self, table: str, column: str, kind: str) -> None:
        spec = self.spec(table)
        _check_name(column)
        kind = _check_type(kind)
        if column in spec["columns"]:
            raise SchemaError(f"{table!r} already has a column {column!r}")
        self._write(f"ALTER TABLE {_quote(table)} ADD COLUMN {_quote(column)} {kind}")
        spec["columns"][column] = kind
        self._write(f"UPDATE {TABLES} SET spec = ? WHERE name = ?", [json.dumps(spec), table])

    # Reading

    def query(self, sql: str, params: list | None = None) -> list[dict]:
        _check_select(self._reads, sql)
        return _rows(self._reads.execute(sql, params))

    def get(self, table: str, key: Any) -> dict | None:
        spec = self.spec(table)
        where, params = self._match(spec, key)
        found = _rows(self._reads.execute(f"SELECT * FROM {_quote(table)} WHERE {where}", params))
        if not found:
            return None
        row = found[0]
        for column, kind in spec["columns"].items():
            if kind == "JSON" and row[column] is not None:
                row[column] = json.loads(row[column])
        return row

    # Writing

    def insert(self, table: str, rows: dict | Iterable[dict]) -> int:
        spec = self.spec(table)
        rows = [rows] if isinstance(rows, dict) else list(rows)
        rows = [self._prepare(table, spec, row) for row in rows]
        if not rows:
            return 0
        for row in rows:
            missing = [c for c in spec["key"] if row.get(c) is None]
            if missing:
                raise SchemaError(f"{table!r} rows need a value for {missing}")
        for group in [spec["key"], *spec["unique"]]:
            self._check_unique(table, spec, group, rows)
        names = list(spec["columns"])
        marks = ", ".join(f"?::{spec['columns'][c]}" for c in names)
        for start in range(0, len(rows), CHUNK):
            chunk = rows[start:start + CHUNK]
            self._write(
                f"INSERT INTO {_quote(table)} ({', '.join(map(_quote, [*names, VERSION]))}) VALUES "
                + ", ".join([f"({marks}, 1)"] * len(chunk)),
                [row.get(c) for row in chunk for c in names],
            )
        return len(rows)

    def update(self, table: str, key: Any, changes: dict, expected_version: int | None = None) -> int:
        """Change one row and return its new version."""
        spec = self.spec(table)
        current = self._current(table, spec, key, expected_version)
        changes = self._prepare(table, spec, changes)
        if any(c in changes and changes[c] != current[c] for c in spec["key"]):
            raise SchemaError("Key columns cannot be changed")
        version = current[VERSION] + 1
        if not changes:
            return current[VERSION]
        merged = {**current, **changes}
        where, params = self._match(spec, key)
        for group in spec["unique"]:
            if set(group) & set(changes):
                self._check_unique(table, spec, group, [merged], skip=(where, params))
        assignments = ", ".join(f"{_quote(c)} = ?::{spec['columns'][c]}" for c in changes)
        self._write(
            f"UPDATE {_quote(table)} SET {assignments}, {_quote(VERSION)} = {int(version)} WHERE {where}",
            [*changes.values(), *params],
        )
        return version

    def delete(self, table: str, key: Any, expected_version: int | None = None) -> None:
        spec = self.spec(table)
        self._current(table, spec, key, expected_version)
        where, params = self._match(spec, key)
        self._write(f"DELETE FROM {_quote(table)} WHERE {where}", params)

    # Helpers

    def _current(self, table, spec, key, expected_version) -> dict:
        where, params = self._match(spec, key)
        found = _rows(self._reads.execute(f"SELECT * FROM {_quote(table)} WHERE {where}", params))
        if not found:
            raise VersionConflictError(f"No row {key!r} in {table!r}")
        if expected_version is not None and found[0][VERSION] != expected_version:
            raise VersionConflictError(
                f"{table!r} row {key!r} is at version {found[0][VERSION]}, not {expected_version}"
            )
        return found[0]

    @staticmethod
    def _match(spec: dict, key: Any) -> tuple[str, list]:
        columns = spec["key"]
        values = list(key) if isinstance(key, (list, tuple)) else [key]
        if len(values) != len(columns) or any(v is None for v in values):
            raise SchemaError(f"The key is {columns}")
        where = " AND ".join(f"{_quote(c)} = ?::{spec['columns'][c]}" for c in columns)
        return where, values

    @staticmethod
    def _prepare(table: str, spec: dict, row: dict) -> dict:
        unknown = sorted(set(row) - set(spec["columns"]))
        if unknown:
            raise SchemaError(f"{table!r} has no column {unknown}")
        return {
            c: json.dumps(v) if spec["columns"][c] == "JSON" and v is not None else v
            for c, v in row.items()
        }

    def _check_unique(self, table, spec, group, rows, skip=None) -> None:
        """DuckLake has no unique constraints, so check before writing."""
        values = [[row.get(c) for c in group] for row in rows]
        values = [v for v in values if None not in v]
        if not values:
            return
        label = ", ".join(group)
        marks = "(" + ", ".join(f"?::{spec['columns'][c]}" for c in group) + ")"
        names = [f"c{i}" for i in range(len(group))]
        for start in range(0, len(values), CHUNK):
            chunk = values[start:start + CHUNK]
            source = f"(VALUES {', '.join([marks] * len(chunk))}) AS v({', '.join(names)})"
            params = [value for row in chunk for value in row]
            if len(values) > 1:
                # Compare as the database would, so 1 and '1' count as equal.
                duplicated = self._reads.execute(
                    f"SELECT {', '.join(names)} FROM {source} GROUP BY ALL HAVING count(*) > 1", params
                ).fetchall()
                if duplicated:
                    raise UniqueError(f"The same {label} appears twice for {table!r}")
            on = " AND ".join(f"t.{_quote(c)} = v.{n}" for c, n in zip(group, names))
            source_table = _quote(table)
            if skip:
                source_table = f"(SELECT * FROM {source_table} WHERE NOT ({skip[0]}))"
                params = [*skip[1], *params]
            if self._reads.execute(
                f"SELECT 1 FROM {source_table} AS t JOIN {source} ON {on} LIMIT 1", params
            ).fetchall():
                raise UniqueError(f"{table!r} already has that {label}")


class Store:
    """A folder of tables. Use :meth:`Store.open`.

    One process writes. Saves are applied one at a time, then copied to the
    remote. With ``durability="sync"`` (the default) a save returns only after
    the copy succeeds; with ``"async"`` the copy happens in the background.
    """

    def __init__(self):
        raise TypeError("Use Store.open(path)")

    @classmethod
    def open(
        cls,
        path: str | os.PathLike,
        remote: Any = None,
        *,
        endpoint_url: str | None = None,
        durability: str = "sync",
        async_interval: float = 5.0,
        read_only: bool = False,
        take_over: bool = False,
        lock_ttl: float = 60.0,
        cache: bool = False,
    ) -> "Store":
        """Open or create the store in ``path``.

        ``remote`` is ``s3://bucket/prefix`` or a folder, and is remembered in
        the store's settings. Opening an empty folder against a remote that
        holds a store restores it first.

        ``cache=True`` keeps the current rows in memory and reads from there,
        for programs that read often and whose data fits. It does not apply to
        a read-only store.
        """
        if durability not in ("sync", "async"):
            raise ValueError("durability must be 'sync' or 'async'")
        path = Path(path).resolve()
        if read_only and not (path / replica.CATALOG).exists():
            raise FlashDuckError(f"No store in {path}")
        path.mkdir(parents=True, exist_ok=True)

        self = object.__new__(cls)
        self.path = path
        self.read_only = read_only
        self.durability = durability
        self._db_lock = threading.RLock()
        self._publish_lock = threading.Lock()
        self._in_transaction: int | None = None
        self._writer = self._reader = self._cache = None
        self._cached = cache and not read_only
        self._file_lock = self._remote_lock = self._publisher = None
        self._thread = None
        self._stop = threading.Event()
        self._commits = self._published = 0
        self._fenced = False
        try:
            self._open(remote, endpoint_url, async_interval, take_over, lock_ttl)
        except BaseException:
            self._release()
            raise
        return self

    def _open(self, remote, endpoint_url, async_interval, take_over, lock_ttl) -> None:
        path = self.path
        if not self.read_only:
            self._file_lock = _FileLock(path / ".lock")
        settings = _read_json(path / SETTINGS)
        if remote is None:
            remote = settings.get("remote")
        endpoint_url = endpoint_url or settings.get("endpoint_url")
        self.remote = None if remote is None else open_remote(remote, endpoint_url)

        if self.read_only:
            self._reader = _connect(path, read_only=True)
            return

        if not (path / replica.CATALOG).exists():
            replica.check_data_folder(path)
        state = _read_json(path / STATE)
        state.setdefault("writer", uuid.uuid4().hex)
        if self.remote is not None:
            self._remote_lock = replica.RemoteLock(self.remote, state["writer"], lock_ttl)
            self._remote_lock.acquire(take_over)
            latest = replica.read_manifest(self.remote)
            if not (path / replica.CATALOG).exists() and latest:
                log.info("Restoring %s from %s", path, self.remote.url)
                latest = replica.restore(self.remote, path, latest["seq"])
                state["restored_from"] = latest["seq"]
                _write_json(path / STATE, state)
            if latest and latest["writer"] != state["writer"] and latest["seq"] != state.get("restored_from"):
                raise DivergedError(
                    f"{self.remote.url} was written by a different copy of this store. "
                    "Restore it into an empty folder, or choose another remote."
                )
        _write_json(path / STATE, state)
        _write_json(path / SETTINGS, {
            "remote": None if self.remote is None else self.remote.url,
            "endpoint_url": endpoint_url,
        })

        (path / replica.DATA).mkdir(exist_ok=True)
        self._writer = _connect(path, read_only=False)
        with self._transaction_locked() as tx:
            existing = {r[0] for r in tx._conn.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_catalog = 'lake'"
            ).fetchall()}
            if TABLES not in existing:
                tx._conn.execute(f"CREATE TABLE {TABLES} (name VARCHAR, spec VARCHAR)")
            if MIGRATIONS not in existing:
                tx._conn.execute(f"CREATE TABLE {MIGRATIONS} (id VARCHAR, applied_at TIMESTAMPTZ)")
        self._reader = _connect(path, read_only=True)
        if self._cached:
            self._cache = _Cache(self._writer)

        if self.remote is not None:
            if latest and latest["writer"] == state["writer"] and latest["snapshot_id"] > self._snapshot_id():
                raise DivergedError(
                    f"{self.remote.url} holds newer saves than {path}. Restore into an empty folder."
                )
            self._publisher = replica.Publisher(self.remote, state["writer"])
            # Upload anything saved locally before a crash or an outage.
            self._commits += 1
            self.flush()
            if self.durability == "async":
                self._thread = threading.Thread(
                    target=self._publish_loop, args=(async_interval,), daemon=True
                )
                self._thread.start()

    # Lifecycle

    def close(self) -> None:
        """Upload what is pending and release the store."""
        self._stop.set()
        if self._thread:
            self._thread.join()
            self._thread = None
        try:
            if self._publisher and not self._fenced:
                self.flush()
        finally:
            self._release()

    def _release(self) -> None:
        self._stop.set()
        for conn in (self._reader, self._writer, self._cache.conn if self._cache else None):
            if conn is not None:
                conn.close()
        self._reader = self._writer = self._publisher = self._cache = None
        if self._remote_lock:
            self._remote_lock.release()
            self._remote_lock = None
        if self._file_lock:
            self._file_lock.release()
            self._file_lock = None

    def __enter__(self) -> "Store":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    # Writing

    @contextmanager
    def transaction(self):
        """Group reads and writes. Nothing is saved if the block raises."""
        if self.read_only:
            raise FlashDuckError("This store is open read-only")
        if self._in_transaction == threading.get_ident():
            raise FlashDuckError("Transactions cannot be nested; use the one you have")
        with self._db_lock:
            if self._writer is None:
                raise FlashDuckError("The store is closed")
            if self._fenced:
                raise FencedError("Another writer took over; this store cannot write")
            before = self._snapshot_id()
            with self._transaction_locked() as tx:
                yield tx
            if self._snapshot_id() == before:
                return
            self._commits += 1
            number = self._commits
        if self._publisher and self.durability == "sync":
            self._publish(number)

    @contextmanager
    def _transaction_locked(self):
        self._in_transaction = threading.get_ident()
        cache = None if self._cache is None else self._cache.conn
        try:
            self._writer.execute("BEGIN TRANSACTION")
            if cache is not None:
                cache.execute("BEGIN TRANSACTION")
            try:
                yield Transaction(self._writer, cache)
                self._writer.execute("COMMIT")
            except BaseException:
                for conn in (self._writer, cache):
                    try:
                        if conn is not None:
                            conn.execute("ROLLBACK")
                    except duckdb.Error:
                        pass  # A failed commit has already rolled back.
                raise
            if cache is not None:
                try:
                    cache.execute("COMMIT")
                except duckdb.Error:
                    log.warning("Reloading the cache after a failed commit to it", exc_info=True)
                    self._cache = _Cache(self._writer)
        finally:
            self._in_transaction = None

    def create_table(self, name, columns, key, unique=()) -> None:
        with self.transaction() as tx:
            tx.create_table(name, columns, key, unique)

    def insert(self, table: str, rows) -> int:
        with self.transaction() as tx:
            return tx.insert(table, rows)

    def update(self, table: str, key, changes: dict, expected_version: int | None = None) -> int:
        with self.transaction() as tx:
            return tx.update(table, key, changes, expected_version)

    def delete(self, table: str, key, expected_version: int | None = None) -> None:
        with self.transaction() as tx:
            tx.delete(table, key, expected_version)

    def migrate(self, migrations: Iterable[tuple[str, Callable[[Transaction], None]]]) -> list[str]:
        """Apply each ``(id, function)`` once, in order, and return the new ids."""
        applied = []
        for name, change in migrations:
            with self.transaction() as tx:
                if not tx.query(f"SELECT 1 FROM {MIGRATIONS} WHERE id = ?", [name]):
                    change(tx)
                    tx._write(f"INSERT INTO {MIGRATIONS} VALUES (?, ?)", [name, datetime.now(timezone.utc)])
                    applied.append(name)
        return applied

    # Reading

    @contextmanager
    def _reading(self):
        if self._in_transaction == threading.get_ident():
            raise FlashDuckError("Inside a transaction, read through it")
        with self._db_lock:
            if self._reader is None:
                raise FlashDuckError("The store is closed")
            yield self._reader

    @contextmanager
    def _current_rows(self):
        """For reads of what is saved now, not of history."""
        if self._cache is None:
            with self._reading() as conn:
                yield conn
            return
        if self._in_transaction == threading.get_ident():
            raise FlashDuckError("Inside a transaction, read through it")
        yield self._cache.reader()

    def query(self, sql: str, params: list | None = None) -> list[dict]:
        """Run one SELECT. It cannot change data or read other files."""
        with self._current_rows() as conn:
            _check_select(conn, sql)
            return _rows(conn.execute(sql, params))

    def query_df(self, sql: str, params: list | None = None):
        with self._current_rows() as conn:
            _check_select(conn, sql)
            return conn.execute(sql, params).df()

    def get(self, table: str, key) -> dict | None:
        with self._current_rows() as conn:
            if self._cache is None:  # The lock keeps the table as it is meanwhile.
                return Transaction(conn).get(table, key)
            conn.execute("BEGIN TRANSACTION")  # Its columns and its row, as of one moment.
            try:
                return Transaction(conn).get(table, key)
            finally:
                conn.execute("ROLLBACK")

    def tables(self) -> list[str]:
        with self._current_rows() as conn:
            return Transaction(conn).tables()

    def schema(self, table: str) -> dict:
        with self._current_rows() as conn:
            return Transaction(conn).spec(table)

    def history(self, table: str, key) -> list[dict]:
        """Every saved change to one row, oldest first, back to the last compaction limit."""
        with self._reading() as conn:
            spec = Transaction(conn).spec(table)
            where, params = Transaction._match(spec, key)
            times = dict(conn.execute(
                "SELECT snapshot_id, snapshot_time FROM ducklake_snapshots('lake')"
            ).fetchall())
            created = conn.execute(
                "SELECT begin_snapshot FROM __ducklake_metadata_lake.ducklake_table "
                "WHERE table_name = ? AND end_snapshot IS NULL", [table]
            ).fetchall()[0][0]
            first = max(min(times), created)
            changes = _rows(conn.execute(
                f"SELECT * FROM ducklake_table_changes('lake', 'main', {_literal(table)}, "
                f"{int(first)}, {int(max(times))}) WHERE ({where}) "
                "AND change_type != 'update_preimage' ORDER BY snapshot_id", params
            ))
        entries = []
        for row in changes:
            snapshot = row.pop("snapshot_id")
            kind = row.pop("change_type")
            row.pop("rowid")
            entries.append({
                "snapshot_id": snapshot,
                "at": times[snapshot],
                "change": "update" if kind == "update_postimage" else kind,
                "row": row,
            })
        return entries

    # Copies

    def _snapshot_id(self) -> int:
        return self._writer.execute(
            # Much faster than ducklake_snapshots(), which is run on every save.
            "SELECT max(snapshot_id) FROM __ducklake_metadata_lake.ducklake_snapshot"
        ).fetchall()[0][0]

    def _capture(self) -> tuple[bytes, dict[str, Path], int]:
        """A consistent catalog copy and file list. Call with the database lock."""
        temp = self.path / f".copy-{uuid.uuid4().hex}"
        try:
            source = sqlite3.connect(self.path / replica.CATALOG)
            target = sqlite3.connect(temp)
            try:
                source.backup(target)
            finally:
                source.close()
                target.close()
            catalog = temp.read_bytes()
        finally:
            temp.unlink(missing_ok=True)
        data = self.path / replica.DATA
        files = {p.relative_to(data).as_posix(): p for p in data.rglob("*") if p.is_file()}
        return catalog, files, self._snapshot_id()

    def _publish(self, number: int) -> None:
        """Make sure commit ``number`` is in the remote.

        Saves that arrive during an upload are all covered by the next one.
        """
        with self._publish_lock:
            if self._published >= number:
                return
            try:
                with self._db_lock:
                    target = self._commits
                    captured = self._capture()
                # Data files are immutable, so uploading needs no database lock.
                self._publisher.publish(*captured)
                self._published = target
            except FencedError:
                self._fenced = True
                raise
            except Exception as exc:
                raise NotConfirmedError(
                    f"Saved on this machine, but not yet in {self.remote.url}: {exc}"
                ) from exc

    def _publish_loop(self, interval: float) -> None:
        while not self._stop.wait(interval):
            try:
                self.flush()
            except FencedError as exc:
                log.error("%s", exc)
                return
            except Exception:
                log.warning("Upload failed; will retry", exc_info=True)

    def flush(self) -> None:
        """Upload every save made so far."""
        if self._publisher:
            self._publish(self._commits)

    def backup(self, destination, endpoint_url: str | None = None) -> int:
        """Copy the store to another folder or ``s3://`` URL; return the copy number."""
        if self.read_only:
            raise FlashDuckError("Open the store for writing to back it up")
        remote = open_remote(destination, endpoint_url)
        if self.remote is not None and remote.url == self.remote.url:
            raise FlashDuckError("The backup destination is the store's own remote")
        if isinstance(remote, FolderRemote) and Path(remote.url).resolve().is_relative_to(self.path):
            raise FlashDuckError("Back up to a folder outside the store")
        if remote.get(replica.RemoteLock.KEY) is not None:
            raise FlashDuckError(f"{remote.url} is a live store's remote; back up elsewhere")
        with self._db_lock:
            captured = self._capture()
        publisher = replica.Publisher(remote, _read_json(self.path / STATE)["writer"])
        return publisher.publish(*captured)["seq"]

    @classmethod
    def restore(
        cls,
        path: str | os.PathLike,
        source,
        *,
        copy: int | None = None,
        endpoint_url: str | None = None,
        remote=None,
    ) -> Path:
        """Rebuild a store in an empty folder from a remote or a backup.

        The restored store copies itself to ``remote``. Left out, that is the
        source when restoring its newest copy, and nowhere otherwise: an older
        copy must not silently replace newer ones.
        """
        path = Path(path).resolve()
        path.mkdir(parents=True, exist_ok=True)
        lock = _FileLock(path / ".lock")
        try:
            origin = open_remote(source, endpoint_url)
            manifest = replica.restore(origin, path, copy)
            newest = replica.sequences(origin)[-1] == manifest["seq"]
            if remote is None and newest:
                remote, endpoint = origin.url, endpoint_url
            else:
                endpoint = endpoint_url
                remote = None if remote is None else open_remote(remote, endpoint_url).url
            _write_json(path / STATE, {"writer": uuid.uuid4().hex, "restored_from": manifest["seq"]})
            _write_json(path / SETTINGS, {"remote": remote, "endpoint_url": endpoint})
        finally:
            lock.release()
        return path

    def compact(self, keep_days: float = 30) -> None:
        """Shrink the store and forget history older than ``keep_days``.

        Copies already in the remote keep the files they need.
        """
        if self.read_only:
            raise FlashDuckError("This store is open read-only")
        with self._db_lock:
            conn = self._writer
            cutoff = (datetime.now(timezone.utc) - timedelta(days=keep_days)).isoformat()
            for statement in (
                "CALL ducklake_flush_inlined_data('lake')",
                "CALL ducklake_merge_adjacent_files('lake')",
                "CALL ducklake_rewrite_data_files('lake')",
                f"CALL ducklake_expire_snapshots('lake', older_than => {_literal(cutoff)}::TIMESTAMPTZ)",
                "CALL ducklake_cleanup_old_files('lake', cleanup_all => true)",
                "CALL ducklake_delete_orphaned_files('lake', cleanup_all => true)",
            ):
                conn.execute(statement).fetchall()
            sqlite = sqlite3.connect(self.path / replica.CATALOG)
            try:
                sqlite.execute("VACUUM")
            finally:
                sqlite.close()
            self._commits += 1
        self.flush()
