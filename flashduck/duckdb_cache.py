import os
import json
import time
import uuid
import logging
import threading
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional

import duckdb
import pandas as pd

from .config import Config
from .utils import quote_identifier


class DuckDBCache:
    """In-memory DuckDB-backed cache for table snapshots and change tracking."""

    def __init__(self, config: Config):
        self.config = config
        # Use an in-memory DuckDB instance instead of a file-based database
        self.conn = duckdb.connect()
        # Queries run on this database, so SQL must not reach files or the network.
        # Serialises reloads and writes between threads.
        self.lock = threading.RLock()
        self._run("SET enable_external_access = false")
        self._run("SET lock_configuration = true")
        self.logger = logging.getLogger(__name__)
        self._init_metadata_table()

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------
    def _run(self, sql: str, params: Optional[List[Any]] = None) -> List[tuple]:
        """Run a statement on the shared connection and read its whole result.

        DuckDB refuses further work on a connection with an unread result.
        """
        with self.lock:
            return self.conn.execute(sql, params).fetchall()

    def _init_metadata_table(self) -> None:
        """Ensure metadata table exists."""
        self._run(
            """
            CREATE TABLE IF NOT EXISTS metadata (
                table_name TEXT PRIMARY KEY,
                row_count  BIGINT,
                columns    TEXT,
                last_refresh TIMESTAMP
            )
            """
        )

    def _update_metadata(self, table_name: str) -> None:
        """Update metadata for a specific table."""
        table = quote_identifier(table_name)
        row_count = self._run(f"SELECT COUNT(*) FROM {table}")[0][0]
        columns = [c[0] for c in self._run(f"DESCRIBE {table}")]
        self._run(
            "INSERT OR REPLACE INTO metadata VALUES (?, ?, ?, ?)",
            [table_name, row_count, json.dumps(columns), datetime.utcnow()],
        )

    def _write_pending(self, table_name: str, df: pd.DataFrame, op: str) -> str:
        """Write changed rows to the configured pending_writes_dir as Parquet."""
        pending_dir = self.config.pending_writes_dir
        os.makedirs(pending_dir, exist_ok=True)
        filename = f"{table_name}_{time.time_ns()}_{uuid.uuid4().hex[:8]}_{op}.parquet"
        path = os.path.join(pending_dir, filename)
        df.to_parquet(path, index=False)
        return path

    # ------------------------------------------------------------------
    # Pending writes helpers
    # ------------------------------------------------------------------
    def list_pending_writes(self) -> List[str]:
        """Return list of pending write Parquet files"""
        pending_dir = self.config.pending_writes_dir
        if not os.path.exists(pending_dir):
            return []
        return sorted(
            [
                os.path.join(pending_dir, f)
                for f in os.listdir(pending_dir)
                if f.endswith(".parquet")
            ]
        )

    def purge_pending_writes(self) -> int:
        """Delete all pending write files"""
        files = self.list_pending_writes()
        for path in files:
            try:
                os.remove(path)
            except FileNotFoundError:
                pass
        return len(files)

    def process_pending_writes(
        self,
        upload_fn: Optional[Callable[[str], None]] = None,
        purge: bool = True,
    ) -> List[str]:
        """Upload and purge pending write files.

        A file whose upload fails is kept so that it can be retried. Returns
        the files that were handled successfully.
        """
        handled: List[str] = []
        for path in self.list_pending_writes():
            if upload_fn:
                try:
                    upload_fn(path)
                except Exception as e:
                    self.logger.error(f"Upload failed for {path}: {e}")
                    continue
            handled.append(path)
            if purge:
                try:
                    os.remove(path)
                except FileNotFoundError:
                    pass
        return handled

    # ------------------------------------------------------------------
    # Snapshot operations
    # ------------------------------------------------------------------
    def store_table_snapshot(self, table_name: str, df: pd.DataFrame) -> None:
        """Persist entire table snapshot into DuckDB."""
        with self.lock:
            self.conn.register("_df", df)
            self._run(
                f"CREATE OR REPLACE TABLE {quote_identifier(table_name)} AS SELECT * FROM _df"
            )
            self.conn.unregister("_df")
            self._update_metadata(table_name)
        self.logger.info(
            "Stored table '%s': %d rows, %d columns", table_name, len(df), len(df.columns)
        )

    def remove_table(self, table_name: str) -> None:
        """Drop a table and remove its metadata."""
        with self.lock:
            self._run(f"DROP TABLE IF EXISTS {quote_identifier(table_name)}")
            self._run("DELETE FROM metadata WHERE table_name = ?", [table_name])

    def cursor(self) -> duckdb.DuckDBPyConnection:
        """Return a separate connection to the cache for one query."""
        with self.lock:
            return self.conn.cursor()

    def store_snapshot(self, df: pd.DataFrame) -> None:
        self.store_table_snapshot(self.config.table_name, df)

    def load_table_snapshot(self, table_name: str) -> Optional[pd.DataFrame]:
        try:
            return self.cursor().execute(f"SELECT * FROM {quote_identifier(table_name)}").fetchdf()
        except Exception:
            return None

    def load_snapshot(self) -> Optional[pd.DataFrame]:
        return self.load_table_snapshot(self.config.table_name)

    def get_table_names(self) -> List[str]:
        rows = self._run("SELECT table_name FROM metadata")
        return [r[0] for r in rows]

    def get_table_info(self, table_name: str) -> Dict[str, Any]:
        found = self._run(
            "SELECT row_count, columns, last_refresh FROM metadata WHERE table_name = ?",
            [table_name],
        )
        row = found[0] if found else None
        if not row:
            return {}
        return {
            "rows": row[0],
            "column_names": json.loads(row[1]),
            "last_refresh": row[2].isoformat() if row[2] else None,
        }

    def get_snapshot_info(self) -> Dict[str, Any]:
        return self.get_table_info(self.config.table_name)

    def get_all_table_info(self) -> Dict[str, Dict[str, Any]]:
        info: Dict[str, Dict[str, Any]] = {}
        for name in self.get_table_names():
            info[name] = self.get_table_info(name)
        return info

    def clear_cache(self) -> None:
        for name in self.get_table_names():
            self.remove_table(name)
        self.logger.info("Cache cleared")

    # ------------------------------------------------------------------
    def is_connected(self) -> bool:
        try:
            self._run("SELECT 1")
            return True
        except Exception:
            return False

    def close(self) -> None:
        try:
            self.conn.close()
        except Exception:
            pass
