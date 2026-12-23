"""Load the DuckDB extensions FlashDuck needs.

In order: a file in ``FLASHDUCK_EXTENSION_DIR``, the PyPI packages installed by
``pip install flashduck[extensions]``, then DuckDB's own extension site.
DuckDB verifies the signature of every extension it loads.
"""

from __future__ import annotations

import importlib.util
import os
from pathlib import Path

import duckdb

from .errors import FlashDuckError

REQUIRED = ("sqlite_scanner", "ducklake")


def _find_file(name: str) -> str | None:
    folder = os.environ.get("FLASHDUCK_EXTENSION_DIR")
    roots = [Path(folder)] if folder else []
    spec = importlib.util.find_spec(f"duckdb_extension_{name}")
    if spec and spec.origin:
        # The packages hold one folder per DuckDB version.
        roots.append(Path(spec.origin).parent / "extensions" / f"v{duckdb.__version__}")
    for root in roots:
        found = sorted(root.rglob(f"{name}.duckdb_extension")) if root.is_dir() else []
        if found:
            return str(found[0])
    return None


def load(conn: duckdb.DuckDBPyConnection) -> None:
    for name in REQUIRED:
        path = _find_file(name)
        try:
            if path:
                quoted = path.replace("'", "''")
                conn.execute(f"LOAD '{quoted}'")
            else:
                conn.execute(f"INSTALL {name}")
                conn.execute(f"LOAD {name}")
        except duckdb.Error as exc:
            raise FlashDuckError(
                f"Could not load the DuckDB extension '{name}': {exc}\n"
                "If extensions.duckdb.org is blocked, run "
                "'pip install flashduck[extensions]' or set FLASHDUCK_EXTENSION_DIR."
            ) from exc
