"""FlashDuck: High-performance data management using DuckDB."""

from .core import FlashDuckEngine
from .cache import CacheManager
from .query import QueryEngine
from .parquet_writer import ParquetWriter
from .file_monitor import FileMonitor
from .config import Config
from .sync_base import SyncBase
from .local_drive_sync import LocalDriveSyncManager  # Default sync provider
from .s3_sync import S3SyncManager

__version__ = "0.1.0"
__author__ = "FlashDuck Contributors"
__email__ = "ahmedmzl@gmail.com"

__all__ = [
    "FlashDuckEngine",
    "CacheManager",
    "QueryEngine",
    "ParquetWriter",
    "FileMonitor",
    "Config",
    "SyncBase",
    "LocalDriveSyncManager",
    "S3SyncManager",
]
