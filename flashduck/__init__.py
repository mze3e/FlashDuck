"""FlashDuck: a small database on DuckLake, kept in a folder and copied to S3."""

from .errors import (
    DivergedError,
    FencedError,
    FlashDuckError,
    LockedError,
    NotConfirmedError,
    SchemaError,
    UniqueError,
    VersionConflictError,
)
from .store import Store, Transaction

__version__ = "1.0.0"

__all__ = [
    "Store",
    "Transaction",
    "FlashDuckError",
    "SchemaError",
    "UniqueError",
    "VersionConflictError",
    "LockedError",
    "FencedError",
    "DivergedError",
    "NotConfirmedError",
]
