"""Errors raised by FlashDuck."""


class FlashDuckError(Exception):
    """Base class for FlashDuck errors."""


class SchemaError(FlashDuckError):
    """A table, column or value does not match the schema."""


class UniqueError(FlashDuckError):
    """A write would duplicate a key or unique value."""


class VersionConflictError(FlashDuckError):
    """The row changed since the caller read it, or it no longer exists."""


class LockedError(FlashDuckError):
    """Another process or server is writing to this store."""


class FencedError(FlashDuckError):
    """Another writer has published to the bucket. This one must stop."""


class DivergedError(FlashDuckError):
    """The local folder and the bucket have different histories."""


class NotConfirmedError(FlashDuckError):
    """The change is saved on this machine but has not reached the bucket.

    Do not repeat the change. It is uploaded with the next successful save,
    or by ``Store.flush()``.
    """
