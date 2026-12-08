from ._native import (
    AlreadyExistsError,
    AlreadyInitializedError,
    InvalidCastError,
    InvalidNullabilityChangeError,
    InvalidNullValueError,
    MigrationConflictError,
    NotFoundError,
    NotInitializedError,
    OutdatedVersionError,
    ReadonlyDucklakeError,
    TransactionConflictError,
)


class MigrationError(Exception):
    """A migration could not be loaded, e.g., due to an invalid name or an invalid `up` function.

    The message names the affected migration. If the error was caused by another exception, it is
    available as the `__cause__`.
    """


__all__ = [
    "AlreadyExistsError",
    "AlreadyInitializedError",
    "InvalidCastError",
    "InvalidNullabilityChangeError",
    "InvalidNullValueError",
    "MigrationConflictError",
    "MigrationError",
    "NotFoundError",
    "NotInitializedError",
    "OutdatedVersionError",
    "ReadonlyDucklakeError",
    "TransactionConflictError",
]
