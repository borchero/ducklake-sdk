use ducklake::DucklakeError;
use pyo3::create_exception;
use pyo3::exceptions::{PyException, PyValueError};
use pyo3::prelude::*;

create_exception!(ducklake.exceptions, NotInitializedError, PyException);
create_exception!(ducklake.exceptions, AlreadyInitializedError, PyException);
create_exception!(ducklake.exceptions, OutdatedVersionError, PyException);
create_exception!(ducklake.exceptions, AlreadyExistsError, PyException);
create_exception!(ducklake.exceptions, NotFoundError, PyException);
create_exception!(ducklake.exceptions, InvalidCastError, PyException);
create_exception!(ducklake.exceptions, InvalidNullValueError, PyException);
create_exception!(
    ducklake.exceptions,
    InvalidNullabilityChangeError,
    PyException
);
create_exception!(ducklake.exceptions, TransactionConflictError, PyException);
create_exception!(ducklake.exceptions, MigrationConflictError, PyException);
create_exception!(ducklake.exceptions, ReadonlyDucklakeError, PyException);

pub(crate) fn into_pyerr(error: DucklakeError) -> PyErr {
    use DucklakeError::*;
    match error {
        CatalogNotInitialized => NotInitializedError::new_err(
            "catalog is not initialized yet, call `ducklake.create()` first",
        ),
        CatalogAlreadyInitialized => AlreadyInitializedError::new_err(
            "catalog is already initialized, call `ducklake.connect()` instead",
        ),
        OutdatedVersion(_, _) | CatalogVersionChanged { .. } | UnsupportedByVersion { .. } => {
            OutdatedVersionError::new_err(error.to_string())
        }
        AlreadyExists { .. } => AlreadyExistsError::new_err(error.to_string()),
        NotFound { .. } => NotFoundError::new_err(error.to_string()),
        InvalidCast { .. } => InvalidCastError::new_err(error.to_string()),
        InvalidNullValue { .. } => InvalidNullValueError::new_err(error.to_string()),
        InvalidNullabilityChange { .. } => {
            InvalidNullabilityChangeError::new_err(error.to_string())
        }
        NestedSchemasUnsupported => {
            pyo3::exceptions::PyNotImplementedError::new_err(error.to_string())
        }
        TransactionConflict(_) => TransactionConflictError::new_err(error.to_string()),
        MigrationConflict(_) => MigrationConflictError::new_err(error.to_string()),
        ReadonlyDucklake => ReadonlyDucklakeError::new_err(error.to_string()),
        InvalidQualifiedName { .. }
        | InvalidColumnName { .. }
        | InvalidView { .. }
        | InvalidMacro { .. }
        | InvalidPartitionTransform { .. }
        | InvalidSortDirection { .. }
        | InvalidNullOrder { .. }
        | InvalidTimeZone(_)
        | InvalidDatabaseOptions(_)
        | ReadOnlyMetadata { .. }
        | InvalidEncryptionKey
        | SnapshotPinned
        | InvalidChanges(_)
        | InvalidTableTransfer(_) => PyValueError::new_err(error.to_string()),
        _ => pyo3::exceptions::PyRuntimeError::new_err(error.to_string()),
    }
}
