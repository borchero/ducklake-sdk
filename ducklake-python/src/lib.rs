#![feature(mapped_lock_guards)]

use pyo3::prelude::*;

mod conversion;
mod ducklake;
mod error;
mod macro_;
mod table;
mod transaction;
mod utils;
mod view;

use ducklake::PyDucklake;
use macro_::PyMacro;
use table::PyTable;
use transaction::{PyTransaction, PyTransactionTable, PyTransactionView};
use view::PyView;

#[pymodule]
#[pyo3(name = "_native")]
mod ducklake_module {
    #[pymodule_export]
    use super::ducklake::{connect, create};
    #[pymodule_export]
    use super::{
        PyDucklake,
        PyMacro,
        PyTable,
        PyTransaction,
        PyTransactionTable,
        PyTransactionView,
        PyView,
    };
    #[pymodule_export]
    use crate::conversion::format_qualified_name;
    #[pymodule_export]
    use crate::error::{
        AlreadyExistsError,
        AlreadyInitializedError,
        InvalidCastError,
        InvalidNullValueError,
        InvalidNullabilityChangeError,
        MigrationConflictError,
        NotFoundError,
        NotInitializedError,
        OutdatedVersionError,
        ReadonlyDucklakeError,
        TransactionConflictError,
    };
    #[pymodule_export]
    use crate::utils::arrow::{arrow_schema_field_ids, schema_from_arrow, schema_to_arrow};
    #[pymodule_export]
    use crate::utils::filepath_generator::PyDataFilePathGenerator;
}
