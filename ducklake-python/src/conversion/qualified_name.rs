use ducklake::QualifiedName;
use pyo3::prelude::*;
use pyo3::types::{PyString, PyTuple};

use super::Wrap;
use crate::error;

impl FromPyObject<'_, '_> for Wrap<QualifiedName> {
    type Error = PyErr;

    fn extract(ob: Borrowed<'_, '_, PyAny>) -> PyResult<Self> {
        let name = match ob.cast::<PyString>() {
            Ok(name) => name.to_str()?.parse(),
            Err(_) => ob.extract::<Vec<String>>()?.try_into(),
        };
        name.map(Wrap).map_err(error::into_pyerr)
    }
}

impl<'py> IntoPyObject<'py> for Wrap<QualifiedName> {
    type Target = PyTuple;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
        PyTuple::new(py, self.0.components())
    }
}

/// Format a qualified name as a fully quoted SQL identifier, e.g. `"main"."users"`.
#[pyfunction]
pub(crate) fn format_qualified_name(name: Wrap<QualifiedName>) -> String {
    name.0.to_string()
}
