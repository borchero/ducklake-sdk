use ducklake::{QualifiedName, SchemaName};
use pyo3::prelude::*;

use super::Wrap;
use crate::error;

#[derive(FromPyObject)]
enum StringOrTuple {
    #[pyo3(transparent)]
    Tuple((String, String)),
    #[pyo3(transparent)]
    Single(String),
}

impl FromPyObject<'_, '_> for Wrap<QualifiedName> {
    type Error = PyErr;

    fn extract(ob: Borrowed<'_, '_, PyAny>) -> PyResult<Self> {
        let name = match ob.extract::<StringOrTuple>()? {
            // NOTE: The schema is parsed outside of the extraction of the enum such that an invalid
            //  schema name surfaces as such instead of as a generic extraction error.
            StringOrTuple::Tuple((schema, name)) => QualifiedName {
                schema: schema.parse().map_err(error::into_pyerr)?,
                name,
            },
            StringOrTuple::Single(name) => name.parse().map_err(error::into_pyerr)?,
        };
        Ok(Wrap(name))
    }
}

impl FromPyObject<'_, '_> for Wrap<SchemaName> {
    type Error = PyErr;

    fn extract(ob: Borrowed<'_, '_, PyAny>) -> PyResult<Self> {
        let name = ob.extract::<String>()?;
        name.parse().map(Wrap).map_err(error::into_pyerr)
    }
}

impl<'py> IntoPyObject<'py> for Wrap<SchemaName> {
    type Target = PyAny;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
        Ok(self.0.to_unquoted_string().into_pyobject(py)?.into_any())
    }
}

impl<'py> IntoPyObject<'py> for Wrap<QualifiedName> {
    type Target = PyAny;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
        let QualifiedName { schema, name } = self.0;
        Ok((Wrap(schema), name).into_pyobject(py)?.into_any())
    }
}

/// Format a qualified name as a fully quoted SQL identifier.
#[pyfunction]
pub(crate) fn format_qualified_name(name: Wrap<QualifiedName>) -> String {
    name.0.to_string()
}
