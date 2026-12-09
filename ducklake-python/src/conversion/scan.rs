use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;

use ducklake::{DataFileStatistics, NameMapping, ScanDataFile, ScanDeleteFile, ScanResult};
use pyo3::prelude::*;
use pyo3::types::PyDict;
use pyo3_arrow::PyArray as ArrowPyArray;

use super::Wrap;
use super::py_modules::*;

fn statistics_into_pyobject<'py>(
    py: Python<'py>,
    statistics: DataFileStatistics,
) -> PyResult<Bound<'py, PyAny>> {
    let dl = ducklake_module(py).bind(py);
    let stats_cls = dl.getattr("DataFileStatistics")?;
    let stats_kwargs = PyDict::new(py);
    stats_kwargs.set_item("file_size_bytes", statistics.file_size_bytes)?;
    stats_kwargs.set_item("footer_size_bytes", statistics.footer_size_bytes)?;
    stats_kwargs.set_item("num_row_groups", statistics.num_row_groups)?;
    let column_stats = PyDict::new(py);
    for (field_id, stats) in statistics.column_stats {
        column_stats.set_item(field_id, Wrap(stats).into_pyobject(py)?)?;
    }
    stats_kwargs.set_item("column_stats", column_stats)?;
    stats_cls.call((statistics.num_rows,), Some(&stats_kwargs))
}

impl<'py> IntoPyObject<'py> for Wrap<ScanDeleteFile> {
    type Target = PyAny;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        let dl = ducklake_module(py).bind(py);
        let cls = dl.getattr("DeleteFile")?;
        let kwargs = PyDict::new(py);
        kwargs.set_item("encryption_key", self.0.encryption_key)?;
        kwargs.set_item("file_size_bytes", self.0.file_size_bytes)?;
        kwargs.set_item("footer_size_bytes", self.0.footer_size_bytes)?;
        kwargs.set_item("num_row_groups", self.0.num_row_groups)?;
        cls.call((self.0.path, self.0.num_deletes), Some(&kwargs))
    }
}

/// Convert a data file whose name mapping has already been converted to `name_mapping`.
fn data_file_into_pyobject<'py>(
    py: Python<'py>,
    file: ScanDataFile,
    name_mapping: Option<Bound<'py, PyAny>>,
) -> PyResult<Bound<'py, PyAny>> {
    let dl = ducklake_module(py).bind(py);
    let cls = dl.getattr("ScanDataFile")?;
    let statistics = statistics_into_pyobject(py, file.statistics)?;
    let delete_files: Vec<_> = file
        .delete_files
        .into_iter()
        .map(|df| Wrap(df).into_pyobject(py))
        .collect::<Result<_, _>>()?;
    let inline_deletes = file
        .inline_deletes
        .as_ref()
        .map(|array| ArrowPyArray::from_array_ref(array.clone()));
    let hive_partition_values: HashMap<_, _> = file
        .hive_partition_values
        .into_iter()
        .map(|(field_id, value)| (field_id, value.map(Wrap)))
        .collect();
    let kwargs = PyDict::new(py);
    kwargs.set_item("encryption_key", file.encryption_key)?;
    kwargs.set_item("mapping_id", file.mapping_id)?;
    kwargs.set_item("name_mapping", name_mapping)?;
    kwargs.set_item("hive_partition_values", hive_partition_values)?;
    cls.call(
        (file.path, statistics, delete_files, inline_deletes),
        Some(&kwargs),
    )
}

fn name_mapping_into_pyobject<'py>(
    py: Python<'py>,
    mapping: &[NameMapping],
) -> PyResult<Bound<'py, PyAny>> {
    mapping
        .iter()
        .map(Wrap)
        .collect::<Vec<_>>()
        .into_pyobject(py)
}

impl<'py> IntoPyObject<'py> for Wrap<&NameMapping> {
    type Target = PyAny;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        let dl = ducklake_module(py).bind(py);
        let cls = dl.getattr("NameMapping")?;
        let kwargs = PyDict::new(py);
        kwargs.set_item("is_hive_partition", self.0.is_hive_partition)?;
        kwargs.set_item(
            "children",
            self.0.children.iter().map(Wrap).collect::<Vec<_>>(),
        )?;
        cls.call((&self.0.source_name, self.0.target_field_id), Some(&kwargs))
    }
}

impl<'py> IntoPyObject<'py> for Wrap<ScanResult> {
    type Target = PyAny;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        let dl = ducklake_module(py).bind(py);
        let cls = dl.getattr("ScanResult")?;
        // Files with the same mapping ID share their name mapping, so it is converted only once.
        let mut name_mappings: HashMap<i64, Bound<'py, PyAny>> = HashMap::new();
        let data_files: Vec<_> = self
            .0
            .data_files
            .into_iter()
            .map(|file| {
                let name_mapping = match (file.mapping_id, file.name_mapping.as_deref()) {
                    (_, None) => None,
                    (None, Some(mapping)) => Some(name_mapping_into_pyobject(py, mapping)?),
                    (Some(id), Some(mapping)) => Some(match name_mappings.entry(id) {
                        Entry::Occupied(entry) => entry.get().clone(),
                        Entry::Vacant(entry) => entry
                            .insert(name_mapping_into_pyobject(py, mapping)?)
                            .clone(),
                    }),
                };
                data_file_into_pyobject(py, file, name_mapping)
            })
            .collect::<PyResult<_>>()?;
        let inline_data: Vec<_> = self
            .0
            .inline_data
            .into_iter()
            .map(|batch| {
                let struct_array = Arc::new(arrow_array::StructArray::from(batch));
                ArrowPyArray::from_array_ref(struct_array)
            })
            .collect();
        cls.call1((data_files, inline_data))
    }
}
