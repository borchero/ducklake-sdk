use std::collections::HashMap;

use ducklake::{
    AuthorInfo,
    ConnectOptions,
    CreateOptions,
    DatabaseOptions,
    DryRun,
    Ducklake,
    GlobalMetadata,
    SnapshotMetadata,
};
use pyo3::prelude::*;

use crate::conversion::Wrap;
use crate::utils::runtime::block_on;
use crate::{PyMacro, PyTable, PyTransaction, PyView, error};

#[pyclass]
pub struct PyDucklake(Ducklake);

/* ------------------------------------------ CONNECT ------------------------------------------ */

#[pyfunction]
#[pyo3(signature = (url, data_path, storage_options, time_zone, database_options, encrypted, spec_version=None))]
#[allow(clippy::too_many_arguments)]
pub(crate) fn create(
    py: Python,
    url: &str,
    data_path: &str,
    storage_options: Vec<(String, String)>,
    time_zone: &str,
    database_options: Wrap<DatabaseOptions>,
    encrypted: bool,
    spec_version: Option<&str>,
) -> PyResult<PyDucklake> {
    let mut options = CreateOptions::new(url, data_path)
        .with_encrypted(encrypted)
        .with_storage_options(storage_options)
        .with_database_options(database_options.0)
        .with_time_zone(time_zone)
        .map_err(error::into_pyerr)?;
    if let Some(spec_version) = spec_version {
        options = options
            .with_spec_version(spec_version)
            .map_err(error::into_pyerr)?;
    }
    let ducklake = block_on(py, Ducklake::create(options)).map_err(error::into_pyerr)?;
    Ok(PyDucklake(ducklake))
}

#[pyfunction]
#[allow(clippy::too_many_arguments)]
pub(crate) fn connect(
    py: Python,
    url: &str,
    snapshot_id: Option<i64>,
    snapshot_timestamp: Option<chrono::DateTime<chrono::Utc>>,
    upgrade: bool,
    readonly: bool,
    storage_options: Vec<(String, String)>,
    time_zone: &str,
    database_options: Wrap<DatabaseOptions>,
) -> PyResult<PyDucklake> {
    let mut options = ConnectOptions::new(url)
        .with_upgrade(upgrade)
        .with_readonly(readonly)
        .with_storage_options(storage_options)
        .with_database_options(database_options.0)
        .with_time_zone(time_zone)
        .map_err(error::into_pyerr)?;
    if let Some(id) = snapshot_id {
        options = options.with_snapshot_id(id);
    } else if let Some(timestamp) = snapshot_timestamp {
        options = options.with_snapshot_timestamp(timestamp);
    }
    let ducklake = block_on(py, Ducklake::connect(options)).map_err(error::into_pyerr)?;
    Ok(PyDucklake(ducklake))
}

/* --------------------------------------- PYTHON METHODS -------------------------------------- */

#[pymethods]
impl PyDucklake {
    pub fn delete(&mut self, py: Python) -> PyResult<()> {
        block_on(py, self.0.delete()).map_err(error::into_pyerr)
    }

    #[getter]
    pub fn time_zone(&self) -> &str {
        self.0.time_zone()
    }

    pub fn at_snapshot_id(&self, py: Python, snapshot_id: i64) -> PyResult<PyDucklake> {
        block_on(py, self.0.at_snapshot_id(snapshot_id))
            .map(PyDucklake)
            .map_err(error::into_pyerr)
    }

    pub fn at_snapshot_timestamp(
        &self,
        py: Python,
        timestamp: chrono::DateTime<chrono::Utc>,
    ) -> PyResult<PyDucklake> {
        block_on(py, self.0.at_snapshot_timestamp(timestamp))
            .map(PyDucklake)
            .map_err(error::into_pyerr)
    }

    pub fn readonly(&self) -> PyDucklake {
        PyDucklake(self.0.readonly())
    }

    pub fn is_readonly(&self) -> bool {
        self.0.is_readonly()
    }

    pub fn get_latest_snapshot(&self, py: Python) -> PyResult<Wrap<SnapshotMetadata>> {
        block_on(py, self.0.latest_snapshot())
            .map(Wrap)
            .map_err(error::into_pyerr)
    }

    pub fn list_snapshots(&self, py: Python) -> PyResult<Vec<Wrap<SnapshotMetadata>>> {
        block_on(py, self.0.list_snapshots())
            .map(|snapshots| snapshots.into_iter().map(Wrap).collect())
            .map_err(error::into_pyerr)
    }

    pub fn create_schema(
        &self,
        py: Python,
        name: Wrap<ducklake::QualifiedName>,
        data_path: Option<String>,
        if_exists: Wrap<ducklake::IfExistsStrategy>,
    ) -> PyResult<()> {
        block_on(py, self.0.create_schema(name.0, data_path, if_exists.0))
            .map_err(error::into_pyerr)
    }

    pub fn delete_schema(
        &self,
        py: Python,
        name: Wrap<ducklake::QualifiedName>,
        cascade: bool,
        if_not_exists: Wrap<ducklake::IfExistsStrategy>,
    ) -> PyResult<()> {
        block_on(py, self.0.delete_schema(name.0, cascade, if_not_exists.0))
            .map_err(error::into_pyerr)
    }

    pub fn delete_table(
        &self,
        py: Python,
        name: Wrap<ducklake::QualifiedName>,
        if_not_exists: Wrap<ducklake::IfExistsStrategy>,
    ) -> PyResult<()> {
        block_on(py, self.0.delete_table(name.0, if_not_exists.0)).map_err(error::into_pyerr)
    }

    pub fn delete_view(
        &self,
        py: Python,
        name: Wrap<ducklake::QualifiedName>,
        if_not_exists: Wrap<ducklake::IfExistsStrategy>,
    ) -> PyResult<()> {
        block_on(py, self.0.delete_view(name.0, if_not_exists.0)).map_err(error::into_pyerr)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn create_table(
        &self,
        py: Python,
        name: Wrap<ducklake::QualifiedName>,
        schema: Vec<Wrap<ducklake::Column>>,
        partition: Option<Vec<Wrap<ducklake::PartitionColumn>>>,
        sort_info: Option<Vec<Wrap<ducklake::SortExpression>>>,
        data_path: Option<String>,
        tags: Option<Wrap<ducklake::Tags>>,
        if_exists: Wrap<ducklake::IfExistsStrategy>,
    ) -> PyResult<PyTable> {
        block_on(
            py,
            self.0.create_table(
                name.0.clone(),
                schema.into_iter().map(|c| c.0).collect(),
                partition.map(|v| v.into_iter().map(|p| p.0).collect()),
                sort_info.map(|v| v.into_iter().map(|s| s.0).collect()),
                data_path,
                tags.map(|tags| tags.0),
                if_exists.0,
            ),
        )
        .map(PyTable::new)
        .map_err(error::into_pyerr)
    }

    pub fn transaction(
        &self,
        py: Python,
        author: Option<String>,
        message: Option<String>,
        extra_info: Option<String>,
    ) -> PyResult<PyTransaction> {
        let tx = if author.is_none() && message.is_none() && extra_info.is_none() {
            block_on(py, self.0.transaction())
        } else {
            let author_info = AuthorInfo {
                author,
                message,
                extra_info,
            };
            block_on(py, self.0.transaction_with_author(author_info))
        }
        .map_err(error::into_pyerr)?
        .into_owned();
        Ok(PyTransaction::new(tx))
    }

    pub fn transaction_for_migration(
        &self,
        py: Python,
        author: Option<String>,
        message: Option<String>,
        extra_info: Option<String>,
        migration: &str,
        batch: i64,
    ) -> PyResult<PyTransaction> {
        let author_info = AuthorInfo {
            author,
            message,
            extra_info,
        };
        let tx = block_on(
            py,
            self.0
                .transaction_for_migration(author_info, migration, batch),
        )
        .map_err(error::into_pyerr)?
        .into_owned();
        Ok(PyTransaction::new(tx))
    }

    pub fn table(&self, py: Python, name: Wrap<ducklake::QualifiedName>) -> PyResult<PyTable> {
        block_on(py, self.0.table(name.0))
            .map(PyTable::new)
            .map_err(error::into_pyerr)
    }

    pub fn has_table(&self, py: Python, name: Wrap<ducklake::QualifiedName>) -> PyResult<bool> {
        block_on(py, self.0.table_exists(name.0)).map_err(error::into_pyerr)
    }

    pub fn copy_tables(
        &self,
        py: Python,
        tables: Vec<(Option<Wrap<ducklake::QualifiedName>>, PyRef<PyTable>)>,
        target: &PyDucklake,
    ) -> PyResult<Vec<PyTable>> {
        let tables = tables
            .iter()
            .map(|(name, table)| match name {
                Some(name) => (name.0.clone(), table.inner()).into(),
                None => table.inner().into(),
            })
            .collect::<Vec<ducklake::TableTransfer<'_>>>();
        block_on(py, self.0.copy_tables(tables, &target.0))
            .map(|tables| tables.into_iter().map(PyTable::new).collect())
            .map_err(error::into_pyerr)
    }

    pub fn move_tables(
        &self,
        py: Python,
        tables: Vec<(Option<Wrap<ducklake::QualifiedName>>, PyRef<PyTable>)>,
        target: &PyDucklake,
    ) -> PyResult<Vec<PyTable>> {
        let tables = tables
            .iter()
            .map(|(name, table)| match name {
                Some(name) => (name.0.clone(), table.inner()).into(),
                None => table.inner().into(),
            })
            .collect::<Vec<ducklake::TableTransfer<'_>>>();
        block_on(py, self.0.move_tables(tables, &target.0))
            .map(|tables| tables.into_iter().map(PyTable::new).collect())
            .map_err(error::into_pyerr)
    }

    pub fn list_tables_with_statistics(
        &self,
        py: Python,
        schema: Option<Wrap<ducklake::QualifiedName>>,
    ) -> PyResult<Vec<(PyTable, Wrap<ducklake::TableStatistics>)>> {
        let schema = schema.map(|schema| schema.0);
        block_on(py, self.0.list_tables_with_statistics(schema.as_ref()))
            .map(|tables| {
                tables
                    .into_iter()
                    .map(|(table, stats)| (PyTable::new(table), Wrap(stats)))
                    .collect()
            })
            .map_err(error::into_pyerr)
    }

    pub fn list_tables(
        &self,
        py: Python,
        schema: Option<Wrap<ducklake::QualifiedName>>,
    ) -> PyResult<Vec<PyTable>> {
        let schema = schema.map(|schema| schema.0);
        block_on(py, self.0.list_tables(schema.as_ref()))
            .map(|tables| tables.into_iter().map(PyTable::new).collect())
            .map_err(error::into_pyerr)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn create_view(
        &self,
        py: Python,
        name: Wrap<ducklake::QualifiedName>,
        sql: String,
        column_aliases: Option<Vec<String>>,
        tags: Option<Wrap<ducklake::Tags>>,
        column_tags: Option<HashMap<String, Wrap<ducklake::Tags>>>,
        if_exists: Wrap<ducklake::IfExistsStrategy>,
    ) -> PyResult<PyView> {
        let column_tags = column_tags.map(|column_tags| {
            column_tags
                .into_iter()
                .map(|(column, tags)| (column, tags.0))
                .collect()
        });
        block_on(
            py,
            self.0.create_view(
                name.0,
                sql,
                column_aliases,
                tags.map(|tags| tags.0),
                column_tags,
                if_exists.0,
            ),
        )
        .map(PyView::new)
        .map_err(error::into_pyerr)
    }

    pub fn view(&self, py: Python, name: Wrap<ducklake::QualifiedName>) -> PyResult<PyView> {
        block_on(py, self.0.view(name.0))
            .map(PyView::new)
            .map_err(error::into_pyerr)
    }

    pub fn list_views(
        &self,
        py: Python,
        schema: Option<Wrap<ducklake::QualifiedName>>,
    ) -> PyResult<Vec<PyView>> {
        let schema = schema.map(|schema| schema.0);
        block_on(py, self.0.list_views(schema.as_ref()))
            .map(|views| views.into_iter().map(PyView::new).collect())
            .map_err(error::into_pyerr)
    }

    pub fn create_macro(
        &self,
        py: Python,
        name: Wrap<ducklake::QualifiedName>,
        macro_type: &str,
        implementations: Vec<crate::macro_::PyMacroImplementation>,
        if_exists: Wrap<ducklake::IfExistsStrategy>,
    ) -> PyResult<PyMacro> {
        let macro_type = macro_type.parse().map_err(error::into_pyerr)?;
        let implementations = crate::macro_::macro_implementations_from_python(implementations);
        block_on(
            py,
            self.0
                .create_macro(name.0, macro_type, implementations, if_exists.0),
        )
        .map(PyMacro::new)
        .map_err(error::into_pyerr)
    }

    pub fn macro_(
        &self,
        py: Python,
        name: Wrap<ducklake::QualifiedName>,
        macro_type: &str,
    ) -> PyResult<PyMacro> {
        let macro_type = macro_type.parse().map_err(error::into_pyerr)?;
        block_on(py, self.0.macro_(name.0, macro_type))
            .map(PyMacro::new)
            .map_err(error::into_pyerr)
    }

    pub fn list_macros(
        &self,
        py: Python,
        schema: Option<Wrap<ducklake::QualifiedName>>,
    ) -> PyResult<Vec<PyMacro>> {
        let schema = schema.map(|schema| schema.0);
        block_on(py, self.0.list_macros(schema.as_ref()))
            .map(|macros| macros.into_iter().map(PyMacro::new).collect())
            .map_err(error::into_pyerr)
    }

    pub fn delete_macro(
        &self,
        py: Python,
        name: Wrap<ducklake::QualifiedName>,
        macro_type: &str,
        if_not_exists: Wrap<ducklake::IfExistsStrategy>,
    ) -> PyResult<()> {
        let macro_type = macro_type.parse().map_err(error::into_pyerr)?;
        block_on(py, self.0.delete_macro(name.0, macro_type, if_not_exists.0))
            .map_err(error::into_pyerr)
    }

    pub fn list_schemas(&self, py: Python) -> PyResult<Vec<String>> {
        block_on(py, self.0.list_schemas())
            .map(|schemas| {
                schemas
                    .iter()
                    .map(ducklake::QualifiedName::to_unquoted_string)
                    .collect()
            })
            .map_err(error::into_pyerr)
    }

    pub fn metadata(&self) -> PyResult<Wrap<GlobalMetadata>> {
        Ok(self.0.metadata().into())
    }

    pub fn set_metadata(
        &self,
        py: Python,
        key: String,
        value: Option<String>,
        schema: Option<Wrap<ducklake::QualifiedName>>,
    ) -> PyResult<()> {
        let schema = schema.map(|schema| schema.0);
        if let Some(v) = value {
            block_on(py, self.0.set_metadata(&key, &v, schema.as_ref())).map_err(error::into_pyerr)
        } else {
            block_on(py, self.0.unset_metadata(&key, schema.as_ref())).map_err(error::into_pyerr)
        }
    }

    pub fn ensure_migrations_table(&self, py: Python) -> PyResult<()> {
        block_on(py, self.0.ensure_migrations_table()).map_err(error::into_pyerr)
    }

    pub fn applied_migrations(
        &self,
        py: Python,
    ) -> PyResult<Vec<(String, i64, chrono::DateTime<chrono::Utc>)>> {
        block_on(py, self.0.applied_migrations())
            .map(|migrations| {
                migrations
                    .into_iter()
                    .map(|m| (m.name, m.batch, m.applied_at))
                    .collect()
            })
            .map_err(error::into_pyerr)
    }

    pub fn disconnect(&mut self, py: Python) {
        block_on(py, self.0.disconnect());
    }

    pub fn expire_snapshots(
        &self,
        py: Python,
        versions: Option<Vec<i64>>,
        older_than: Option<chrono::DateTime<chrono::Utc>>,
        dry_run: bool,
    ) -> PyResult<Vec<Wrap<SnapshotMetadata>>> {
        let dry_run = if dry_run { DryRun::Yes } else { DryRun::No };
        let result = if let Some(versions) = versions {
            block_on(py, self.0.expire_snapshots_versions(&versions, dry_run))
        } else if let Some(timestamp) = older_than {
            block_on(py, self.0.expire_snapshots_older_than(timestamp, dry_run))
        } else {
            block_on(py, self.0.expire_snapshots(dry_run))
        };
        result
            .map(|snapshots| snapshots.into_iter().map(Wrap).collect())
            .map_err(error::into_pyerr)
    }

    pub fn cleanup_old_files(
        &self,
        py: Python,
        cleanup_all: bool,
        older_than: Option<chrono::DateTime<chrono::Utc>>,
        dry_run: bool,
    ) -> PyResult<Vec<String>> {
        let dry_run = if dry_run { DryRun::Yes } else { DryRun::No };
        let result = if cleanup_all {
            block_on(py, self.0.cleanup_all_old_files(dry_run))
        } else if let Some(timestamp) = older_than {
            block_on(py, self.0.cleanup_old_files_older_than(timestamp, dry_run))
        } else {
            block_on(py, self.0.cleanup_old_files(dry_run))
        };
        result.map_err(error::into_pyerr)
    }

    pub fn delete_orphaned_files(
        &self,
        py: Python,
        cleanup_all: bool,
        older_than: Option<chrono::DateTime<chrono::Utc>>,
        dry_run: bool,
    ) -> PyResult<Vec<String>> {
        let dry_run = if dry_run { DryRun::Yes } else { DryRun::No };
        let result = if cleanup_all {
            block_on(py, self.0.delete_all_orphaned_files(dry_run))
        } else if let Some(timestamp) = older_than {
            block_on(
                py,
                self.0.delete_orphaned_files_older_than(timestamp, dry_run),
            )
        } else {
            block_on(py, self.0.delete_orphaned_files(dry_run))
        };
        result.map_err(error::into_pyerr)
    }
}
