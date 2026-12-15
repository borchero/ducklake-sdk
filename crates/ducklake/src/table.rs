use arrow_array::RecordBatch;
use itertools::Itertools;

use crate::ducklake::{DucklakeConnection, SnapshotAccess};
use crate::{
    DucklakeError,
    DucklakeResult,
    IntoColumnName,
    QualifiedName,
    TableMetadata,
    scan,
    spec,
    utils,
};

/// Handle to a table in the DuckLake catalog.
#[derive(Clone)]
pub struct Table {
    pub(crate) conn: DucklakeConnection,
    schema_id: i64,
    pub(crate) id: i64,
}

impl PartialEq for Table {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id && self.conn == other.conn
    }
}

impl Eq for Table {}

#[derive(Clone)]
pub(crate) struct TableInfo {
    pub name: QualifiedName,
    pub schema: crate::Schema,
    pub partitioning: Option<crate::Partition>,
    pub sort_info: Option<crate::SortInfo>,
    pub tags: crate::Tags,
}

impl Table {
    pub(crate) fn new(conn: DucklakeConnection, schema_id: i64, id: i64) -> Self {
        Self {
            conn,
            schema_id,
            id,
        }
    }

    /// Get the name of the table.
    pub async fn name(&self) -> DucklakeResult<crate::QualifiedName> {
        let snapshot = self.conn.current_snapshot();
        let catalog = snapshot.catalog().await?;
        let table = catalog.table(self.id)?;
        Ok(table.name().clone())
    }

    /// Get the schema of the table.
    pub async fn columns(&self) -> DucklakeResult<impl Iterator<Item = crate::Column>> {
        let snapshot = self.conn.current_snapshot();
        let catalog = snapshot.catalog().await?;
        let columns = catalog.table(self.id)?.schema().columns.into_values();
        Ok(columns)
    }

    /// Get the partitioning of the table.
    pub async fn partitioning(&self) -> DucklakeResult<Option<Vec<crate::PartitionColumn>>> {
        let columns = self
            .conn
            .current_snapshot()
            .catalog()
            .await?
            .table(self.id)?
            .partitioning()
            .map(|p| p.0);
        Ok(columns)
    }

    /// Get the table's sort configuration.
    pub async fn sort_info(&self) -> DucklakeResult<Option<Vec<crate::SortExpression>>> {
        Ok(self
            .conn
            .current_snapshot()
            .catalog()
            .await?
            .table(self.id)?
            .sort_info()
            .map(|s| s.0))
    }

    /// Get the tags of the table.
    pub async fn tags(&self) -> DucklakeResult<crate::Tags> {
        let tags = self
            .conn
            .current_snapshot()
            .catalog()
            .await?
            .table(self.id)?
            .tags();
        Ok(tags)
    }

    /// Get the metadata set on this table.
    pub fn metadata(&self) -> TableMetadata {
        let meta = self.conn.metadata();
        meta.table_metadata(Some(self.schema_id), Some(self.id))
    }

    /// Get the names of the top-level columns for which no value statistics (i.e. bounds and NaN
    /// presence) are collected.
    pub async fn skip_stats_columns(&self) -> DucklakeResult<Vec<String>> {
        let field_ids = self.conn.metadata().skip_stats_field_ids(Some(self.id));
        if field_ids.is_empty() {
            return Ok(Vec::new());
        }
        let snapshot = self.conn.current_snapshot();
        let catalog = snapshot.catalog().await?;
        let table = catalog.table(self.id)?;
        Ok(field_ids
            .into_iter()
            .filter_map(|field_id| Some(table.column(field_id).ok()?.name().to_string()))
            .collect())
    }

    /// Get the Arrow schema of the table.
    pub async fn arrow_schema(&self) -> crate::DucklakeResult<arrow_schema::Schema> {
        let schema = self
            .conn
            .current_snapshot()
            .catalog()
            .await?
            .table(self.id)?
            .schema()
            .to_arrow();
        Ok(schema)
    }
}

/* --------------------------------------------------------------------------------------------- */
/*                                          TRANSACTIONS                                         */
/* --------------------------------------------------------------------------------------------- */

impl Table {
    fn transaction_table<'tx, 'a>(
        &self,
        tx: &'tx mut crate::Transaction<'a>,
    ) -> DucklakeResult<crate::TransactionTable<'tx, 'a>> {
        let name = tx.catalog().table(self.id)?.name().clone();
        tx.table(name)
    }
}

/* ------------------------------------------- WRITES ------------------------------------------ */

impl Table {
    /// Write data files to the table by invoking the provided closure with the table metadata
    /// and a path generator, followed by the catalog encryption flag. The data files returned by
    /// the closure are committed to the table.
    pub async fn write_data<F>(
        &self,
        write_fn: impl FnOnce(TableMetadata, utils::DataFilePathGenerator, bool) -> F,
    ) -> DucklakeResult<()>
    where
        F: Future<Output = DucklakeResult<Vec<crate::WriteDataFile>>>,
    {
        let mut tx = self.conn.transaction().await?;
        let mut table = self.transaction_table(&mut tx)?;
        table.write_data(write_fn).await?;
        tx.commit().await
    }

    /// Get the table metadata, a path generator, whether the current schema supports inlining,
    /// and whether the catalog requires encrypted writes.
    pub async fn get_write_info(
        &self,
    ) -> DucklakeResult<(TableMetadata, utils::DataFilePathGenerator, bool, bool)> {
        let snapshot = self.conn.snapshot(SnapshotAccess::Write).await?;
        let catalog = snapshot.catalog().await?;
        let table = catalog.table(self.id)?;

        let meta = self.conn.metadata();
        let metadata = meta.table_metadata(Some(self.schema_id), Some(self.id));
        let data_path = table.data_path(&meta.data_path());
        let generator = utils::DataFilePathGenerator::new(data_path, metadata.hive_file_pattern);
        let supports_inlining = self
            .conn
            .pool()
            .dialect()
            .supports_data_inlining(&table.schema(), self.conn.spec_version());
        Ok((metadata, generator, supports_inlining, meta.encrypted()))
    }

    /// Commit the provided pre-written data files to the table.
    pub async fn write_data_files(
        &self,
        data_files: Vec<crate::WriteDataFile>,
    ) -> DucklakeResult<()> {
        let mut tx = self.conn.transaction().await?;
        let mut table = self.transaction_table(&mut tx)?;
        table.write_data_files(data_files).await?;
        tx.commit().await
    }

    /// Write the provided record batches as inline data into the catalog.
    pub async fn write_inline_data(&self, data: Vec<RecordBatch>) -> DucklakeResult<()> {
        let mut tx = self.conn.transaction().await?;
        let mut table = self.transaction_table(&mut tx)?;
        table.write_inline_data(data)?;
        tx.commit().await
    }
}

/* --------------------------------------- SCHEMA CHANGES -------------------------------------- */

macro_rules! within_transaction {
    ($(
        $(#[$meta:meta])*
        fn $name:ident($($arg:ident: $ty:ty),*);
    )*) => {
        impl Table {
            $(
            $(#[$meta])*
            pub async fn $name(&self, $($arg: $ty),*) -> DucklakeResult<()> {
                let mut tx = self.conn.transaction().await?;
                let mut table = self.transaction_table(&mut tx)?;
                let result = table.$name($($arg),*)?;
                tx.commit().await?;
                Ok(result)
            }
            )*
        }
    };
}

macro_rules! within_transaction_async {
    ($(
        $(#[$meta:meta])*
        fn $name:ident($($arg:ident: $ty:ty),*);
    )*) => {
        impl Table {
            $(
            $(#[$meta])*
            pub async fn $name(&self, $($arg: $ty),*) -> DucklakeResult<()> {
                let mut tx = self.conn.transaction().await?;
                let mut table = self.transaction_table(&mut tx)?;
                let result = table.$name($($arg),*).await?;
                tx.commit().await?;
                Ok(result)
            }
            )*
        }
    };
}

within_transaction! {
    /// Rename the table.
    fn rename(new_name: &str);
    /// Update the table's partitioning.
    fn update_partitioning(columns: Option<Vec<crate::PartitionColumn>>);
    /// Update or reset the table's sort configuration.
    fn update_sort_info(expressions: Option<Vec<crate::SortExpression>>);
    /// Rename a column in the table.
    fn rename_column(column: impl IntoColumnName, new_name: &str);
    /// Remove a column from the table.
    fn remove_column(column: impl IntoColumnName);
    /// Update the default value of a column in the table.
    fn update_column_default(column: impl IntoColumnName, default_value: crate::ColumnDefault);
    /// Add a new tag for the table.
    fn add_tag(key: &str, value: &str);
    /// Remove a tag from the table.
    fn remove_tag(key: &str);
    /// Add a new tag to a column of the table.
    fn add_column_tag(column_path: impl IntoColumnName, key: &str, value: &str);
    /// Remove a tag from a column of the table.
    fn remove_column_tag(column_path: impl IntoColumnName, key: &str);
}

within_transaction_async! {
    /// Add a new column to the table.
    fn add_column(column: crate::Column);
    /// Update the dtype of a column in the table.
    fn update_column_dtype(column: impl IntoColumnName, new_dtype: crate::DataType);
    /// Update the nullability of a column in the table.
    fn update_column_nullability(column: impl IntoColumnName, nullable: bool);
    /// Update the full schema of the table.
    fn update_schema(columns: Vec<crate::Column>);
}

impl Table {
    /// Set a metadata option for this table.
    ///
    /// The `skip_stats_columns` option must be set via [`Table::set_skip_stats_columns`].
    pub async fn set_metadata(&self, key: &str, value: &str) -> DucklakeResult<()> {
        if key == spec::metadata::SKIP_STATS_COLUMNS {
            return Err(DucklakeError::InvalidMetadataKey {
                key: key.to_string(),
                reason: "must be set via `set_skip_stats_columns`",
            });
        }
        self.conn.set_table_metadata(key, value, self.id).await
    }

    /// Set the top-level columns for which no value statistics are collected, replacing any
    /// previous ones. Providing no columns unsets the option.
    ///
    /// Like in DuckDB, the columns are stored by their field IDs such that the option is retained
    /// when columns are renamed.
    pub async fn set_skip_stats_columns(&self, columns: &[impl AsRef<str>]) -> DucklakeResult<()> {
        let snapshot = self.conn.snapshot(SnapshotAccess::Write).await?;
        let schema = snapshot.catalog().await?.table(self.id)?.schema();
        let mut field_ids = Vec::new();
        for column in columns {
            let column = column.as_ref();
            let field_id = schema
                .columns
                .get(column)
                .and_then(|c| c.field_id)
                .ok_or_else(|| DucklakeError::column_path_not_found(&[column.to_string()]))?;
            if !field_ids.contains(&field_id) {
                field_ids.push(field_id);
            }
        }

        let key = spec::metadata::SKIP_STATS_COLUMNS;
        if field_ids.is_empty() {
            return self.conn.unset_table_metadata(key, self.id).await;
        }
        let value = field_ids.iter().map(i64::to_string).join(",");
        self.conn.set_table_metadata(key, &value, self.id).await
    }

    /// Unset a metadata option for this table.
    pub async fn unset_metadata(&self, key: &str) -> DucklakeResult<()> {
        self.conn.unset_table_metadata(key, self.id).await
    }
}

/* --------------------------------------------------------------------------------------------- */
/*                                              READ                                             */
/* --------------------------------------------------------------------------------------------- */

impl Table {
    /// Get all data and delete files for the table in the latest snapshot.
    ///
    /// Currently, this fails if any data is inlined.
    pub async fn scan(&self) -> DucklakeResult<crate::ScanResult> {
        let snapshot = self.conn.snapshot(SnapshotAccess::Any).await?;
        let data_path = snapshot
            .catalog()
            .await?
            .table(self.id)?
            .data_path(&self.conn.metadata().data_path());
        scan::scan_table(
            self.conn.pool(),
            self.conn.spec_version(),
            self.id,
            snapshot,
            self.conn.snapshot_cache(),
            &data_path,
        )
        .await
    }
}
