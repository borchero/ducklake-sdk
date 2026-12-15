use crate::ducklake::SnapshotAccess;
use crate::{Ducklake, DucklakeResult, Table};

/// Aggregate storage statistics for a table at one snapshot.
///
/// Counts come from catalog metadata; no data or delete files are opened.
#[derive(Debug, Clone, Default)]
pub struct TableStatistics {
    /// Current rows, including inline rows and excluding recorded deletions.
    pub num_rows: i64,
    /// Current rows stored inline in the catalog.
    pub num_inline_rows: i64,
    /// Recorded deletions for currently active data files.
    pub num_deleted_rows: i64,
    /// Number of active data files.
    pub num_data_files: i64,
    /// Total file size, or `None` if any file has an unknown size.
    pub total_file_size_bytes: Option<i64>,
    /// Smallest known file size, or `None` if no file size is known.
    pub min_file_size_bytes: Option<i64>,
    /// Largest known file size, or `None` if no file size is known.
    pub max_file_size_bytes: Option<i64>,
}

impl Ducklake {
    /// List tables and their aggregate statistics at a single snapshot.
    pub async fn list_tables_with_statistics(
        &self,
        schema: Option<&crate::QualifiedName>,
    ) -> DucklakeResult<Vec<(Table, TableStatistics)>> {
        // Find all tables
        let snapshot = self.conn.snapshot(SnapshotAccess::Any).await?;
        let catalog = snapshot.catalog().await?;
        let tables = self.list_tables_from_catalog(catalog, schema)?;

        // Load their statistics
        let ids: Vec<_> = tables.iter().map(|table| table.id).collect();
        let mut statistics = self
            .conn
            .store()
            .table_statistics(&ids, snapshot.info().id)
            .await?;
        Ok(tables
            .into_iter()
            .map(|table| {
                let stats = statistics.remove(&table.id).unwrap();
                (table, stats)
            })
            .collect())
    }
}
