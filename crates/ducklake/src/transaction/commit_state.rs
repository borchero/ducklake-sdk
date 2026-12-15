use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use crate::caches::{
    Metadata,
    NameMappingCache,
    NameMappingKey,
    SnapshotInfo,
    TableMetadata,
    TableStats,
};
use crate::catalog::{Catalog, ColumnRef, MacroRef, SchemaRef, TableRef, ViewRef};
use crate::spec::{DucklakeTableColumnStats, DucklakeTableStats, SpecVersion};
use crate::store::StatisticsChanges;
use crate::{DucklakeResult, NameMapping};

pub(crate) struct CommitState<'a> {
    snapshot_id: i64,
    schema_version: i64,
    next_catalog_id: i64,
    next_file_id: i64,
    catalog: Cow<'a, Catalog>,
    metadata: &'a Metadata,
    // New mappings of this commit.
    name_mappings: HashMap<NameMappingKey, i64>,
    // Map from table ID to table stats. Populated only if provided in input.
    table_stats: Option<HashMap<i64, TableStats>>,
    original_table_stats: Option<Arc<HashMap<i64, TableStats>>>,
    // The columns by table whose statistics were written by this commit.
    written_columns: HashMap<i64, HashSet<i64>>,
    mapping_cache: &'a NameMappingCache,
    // The next file ID of the snapshot that this commit builds on: all mappings in the catalog
    // have a smaller ID.
    snapshot_next_file_id: i64,
    // The version of the specification that the catalog implements.
    spec_version: SpecVersion,
}

impl<'a> CommitState<'a> {
    pub(crate) fn new(
        mapping_cache: &'a NameMappingCache,
        snapshot_info: &SnapshotInfo,
        catalog: Cow<'a, Catalog>,
        metadata: &'a Metadata,
        schema_changed: bool,
        table_stats: Option<Arc<HashMap<i64, TableStats>>>,
        spec_version: SpecVersion,
    ) -> Self {
        Self {
            spec_version,
            mapping_cache,
            snapshot_next_file_id: snapshot_info.next_file_id,
            name_mappings: HashMap::new(),
            snapshot_id: snapshot_info.id + 1,
            schema_version: snapshot_info.schema_version + (schema_changed as i64),
            next_catalog_id: snapshot_info.next_catalog_id,
            next_file_id: snapshot_info.next_file_id,
            catalog,
            metadata,
            table_stats: table_stats.as_deref().cloned(),
            written_columns: HashMap::new(),
            original_table_stats: table_stats,
        }
    }
}

/* -------------------------------------- CHANGE-LEVEL API ------------------------------------- */

impl<'a> CommitState<'a> {
    /// The version of the specification that the catalog implements.
    pub(crate) fn spec_version(&self) -> SpecVersion {
        self.spec_version
    }

    /// Obtain the ID for the schema with the provided name. If the schema does not yet
    /// exist, a new ID is generated from the catalog ID sequence.
    pub(crate) fn schema_id(&mut self, schema_ref: SchemaRef) -> i64 {
        if let Some(id) = self.catalog.schema(schema_ref).into_ok().id() {
            return id;
        }
        let id = self.catalog_id();
        let Ok(mut schema) = self.catalog.to_mut().schema_mut(schema_ref);
        schema.resolve_id(id);
        id
    }

    /// Obtain the ID for the table with the provided identifier. If the table does not yet
    /// exist, a new ID is generated from the catalog ID sequence.
    pub(crate) fn table_id(&mut self, table_ref: TableRef) -> i64 {
        if let Some(id) = self.catalog.table(table_ref).into_ok().id() {
            return id;
        }
        let id = self.catalog_id();
        let Ok(mut table) = self.catalog.to_mut().table_mut(table_ref);
        table.resolve_id(id);
        id
    }

    /// Obtain the ID for the view with the provided identifier. If the view does not yet
    /// exist, a new ID is generated from the catalog ID sequence.
    pub(crate) fn view_id(&mut self, view_ref: ViewRef) -> i64 {
        if let Some(id) = self.catalog.view(view_ref).into_ok().id() {
            return id;
        }
        let id = self.catalog_id();
        let Ok(mut view) = self.catalog.to_mut().view_mut(view_ref);
        view.resolve_id(id);
        id
    }

    /// Obtain or allocate the ID for a macro.
    pub(crate) fn macro_id(&mut self, macro_ref: MacroRef) -> i64 {
        if let Some(id) = self.catalog.macro_(macro_ref).into_ok().id() {
            return id;
        }
        let id = self.catalog_id();
        let Ok(mut macro_) = self.catalog.to_mut().macro_mut(macro_ref);
        macro_.resolve_id(id);
        id
    }

    /// Obtain the IDs for the column with the provided reference.
    pub(crate) fn column_id(&mut self, column_ref: ColumnRef) -> i64 {
        let Ok(table) = self.catalog.table(column_ref.table_ref);
        table.column(column_ref).into_ok().id()
    }

    /// Obtain the ID for a partition within the table with the provided ID. If the partition does
    /// not yet exist, a new ID is generated from the catalog ID sequence. This panics if the
    /// partition has not been defined for the table (i.e. is neither existing nor pending nor
    /// deleted).
    pub(crate) fn partition_id(&mut self, table_ref: TableRef) -> i64 {
        if let Some(id) = self.catalog.table(table_ref).into_ok().partition_id() {
            return id;
        }
        let id = self.catalog_id();
        let Ok(mut table) = self.catalog.to_mut().table_mut(table_ref);
        table.resolve_partition_id(id);
        id
    }

    /// Generate an ID for a new sort configuration. Each update needs its own ID because a
    /// transaction may replace the sort configuration more than once before committing.
    pub(crate) fn sort_info_id(&mut self) -> i64 {
        self.catalog_id()
    }

    /// Reuse a compatible mapping from the catalog or this commit; report whether it is new.
    pub(crate) async fn name_mapping_id(
        &mut self,
        table_id: i64,
        mapping: &[NameMapping],
    ) -> DucklakeResult<(i64, bool)> {
        let key = NameMappingKey::new(table_id, mapping.to_vec());
        if let Some(id) = self.name_mappings.get(&key) {
            return Ok((*id, false));
        }
        if let Some(id) = self
            .mapping_cache
            .find(&key, self.snapshot_next_file_id)
            .await?
        {
            return Ok((id, false));
        }
        // NOTE: Mapping IDs share the file ID sequence.
        let id = self.file_id();
        self.name_mappings.insert(key, id);
        Ok((id, true))
    }

    /// Record that the statistics of the provided table and columns need to be persisted.
    pub(crate) fn mark_columns_written(
        &mut self,
        table_id: i64,
        column_ids: impl IntoIterator<Item = i64>,
    ) {
        self.written_columns
            .entry(table_id)
            .or_default()
            .extend(column_ids);
    }

    fn column_stats_changed(&self, table_id: i64, column_id: i64) -> bool {
        let current = self
            .table_stats
            .as_ref()
            .and_then(|tables| tables.get(&table_id))
            .and_then(|table| table.column_stats(column_id));
        let original = self
            .original_table_stats
            .as_ref()
            .and_then(|tables| tables.get(&table_id))
            .and_then(|table| table.column_stats(column_id));
        current != original
    }

    /// Obtain the table stats for the specified table ID. If the table stats have not been
    /// queried from the database, they are fetched dynamically. If no stats exist for the table,
    /// a new, empty stats object is created and returned.
    pub(crate) async fn table_stats(&mut self, table_id: i64) -> DucklakeResult<&mut TableStats> {
        let stats = self
            .table_stats
            .as_mut()
            .expect("table stats are unset but requested");
        Ok(stats.entry(table_id).or_default())
    }
}

/* ---------------------------------------- STATE ACCESS --------------------------------------- */

impl<'a> CommitState<'a> {
    pub(crate) fn snapshot_id(&self) -> i64 {
        self.snapshot_id
    }

    pub(crate) fn schema_version(&self) -> i64 {
        self.schema_version
    }

    /// The next catalog ID after all IDs that were generated so far.
    pub(crate) fn next_catalog_id(&self) -> i64 {
        self.next_catalog_id
    }

    /// The next file ID after all IDs that were generated so far.
    pub(crate) fn next_file_id(&self) -> i64 {
        self.next_file_id
    }

    pub(crate) fn file_id(&mut self) -> i64 {
        let file_id = self.next_file_id;
        self.next_file_id += 1;
        file_id
    }

    pub(crate) fn table_metadata(&self, table_ref: TableRef) -> TableMetadata {
        let table = self.catalog.table(table_ref).into_ok();
        self.metadata.table_metadata(&table)
    }

    pub(crate) fn skip_stats_field_ids(&self, table_ref: TableRef) -> Vec<i64> {
        let table = self.catalog.table(table_ref).into_ok();
        self.metadata.skip_stats_field_ids(table.id())
    }

    pub(crate) fn table_schema(&self, table_ref: TableRef) -> crate::Schema {
        self.catalog.table(table_ref).into_ok().schema()
    }

    fn catalog_id(&mut self) -> i64 {
        let catalog_id = self.next_catalog_id;
        self.next_catalog_id += 1;
        catalog_id
    }
}

/* ----------------------------------------- STATISTICS ---------------------------------------- */

impl<'a> CommitState<'a> {
    /// Take the final statistics of all tables and columns that were written. Statistics are
    /// returned once, even when a table was written multiple times.
    pub(crate) async fn take_statistics_changes(&mut self) -> DucklakeResult<StatisticsChanges> {
        let mut changes = StatisticsChanges::default();
        for (table_id, column_ids) in std::mem::take(&mut self.written_columns) {
            let column_ids: Vec<_> = column_ids
                .into_iter()
                .filter(|&column_id| self.column_stats_changed(table_id, column_id))
                .collect();
            let stats = self.table_stats(table_id).await?;
            let entity = DucklakeTableStats {
                table_id,
                record_count: stats.record_count(),
                next_row_id: stats.next_row_id(),
                file_size_bytes: stats.file_size_bytes(),
            };
            if stats.is_persisted() {
                changes.updated_tables.push(entity);
            } else {
                changes.new_tables.push(entity);
            }

            for column_id in column_ids {
                let stats = stats.column_stats_mut(column_id);
                let entity = DucklakeTableColumnStats {
                    table_id,
                    column_id,
                    contains_null: stats.contains_null(),
                    contains_nan: stats.contains_nan(),
                    min_value: stats.min().map(|bound| bound.value.to_string()),
                    max_value: stats.max().map(|bound| bound.value.to_string()),
                    extra_stats: None,
                    min_is_exact: stats.min().map(|bound| bound.is_exact),
                    max_is_exact: stats.max().map(|bound| bound.is_exact),
                };
                if stats.is_persisted() {
                    changes.updated_columns.push(entity);
                } else {
                    changes.new_columns.push(entity);
                }
            }
        }
        Ok(changes)
    }
}
