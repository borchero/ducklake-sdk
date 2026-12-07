use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

use crate::caches::{NameMappingCache, NameMappingKey, SnapshotInfo, TableStats};
use crate::catalog::{Catalog, ColumnRef, MacroRef, SchemaRef, TableRef, ViewRef};
use crate::spec::DucklakeSnapshot;
use crate::{DucklakeResult, NameMapping, db};

pub(crate) struct CommitState<'a> {
    mapping_cache: &'a NameMappingCache,
    original_next_catalog_id: i64,
    original_next_file_id: i64,
    snapshot_id: i64,
    schema_version: i64,
    next_catalog_id: i64,
    next_file_id: i64,
    catalog: Cow<'a, Catalog>,
    // New mappings, kept private until the commit succeeds.
    name_mappings: HashMap<NameMappingKey, i64>,
    // Map from table ID to table stats. Populated only if provided in input.
    table_stats: Option<HashMap<i64, TableStats>>,
    original_table_stats: Option<Arc<HashMap<i64, TableStats>>>,
}

impl<'a> CommitState<'a> {
    pub(crate) fn new(
        mapping_cache: &'a NameMappingCache,
        snapshot_info: &SnapshotInfo,
        catalog: Cow<'a, Catalog>,
        schema_changed: bool,
        table_stats: Option<Arc<HashMap<i64, TableStats>>>,
    ) -> Self {
        Self {
            mapping_cache,
            original_next_catalog_id: snapshot_info.next_catalog_id,
            original_next_file_id: snapshot_info.next_file_id,
            name_mappings: HashMap::new(),
            snapshot_id: snapshot_info.id + 1,
            schema_version: snapshot_info.schema_version + (schema_changed as i64),
            next_catalog_id: snapshot_info.next_catalog_id,
            next_file_id: snapshot_info.next_file_id,
            catalog,
            table_stats: table_stats.as_deref().cloned(),
            original_table_stats: table_stats,
        }
    }
}

/* -------------------------------------- CHANGE-LEVEL API ------------------------------------- */

impl<'a> CommitState<'a> {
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
        // NOTE: The catalog cannot hold mappings for a table that is created by this commit.
        if table_id < self.original_next_catalog_id
            && let Some(id) = self
                .mapping_cache
                .find(&key, self.original_next_file_id)
                .await?
        {
            return Ok((id, false));
        }
        // NOTE: Mapping IDs share the file ID sequence.
        let id = self.file_id();
        self.name_mappings.insert(key, id);
        Ok((id, true))
    }

    pub(crate) fn cache_name_mappings(self) {
        self.mapping_cache.insert_committed(
            self.original_next_file_id,
            self.next_file_id,
            self.name_mappings,
        );
    }

    pub(crate) fn column_stats_changed(&self, table_id: i64, column_id: i64) -> bool {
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

    pub(crate) fn file_id(&mut self) -> i64 {
        let file_id = self.next_file_id;
        self.next_file_id += 1;
        file_id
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

/* ------------------------------------------ SNAPSHOT ----------------------------------------- */

impl<'a> From<&CommitState<'a>> for DucklakeSnapshot {
    fn from(metadata: &CommitState<'a>) -> Self {
        Self {
            snapshot_id: metadata.snapshot_id,
            snapshot_time: db::UtcDateTime::now(),
            schema_version: metadata.schema_version,
            next_catalog_id: metadata.next_catalog_id,
            next_file_id: metadata.next_file_id,
        }
    }
}

/* --------------------------------------------------------------------------------------------- */
/*                                             TESTS                                             */
/* --------------------------------------------------------------------------------------------- */

#[cfg(all(test, feature = "sqlite"))]
mod tests {
    use super::*;
    use crate::caches::SnapshotCache;

    #[rstest::rstest]
    #[case::existing_table(0, false)]
    #[case::new_table(1, true)]
    #[tokio::test]
    async fn name_mappings_are_only_looked_up_for_existing_tables(
        #[case] table_id: i64,
        #[case] succeeds_without_queries: bool,
    ) {
        // Arrange
        let pool = crate::caches::test_pool().await;
        let mut conn = pool.acquire().await.unwrap();
        let cache = SnapshotCache::new(pool.clone(), &mut conn, None)
            .await
            .unwrap();
        drop(conn);
        let snapshot_info = SnapshotInfo {
            id: 0,
            schema_version: 0,
            next_catalog_id: 1,
            next_file_id: 1,
            snapshot_time: chrono::Utc::now(),
        };
        let mut state = CommitState::new(
            &cache.name_mappings,
            &snapshot_info,
            Cow::Owned(Catalog::new()),
            false,
            None,
        );
        pool.close().await;

        // Act
        let result = state.name_mapping_id(table_id, &[]).await;

        // Assert
        assert_eq!(result.is_ok(), succeeds_without_queries);
    }
}
