//! Catalog store for SQL databases.
//!
//! This is the only module which builds SQL and talks to database drivers.

mod catalog;
mod commit;
mod db;
mod init;
mod lookup_table;
mod maintenance;
mod migrations;
mod query_clauses;
mod scan;
mod snapshots;
mod statistics;
mod upgrades;

use std::any::Any;
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::RecordBatch;
use chrono::{DateTime, Utc};
use sea_query::Iden;

use super::*;

/// Support for the code which `#[ducklake_table]` generates for the entities of the catalog.
pub(crate) mod entity {
    pub(crate) use super::db::Dialect;
    pub(crate) use super::db::sea_query_ext::{CreatableEntity, EntityColumn, InsertableEntity};
}

/// Catalog store which holds the catalog in a SQL database (PostgreSQL, MySQL or SQLite).
pub(super) struct SqlCatalogStore {
    /// Connection pool which is used to execute queries against the catalog database.
    pool: db::Pool,
    /// The version of the DuckLake specification that the catalog database implements.
    spec_version: SpecVersion,
}

impl SqlCatalogStore {
    pub(super) async fn create(
        url: &str,
        options: &DatabaseOptions,
        spec_version: SpecVersion,
        config: InitConfig,
    ) -> DucklakeResult<OpenedCatalog> {
        // Initialize the database pool and create the catalog schema unless it exists already
        let pool = db::Pool::new(url, options).await?;
        if pool
            .table_exists(&ducklake_metadata::Table.to_string())
            .await?
        {
            return Err(DucklakeError::CatalogAlreadyInitialized);
        }
        init::init_catalog(&pool, spec_version, config).await?;

        let mut conn = pool.acquire().await?;
        Self::opened(pool, spec_version, &mut conn, None).await
    }

    pub(super) async fn open(
        url: &str,
        options: &DatabaseOptions,
        upgrade: bool,
        snapshot: Option<SnapshotSelector>,
    ) -> DucklakeResult<OpenedCatalog> {
        // Initialize the database pool and query the current catalog version to run upgrades.
        // NOTE: The connection is retained for all queries to not return it to the pool in
        //  between.
        let pool = db::Pool::new(url, options).await?;
        let mut conn = pool.acquire().await?;

        let version = match snapshots::catalog_version(&mut conn).await {
            Err(error) if conn.dialect().is_table_not_found_error(&error) => {
                return Err(DucklakeError::CatalogNotInitialized);
            }
            result => result?.parse::<SpecVersion>()?,
        };
        let target_version = resolve_target_version(version, upgrade)?;
        upgrades::upgrade_catalog(&mut conn, version, target_version).await?;

        Self::opened(pool, target_version, &mut conn, snapshot).await
    }

    async fn opened(
        pool: db::Pool,
        spec_version: SpecVersion,
        conn: &mut db::Connection,
        snapshot: Option<SnapshotSelector>,
    ) -> DucklakeResult<OpenedCatalog> {
        let snapshot = match snapshot {
            Some(selector) => snapshots::select(conn, selector).await?,
            None => snapshots::latest(conn, spec_version).await?,
        };
        let metadata = catalog::metadata(conn).await?;
        Ok(OpenedCatalog {
            store: Arc::new(Self { pool, spec_version }),
            snapshot,
            metadata,
        })
    }
}

#[async_trait::async_trait]
impl CatalogStore for SqlCatalogStore {
    /* --------------------------------------- LIFECYCLE --------------------------------------- */

    fn spec_version(&self) -> SpecVersion {
        self.spec_version
    }

    fn is_same_catalog(&self, other: &dyn CatalogStore) -> bool {
        (other as &dyn Any)
            .downcast_ref::<Self>()
            .is_some_and(|other| self.pool.is_same_catalog(&other.pool))
    }

    fn supports_data_inlining(&self, schema: &crate::Schema) -> bool {
        self.pool
            .dialect()
            .supports_data_inlining(schema, self.spec_version)
    }

    async fn ping(&self) -> DucklakeResult<()> {
        self.pool.list_tables().await?;
        Ok(())
    }

    async fn close(&self) {
        self.pool.close().await;
    }

    async fn destroy(&self) -> DucklakeResult<()> {
        let tables = self.pool.list_tables().await?;
        let mut tx = self.pool.begin().await?;
        for table in tables {
            tx.execute(&sea_query::Table::drop().table(table).if_exists().take())
                .await?;
        }
        tx.commit().await?;
        self.pool.close().await;
        Ok(())
    }

    /* --------------------------------------- SNAPSHOTS --------------------------------------- */

    async fn latest_snapshot(&self) -> DucklakeResult<DucklakeSnapshot> {
        let mut conn = self.pool.acquire().await?;
        snapshots::latest(&mut conn, self.spec_version).await
    }

    async fn snapshot(&self, selector: SnapshotSelector) -> DucklakeResult<DucklakeSnapshot> {
        let mut conn = self.pool.acquire().await?;
        snapshots::select(&mut conn, selector).await
    }

    async fn snapshot_for_schema_version(
        &self,
        schema_version: i64,
    ) -> DucklakeResult<SchemaVersionSnapshot> {
        snapshots::for_schema_version(&self.pool, schema_version).await
    }

    async fn list_snapshots(&self) -> DucklakeResult<Vec<DucklakeSnapshot>> {
        snapshots::list(&self.pool).await
    }

    async fn snapshot_changes(
        &self,
        after: i64,
        until: i64,
    ) -> DucklakeResult<Vec<DucklakeSnapshotChanges>> {
        snapshots::changes(&self.pool, after, until).await
    }

    /* ---------------------------------------- CATALOG ---------------------------------------- */

    async fn catalog_entities(&self, snapshot_id: i64) -> DucklakeResult<CatalogEntities> {
        catalog::entities(&self.pool, self.spec_version, snapshot_id).await
    }

    async fn next_column_id(&self, table_id: i64) -> DucklakeResult<i64> {
        catalog::next_column_id(&self.pool, table_id).await
    }

    async fn column_history(&self, table_id: i64) -> DucklakeResult<Vec<DucklakeColumn>> {
        catalog::column_history(&self.pool, table_id).await
    }

    async fn column_mappings(
        &self,
        mapping_ids: Range<i64>,
    ) -> DucklakeResult<Vec<(DucklakeColumnMapping, Vec<DucklakeNameMapping>)>> {
        catalog::column_mappings(&self.pool, mapping_ids).await
    }

    async fn update_metadata(
        &self,
        scope: MetadataScope,
        key: &str,
        value: Option<&str>,
    ) -> DucklakeResult<()> {
        catalog::update_metadata(&self.pool, self.spec_version, scope, key, value).await
    }

    /* ------------------------------------------ DATA ----------------------------------------- */

    async fn table_stats(&self, snapshot_id: i64) -> DucklakeResult<TableStatsEntities> {
        statistics::table_stats(&self.pool, snapshot_id).await
    }

    async fn table_statistics(
        &self,
        table_ids: &[i64],
        snapshot_id: i64,
    ) -> DucklakeResult<HashMap<i64, TableStatistics>> {
        statistics::table_statistics(&self.pool, self.spec_version, table_ids, snapshot_id).await
    }

    async fn table_files(&self, table_id: i64, snapshot_id: i64) -> DucklakeResult<TableFiles> {
        scan::table_files(&self.pool, table_id, snapshot_id).await
    }

    async fn partition_values(
        &self,
        table_id: i64,
    ) -> DucklakeResult<Vec<DucklakeFilePartitionValue>> {
        scan::partition_values(&self.pool, table_id).await
    }

    async fn inlined_data(
        &self,
        table: &DucklakeInlinedDataTables,
        schema: &crate::Schema,
        snapshot_id: i64,
    ) -> DucklakeResult<RecordBatch> {
        scan::inlined_data(&self.pool, self.spec_version, table, schema, snapshot_id).await
    }

    /* ----------------------------------------- COMMIT ---------------------------------------- */

    async fn commit(&self, commit: CatalogCommit) -> DucklakeResult<CommitOutcome> {
        commit::commit(&self.pool, self.spec_version, commit).await
    }

    /* -------------------------------------- MAINTENANCE -------------------------------------- */

    async fn expirable_snapshots(
        &self,
        filter: SnapshotFilter,
    ) -> DucklakeResult<Vec<DucklakeSnapshot>> {
        maintenance::expirable_snapshots(&self.pool, filter).await
    }

    async fn expire_snapshots(
        &self,
        filter: SnapshotFilter,
        paths: ExpirationPaths,
    ) -> DucklakeResult<Vec<DucklakeSnapshot>> {
        maintenance::expire_snapshots(&self.pool, self.spec_version, filter, paths).await
    }

    async fn files_scheduled_for_deletion(
        &self,
        scheduled_before: Option<DateTime<Utc>>,
    ) -> DucklakeResult<Vec<DucklakeFilesScheduledForDeletion>> {
        maintenance::files_scheduled_for_deletion(&self.pool, scheduled_before).await
    }

    async fn remove_files_scheduled_for_deletion(&self, file_ids: &[i64]) -> DucklakeResult<()> {
        maintenance::remove_files_scheduled_for_deletion(&self.pool, file_ids).await
    }

    async fn referenced_files(&self) -> DucklakeResult<Vec<FileReference>> {
        maintenance::referenced_files(&self.pool).await
    }

    /* --------------------------------------- MIGRATIONS -------------------------------------- */

    #[cfg(feature = "python")]
    async fn ensure_migrations_table(&self) -> DucklakeResult<()> {
        migrations::ensure_table(&self.pool, self.spec_version).await
    }

    #[cfg(feature = "python")]
    async fn applied_migrations(&self) -> DucklakeResult<Vec<AppliedMigration>> {
        migrations::applied(&self.pool).await
    }

    async fn record_migration(&self, migration: &MigrationRecord) -> DucklakeResult<()> {
        migrations::record(&self.pool, self.spec_version, migration).await
    }
}
