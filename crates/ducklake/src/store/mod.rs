//! The store which holds the catalog of a DuckLake.
//!
//! All access to the catalog goes through the [`CatalogStore`] trait. Its methods are semantic,
//! i.e. each of them performs one logical catalog operation and exchanges the entities of the
//! DuckLake specification (or Arrow record batches for inlined data). How the entities are stored
//! and queried is up to the implementation: [`sql`] holds the implementation for SQL databases.

mod error;
mod sql;

use std::any::Any;
use std::collections::{HashMap, HashSet};
use std::ops::Range;
use std::sync::Arc;

use arrow_array::RecordBatch;
use chrono::{DateTime, Utc};
pub use error::CatalogStoreError;
// NOTE: The entities of the specification are shared by all stores but the code which
//  `#[ducklake_table]` generates for them targets the SQL store.
pub(crate) use sql::entity;

#[cfg(feature = "python")]
use crate::AppliedMigration;
use crate::migrations::MigrationRecord;
use crate::spec::*;
use crate::{AuthorInfo, DatabaseOptions, DucklakeError, DucklakeResult, TableStatistics, io};

/* --------------------------------------------------------------------------------------------- */
/*                                           CONNECTING                                          */
/* --------------------------------------------------------------------------------------------- */

/// A catalog store along with the state of the catalog at the time of connecting to it.
pub(crate) struct OpenedCatalog {
    /// The store which holds the catalog.
    pub store: Arc<dyn CatalogStore>,
    /// The snapshot that was requested when connecting.
    pub snapshot: DucklakeSnapshot,
    /// All metadata entries of the catalog.
    pub metadata: Vec<DucklakeMetadata>,
}

/// Configuration of a new catalog.
#[derive(Default)]
pub(crate) struct InitConfig {
    pub data_path: String,
    pub encrypted: bool,
}

/// Connect to the store at the provided URL and initialize a new catalog in it.
///
/// Fails with [`DucklakeError::CatalogAlreadyInitialized`] if the store already holds a catalog.
pub(crate) async fn create(
    url: &str,
    options: &DatabaseOptions,
    spec_version: SpecVersion,
    config: InitConfig,
) -> DucklakeResult<OpenedCatalog> {
    sql::SqlCatalogStore::create(url, options, spec_version, config).await
}

/// Connect to the store at the provided URL which holds an existing catalog.
///
/// If `upgrade` is set, the catalog is upgraded to the latest version of the specification.
/// Otherwise, this fails with [`DucklakeError::OutdatedVersion`] if the catalog cannot be used
/// without upgrading it. If `snapshot` is not set, the latest snapshot is resolved.
///
/// Fails with [`DucklakeError::CatalogNotInitialized`] if the store does not hold a catalog.
pub(crate) async fn open(
    url: &str,
    options: &DatabaseOptions,
    upgrade: bool,
    snapshot: Option<SnapshotSelector>,
) -> DucklakeResult<OpenedCatalog> {
    sql::SqlCatalogStore::open(url, options, upgrade, snapshot).await
}

/// Determine the version of the specification that a catalog of the provided version must be
/// upgraded to before it can be used.
fn resolve_target_version(version: SpecVersion, upgrade: bool) -> DucklakeResult<SpecVersion> {
    if upgrade {
        return Ok(SpecVersion::LATEST);
    }
    if !version.is_current() {
        return Err(DucklakeError::OutdatedVersion(
            version.to_string(),
            SpecVersion::MIN_CURRENT.to_string(),
        ));
    }
    Ok(version)
}

/* --------------------------------------------------------------------------------------------- */
/*                                             STORE                                             */
/* --------------------------------------------------------------------------------------------- */

/// A store which holds the catalog of a DuckLake.
///
/// A store is bound to the version of the DuckLake specification that its catalog implemented
/// when connecting to it (see [`create`] and [`open`]). Every method is atomic: it either applies
/// entirely or not at all.
#[async_trait::async_trait]
pub(crate) trait CatalogStore: Any + Send + Sync {
    /* --------------------------------------- LIFECYCLE --------------------------------------- */

    /// The version of the DuckLake specification that the catalog implements.
    fn spec_version(&self) -> SpecVersion;

    /// Whether this store and the provided store hold the same catalog.
    fn is_same_catalog(&self, other: &dyn CatalogStore) -> bool;

    /// Whether the store can hold the rows of tables with the provided schema inline.
    fn supports_data_inlining(&self, schema: &crate::Schema) -> bool;

    /// Check that the store is reachable, failing otherwise.
    async fn ping(&self) -> DucklakeResult<()>;

    /// Gracefully disconnect from the store.
    async fn close(&self);

    /// Permanently delete everything that the store holds, including data that does not belong to
    /// the catalog, and disconnect from the store.
    async fn destroy(&self) -> DucklakeResult<()>;

    /* --------------------------------------- SNAPSHOTS --------------------------------------- */

    /// The latest snapshot of the catalog.
    ///
    /// Fails with [`DucklakeError::CatalogVersionChanged`] if the catalog no longer implements
    /// the version of the specification that this store is bound to.
    async fn latest_snapshot(&self) -> DucklakeResult<DucklakeSnapshot>;

    /// The snapshot that the selector refers to.
    async fn snapshot(&self, selector: SnapshotSelector) -> DucklakeResult<DucklakeSnapshot>;

    /// A snapshot of the provided schema version.
    async fn snapshot_for_schema_version(
        &self,
        schema_version: i64,
    ) -> DucklakeResult<SchemaVersionSnapshot>;

    /// All snapshots of the catalog, starting with the latest one.
    async fn list_snapshots(&self) -> DucklakeResult<Vec<DucklakeSnapshot>>;

    /// The changes of all snapshots after `after` up to and including `until`.
    async fn snapshot_changes(
        &self,
        after: i64,
        until: i64,
    ) -> DucklakeResult<Vec<DucklakeSnapshotChanges>>;

    /* ---------------------------------------- CATALOG ---------------------------------------- */

    /// All catalog entities that exist in the provided snapshot.
    async fn catalog_entities(&self, snapshot_id: i64) -> DucklakeResult<CatalogEntities>;

    /// The ID to assign to the next column that is added to the provided table.
    async fn next_column_id(&self, table_id: i64) -> DucklakeResult<i64>;

    /// All versions of all columns that the provided table ever had, starting with the most
    /// recently added ones.
    async fn column_history(&self, table_id: i64) -> DucklakeResult<Vec<DucklakeColumn>>;

    /// All column mappings with an ID in the provided range, each along with its names.
    async fn column_mappings(
        &self,
        mapping_ids: Range<i64>,
    ) -> DucklakeResult<Vec<(DucklakeColumnMapping, Vec<DucklakeNameMapping>)>>;

    /// Set (or, if no value is provided, unset) the metadata option with the provided key.
    async fn update_metadata(
        &self,
        scope: MetadataScope,
        key: &str,
        value: Option<&str>,
    ) -> DucklakeResult<()>;

    /* ------------------------------------------ DATA ----------------------------------------- */

    /// The statistics of all tables that exist in the provided snapshot.
    async fn table_stats(&self, snapshot_id: i64) -> DucklakeResult<TableStatsEntities>;

    /// Aggregate storage statistics of the provided tables in the provided snapshot.
    async fn table_statistics(
        &self,
        table_ids: &[i64],
        snapshot_id: i64,
    ) -> DucklakeResult<HashMap<i64, TableStatistics>>;

    /// The files of the provided table along with the registered storage for its inlined data in
    /// the provided snapshot.
    async fn table_files(&self, table_id: i64, snapshot_id: i64) -> DucklakeResult<TableFiles>;

    /// The partition values of all data files that the provided table ever had.
    async fn partition_values(
        &self,
        table_id: i64,
    ) -> DucklakeResult<Vec<DucklakeFilePartitionValue>>;

    /// The rows of the provided inlined data table that exist in the provided snapshot, ordered
    /// by their row ID. The provided schema is the schema of the table when the inlined data
    /// table was created.
    async fn inlined_data(
        &self,
        table: &DucklakeInlinedDataTables,
        schema: &crate::Schema,
        snapshot_id: i64,
    ) -> DucklakeResult<RecordBatch>;

    /* ----------------------------------------- COMMIT ---------------------------------------- */

    /// Commit the provided changes as a new snapshot.
    async fn commit(&self, commit: CatalogCommit) -> DucklakeResult<CommitOutcome>;

    /* -------------------------------------- MAINTENANCE -------------------------------------- */

    /// The snapshots matching the provided filter which [`CatalogStore::expire_snapshots`] would
    /// expire, i.e. all of them with the exception of the latest snapshot.
    async fn expirable_snapshots(
        &self,
        filter: SnapshotFilter,
    ) -> DucklakeResult<Vec<DucklakeSnapshot>>;

    /// Expire the snapshots matching the provided filter with the exception of the latest
    /// snapshot. This removes all entities that only expired snapshots can reach and schedules
    /// their files for deletion.
    ///
    /// Returns the expired snapshots.
    async fn expire_snapshots(
        &self,
        filter: SnapshotFilter,
        paths: ExpirationPaths,
    ) -> DucklakeResult<Vec<DucklakeSnapshot>>;

    /// The files scheduled for deletion, optionally restricted to the files that were scheduled
    /// before the provided timestamp.
    async fn files_scheduled_for_deletion(
        &self,
        scheduled_before: Option<DateTime<Utc>>,
    ) -> DucklakeResult<Vec<DucklakeFilesScheduledForDeletion>>;

    /// Unschedule the deletion of the files with the provided IDs.
    async fn remove_files_scheduled_for_deletion(&self, file_ids: &[i64]) -> DucklakeResult<()>;

    /// All files that the catalog references, i.e. data files, delete files and files scheduled
    /// for deletion of all snapshots.
    async fn referenced_files(&self) -> DucklakeResult<Vec<FileReference>>;

    /* --------------------------------------- MIGRATIONS -------------------------------------- */

    /// Create the storage for applied migrations unless it already exists.
    #[cfg(feature = "python")]
    async fn ensure_migrations_table(&self) -> DucklakeResult<()>;

    /// All applied migrations ordered by batch and name. No migration has been applied if the
    /// storage for applied migrations does not exist.
    #[cfg(feature = "python")]
    async fn applied_migrations(&self) -> DucklakeResult<Vec<AppliedMigration>>;

    /// Record the provided migration as applied without committing a snapshot.
    ///
    /// Fails with [`DucklakeError::MigrationConflict`] if the migration was already recorded.
    async fn record_migration(&self, migration: &MigrationRecord) -> DucklakeResult<()>;
}

/* --------------------------------------------------------------------------------------------- */
/*                                            TYPEDEFS                                           */
/* --------------------------------------------------------------------------------------------- */

/* ----------------------------------------- SNAPSHOTS ----------------------------------------- */

/// Reference to a single snapshot.
#[derive(Clone, Copy)]
pub(crate) enum SnapshotSelector {
    /// The snapshot with the provided ID.
    Id(i64),
    /// The most recent snapshot at the provided time.
    Timestamp(DateTime<Utc>),
}

/// A snapshot of a schema version.
pub(crate) enum SchemaVersionSnapshot {
    /// The latest snapshot of the schema version.
    Live(DucklakeSnapshot),
    /// All snapshots of the schema version have expired. Its first snapshot had the provided ID.
    Expired { begin_snapshot: i64 },
}

/// Selection of snapshots.
pub(crate) enum SnapshotFilter {
    /// All snapshots that were committed before the provided time.
    OlderThan(DateTime<Utc>),
    /// The snapshots with the provided IDs.
    Versions(Vec<i64>),
}

/* ------------------------------------------ CATALOG ------------------------------------------ */

/// All catalog entities that exist in a single snapshot.
pub(crate) struct CatalogEntities {
    pub schemas: Vec<DucklakeSchema>,
    pub tables: Vec<DucklakeTable>,
    pub views: Vec<DucklakeView>,
    pub macros: Vec<DucklakeMacro>,
    /// The implementations of `macros`.
    pub macro_impls: Vec<DucklakeMacroImpl>,
    /// The parameters of `macro_impls`.
    pub macro_parameters: Vec<DucklakeMacroParameters>,
    pub columns: Vec<DucklakeColumn>,
    /// The tags of tables, views and schemas. Removed tags are excluded.
    pub tags: Vec<DucklakeTag>,
    /// The tags of `columns`. Removed tags are excluded.
    pub column_tags: Vec<DucklakeColumnTag>,
    /// The tags of the columns of `views`. Removed tags are excluded.
    pub view_column_tags: Vec<DucklakeViewColumnTag>,
    pub partition_infos: Vec<DucklakePartitionInfo>,
    /// The partition columns of all partitions that the tables ever had.
    pub partition_columns: Vec<DucklakePartitionColumn>,
    pub sort_infos: Vec<DucklakeSortInfo>,
    /// The expressions of `sort_infos`.
    pub sort_expressions: Vec<DucklakeSortExpression>,
}

/// The object that a metadata option applies to.
#[derive(Clone, Copy)]
pub(crate) enum MetadataScope {
    Global,
    /// The schema with the provided ID.
    Schema(i64),
    /// The table with the provided ID.
    Table(i64),
}

impl MetadataScope {
    /// The values of [`DucklakeMetadata::scope`] and [`DucklakeMetadata::scope_id`].
    pub(crate) fn to_entity(self) -> (Option<&'static str>, Option<i64>) {
        match self {
            Self::Global => (None, None),
            Self::Schema(id) => (Some("schema"), Some(id)),
            Self::Table(id) => (Some("table"), Some(id)),
        }
    }
}

/* -------------------------------------------- DATA ------------------------------------------- */

/// The statistics of tables along with the statistics of their columns.
pub(crate) struct TableStatsEntities {
    pub tables: Vec<DucklakeTableStats>,
    /// The statistics of the columns of `tables`.
    pub columns: Vec<DucklakeTableColumnStats>,
}

/// The files of a table in a single snapshot along with the storage for its inlined data.
pub(crate) struct TableFiles {
    pub data_files: Vec<DucklakeDataFile>,
    /// The column statistics of `data_files`.
    pub column_stats: Vec<DucklakeFileColumnStats>,
    pub delete_files: Vec<DucklakeDeleteFile>,
    /// All inlined data tables that were ever registered for the table.
    pub inlined_data_tables: Vec<DucklakeInlinedDataTables>,
    pub inlined_deletes: Vec<DucklakeInlinedDelete>,
}

/* ------------------------------------------- COMMIT ------------------------------------------ */

/// A new snapshot along with the changes that it applies to the catalog.
pub(crate) struct CatalogCommit {
    /// The ID of the new snapshot.
    pub snapshot_id: i64,
    /// The schema version of the new snapshot.
    pub schema_version: i64,
    /// The next catalog ID after the commit.
    pub next_catalog_id: i64,
    /// The next file ID after the commit.
    pub next_file_id: i64,
    /// The serialized description of the changes for conflict detection.
    pub changes_made: String,
    /// The author of the snapshot.
    pub author_info: AuthorInfo,
    /// The migration to record as applied if and only if the commit succeeds.
    pub migration: Option<MigrationRecord>,
    /// The changes of the snapshot.
    pub changes: CatalogChanges,
}

/// The result of a commit which did not fail.
pub(crate) enum CommitOutcome {
    /// The provided snapshot was committed.
    Committed(DucklakeSnapshot),
    /// Nothing was committed as the commit conflicts with a concurrent commit, e.g. because
    /// another snapshot with the same ID was committed in the meantime.
    Conflict,
}

/// The changes that a single commit applies to the catalog.
#[derive(Default)]
pub(crate) struct CatalogChanges {
    pub new_schemas: Vec<DucklakeSchema>,
    pub new_tables: Vec<DucklakeTable>,
    pub new_views: Vec<DucklakeView>,
    pub new_macros: Vec<DucklakeMacro>,
    pub new_macro_impls: Vec<DucklakeMacroImpl>,
    pub new_macro_parameters: Vec<DucklakeMacroParameters>,
    pub new_columns: Vec<DucklakeColumn>,
    pub new_partition_info: Vec<DucklakePartitionInfo>,
    pub new_partition_columns: Vec<DucklakePartitionColumn>,
    pub new_sort_info: Vec<DucklakeSortInfo>,
    pub new_sort_expressions: Vec<DucklakeSortExpression>,
    pub new_tags: Vec<DucklakeTag>,
    pub new_column_tags: Vec<DucklakeColumnTag>,
    pub new_view_column_tags: Vec<DucklakeViewColumnTag>,
    pub dropped_schemas: HashSet<i64>,
    pub dropped_tables: HashSet<i64>,
    pub dropped_views: HashSet<i64>,
    pub dropped_macros: HashSet<i64>,
    pub detached_tables: HashSet<i64>,
    pub renamed_tables: HashMap<i64, String>,
    pub retired_partition_tables: HashSet<i64>,
    pub retired_sort_tables: HashSet<i64>,
    pub retired_columns: HashSet<(i64, i64)>,
    pub table_tags: HashMap<i64, Vec<TagChange>>,
    pub column_tags: HashMap<(i64, i64), Vec<TagChange>>,
    pub view_column_tags: HashMap<(i64, String), Vec<TagChange>>,
    pub files: FileChanges,
    /// Tables whose schema changes in this commit, tracked in `ducklake_schema_versions`.
    pub schema_changed_tables: HashSet<i64>,
    /// Tables which require storage for inlined data along with their schemas. Storage that is
    /// current for the schema of a table is reused.
    pub inline_tables: HashMap<i64, crate::Schema>,
    /// Rows to add to the storage for inlined data of `inline_tables`.
    pub inline_data: HashMap<i64, Vec<InlineRows>>,
    pub statistics: StatisticsChanges,
}

/// Explicit tag edits retain their order because the store determines key equality.
pub(crate) struct TagChange {
    pub key: String,
    pub value: Option<String>,
}

impl TagChange {
    /// A change that sets the provided tag.
    pub(crate) fn set(tag: &crate::Tag) -> Self {
        Self {
            key: tag.key.clone(),
            value: Some(tag.value.clone()),
        }
    }

    /// A change that removes the tag with the provided key.
    pub(crate) fn unset(key: &str) -> Self {
        Self {
            key: key.to_owned(),
            value: None,
        }
    }
}

/// Rows of a table to store inline in the catalog.
pub(crate) struct InlineRows {
    /// The rows, holding the columns of the table.
    pub rows: RecordBatch,
    /// The row ID of the first row. Subsequent rows have consecutive IDs.
    pub first_row_id: i64,
}

#[derive(Default)]
pub(crate) struct FileChanges {
    pub column_mappings: Vec<DucklakeColumnMapping>,
    pub name_mappings: Vec<DucklakeNameMapping>,
    pub data_files: Vec<DucklakeDataFile>,
    pub partition_values: Vec<DucklakeFilePartitionValue>,
    pub column_stats: Vec<DucklakeFileColumnStats>,
    pub delete_files: Vec<DucklakeDeleteFile>,
    pub inline_deletes: HashMap<i64, Vec<DucklakeInlinedDelete>>,
}

/// The final statistics of the tables and columns that a commit writes to.
#[derive(Default)]
pub(crate) struct StatisticsChanges {
    /// Statistics of tables which did not have statistics before.
    pub new_tables: Vec<DucklakeTableStats>,
    /// Statistics which replace the existing statistics of their tables.
    pub updated_tables: Vec<DucklakeTableStats>,
    /// Statistics of columns which did not have statistics before.
    pub new_columns: Vec<DucklakeTableColumnStats>,
    /// Statistics which replace the existing statistics of their columns. The extra statistics of
    /// the columns are retained.
    pub updated_columns: Vec<DucklakeTableColumnStats>,
}

/* ---------------------------------------- MAINTENANCE ---------------------------------------- */

/// The paths required to schedule the files of expired snapshots for deletion.
pub(crate) struct ExpirationPaths {
    /// The data path of the catalog.
    pub data_path: io::DucklakePath,
    /// The data paths of the tables in the latest snapshot by their IDs.
    pub table_data_paths: HashMap<i64, io::DucklakePath>,
}

/// A file that the catalog references.
pub(crate) struct FileReference {
    /// The table that the file belongs to. The path of the file is relative to the data path of
    /// the table, if any, and relative to the data path of the catalog otherwise.
    pub table_id: Option<i64>,
    pub path: io::DucklakePath,
}
