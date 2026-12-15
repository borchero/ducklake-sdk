mod changes;
mod commit_state;
mod executors;
mod macro_;
mod schema;
mod table;
mod typedefs;
mod view;

use std::borrow::Cow;
use std::sync::Arc;

use changes::{AppliedChangeSet, Change, ChangeSet};
use commit_state::CommitState;
pub use table::TransactionTable;
pub(crate) use typedefs::TransferDataFile;
use typedefs::*;
pub use view::TransactionView;

use super::catalog::Catalog;
use crate::caches::{Metadata, Snapshot, SnapshotCache};
use crate::migrations::MigrationRecord;
use crate::primitives::Borrowed;
use crate::spec::*;
use crate::store::{CatalogChanges, CatalogCommit, CatalogStore, CommitOutcome};
use crate::{DucklakeError, DucklakeResult, QualifiedName};

/// Transaction to make changes to the DuckLake.
pub struct Transaction<'a> {
    /// The snapshot cache
    snapshot_cache: Borrowed<'a, SnapshotCache>,
    /// The store which holds the catalog.
    store: Borrowed<'a, Arc<dyn CatalogStore>>,
    /// The version of the DuckLake specification that the catalog implements.
    spec_version: SpecVersion,
    /// The storage options to use for connecting to cloud storage.
    storage_options: Borrowed<'a, Vec<(String, String)>>,

    /// Metadata snapshotted at the start of the transaction.
    metadata: Arc<Metadata>,
    /// The snapshot at which the transaction was started.
    snapshot: Arc<Snapshot>,
    /// The transaction-local catalog. Unless schema-affecting changes are made, this simply
    /// represents the catalog at the start of the transaction. If schema-affecting changes are
    /// made (e.g. creating a table, ...), the catalog is cloned and updated accordingly.
    catalog: Arc<Catalog>,

    /// The changes performed within this transaction.
    changes: Vec<Change>,
    /// Information about the author of the transaction.
    author_info: AuthorInfo,
    /// The migration to record as applied atomically with the commit.
    migration: Option<MigrationRecord>,
}

/* ------------------------------------------ TYPEDEFS ----------------------------------------- */

/// Information about the author of a transaction. The fields are attached to the snapshot
/// created when the transaction is committed.
#[derive(Clone, Default)]
pub struct AuthorInfo {
    /// The name of the author of the transaction.
    pub author: Option<String>,
    /// A commit message describing the transaction.
    pub message: Option<String>,
    /// Additional information to attach to the snapshot.
    pub extra_info: Option<String>,
}

/// Strategy to apply when an entity's presence or absence conflicts with the requested operation.
pub enum IfExistsStrategy {
    Fail,
    Skip,
}

/* -------------------------------------------- NEW -------------------------------------------- */

impl<'a> Transaction<'a> {
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn new(
        snapshot_cache: &'a SnapshotCache,
        store: &'a Arc<dyn CatalogStore>,
        spec_version: SpecVersion,
        storage_options: &'a Vec<(String, String)>,
        metadata: Arc<Metadata>,
        author_info: AuthorInfo,
        migration: Option<MigrationRecord>,
        snapshot: Arc<Snapshot>,
    ) -> DucklakeResult<Self> {
        let catalog = snapshot.catalog().await?.clone();
        let tx = Transaction {
            snapshot_cache: Borrowed::new(snapshot_cache),
            store: Borrowed::new(store),
            spec_version,
            storage_options: Borrowed::new(storage_options),
            metadata,
            changes: Vec::new(),
            author_info,
            migration,
            snapshot,
            catalog,
        };
        Ok(tx)
    }

    pub(super) fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    pub(super) fn catalog_mut(&mut self) -> &mut Catalog {
        Arc::make_mut(&mut self.catalog)
    }

    /// List all tables in the transaction-local catalog, optionally restricted to a specific
    /// schema.
    pub fn list_tables(
        &self,
        schema: Option<&crate::QualifiedName>,
    ) -> DucklakeResult<Vec<QualifiedName>> {
        if let Some(schema) = schema {
            Ok(self
                .catalog
                .schema(schema)?
                .list_tables()
                .into_iter()
                .map(|table| table.name().clone())
                .collect())
        } else {
            let mut tables = Vec::new();
            for schema in self.catalog.list_schemas() {
                tables.extend(
                    schema
                        .list_tables()
                        .into_iter()
                        .map(|table| table.name().clone()),
                );
            }
            Ok(tables)
        }
    }

    /// List all views in the transaction-local catalog, optionally restricted to a specific
    /// schema.
    pub fn list_views(
        &self,
        schema: Option<&crate::QualifiedName>,
    ) -> DucklakeResult<Vec<QualifiedName>> {
        if let Some(schema) = schema {
            Ok(self
                .catalog
                .schema(schema)?
                .list_views()
                .into_iter()
                .map(|view| view.name().clone())
                .collect())
        } else {
            let mut views = Vec::new();
            for schema in self.catalog.list_schemas() {
                views.extend(
                    schema
                        .list_views()
                        .into_iter()
                        .map(|view| view.name().clone()),
                );
            }
            Ok(views)
        }
    }

    /// List all macros in the transaction-local catalog, optionally restricted to a schema.
    pub fn list_macros(
        &self,
        schema: Option<&crate::QualifiedName>,
    ) -> DucklakeResult<Vec<(QualifiedName, crate::MacroType)>> {
        if let Some(schema) = schema {
            Ok(self
                .catalog
                .schema(schema)?
                .list_macros()
                .into_iter()
                .map(|macro_| (macro_.name().clone(), macro_.macro_type()))
                .collect())
        } else {
            let mut macros = Vec::new();
            for schema in self.catalog.list_schemas() {
                macros.extend(
                    schema
                        .list_macros()
                        .into_iter()
                        .map(|macro_| (macro_.name().clone(), macro_.macro_type())),
                );
            }
            Ok(macros)
        }
    }

    /// List the names of all schemas in the transaction-local catalog.
    pub fn list_schemas(&self) -> Vec<crate::QualifiedName> {
        self.catalog
            .list_schemas()
            .into_iter()
            .map(|schema| schema.name().clone())
            .collect()
    }
}

#[cfg(feature = "python")]
impl<'a> Transaction<'a> {
    pub fn into_owned(self) -> Transaction<'static> {
        Transaction {
            snapshot_cache: self.snapshot_cache.into_owned(),
            store: self.store.into_owned(),
            spec_version: self.spec_version,
            storage_options: self.storage_options.into_owned(),
            metadata: self.metadata,
            changes: self.changes,
            author_info: self.author_info,
            migration: self.migration,
            snapshot: self.snapshot,
            catalog: self.catalog,
        }
    }
}

/* --------------------------------------------------------------------------------------------- */
/*                                             COMMIT                                            */
/* --------------------------------------------------------------------------------------------- */

impl<'a> Transaction<'a> {
    /// Commit the transaction, persisting all changes as a new snapshot in the catalog.
    pub async fn commit(self) -> DucklakeResult<()> {
        // First, we initialize a changeset type which allows us to de-duplicate changes and
        // provides high-level utilities.
        let change_set = ChangeSet::new(self.changes);

        // If the change set is empty, there is no need for a new snapshot. The only thing left to
        // do is to record the migration, if any.
        if change_set.is_empty() {
            if let Some(migration) = &self.migration {
                self.store.record_migration(migration).await?;
            }
            return Ok(());
        }

        // To remedy conflicts caused by high-concurrency writes, we retry committing the
        // transaction. When retrying, we need to obtain the latest snapshot from the database.
        // For the first commit, it is integral that we use the transaction snapshot though as,
        // otherwise, the validation that happened against the catalog would be worthless.
        let max_retry_count = 10;
        let mut latest_snapshot = self.snapshot.clone();
        for _ in 0..(max_retry_count + 1) {
            let table_stats = if change_set.requires_table_stats() {
                Some(latest_snapshot.table_stats().await?.clone())
            } else {
                None
            };
            let mut state = CommitState::new(
                self.snapshot_cache.name_mappings(),
                latest_snapshot.info(),
                Cow::Borrowed(&self.catalog),
                &self.metadata,
                change_set.changes_schema(),
                table_stats,
                self.spec_version,
            );

            // Apply the changes from the transaction
            let outcome = Self::apply_changes(
                self.store.as_ref(),
                &mut state,
                &change_set,
                &self.author_info,
                self.migration.as_ref(),
            )
            .await?;

            match outcome {
                // If the commit succeeded, the transaction could be executed successfully. Last
                // thing we want to do is update our local cache with the snapshot that we created.
                // Otherwise, we will return erroneous information in metadata queries (e.g.
                // table name, table schema, ...).
                CommitOutcome::Committed(snapshot) => {
                    self.snapshot_cache.insert_snapshot(snapshot.into());
                    return Ok(());
                }
                // If the commit conflicted, another snapshot has been committed in the meantime.
                // We need to perform conflict resolution and, if there's no conflict, try
                // committing again.
                CommitOutcome::Conflict => {
                    // We already assign the latest snapshot for the next iteration as, otherwise,
                    // we'd possibly query a newer snapshot in the new iteration and miss changes.
                    latest_snapshot = self.snapshot_cache.get_latest().await?;

                    // Fetch all changes between the transaction snapshot and the new latest
                    // snapshot.
                    let changes_made = Self::get_snapshot_changes(
                        self.store.as_ref(),
                        self.snapshot.info().id,
                        latest_snapshot.info().id,
                    )
                    .await?;

                    // In case the changes could be applied and we only failed because of a
                    // conflicting commit, we can check whether we need to retry.
                    let tx_changes = change_set.applied_change_set(&mut state);
                    for snapshot_change in changes_made {
                        tx_changes.check_conflict(&snapshot_change, &self.catalog)?;
                    }

                    // If the check does not yield an error, we can retry
                    continue;
                }
            }
        }

        // If we get this far, we have exceeded the number of retries and return an error
        Err(DucklakeError::RetriesExceeded)
    }

    async fn apply_changes(
        store: &dyn CatalogStore,
        state: &mut CommitState<'_>,
        change_set: &ChangeSet,
        author_info: &AuthorInfo,
        migration: Option<&MigrationRecord>,
    ) -> DucklakeResult<CommitOutcome> {
        let mut changes = CatalogChanges::default();

        // First, we apply all the changes from the changeset
        change_set.apply(&mut changes, state, store).await?;
        changes.statistics = state.take_statistics_changes().await?;
        let applied_changes = change_set.applied_change_set(state);

        // Only at this point, we persist the changes along with the new snapshot in the store
        let commit = CatalogCommit {
            snapshot_id: state.snapshot_id(),
            schema_version: state.schema_version(),
            next_catalog_id: state.next_catalog_id(),
            next_file_id: state.next_file_id(),
            changes_made: applied_changes.to_string(),
            author_info: author_info.clone(),
            migration: migration.cloned(),
            changes,
        };
        store.commit(commit).await
    }

    async fn get_snapshot_changes(
        store: &dyn CatalogStore,
        from_snapshot: i64,
        to_snapshot: i64,
    ) -> DucklakeResult<Vec<AppliedChangeSet>> {
        let changes = store.snapshot_changes(from_snapshot, to_snapshot).await?;
        changes
            .into_iter()
            .map(|c| c.changes_made.parse::<AppliedChangeSet>())
            .collect()
    }
}

// NOTE: Unlike an actual database transaction, `Drop` does not need to be implemented because the
//  transaction object does not actually start any database transaction until `commit` is called.
//  Hence, rollbacks are automatically handled within the `commit` method.

/* --------------------------------------------------------------------------------------------- */
/*                                             UTILS                                             */
/* --------------------------------------------------------------------------------------------- */

struct TransactionGuard<'a, 'tx> {
    catalog_snapshot: Arc<Catalog>,
    changes_snapshot: Vec<Change>,
    is_committed: bool,
    tx: &'tx mut Transaction<'a>,
}

impl TransactionGuard<'_, '_> {
    fn commit(mut self) {
        self.is_committed = true;
    }
}

impl Drop for TransactionGuard<'_, '_> {
    fn drop(&mut self) {
        // When the guard is dropped, it reverted, we revert the transaction changes, unless the
        // guard was committed.
        if !self.is_committed {
            self.tx.catalog = self.catalog_snapshot.clone();
            self.tx.changes = self.changes_snapshot.clone();
        }
    }
}

impl<'a> Transaction<'a> {
    fn guard(&mut self) -> TransactionGuard<'a, '_> {
        TransactionGuard {
            catalog_snapshot: self.catalog.clone(),
            changes_snapshot: self.changes.clone(),
            is_committed: false,
            tx: self,
        }
    }
}
