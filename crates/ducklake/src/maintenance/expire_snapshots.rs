use std::collections::HashMap;

use super::DryRun;
use crate::ducklake::SnapshotAccess;
use crate::store::{ExpirationPaths, SnapshotFilter};
use crate::{Ducklake, DucklakeResult, SnapshotMetadata};

/* ----------------------------------------- PUBLIC API ---------------------------------------- */

impl Ducklake {
    /// Expire snapshots based on the global `expire_older_than` configuration.
    ///
    /// If the configuration option is not set, this function will silently do nothing. Otherwise
    /// it will remove all snapshots that are older than the configured duration. It also performs
    /// a cascading delete for all metadata that is only reachable from expired snapshots and marks
    /// data & delete files that are only reachable from expired snapshots for deletion.
    ///
    /// The `dry_run` flag allows to understand which snapshots would be expired upon execution.
    ///
    /// Note that the latest snapshot is always retained.
    pub async fn expire_snapshots(
        &self,
        dry_run: DryRun,
    ) -> DucklakeResult<Vec<SnapshotMetadata>> {
        let Some(interval) = self.conn.metadata().expire_older_than() else {
            // If there's no configuration, we silently do nothing
            return Ok(vec![]);
        };

        let timestamp = chrono::Utc::now() - interval.months - interval.delta;
        self.expire_snapshots_older_than(timestamp, dry_run).await
    }

    /// Expire snapshots by their versions.
    ///
    /// The functionality matches [`expire_snapshots`] for a predefined set of versions.
    ///
    /// Versions that do not exist or match the latest snapshot are silently ignored.
    pub async fn expire_snapshots_versions(
        &self,
        versions: &[i64],
        dry_run: DryRun,
    ) -> DucklakeResult<Vec<SnapshotMetadata>> {
        self.expire_snapshots_filtered(SnapshotFilter::Versions(versions.to_vec()), dry_run)
            .await
    }

    /// Expire snapshots older than a specific timestamp.
    ///
    /// The functionality matches [`expire_snapshots`] for a predefined timestamp.
    pub async fn expire_snapshots_older_than(
        &self,
        timestamp: chrono::DateTime<chrono::Utc>,
        dry_run: DryRun,
    ) -> DucklakeResult<Vec<SnapshotMetadata>> {
        self.expire_snapshots_filtered(SnapshotFilter::OlderThan(timestamp), dry_run)
            .await
    }

    async fn expire_snapshots_filtered(
        &self,
        filter: SnapshotFilter,
        dry_run: DryRun,
    ) -> DucklakeResult<Vec<SnapshotMetadata>> {
        let store = self.conn.store();
        let snapshots = match dry_run {
            DryRun::Yes => store.expirable_snapshots(filter).await?,
            DryRun::No => {
                // The store requires the paths of all tables to schedule their files for deletion
                let latest_snapshot = self.conn.snapshot(SnapshotAccess::Write).await?;
                let catalog = latest_snapshot.catalog().await?;
                let data_path = self.conn.metadata().data_path();
                let mut table_data_paths = HashMap::new();
                for schema in catalog.list_schemas() {
                    for table in schema.list_tables() {
                        if let Some(table_id) = table.id() {
                            table_data_paths.insert(table_id, table.data_path(&data_path));
                        }
                    }
                }
                let paths = ExpirationPaths {
                    data_path,
                    table_data_paths,
                };
                store.expire_snapshots(filter, paths).await?
            }
        };
        Ok(snapshots.into_iter().map(SnapshotMetadata::from).collect())
    }
}
