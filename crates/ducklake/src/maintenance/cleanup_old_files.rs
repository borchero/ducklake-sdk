use futures::stream;

use super::DryRun;
use crate::{Ducklake, DucklakeResult, io};

/* ----------------------------------------- PUBLIC API ---------------------------------------- */

impl Ducklake {
    /// Delete files that have been scheduled for deletion based on the global `delete_older_than`
    /// configuration.
    ///
    /// Files are only scheduled for deletion once the snapshots referencing them are expired (see
    /// [`Ducklake::expire_snapshots`]). This function deletes all such files whose deletion was
    /// scheduled longer ago than the configured duration. If the configuration option is not set,
    /// it defaults to two days.
    ///
    /// The `dry_run` flag allows to understand which files would be deleted upon execution.
    ///
    /// Returns the paths of the files that were deleted (or that would be deleted in dry-run
    /// mode).
    pub async fn cleanup_old_files(&self, dry_run: DryRun) -> DucklakeResult<Vec<String>> {
        let interval = self.conn.metadata().delete_older_than();
        let timestamp = chrono::Utc::now() - interval.months - interval.delta;
        self.cleanup_old_files_filtered(CleanupFilter::OlderThan(timestamp), dry_run)
            .await
    }

    /// Delete files scheduled for deletion before a specific timestamp.
    ///
    /// The functionality matches [`Ducklake::cleanup_old_files`] for a predefined timestamp.
    pub async fn cleanup_old_files_older_than(
        &self,
        timestamp: chrono::DateTime<chrono::Utc>,
        dry_run: DryRun,
    ) -> DucklakeResult<Vec<String>> {
        self.cleanup_old_files_filtered(CleanupFilter::OlderThan(timestamp), dry_run)
            .await
    }

    /// Delete all files scheduled for deletion regardless of when they were scheduled.
    ///
    /// The functionality matches [`Ducklake::cleanup_old_files`] but ignores the
    /// `delete_older_than` configuration.
    pub async fn cleanup_all_old_files(&self, dry_run: DryRun) -> DucklakeResult<Vec<String>> {
        self.cleanup_old_files_filtered(CleanupFilter::All, dry_run)
            .await
    }

    async fn cleanup_old_files_filtered(
        &self,
        filter: CleanupFilter,
        dry_run: DryRun,
    ) -> DucklakeResult<Vec<String>> {
        let data_path = self.conn.metadata().data_path();
        let storage_options = self.conn.storage_options().to_vec();

        // 1) Find all files scheduled for deletion that match the filter.
        let files = self
            .conn
            .store()
            .files_scheduled_for_deletion(filter.scheduled_before())
            .await?;

        // Resolve the full path of each file relative to the catalog's data path.
        let paths = files
            .iter()
            .map(|file| {
                let stored = io::DucklakePath::new(&file.path, file.path_is_relative);
                data_path.join(&stored)
            })
            .collect::<Vec<_>>();

        // 2) In dry-run mode, we return the paths that would be deleted without touching anything.
        if matches!(dry_run, DryRun::Yes) {
            return Ok(paths.iter().map(|path| path.to_string()).collect());
        }
        self.conn.check_writable()?;

        // 3) Delete the files from the object store, batching deletes per store.
        delete_files(&paths, &storage_options).await?;

        // 4) Now that the files are gone, remove the corresponding entries from the catalog.
        let file_ids = files
            .into_iter()
            .map(|file| file.data_file_id)
            .collect::<Vec<_>>();
        self.conn
            .store()
            .remove_files_scheduled_for_deletion(&file_ids)
            .await?;
        Ok(paths.into_iter().map(|path| path.to_string()).collect())
    }
}

/* --------------------------------------------------------------------------------------------- */
/*                                             UTILS                                             */
/* --------------------------------------------------------------------------------------------- */

async fn delete_files(
    paths: &[io::DucklakePath],
    storage_options: &[(String, String)],
) -> DucklakeResult<()> {
    // We assume that all files share the same backing object store, so we resolve it once and
    // batch the deletes via `delete_stream`. This allows using batch APIs of the object store if
    // available.
    let Some(first) = paths.first() else {
        return Ok(());
    };
    let store = first
        .resolve()?
        .object_store(Some(storage_options.to_vec()));

    let locations = paths
        .iter()
        .map(|path| Ok(path.resolve()?.path()))
        .collect::<DucklakeResult<Vec<_>>>()?;

    io::delete_objects(store.as_ref(), stream::iter(locations.into_iter().map(Ok))).await?;
    Ok(())
}

/* ------------------------------------------ FILTERS ------------------------------------------ */

enum CleanupFilter {
    All,
    OlderThan(chrono::DateTime<chrono::Utc>),
}

impl CleanupFilter {
    /// The time before which the deletion of matching files was scheduled, if restricted.
    fn scheduled_before(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        match self {
            Self::All => None,
            Self::OlderThan(timestamp) => Some(*timestamp),
        }
    }
}
