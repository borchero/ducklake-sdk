mod catalog;
mod metadata;
mod name_mapping;
mod snapshot;
mod table_stats;

pub use metadata::{GlobalMetadata, TableMetadata};
pub(crate) use metadata::{Metadata, MetadataCache};
pub(crate) use name_mapping::{NameMappingCache, NameMappingKey};
pub(crate) use snapshot::{Snapshot, SnapshotCache, SnapshotInfo};
pub(crate) use table_stats::TableStats;

/// An in-memory SQLite catalog for tests of caches and their users.
#[cfg(test)]
pub(crate) async fn test_pool() -> crate::db::Pool {
    let pool = crate::db::Pool::new("sqlite://:memory:", &Default::default())
        .await
        .unwrap();
    crate::spec::init_catalog(
        &pool,
        crate::spec::InitConfig {
            data_path: "file:///tmp/ducklake-cache-test/".to_string(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    pool
}
