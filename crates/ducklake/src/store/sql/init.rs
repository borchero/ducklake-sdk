use sea_query::Table;

use super::db;
use super::db::sea_query_ext::{CreatableEntity, CreateTable};
use crate::spec::*;
use crate::store::InitConfig;
use crate::{DucklakeResult, io};

macro_rules! create_tables {
    ($tx:ident, $version:ident, [$($entity:ident),+ $(,)?]) => {
        $(
            if <$entity as CreatableEntity>::SINCE <= $version {
                let query = Table::create_entity::<$entity>($tx.dialect(), $version);
                $tx.execute(&query).await?;
            }
        )+
    };
}

/// Initialize a new catalog database with the schema of the provided version of the DuckLake
/// specification.
pub(super) async fn init_catalog(
    pool: &db::Pool,
    spec_version: SpecVersion,
    config: InitConfig,
) -> DucklakeResult<()> {
    let mut tx = pool.begin().await?;

    // Create all tables
    create_tables!(
        tx,
        spec_version,
        [
            DucklakeColumn,
            DucklakeColumnMapping,
            DucklakeColumnTag,
            DucklakeDataFile,
            DucklakeDeleteFile,
            DucklakeFileColumnStats,
            DucklakeFilePartitionValue,
            DucklakeFilesScheduledForDeletion,
            DucklakeInlinedDataTables,
            DucklakeMetadata,
            DucklakeNameMapping,
            DucklakePartitionColumn,
            DucklakePartitionInfo,
            DucklakeSchema,
            DucklakeSchemaVersions,
            DucklakeSnapshot,
            DucklakeSnapshotChanges,
            DucklakeTable,
            DucklakeTableColumnStats,
            DucklakeTableStats,
            DucklakeTag,
            DucklakeView,
            DucklakeMacro,
            DucklakeMacroImpl,
            DucklakeMacroParameters,
            DucklakeSortInfo,
            DucklakeSortExpression,
            DucklakeFileVariantStats,
            DucklakeViewColumnTag,
        ]
    );

    // Populate the table
    populate(&mut tx, spec_version, &config.data_path, config.encrypted).await?;

    // Commit all changes
    tx.commit().await?;
    Ok(())
}

async fn populate(
    tx: &mut db::Transaction<'_>,
    spec_version: SpecVersion,
    data_path: &str,
    encrypted: bool,
) -> DucklakeResult<()> {
    // Basic metadata
    tx.insert_entities(
        [
            DucklakeMetadata {
                key: metadata::VERSION.to_string(),
                value: spec_version.to_string(),
                scope: None,
                scope_id: None,
            },
            DucklakeMetadata {
                key: metadata::CREATED_BY.to_string(),
                value: format!("{} {}", env!("CARGO_PKG_NAME"), env!("CARGO_PKG_VERSION")),
                scope: None,
                scope_id: None,
            },
            DucklakeMetadata {
                key: metadata::DATA_PATH.to_string(),
                value: data_path
                    .parse::<io::DucklakePath>()?
                    .ensure_directory()
                    .to_string(),
                scope: None,
                scope_id: None,
            },
            DucklakeMetadata {
                key: metadata::ENCRYPTED.to_string(),
                value: encrypted.to_string(),
                scope: None,
                scope_id: None,
            },
        ],
        spec_version,
    )
    .await?;

    // Initial schema
    tx.insert_entity(
        DucklakeSchema {
            schema_id: 0,
            schema_uuid: Some(UuidText::now_v7()),
            schema_name: "main".to_string(),
            begin_snapshot: 0,
            end_snapshot: None,
            path: "main/".to_string(),
            path_is_relative: true,
            parent_schema_id: None,
        },
        spec_version,
    )
    .await?;

    // Initial snapshot
    tx.insert_entity(
        DucklakeSnapshot {
            snapshot_id: 0,
            snapshot_time: UtcDateTime::now(),
            schema_version: 0,
            next_catalog_id: 1,
            next_file_id: 0,
        },
        spec_version,
    )
    .await?;

    // Snapshot changes
    tx.insert_entity(
        DucklakeSnapshotChanges {
            snapshot_id: 0,
            changes_made: "created_schema:\"main\"".to_string(),
            author: None,
            commit_message: None,
            commit_extra_info: None,
        },
        spec_version,
    )
    .await?;

    Ok(())
}
