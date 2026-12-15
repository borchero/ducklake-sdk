use std::collections::HashMap;
use std::collections::hash_map::Entry;

use chrono::{DateTime, Utc};
use itertools::Itertools;
use sea_query::{
    Alias,
    Asterisk,
    Condition,
    Expr,
    ExprTrait,
    IntoColumnRef,
    IntoIden,
    JoinType,
    Query,
    Table,
    UnionType,
    all,
};

use super::db;
use super::lookup_table::LookupTableHandle;
use crate::spec::*;
use crate::store::{ExpirationPaths, FileReference, SnapshotFilter};
use crate::{DucklakeResult, io};

const VERSION_ID_LOOKUP_TABLE: &str = "__ducklake_expired_version_ids";
const SNAPSHOT_ID_LOOKUP_TABLE: &str = "__ducklake_expired_snapshot_ids";
const TABLE_ID_LOOKUP_TABLE: &str = "__ducklake_expired_table_ids";
const DATA_FILE_ID_LOOKUP_TABLE: &str = "__ducklake_expired_data_file_ids";
const CLEANED_UP_FILE_ID_LOOKUP_TABLE: &str = "__ducklake_cleaned_up_data_file_ids";

/* --------------------------------------------------------------------------------------------- */
/*                                       SNAPSHOT EXPIRATION                                     */
/* --------------------------------------------------------------------------------------------- */

/// Find the snapshots matching the provided filter which can be expired.
pub(super) async fn expirable_snapshots(
    pool: &db::Pool,
    filter: SnapshotFilter,
) -> DucklakeResult<Vec<DucklakeSnapshot>> {
    // NOTE: Finding the snapshots may create a lookup table, hence the transaction.
    let mut tx = pool.begin().await?;
    let snapshots = find_expired_snapshots(&mut tx, filter).await?;
    tx.rollback().await?;
    Ok(snapshots)
}

/// Expire the snapshots matching the provided filter and return them.
pub(super) async fn expire_snapshots(
    pool: &db::Pool,
    spec_version: SpecVersion,
    filter: SnapshotFilter,
    paths: ExpirationPaths,
) -> DucklakeResult<Vec<DucklakeSnapshot>> {
    let mut tx = pool.begin().await?;
    let snapshots = find_expired_snapshots(&mut tx, filter).await?;

    let snapshot_ids: Vec<_> = snapshots.iter().map(|s| s.snapshot_id).collect();
    let snapshot_id_lookup_table =
        LookupTableHandle::new(&mut tx, SNAPSHOT_ID_LOOKUP_TABLE, &snapshot_ids).await?;

    expire(&mut tx, paths, &snapshot_id_lookup_table, spec_version).await?;

    snapshot_id_lookup_table.drop(&mut tx).await?;
    tx.commit().await?;
    Ok(snapshots)
}

/* --------------------------------------------------------------------------------------------- */
/*                                        "ORCHESTRATION"                                        */
/* --------------------------------------------------------------------------------------------- */

async fn expire(
    tx: &mut db::Transaction<'_>,
    paths: ExpirationPaths,
    snapshot_ids: &LookupTableHandle,
    spec_version: SpecVersion,
) -> DucklakeResult<()> {
    // First, we delete all of the snapshots from `ducklake_snapshot`. Subsequent queries can then
    // conceptually anti-join against that table.
    delete_snapshots(tx, snapshot_ids).await?;

    // Afterwards, we check which tables can be deleted based on the expired snapshots. We
    // restrict ourselves to deleting tables that cannot be reached in *any* version anymore, i.e.
    // if the remaining snapshots reference at least one version of the table, we keep all of them
    // around for simplicity.
    let table_ids = find_expired_tables(tx).await?;

    // At this point, we can clean up all other tables:
    // - First, we clean up data files that are only reachable from expired snapshots. The files
    //   are moved to the `ducklake_files_scheduled_for_deletion` table to be garbage-collected at
    //   a later point. However, all metadata (including file column stats) are removed already.
    //   Note that this is different to the "cheap" metadata tables which are only cleaned up when
    //   an entire table is unreachable from the remaining snapshots.
    //
    // NOTE: We need to mark data files for deletion prior to actually deleting tables because
    //  we potentially need to query the tables for table IDs without a known path.
    mark_data_files_for_deletion(tx, paths, spec_version).await?;

    // - Tables with a `table_id` column: rows should be deleted for expired tables
    delete_tables(tx, &table_ids).await?;

    // - Remaining catalog objects with `begin_snapshot`/`end_snapshot` or those that reference
    //   tables with expired catalog objects. Generally, it is easier to delete from these tables
    //   as we don't need to keep versions around (as for tables) or simply anti-join against
    //   other tables.
    delete_expired_catalog_objects(tx, spec_version).await?;

    table_ids.drop(tx).await?;
    Ok(())
}

/* --------------------------------------------------------------------------------------------- */
/*                                           DELETIONS                                           */
/* --------------------------------------------------------------------------------------------- */

/* ----------------------------------------- SNAPSHOTS ----------------------------------------- */

async fn find_expired_snapshots(
    tx: &mut db::Transaction<'_>,
    filter: SnapshotFilter,
) -> DucklakeResult<Vec<DucklakeSnapshot>> {
    // Build the condition selecting matching snapshots
    let (condition, version_lookup) = snapshot_filter_condition(&filter, tx).await?;

    // Build query - make sure to retain the most recent snapshot
    let latest_snapshot = Query::select()
        .expr(ducklake_snapshot::Column::SnapshotId.col().max())
        .from(ducklake_snapshot::Table)
        .to_owned();
    let condition = condition.and(
        ducklake_snapshot::Column::SnapshotId
            .col()
            .ne(latest_snapshot),
    );
    let query = Query::select()
        .column(Asterisk)
        .from(ducklake_snapshot::Table)
        .cond_where(condition)
        .take();

    // Execute, then clean up the temporary lookup table if one was created
    let snapshots = tx.fetch_all(&query).await?;
    if let Some(version_lookup) = version_lookup {
        version_lookup.drop(tx).await?;
    }
    Ok(snapshots)
}

async fn delete_snapshots(
    tx: &mut db::Transaction<'_>,
    snapshot_ids: &LookupTableHandle,
) -> DucklakeResult<()> {
    // Build query
    let query = Query::delete()
        .from_table(ducklake_snapshot::Table)
        .cond_where(snapshot_ids.condition_is_in(ducklake_snapshot::Column::SnapshotId.col()))
        .take();

    // Execute
    tx.execute(&query).await
}

/* ------------------------------------------- TABLES ------------------------------------------ */

async fn find_expired_tables(tx: &mut db::Transaction<'_>) -> DucklakeResult<LookupTableHandle> {
    // Build the query
    let alias = Alias::new("ducklake_table_2");
    let base_condition = condition_inactive_snapshot(
        ducklake_table::Table,
        ducklake_table::Column::BeginSnapshot,
        ducklake_table::Column::EndSnapshot,
    );
    let self_reference_condition = Expr::not_exists(
        Query::select()
            .expr(Expr::val(1))
            .from_as(ducklake_table::Table, alias.clone())
            .cond_where(all![
                Expr::col((alias.clone(), ducklake_table::Column::TableId)).eq(Expr::col((
                    ducklake_table::Table,
                    ducklake_table::Column::TableId
                ))),
                condition_inactive_snapshot(
                    alias,
                    ducklake_table::Column::BeginSnapshot,
                    ducklake_table::Column::EndSnapshot
                )
                .not()
            ])
            .take(),
    );
    let full_condition = all![base_condition, self_reference_condition];
    let query = Query::select()
        .distinct()
        .column(ducklake_table::Column::TableId)
        .from(ducklake_table::Table)
        .cond_where(full_condition)
        .take();

    // Execute
    let table_ids: Vec<i64> = tx
        .fetch_all(&query)
        .await?
        .into_iter()
        .map(|(id,)| id)
        .collect();

    // Insert them into the lookup table
    let lookup_table_handle =
        LookupTableHandle::new(tx, TABLE_ID_LOOKUP_TABLE, &table_ids).await?;
    Ok(lookup_table_handle)
}

async fn delete_tables(
    tx: &mut db::Transaction<'_>,
    table_ids: &LookupTableHandle,
) -> DucklakeResult<()> {
    macro_rules! delete_from_table(
        ($table:ident) => {{
            let query = Query::delete()
                .from_table($table::Table)
                .cond_where(table_ids.condition_is_in($table::Column::TableId.col(),))
                .take();
            tx.execute(&query).await?;
        }};
    );

    // Before deleting from all tables, we first fetch all the inlined data tables that we also
    // need to drop... and drop them
    let inlined_data_table_query = Query::select()
        .column(ducklake_inlined_data_tables::Column::TableName)
        .from(ducklake_inlined_data_tables::Table)
        .cond_where(table_ids.condition_is_in(ducklake_inlined_data_tables::Column::TableId.col()))
        .take();
    let inlined_data_tables: Vec<(String,)> = tx.fetch_all(&inlined_data_table_query).await?;
    for (table_name,) in inlined_data_tables {
        let drop_query = Table::drop().table(table_name).take();
        tx.execute(&drop_query).await?;
    }

    // Then, we can delete from all tables referencing a table ID. We do NOT handle data & delete
    // files here; they are treated separately to clean up files properly.
    delete_from_table!(ducklake_column_mapping);
    delete_from_table!(ducklake_column_tag);
    delete_from_table!(ducklake_column);
    delete_from_table!(ducklake_inlined_data_tables);
    delete_from_table!(ducklake_partition_column);
    delete_from_table!(ducklake_partition_info);
    delete_from_table!(ducklake_schema_versions);
    delete_from_table!(ducklake_sort_expression);
    delete_from_table!(ducklake_sort_info);
    delete_from_table!(ducklake_table_column_stats);
    delete_from_table!(ducklake_table_stats);
    delete_from_table!(ducklake_table);

    Ok(())
}

/* ----------------------------------------- DATA FILES ---------------------------------------- */

async fn mark_data_files_for_deletion(
    tx: &mut db::Transaction<'_>,
    paths: ExpirationPaths,
    spec_version: SpecVersion,
) -> DucklakeResult<()> {
    // If a table exists in the latest snapshot, we know its path already
    let ExpirationPaths {
        data_path,
        table_data_paths: mut path_by_table_id,
    } = paths;
    let data_path = &data_path;

    // 1) Find all data files and delete files to be marked for deletion
    let data_files_query = Query::select()
        .columns([
            ducklake_data_file::Column::DataFileId,
            ducklake_data_file::Column::TableId,
            ducklake_data_file::Column::Path,
            ducklake_data_file::Column::PathIsRelative,
        ])
        .from(ducklake_data_file::Table)
        .cond_where(condition_inactive_snapshot(
            ducklake_data_file::Table,
            ducklake_data_file::Column::BeginSnapshot,
            ducklake_data_file::Column::EndSnapshot,
        ))
        .take();
    let expired_data_files: Vec<(i64, i64, String, bool)> =
        tx.fetch_all(&data_files_query).await?;
    let expired_data_file_ids: Vec<i64> = expired_data_files.iter().map(|item| item.0).collect();

    let delete_files_query = Query::select()
        .columns([
            ducklake_delete_file::Column::DeleteFileId,
            ducklake_delete_file::Column::TableId,
            ducklake_delete_file::Column::Path,
            ducklake_delete_file::Column::PathIsRelative,
        ])
        .from(ducklake_delete_file::Table)
        .cond_where(condition_inactive_snapshot(
            ducklake_delete_file::Table,
            ducklake_delete_file::Column::BeginSnapshot,
            ducklake_delete_file::Column::EndSnapshot,
        ))
        .take();
    let expired_delete_files: Vec<(i64, i64, String, bool)> =
        tx.fetch_all(&delete_files_query).await?;
    let expired_delete_file_ids: Vec<i64> =
        expired_delete_files.iter().map(|item| item.0).collect();

    // 2) Find the path for all relevant table IDs
    let unique_table_ids = expired_data_files
        .iter()
        .map(|item| item.1)
        .chain(expired_delete_files.iter().map(|item| item.1))
        .unique()
        .collect::<Vec<_>>();
    for table_id in unique_table_ids {
        if let Entry::Vacant(e) = path_by_table_id.entry(table_id) {
            // The paths of all other tables need to be queried from the catalog
            e.insert(query_table_data_path(tx, table_id, data_path).await?);
        }
    }

    // 3) Build the files scheduled for deletion
    let now = UtcDateTime::now();
    let files_scheduled_for_deletion = expired_data_files
        .into_iter()
        .chain(expired_delete_files)
        .map(|(file_id, table_id, path, path_is_relative)| {
            let full_path = build_deletion_file_path(
                io::DucklakePath::new(&path, path_is_relative),
                table_id,
                &path_by_table_id,
                data_path,
            );
            DucklakeFilesScheduledForDeletion {
                data_file_id: file_id,
                path: full_path.to_string(),
                path_is_relative: full_path.is_relative(),
                schedule_start: now,
            }
        })
        .collect::<Vec<_>>();

    // 4) Insert into the `ducklake_files_scheduled_for_deletion` table
    tx.insert_entities(files_scheduled_for_deletion, spec_version)
        .await?;

    // 5) Create a lookup table
    let all_file_ids = expired_data_file_ids
        .into_iter()
        .chain(expired_delete_file_ids)
        .collect::<Vec<_>>();
    let data_file_ids =
        LookupTableHandle::new(tx, DATA_FILE_ID_LOOKUP_TABLE, &all_file_ids).await?;

    // 6) Delete from the source tables
    let delete_data_file_query = Query::delete()
        .from_table(ducklake_data_file::Table)
        .cond_where(data_file_ids.condition_is_in(ducklake_data_file::Column::DataFileId.col()))
        .take();
    tx.execute(&delete_data_file_query).await?;

    let delete_delete_file_query = Query::delete()
        .from_table(ducklake_delete_file::Table)
        .cond_where(
            data_file_ids.condition_is_in(ducklake_delete_file::Column::DeleteFileId.col()),
        )
        .take();
    tx.execute(&delete_delete_file_query).await?;

    // 7) Drop the lookup table
    data_file_ids.drop(tx).await?;
    Ok(())
}

async fn query_table_data_path(
    tx: &mut db::Transaction<'_>,
    table_id: i64,
    base_data_path: &io::DucklakePath,
) -> DucklakeResult<io::DucklakePath> {
    // Build query
    let query = Query::select()
        .columns([
            (
                ducklake_schema::Table.into_iden(),
                ducklake_schema::Column::Path.into_iden(),
            ),
            (
                ducklake_schema::Table.into_iden(),
                ducklake_schema::Column::PathIsRelative.into_iden(),
            ),
            (
                ducklake_table::Table.into_iden(),
                ducklake_table::Column::Path.into_iden(),
            ),
            (
                ducklake_table::Table.into_iden(),
                ducklake_table::Column::PathIsRelative.into_iden(),
            ),
        ])
        .from(ducklake_table::Table)
        .join(
            JoinType::InnerJoin,
            ducklake_schema::Table,
            Expr::col((ducklake_schema::Table, ducklake_schema::Column::SchemaId)).eq(Expr::col(
                (ducklake_table::Table, ducklake_table::Column::SchemaId),
            )),
        )
        .and_where(ducklake_table::Column::TableId.col().eq(table_id))
        .take();

    // Run query
    let result: (String, bool, String, bool) = tx.fetch_one(&query).await?;

    // Build path
    let schema_path = io::DucklakePath::new(&result.0, result.1);
    let table_path = io::DucklakePath::new(&result.2, result.3);
    Ok(base_data_path.join(&schema_path).join(&table_path))
}

fn build_deletion_file_path(
    path: io::DucklakePath,
    table_id: i64,
    path_by_table_id: &HashMap<i64, io::DucklakePath>,
    base_data_path: &io::DucklakePath,
) -> io::DucklakePath {
    if path.is_absolute() {
        return path;
    }

    // If the path is relative, it is relative to the table's data path. We need to make sure
    // it's relative to the catalog's data path.
    let table_data_path = path_by_table_id.get(&table_id).unwrap();
    let full_path = table_data_path.join(&path);
    if let Some(suffix) = full_path
        .to_string()
        .strip_prefix(&base_data_path.to_string())
    {
        io::DucklakePath::Relative(suffix.to_string())
    } else {
        full_path
    }
}

/* -------------------------------------- METADATA TABLES -------------------------------------- */

async fn delete_expired_catalog_objects(
    tx: &mut db::Transaction<'_>,
    spec_version: SpecVersion,
) -> DucklakeResult<()> {
    macro_rules! delete_from_catalog_table(
        ($table:ident) => {{
            let query = Query::delete()
                .from_table($table::Table)
                .cond_where(
                    condition_inactive_snapshot(
                        $table::Table,
                        $table::Column::BeginSnapshot,
                        $table::Column::EndSnapshot,
                    )
                )
                .take();
            tx.execute(&query).await?;
        }};
    );

    macro_rules! delete_from_dependent_table(
        ($table:ident, $ref_table:ident, $column:ident) => {{
            let query = Query::delete()
                .from_table($table::Table)
                .cond_where(condition_not_exists_in_reference(
                    ($table::Table, $table::Column::$column),
                    ($ref_table::Table, $ref_table::Column::$column),
                ))
                .take();
            tx.execute(&query).await?;
        }};
    );

    macro_rules! delete_scoped_metadata(
        ($scope:literal, $ref_table:ident, $column:ident) => {{
            let query = Query::delete()
                .from_table(ducklake_metadata::Table)
                .and_where(ducklake_metadata::Column::Scope.col().eq($scope))
                .and_where(condition_not_exists_in_reference(
                    (ducklake_metadata::Table, ducklake_metadata::Column::ScopeId),
                    ($ref_table::Table, $ref_table::Column::$column),
                ))
                .take();
            tx.execute(&query).await?;
        }};
    );

    // First, we delete from catalog tables
    delete_from_catalog_table!(ducklake_schema);
    delete_from_catalog_table!(ducklake_tag);
    if DucklakeViewColumnTag::SINCE <= spec_version {
        delete_from_catalog_table!(ducklake_view_column_tag);
    }
    delete_from_catalog_table!(ducklake_macro);
    delete_from_catalog_table!(ducklake_view);

    // Then, we delete from dependent tables. NOTE: The changes of expired snapshots are retained,
    //  such that a transaction that started before the snapshots still detects conflicts.
    delete_from_dependent_table!(ducklake_name_mapping, ducklake_column_mapping, MappingId);
    delete_from_dependent_table!(ducklake_macro_impl, ducklake_macro, MacroId);
    delete_from_dependent_table!(ducklake_macro_parameters, ducklake_macro, MacroId);
    delete_from_dependent_table!(ducklake_file_column_stats, ducklake_data_file, DataFileId);
    delete_from_dependent_table!(ducklake_file_variant_stats, ducklake_data_file, DataFileId);
    delete_from_dependent_table!(
        ducklake_file_partition_value,
        ducklake_data_file,
        DataFileId
    );

    // Options are not versioned: retain them until every version of their object is gone.
    delete_scoped_metadata!("table", ducklake_table, TableId);
    delete_scoped_metadata!("schema", ducklake_schema, SchemaId);

    Ok(())
}

/* --------------------------------------------------------------------------------------------- */
/*                                             UTILS                                             */
/* --------------------------------------------------------------------------------------------- */

/* ------------------------------------------ FILTERS ------------------------------------------ */

async fn snapshot_filter_condition(
    filter: &SnapshotFilter,
    tx: &mut db::Transaction<'_>,
) -> DucklakeResult<(Condition, Option<LookupTableHandle>)> {
    match filter {
        SnapshotFilter::OlderThan(timestamp) => {
            let condition = ducklake_snapshot::Column::SnapshotTime.col().lt(*timestamp);
            Ok((condition.into(), None))
        }
        SnapshotFilter::Versions(versions) => {
            let lookup = LookupTableHandle::new(tx, VERSION_ID_LOOKUP_TABLE, versions).await?;
            let condition = lookup.condition_is_in(ducklake_snapshot::Column::SnapshotId.col());
            Ok((condition, Some(lookup)))
        }
    }
}

/* ----------------------------------------- CONDITIONS ---------------------------------------- */

fn condition_inactive_snapshot(
    table: impl IntoIden,
    begin_snapshot: impl IntoIden,
    end_snapshot: impl IntoIden,
) -> Condition {
    let table = table.into_iden();
    let begin_snapshot = begin_snapshot.into_iden();
    let end_snapshot = end_snapshot.into_iden();
    all![
        Expr::col((table.clone(), end_snapshot.clone())).is_not_null(),
        Expr::not_exists(
            Query::select()
                .column(ducklake_snapshot::Column::SnapshotId)
                .from(ducklake_snapshot::Table)
                .and_where(
                    ducklake_snapshot::Column::SnapshotId
                        .col()
                        .gte(Expr::col((table.clone(), begin_snapshot)))
                )
                .and_where(
                    ducklake_snapshot::Column::SnapshotId
                        .col()
                        .lt(Expr::col((table, end_snapshot)))
                )
                .take()
        )
    ]
}

fn condition_not_exists_in_reference(
    column: impl IntoColumnRef,
    reference: (impl IntoIden, impl IntoIden),
) -> Expr {
    let reference_table = reference.0.into_iden();
    Expr::not_exists(
        Query::select()
            .expr(Expr::val(1))
            .from(reference_table.clone())
            .and_where(Expr::col((reference_table, reference.1)).eq(Expr::col(column)))
            .take(),
    )
}

/* --------------------------------------------------------------------------------------------- */
/*                                             FILES                                             */
/* --------------------------------------------------------------------------------------------- */

pub(super) async fn files_scheduled_for_deletion(
    pool: &db::Pool,
    scheduled_before: Option<DateTime<Utc>>,
) -> DucklakeResult<Vec<DucklakeFilesScheduledForDeletion>> {
    let mut query = Query::select()
        .column(Asterisk)
        .from(ducklake_files_scheduled_for_deletion::Table)
        .take();
    if let Some(timestamp) = scheduled_before {
        query.and_where(
            ducklake_files_scheduled_for_deletion::Column::ScheduleStart
                .col()
                .lt(timestamp),
        );
    }
    pool.fetch_all(&query).await
}

pub(super) async fn remove_files_scheduled_for_deletion(
    pool: &db::Pool,
    file_ids: &[i64],
) -> DucklakeResult<()> {
    let mut tx = pool.begin().await?;

    let lookup_table =
        LookupTableHandle::new(&mut tx, CLEANED_UP_FILE_ID_LOOKUP_TABLE, file_ids).await?;
    let delete_query = Query::delete()
        .from_table(ducklake_files_scheduled_for_deletion::Table)
        .cond_where(
            lookup_table
                .condition_is_in(ducklake_files_scheduled_for_deletion::Column::DataFileId.col()),
        )
        .take();
    tx.execute(&delete_query).await?;
    lookup_table.drop(&mut tx).await?;

    tx.commit().await
}

pub(super) async fn referenced_files(pool: &db::Pool) -> DucklakeResult<Vec<FileReference>> {
    // Fetch the file paths from all relevant catalog tables.
    let data_file_query = Query::select()
        .columns([
            ducklake_data_file::Column::TableId,
            ducklake_data_file::Column::Path,
            ducklake_data_file::Column::PathIsRelative,
        ])
        .from(ducklake_data_file::Table)
        .union(
            UnionType::All,
            Query::select()
                .columns([
                    ducklake_delete_file::Column::TableId,
                    ducklake_delete_file::Column::Path,
                    ducklake_delete_file::Column::PathIsRelative,
                ])
                .from(ducklake_delete_file::Table)
                .take(),
        )
        .take();
    let table_files: Vec<(i64, String, bool)> = pool.fetch_all(&data_file_query).await?;

    let scheduled_query = Query::select()
        .columns([
            ducklake_files_scheduled_for_deletion::Column::Path,
            ducklake_files_scheduled_for_deletion::Column::PathIsRelative,
        ])
        .from(ducklake_files_scheduled_for_deletion::Table)
        .take();
    let scheduled_files: Vec<(String, bool)> = pool.fetch_all(&scheduled_query).await?;

    Ok(table_files
        .into_iter()
        .map(|(table_id, path, path_is_relative)| FileReference {
            table_id: Some(table_id),
            path: io::DucklakePath::new(&path, path_is_relative),
        })
        .chain(
            scheduled_files
                .into_iter()
                .map(|(path, path_is_relative)| FileReference {
                    table_id: None,
                    path: io::DucklakePath::new(&path, path_is_relative),
                }),
        )
        .collect())
}
