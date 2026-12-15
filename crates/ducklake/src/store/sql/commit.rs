use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
use itertools::Itertools;
use sea_query::{
    Alias,
    Asterisk,
    ColumnDef,
    Condition,
    Expr,
    ExprTrait,
    IntoIden,
    Query,
    Table,
    Value,
};

use super::db::sea_query_ext::{CreateTable, EntityColumn, InsertableEntity};
use super::{db, migrations};
use crate::DucklakeResult;
use crate::spec::*;
use crate::store::{
    CatalogChanges,
    CatalogCommit,
    CommitOutcome,
    FileChanges,
    InlineRows,
    StatisticsChanges,
    TagChange,
};

/* --------------------------------------------------------------------------------------------- */
/*                                             COMMIT                                            */
/* --------------------------------------------------------------------------------------------- */

/// Persist the provided commit within a single database transaction.
pub(super) async fn commit(
    pool: &db::Pool,
    spec_version: SpecVersion,
    commit: CatalogCommit,
) -> DucklakeResult<CommitOutcome> {
    match try_commit(pool, spec_version, commit).await {
        Ok(snapshot) => Ok(CommitOutcome::Committed(snapshot)),
        // A primary key violation indicates that another snapshot has been committed in the
        // meantime. The same applies if we tried to create a new inline table that already
        // existed ("table already exists error").
        Err(error)
            if db::is_unique_violation(&error)
                || pool.dialect().is_table_already_exists_error(&error) =>
        {
            Ok(CommitOutcome::Conflict)
        }
        Err(error) => Err(error),
    }
}

async fn try_commit(
    pool: &db::Pool,
    spec_version: SpecVersion,
    commit: CatalogCommit,
) -> DucklakeResult<DucklakeSnapshot> {
    let mut tx = pool.begin().await?;
    persist(
        &mut tx,
        commit.changes,
        commit.snapshot_id,
        commit.schema_version,
        spec_version,
    )
    .await?;

    // Write a new snapshot
    let snapshot = DucklakeSnapshot {
        snapshot_id: commit.snapshot_id,
        snapshot_time: UtcDateTime::now(),
        schema_version: commit.schema_version,
        next_catalog_id: commit.next_catalog_id,
        next_file_id: commit.next_file_id,
    };
    tx.insert_entity(snapshot.clone(), spec_version).await?;

    // Write the schema changes
    let snapshot_changes = DucklakeSnapshotChanges {
        snapshot_id: commit.snapshot_id,
        changes_made: commit.changes_made,
        author: commit.author_info.author,
        commit_message: commit.author_info.message,
        commit_extra_info: commit.author_info.extra_info,
    };
    tx.insert_entity(snapshot_changes, spec_version).await?;

    if let Some(migration) = &commit.migration {
        migrations::insert(&mut tx, migration, snapshot.snapshot_time.0, spec_version).await?;
    }
    tx.commit().await?;
    Ok(snapshot)
}

/* --------------------------------------------------------------------------------------------- */
/*                                            CHANGES                                            */
/* --------------------------------------------------------------------------------------------- */

/// Persist the changes in dependency order within a single transaction.
async fn persist(
    tx: &mut db::Transaction<'_>,
    changes: CatalogChanges,
    snapshot_id: i64,
    schema_version: i64,
    spec_version: SpecVersion,
) -> DucklakeResult<()> {
    macro_rules! delete {
        ($table:ident, $column:ident, $ids:expr) => {
            tx.delete_rows($table::Table, [$table::Column::$column], &$ids)
                .await?;
        };
    }
    macro_rules! retire {
        ($table:ident, $column:ident, $ids:expr) => {
            retire_rows(
                tx,
                snapshot_id,
                $table::Table,
                [$table::Column::$column],
                $table::Column::EndSnapshot,
                $ids.map(|id| [(*id).into()]).collect(),
            )
            .await?;
        };
        ($table:ident, [$($column:ident),+], $rows:expr) => {
            retire_rows(
                tx,
                snapshot_id,
                $table::Table,
                [$($table::Column::$column),+],
                $table::Column::EndSnapshot,
                $rows,
            )
            .await?;
        };
    }

    // Detaching transfers ownership of file metadata, so remove those rows physically.
    let detached_tables: Vec<_> = changes
        .detached_tables
        .into_iter()
        .map(|id| [id.into()])
        .collect();
    delete!(ducklake_file_column_stats, TableId, detached_tables);
    delete!(ducklake_file_partition_value, TableId, detached_tables);
    delete!(ducklake_data_file, TableId, detached_tables);
    delete!(ducklake_delete_file, TableId, detached_tables);

    retire!(
        ducklake_table,
        TableId,
        changes
            .dropped_tables
            .iter()
            .chain(changes.renamed_tables.keys())
    );
    retire!(ducklake_schema, SchemaId, changes.dropped_schemas.iter());
    retire!(ducklake_view, ViewId, changes.dropped_views.iter());
    if DucklakeViewColumnTag::SINCE <= spec_version {
        retire!(
            ducklake_view_column_tag,
            ViewId,
            changes.dropped_views.iter()
        );
    }
    retire!(ducklake_macro, MacroId, changes.dropped_macros.iter());
    retire!(ducklake_column, TableId, changes.dropped_tables.iter());
    retire!(ducklake_column_tag, TableId, changes.dropped_tables.iter());
    retire!(ducklake_data_file, TableId, changes.dropped_tables.iter());
    retire!(ducklake_delete_file, TableId, changes.dropped_tables.iter());
    retire!(
        ducklake_partition_info,
        TableId,
        changes
            .dropped_tables
            .iter()
            .chain(&changes.retired_partition_tables)
    );
    retire!(
        ducklake_sort_info,
        TableId,
        changes
            .dropped_tables
            .iter()
            .chain(&changes.retired_sort_tables)
    );
    retire!(
        ducklake_tag,
        ObjectId,
        changes
            .dropped_tables
            .iter()
            .chain(&changes.dropped_schemas)
            .chain(&changes.dropped_views)
    );
    retire!(
        ducklake_column,
        [TableId, ColumnId],
        changes
            .retired_columns
            .iter()
            .map(|&(table, column)| [table.into(), column.into()])
            .collect()
    );

    tx.insert_entities(changes.new_schemas, spec_version)
        .await?;
    persist_table_renames(tx, snapshot_id, changes.renamed_tables, spec_version).await?;
    tx.insert_entities(changes.new_tables, spec_version).await?;
    tx.insert_entities(changes.new_views, spec_version).await?;
    tx.insert_entities(changes.new_macros, spec_version).await?;
    tx.insert_entities(changes.new_macro_impls, spec_version)
        .await?;
    tx.insert_entities(changes.new_macro_parameters, spec_version)
        .await?;
    tx.insert_entities(changes.new_columns, spec_version)
        .await?;
    tx.insert_entities(changes.new_partition_info, spec_version)
        .await?;
    tx.insert_entities(changes.new_partition_columns, spec_version)
        .await?;
    tx.insert_entities(changes.new_sort_info, spec_version)
        .await?;
    tx.insert_entities(changes.new_sort_expressions, spec_version)
        .await?;
    tx.insert_entities(changes.new_tags, spec_version).await?;
    tx.insert_entities(changes.new_column_tags, spec_version)
        .await?;
    tx.insert_entities(changes.new_view_column_tags, spec_version)
        .await?;

    // Initial tags are ordinary inserts. Explicit edits retire earlier values using SQL's
    // key equality, including values inserted earlier in this same commit.
    persist_tags(
        tx,
        snapshot_id,
        spec_version,
        ducklake_tag::Table,
        [ducklake_tag::Column::ObjectId, ducklake_tag::Column::Key],
        ducklake_tag::Column::EndSnapshot,
        changes.table_tags,
        |id, key| [(*id).into(), key.into()],
        |object_id, key, value| DucklakeTag {
            object_id,
            begin_snapshot: snapshot_id,
            end_snapshot: None,
            key,
            value,
        },
    )
    .await?;
    persist_tags(
        tx,
        snapshot_id,
        spec_version,
        ducklake_column_tag::Table,
        [
            ducklake_column_tag::Column::TableId,
            ducklake_column_tag::Column::ColumnId,
            ducklake_column_tag::Column::Key,
        ],
        ducklake_column_tag::Column::EndSnapshot,
        changes.column_tags,
        |&(table, column), key| [table.into(), column.into(), key.into()],
        |(table_id, column_id), key, value| DucklakeColumnTag {
            table_id,
            column_id,
            begin_snapshot: snapshot_id,
            end_snapshot: None,
            key,
            value,
        },
    )
    .await?;

    persist_tags(
        tx,
        snapshot_id,
        spec_version,
        ducklake_view_column_tag::Table,
        [
            ducklake_view_column_tag::Column::ViewId,
            ducklake_view_column_tag::Column::ColumnName,
            ducklake_view_column_tag::Column::Key,
        ],
        ducklake_view_column_tag::Column::EndSnapshot,
        changes.view_column_tags,
        |(view, column), key| [(*view).into(), column.as_str().into(), key.into()],
        |(view_id, column_name), key, value| DucklakeViewColumnTag {
            view_id,
            column_name,
            begin_snapshot: snapshot_id,
            end_snapshot: None,
            key,
            value,
        },
    )
    .await?;

    persist_files(tx, changes.files, spec_version).await?;
    let schema_versions = changes
        .schema_changed_tables
        .iter()
        .map(|&table_id| DucklakeSchemaVersions {
            begin_snapshot: snapshot_id,
            schema_version,
            table_id: Some(table_id),
        })
        .collect::<Vec<_>>();
    tx.insert_entities(schema_versions, spec_version).await?;
    persist_inline_data(
        tx,
        changes.inline_tables,
        changes.inline_data,
        &changes.schema_changed_tables,
        snapshot_id,
        schema_version,
        spec_version,
    )
    .await?;
    persist_statistics(tx, changes.statistics, spec_version).await
}

/* ------------------------------------------ DELETION ----------------------------------------- */

async fn retire_rows<C: IntoIden + Copy, const K: usize>(
    tx: &mut db::Transaction<'_>,
    snapshot_id: i64,
    table: impl IntoIden,
    keys: [C; K],
    end_snapshot: C,
    rows: Vec<[Value; K]>,
) -> DucklakeResult<()> {
    tx.update_matching_rows(
        table,
        keys,
        &rows,
        [(end_snapshot, snapshot_id.into())],
        Condition::all().add(Expr::col(end_snapshot).is_null()),
    )
    .await
}

/* ---------------------------------------- PERSISTENCE ---------------------------------------- */

async fn persist_table_renames(
    tx: &mut db::Transaction<'_>,
    snapshot_id: i64,
    renames: HashMap<i64, String>,
    spec_version: SpecVersion,
) -> DucklakeResult<()> {
    use ducklake_table::Column;

    tx.copy_rows_with_updates(
        ducklake_table::Table,
        [Column::TableId],
        [Column::TableName],
        renames
            .into_iter()
            .map(|(id, name)| ([id.into()], [name.into()]))
            .collect(),
        [
            (Column::BeginSnapshot, snapshot_id.into()),
            (Column::EndSnapshot, None::<i64>.into()),
        ],
        Condition::all().add(Expr::col(Column::EndSnapshot).eq(snapshot_id)),
        spec_version,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn persist_tags<K: Clone, E: InsertableEntity, C: IntoIden + Copy, const N: usize>(
    tx: &mut db::Transaction<'_>,
    snapshot_id: i64,
    spec_version: SpecVersion,
    table: impl IntoIden,
    keys: [C; N],
    end_snapshot: C,
    changes: HashMap<K, Vec<TagChange>>,
    key_values: impl Fn(&K, &str) -> [Value; N],
    entity: impl Fn(K, String, String) -> E,
) -> DucklakeResult<()> {
    let table = table.into_iden();
    let mut pending: Vec<_> = changes
        .into_iter()
        .map(|(key, changes)| (key, changes.into_iter()))
        .collect();
    loop {
        let mut retirements = Vec::new();
        let mut inserts = Vec::new();
        // Different objects are independent; edits to one object's keys must stay ordered.
        for (key, changes) in &mut pending {
            if let Some(change) = changes.next() {
                retirements.push(key_values(key, &change.key));
                if let Some(value) = change.value {
                    inserts.push(entity(key.clone(), change.key, value));
                }
            }
        }
        if retirements.is_empty() {
            break;
        }
        retire_rows(
            tx,
            snapshot_id,
            table.clone(),
            keys,
            end_snapshot,
            retirements,
        )
        .await?;
        tx.insert_entities(inserts, spec_version).await?;
    }
    Ok(())
}

async fn persist_files(
    tx: &mut db::Transaction<'_>,
    files: FileChanges,
    spec_version: SpecVersion,
) -> DucklakeResult<()> {
    tx.insert_entities(files.column_mappings, spec_version)
        .await?;
    tx.insert_entities(files.name_mappings, spec_version)
        .await?;
    tx.insert_entities(files.data_files, spec_version).await?;
    tx.insert_entities(files.partition_values, spec_version)
        .await?;
    tx.insert_entities(files.column_stats, spec_version).await?;
    tx.insert_entities(files.delete_files, spec_version).await?;
    for (table_id, deletes) in files.inline_deletes {
        let name = DucklakeInlinedDelete::table_name(table_id);
        let query = Table::create_entity::<DucklakeInlinedDelete>(tx.dialect(), spec_version)
            .table(name.clone())
            .if_not_exists()
            .to_owned();
        tx.execute(&query).await?;
        tx.insert_entities_into(&name, deletes, spec_version)
            .await?;
    }
    Ok(())
}

async fn persist_inline_data(
    tx: &mut db::Transaction<'_>,
    tables: HashMap<i64, crate::Schema>,
    data: HashMap<i64, Vec<InlineRows>>,
    schema_changed_tables: &HashSet<i64>,
    snapshot_id: i64,
    schema_version: i64,
    spec_version: SpecVersion,
) -> DucklakeResult<()> {
    #[cfg(feature = "mysql")]
    if matches!(tx.dialect(), db::Dialect::MySql) {
        if !data.is_empty() {
            unimplemented!("data inlining is not yet implemented for MySQL");
        }
        return Ok(());
    }

    // Tables whose schema changes in this commit always need new storage; all others reuse
    // existing storage if it is still current.
    let unchanged: Vec<_> = tables
        .keys()
        .copied()
        .filter(|id| !schema_changed_tables.contains(id))
        .collect();
    let mut names = current_inline_tables(tx, &unchanged).await?;

    // The catalog-wide schema version also advances for unrelated changes (e.g. tags or other
    // tables). New storage must instead be registered at the version of the table's last schema
    // change: only this version is guaranteed to have a `ducklake_schema_versions` entry, which
    // retains the table's schema after snapshot expiration.
    let missing: Vec<_> = unchanged
        .into_iter()
        .filter(|id| !names.contains_key(id))
        .collect();
    let versions = last_schema_changes(tx, &missing).await?;

    let mut registrations = Vec::new();
    for (table_id, schema) in tables {
        if names.contains_key(&table_id) {
            continue;
        }
        let schema_version = versions.get(&table_id).copied().unwrap_or(schema_version);
        let name = DucklakeInlinedData::table_name(table_id, schema_version);
        let dialect = tx.dialect();
        let mut query = Table::create();
        query.table(name.clone());
        for column in ducklake_inlined_data::Column::iter_in(spec_version) {
            query.col(ColumnDef::new_with_type(
                Alias::new(DucklakeInlinedData::column_name(column, spec_version)),
                dialect.column_type_i64(),
            ));
        }
        for (column, info) in schema.columns {
            query.col(ColumnDef::new_with_type(
                column,
                dialect.column_type_for_data_inlining(&info.dtype)?,
            ));
        }
        tx.execute(&query).await?;
        registrations.push(DucklakeInlinedDataTables {
            table_id,
            table_name: name.clone(),
            schema_version,
        });
        names.insert(table_id, name);
    }
    tx.insert_entities(registrations, spec_version).await?;

    for (table_id, batches) in data {
        let name = &names[&table_id];
        for rows in batches {
            let batch = inlined_data_batch(rows, snapshot_id, spec_version)?;
            tx.insert_all_arrow(name, batch).await?;
        }
    }
    Ok(())
}

/// Append the columns of [`DucklakeInlinedData`] to the provided rows of a table which are added
/// by the provided snapshot.
fn inlined_data_batch(
    rows: InlineRows,
    snapshot_id: i64,
    spec_version: SpecVersion,
) -> DucklakeResult<RecordBatch> {
    let InlineRows { rows, first_row_id } = rows;
    let num_rows = rows.num_rows();
    let row_ids = first_row_id..(first_row_id + num_rows as i64);
    let begin_snapshot = std::iter::repeat_n(snapshot_id, num_rows);
    let end_snapshot = std::iter::repeat_n(Option::<i64>::None, num_rows);

    let mut fields = rows.schema().fields().to_vec();
    for column in [
        ducklake_inlined_data::Column::RowId,
        ducklake_inlined_data::Column::BeginSnapshot,
        ducklake_inlined_data::Column::EndSnapshot,
    ] {
        fields.push(Arc::new(ArrowField::new(
            DucklakeInlinedData::column_name(column, spec_version),
            ArrowDataType::Int64,
            true,
        )));
    }

    let mut columns = rows.columns().to_vec();
    columns.push(Arc::new(Int64Array::from_iter(row_ids)));
    columns.push(Arc::new(Int64Array::from_iter(begin_snapshot)));
    columns.push(Arc::new(Int64Array::from_iter(end_snapshot)));

    Ok(RecordBatch::try_new(
        Arc::new(ArrowSchema::new(fields)),
        columns,
    )?)
}

/// Find the latest inline storage of each table that is not older than the table's schema, i.e.
/// that was registered at or after the table's last schema change.
async fn current_inline_tables(
    tx: &mut db::Transaction<'_>,
    table_ids: &[i64],
) -> DucklakeResult<HashMap<i64, String>> {
    use ducklake_inlined_data_tables as inlined;
    use ducklake_schema_versions as versions;

    if table_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let later_schema_change = Query::select()
        .expr(Expr::val(1))
        .from(versions::Table)
        .and_where(
            Expr::col((versions::Table, versions::Column::TableId))
                .equals((inlined::Table, inlined::Column::TableId)),
        )
        .and_where(
            Expr::col((versions::Table, versions::Column::SchemaVersion))
                .gt(Expr::col((inlined::Table, inlined::Column::SchemaVersion))),
        )
        .to_owned();
    let query = Query::select()
        .column(Asterisk)
        .from(inlined::Table)
        .and_where(
            inlined::Column::TableId
                .col()
                .is_in(table_ids.iter().copied()),
        )
        .and_where(Expr::exists(later_schema_change).not())
        .to_owned();
    let tables: Vec<DucklakeInlinedDataTables> = tx.fetch_all(&query).await?;
    Ok(tables
        .into_iter()
        .map(|table| (table.table_id, table))
        .into_grouping_map()
        .max_by_key(|_, table| table.schema_version)
        .into_iter()
        .map(|(id, table)| (id, table.table_name))
        .collect())
}

/// Find the schema version at which each table's schema last changed.
async fn last_schema_changes(
    tx: &mut db::Transaction<'_>,
    table_ids: &[i64],
) -> DucklakeResult<HashMap<i64, i64>> {
    use ducklake_schema_versions::Column;

    if table_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let query = Query::select()
        .column(Column::TableId)
        .expr(Column::SchemaVersion.col().max())
        .from(ducklake_schema_versions::Table)
        .and_where(Column::TableId.col().is_in(table_ids.iter().copied()))
        .group_by_col(Column::TableId)
        .to_owned();
    let versions: Vec<(i64, i64)> = tx.fetch_all(&query).await?;
    Ok(versions.into_iter().collect())
}

/// Persist the final statistics of the tables and columns that were written.
async fn persist_statistics(
    tx: &mut db::Transaction<'_>,
    statistics: StatisticsChanges,
    spec_version: SpecVersion,
) -> DucklakeResult<()> {
    tx.insert_entities(statistics.new_tables, spec_version)
        .await?;
    tx.insert_entities(statistics.new_columns, spec_version)
        .await?;
    use ducklake_table_stats::Column as TableColumn;
    tx.update_rows(
        ducklake_table_stats::Table,
        [TableColumn::TableId],
        [
            TableColumn::RecordCount,
            TableColumn::NextRowId,
            TableColumn::FileSizeBytes,
        ],
        statistics
            .updated_tables
            .into_iter()
            .map(|stats| {
                (
                    [stats.table_id.into()],
                    [
                        stats.record_count.into(),
                        stats.next_row_id.into(),
                        stats.file_size_bytes.into(),
                    ],
                )
            })
            .collect(),
        spec_version,
    )
    .await?;
    use ducklake_table_column_stats::Column as StatsColumn;
    tx.update_rows(
        ducklake_table_column_stats::Table,
        [StatsColumn::TableId, StatsColumn::ColumnId],
        [
            StatsColumn::ContainsNull,
            StatsColumn::ContainsNan,
            StatsColumn::MinValue,
            StatsColumn::MaxValue,
            StatsColumn::MinIsExact,
            StatsColumn::MaxIsExact,
        ],
        statistics
            .updated_columns
            .into_iter()
            .map(|stats| {
                (
                    [stats.table_id.into(), stats.column_id.into()],
                    [
                        stats.contains_null.into(),
                        stats.contains_nan.into(),
                        stats.min_value.into(),
                        stats.max_value.into(),
                        stats.min_is_exact.into(),
                        stats.max_is_exact.into(),
                    ],
                )
            })
            .collect(),
        spec_version,
    )
    .await?;
    Ok(())
}
