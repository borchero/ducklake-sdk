use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};

use crate::caches::TableStats;
use crate::catalog::TableRef;
use crate::spec::*;
use crate::transaction::{CommitDataFile, CommitInlineData, CommitState, TransactionChanges};
use crate::{ArrayColumnStats, Bound, DucklakeResult, db, io};

/* ------------------------------------------- FILES ------------------------------------------- */

pub(crate) async fn write_table_data(
    changes: &mut TransactionChanges,
    state: &mut CommitState<'_>,
    table_ref: &TableRef,
    data_files: &Vec<CommitDataFile>,
) -> DucklakeResult<()> {
    let table_id = state.table_id(*table_ref);
    let skipped_columns = skipped_stats_columns(state, *table_ref);

    // Accumulate metadata by catalog relation across every table write in the commit.
    let files = &mut changes.files;
    let mut all_column_ids = HashSet::new();
    for data_file in data_files {
        let mapping_id = if let Some(mapping) = &data_file.name_mapping {
            let (id, is_new) = state.name_mapping_id(table_id, mapping).await?;
            if is_new {
                files.column_mappings.push(DucklakeColumnMapping {
                    mapping_id: id,
                    table_id,
                    r#type: Some(MAP_BY_NAME.to_string()),
                });
                flatten_name_mapping(mapping, id, None, &mut 0, &mut files.name_mappings);
            }
            Some(id)
        } else {
            None
        };
        let file_id = state.file_id();
        let row_id_start = {
            let start = state.table_stats(table_id).await?.next_row_id();
            update_table_stats_from_file(state, table_id, data_file, &skipped_columns).await?;
            start
        };
        let ducklake_data_file = DucklakeDataFile {
            data_file_id: file_id,
            table_id,
            begin_snapshot: state.snapshot_id(),
            end_snapshot: None,
            file_order: Some(file_id),
            path: data_file.path.to_string(),
            path_is_relative: data_file.path.is_relative(),
            file_format: PARQUET_FORMAT.to_string(),
            record_count: data_file.num_rows as i64,
            file_size_bytes: data_file.file_size_bytes.map(|s| s as i64),
            footer_size: data_file.footer_size_bytes.map(|s| s as i64),
            row_id_start: Some(row_id_start),
            partition_id: data_file
                .partition_values
                .as_ref()
                .map(|_| state.partition_id(*table_ref)),
            encryption_key: data_file.encryption_key.clone(),
            mapping_id,
            partial_max: None,
            row_group_count: data_file.num_row_groups.map(|c| c as i64),
        };
        files.data_files.push(ducklake_data_file);

        for delete_file in &data_file.delete_files {
            files.delete_files.push(DucklakeDeleteFile {
                delete_file_id: state.file_id(),
                table_id,
                begin_snapshot: state.snapshot_id(),
                end_snapshot: None,
                data_file_id: file_id,
                path: delete_file.path.to_string(),
                path_is_relative: delete_file.path.is_relative(),
                format: PARQUET_FORMAT.to_string(),
                delete_count: Some(delete_file.num_deletes as i64),
                file_size_bytes: delete_file.file_size_bytes.map(|size| size as i64),
                footer_size: delete_file.footer_size_bytes.map(|size| size as i64),
                encryption_key: delete_file.encryption_key.clone(),
                partial_max: None,
                row_group_count: delete_file.num_row_groups.map(|c| c as i64),
            });
        }

        if !data_file.inline_deletes.is_empty() {
            files.inline_deletes.entry(table_id).or_default().extend(
                data_file
                    .inline_deletes
                    .iter()
                    .map(|row_id| DucklakeInlinedDelete {
                        file_id,
                        row_id: *row_id,
                        begin_snapshot: state.snapshot_id(),
                    }),
            );
        }

        if let Some(partition_values) = &data_file.partition_values {
            for (idx, value) in partition_values.iter().enumerate() {
                let ducklake_partition_value = DucklakeFilePartitionValue {
                    data_file_id: file_id,
                    table_id,
                    partition_key_index: idx as i64,
                    partition_value: value.clone(),
                };
                files.partition_values.push(ducklake_partition_value);
            }
        }

        for (column_ref, stats) in &data_file.column_stats {
            let column_id = state.column_id(*column_ref);
            all_column_ids.insert(column_id);
            let skip_values = skipped_columns.contains(&column_id);
            let (min, max) = if skip_values {
                (None, None)
            } else {
                (
                    stats.min.as_ref().filter(|bound| is_storable(&bound.value)),
                    stats.max.as_ref().filter(|bound| is_storable(&bound.value)),
                )
            };
            let ducklake_column_stat = DucklakeFileColumnStats {
                data_file_id: file_id,
                table_id,
                column_id,
                column_size_bytes: stats.size_bytes.map(|s| s as i64),
                value_count: stats.value_count.map(|c| c as i64),
                null_count: stats.null_count.map(|c| c as i64),
                min_value: min.map(|bound| bound.value.to_string()),
                max_value: max.map(|bound| bound.value.to_string()),
                contains_nan: stats.contains_nan.filter(|_| !skip_values),
                extra_stats: None, // TODO: Support extra stats
                min_is_exact: min.map(|bound| bound.is_exact),
                max_is_exact: max.map(|bound| bound.is_exact),
            };
            files.column_stats.push(ducklake_column_stat);
        }
    }
    // Record which table and column statistics need to be persisted.
    changes
        .written_columns
        .entry(table_id)
        .or_default()
        .extend(all_column_ids.into_iter().chain(skipped_columns));

    Ok(())
}

/// Flatten the tree of a name mapping into catalog rows, whose column IDs link children to
/// their parents.
fn flatten_name_mapping(
    mapping: &[crate::NameMapping],
    mapping_id: i64,
    parent_column: Option<i64>,
    next_column_id: &mut i64,
    rows: &mut Vec<DucklakeNameMapping>,
) {
    for entry in mapping {
        let column_id = *next_column_id;
        *next_column_id += 1;
        rows.push(DucklakeNameMapping {
            mapping_id,
            column_id,
            source_name: Some(entry.source_name.clone()),
            target_field_id: Some(entry.target_field_id),
            parent_column,
            is_partition: Some(entry.is_hive_partition),
        });
        flatten_name_mapping(
            &entry.children,
            mapping_id,
            Some(column_id),
            next_column_id,
            rows,
        );
    }
}

/* ---------------------------------------- INLINE DATA ---------------------------------------- */

pub(crate) fn create_inlined_data_table(
    changes: &mut TransactionChanges,
    state: &mut CommitState<'_>,
    table_ref: &TableRef,
    dialect: db::Dialect,
) {
    // Without inlining, storage is created lazily on the first explicit inline write.
    if state.table_metadata(*table_ref).data_inlining_row_limit == 0 {
        return;
    }

    let table_id = state.table_id(*table_ref);
    let schema = state.table_schema(*table_ref);
    if dialect.supports_data_inlining(&schema, state.spec_version()) {
        changes.inline_tables.insert(table_id, schema);
    }
}

pub(crate) async fn write_table_inline_data(
    changes: &mut TransactionChanges,
    state: &mut CommitState<'_>,
    table_ref: &TableRef,
    inline_data: &Vec<CommitInlineData>,
) -> DucklakeResult<()> {
    let table_id = state.table_id(*table_ref);
    let schema = state.table_schema(*table_ref);
    let arrow_schema = schema.to_arrow();
    let skipped_columns = skipped_stats_columns(state, *table_ref);
    // Assign row IDs while collecting; persistence can then group writes by table.
    let snapshot_id = state.snapshot_id();
    let mut all_column_ids = HashSet::new();
    for data in inline_data {
        // Queued batches may predate schema changes made later in this transaction.
        let (batch, column_stats) = if data.record_batch.schema().as_ref() == &arrow_schema {
            let column_stats = data
                .column_stats
                .iter()
                .map(|(column_ref, stats)| (state.column_id(*column_ref), stats.clone()))
                .collect();
            (Cow::Borrowed(&data.record_batch), column_stats)
        } else {
            let record_batch = io::arrow::schema::match_to_schema(
                &data.record_batch,
                &schema,
                io::arrow::schema::Defaults::InitialDefault,
            )?;
            let statistics = io::arrow::compute_record_batch_statistics(&schema, &record_batch);
            (Cow::Owned(record_batch), statistics.column_stats)
        };
        let table_stats = state.table_stats(table_id).await?;
        let num_rows = batch.num_rows();
        let row_ids = {
            let row_ids = table_stats.next_row_id()..(table_stats.next_row_id() + num_rows as i64);
            update_table_stats_from_inline_data(
                state,
                table_id,
                num_rows,
                &column_stats,
                &skipped_columns,
            )
            .await?;
            row_ids
        };
        let begin_snapshot = std::iter::repeat_n(snapshot_id, num_rows);
        let end_snapshot = std::iter::repeat_n(Option::<i64>::None, num_rows);

        let mut fields = batch.schema().fields().to_vec();
        for column in [
            ducklake_inlined_data::Column::RowId,
            ducklake_inlined_data::Column::BeginSnapshot,
            ducklake_inlined_data::Column::EndSnapshot,
        ] {
            fields.push(Arc::new(ArrowField::new(
                DucklakeInlinedData::column_name(column, state.spec_version()),
                ArrowDataType::Int64,
                true,
            )));
        }
        let new_schema = Arc::new(ArrowSchema::new(fields));

        let mut columns = batch.columns().to_vec();
        columns.push(Arc::new(arrow_array::Int64Array::from_iter(row_ids)));
        columns.push(Arc::new(arrow_array::Int64Array::from_iter(begin_snapshot)));
        columns.push(Arc::new(arrow_array::Int64Array::from_iter(end_snapshot)));

        let record_batch = RecordBatch::try_new(new_schema, columns)?;
        changes
            .inline_data
            .entry(table_id)
            .or_default()
            .push(record_batch);

        // Make sure we collect column IDs with stats for update later
        all_column_ids.extend(column_stats.keys().copied());
    }

    changes.inline_tables.insert(table_id, schema);

    // Record which table and column statistics need to be persisted.
    changes
        .written_columns
        .entry(table_id)
        .or_default()
        .extend(all_column_ids.into_iter().chain(skipped_columns));

    Ok(())
}

/* --------------------------------------------------------------------------------------------- */
/*                                             UTILS                                             */
/* --------------------------------------------------------------------------------------------- */

/* ------------------------------------ TABLE STATS - UPDATE ----------------------------------- */

/// Get the IDs of the leaf columns for which no value statistics are collected.
fn skipped_stats_columns(state: &CommitState<'_>, table_ref: TableRef) -> HashSet<i64> {
    let skipped = state.skip_stats_field_ids(table_ref);
    if skipped.is_empty() {
        return HashSet::new();
    }
    state
        .table_schema(table_ref)
        .leaf_field_ids_within(&skipped)
}

async fn update_table_stats_from_file(
    state: &mut CommitState<'_>,
    table_id: i64,
    data_file: &CommitDataFile,
    skipped_columns: &HashSet<i64>,
) -> DucklakeResult<()> {
    let stats = state.table_stats(table_id).await?;
    stats.advance_row_id(data_file.num_rows as i64);
    stats.add_record_count(data_file.num_rows as i64);
    stats.add_file_size_bytes(data_file.file_size_bytes.map(|s| s as i64));

    for (column_ref, column_stats) in data_file.column_stats.iter() {
        let column_id = state.column_id(*column_ref);
        let stats = state
            .table_stats(table_id)
            .await?
            .column_stats_mut(column_id);

        stats.update_contains_null(column_stats.null_count.map(|c| c > 0));
        if skipped_columns.contains(&column_id) {
            continue;
        }
        stats.update_contains_nan(column_stats.contains_nan);
        // NOTE: A file may contain values without recording their bounds, e.g. if the column is
        //  missing from the file and read as its initial default.
        stats.update_bounds(
            column_stats
                .min
                .clone()
                .filter(|bound| is_storable(&bound.value)),
            column_stats
                .max
                .clone()
                .filter(|bound| is_storable(&bound.value)),
            column_stats
                .null_count
                .is_none_or(|c| c < data_file.num_rows),
        );
    }
    forget_value_stats(state.table_stats(table_id).await?, skipped_columns);
    Ok(())
}

async fn update_table_stats_from_inline_data(
    state: &mut CommitState<'_>,
    table_id: i64,
    num_rows: usize,
    column_stats: &HashMap<i64, ArrayColumnStats>,
    skipped_columns: &HashSet<i64>,
) -> DucklakeResult<()> {
    let stats = state.table_stats(table_id).await?;
    stats.advance_row_id(num_rows as i64);
    stats.add_record_count(num_rows as i64);

    for (column_id, column_stats) in column_stats {
        let stats = stats.column_stats_mut(*column_id);

        stats.update_contains_null(column_stats.null_count.map(|c| c > 0));
        if skipped_columns.contains(column_id) {
            continue;
        }
        stats.update_contains_nan(column_stats.contains_nan);
        // NOTE: The bounds of inline data are computed from all values and, thus, exact.
        stats.update_bounds(
            column_stats
                .min_value
                .clone()
                .filter(is_storable)
                .map(Bound::exact),
            column_stats
                .max_value
                .clone()
                .filter(is_storable)
                .map(Bound::exact),
            column_stats.null_count.is_none_or(|c| c < num_rows),
        );
    }
    forget_value_stats(stats, skipped_columns);
    Ok(())
}

/// Whether a bound can be stored in the catalog. Like in DuckLake, string bounds with NUL bytes
/// are omitted on all catalog backends as PostgreSQL cannot store them in text columns.
fn is_storable(value: &crate::Value) -> bool {
    !matches!(value, crate::Value::Varchar(s) | crate::Value::Json(s) if s.contains('\0'))
}

/// Forget the value statistics of the skipped columns, regardless of whether the written data
/// comes with statistics for them.
fn forget_value_stats(stats: &mut TableStats, skipped_columns: &HashSet<i64>) {
    for &column_id in skipped_columns {
        stats.column_stats_mut(column_id).forget_value_stats();
    }
}
