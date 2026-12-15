use arrow_array::RecordBatch;
use sea_query::{Asterisk, Expr, ExprTrait, JoinType, Order, Query, SelectStatement};

use super::db;
use super::query_clauses::FilterForSnapshot;
use crate::DucklakeResult;
use crate::spec::*;
use crate::store::TableFiles;

/* --------------------------------------------------------------------------------------------- */
/*                                             FETCH                                             */
/* --------------------------------------------------------------------------------------------- */

pub(super) async fn table_files(
    pool: &db::Pool,
    table_id: i64,
    snapshot_id: i64,
) -> DucklakeResult<TableFiles> {
    // Build all queries
    let data_files_query = build_data_files_query(table_id, snapshot_id);
    let column_stats_query = build_column_stats_query(table_id, snapshot_id);
    let delete_files_query = build_delete_files_query(table_id, snapshot_id);
    let inlined_data_query = build_inlined_data_tables_query(table_id);
    let inlined_deletes_query = build_inlined_deletes_query(table_id, snapshot_id);

    // Execute all queries in parallel
    let (data_files, column_stats, delete_files, inlined_data_tables, inlined_deletes) = tokio::try_join!(
        pool.fetch_all(&data_files_query),
        pool.fetch_all(&column_stats_query),
        pool.fetch_all(&delete_files_query),
        pool.fetch_all(&inlined_data_query),
        async {
            // The table for inlined deletes is only created upon the first inlined delete.
            pool.fetch_all(&inlined_deletes_query).await.or_else(|err| {
                if pool.dialect().is_table_not_found_error(&err) {
                    Ok(Vec::new())
                } else {
                    Err(err)
                }
            })
        }
    )?;
    Ok(TableFiles {
        data_files,
        column_stats,
        delete_files,
        inlined_data_tables,
        inlined_deletes,
    })
}

pub(super) async fn partition_values(
    pool: &db::Pool,
    table_id: i64,
) -> DucklakeResult<Vec<DucklakeFilePartitionValue>> {
    pool.fetch_all(&build_partition_values_query(table_id))
        .await
}

pub(super) async fn inlined_data(
    pool: &db::Pool,
    spec_version: SpecVersion,
    table: &DucklakeInlinedDataTables,
    schema: &crate::Schema,
    snapshot_id: i64,
) -> DucklakeResult<RecordBatch> {
    let query = build_inlined_data_query(
        &table.table_name,
        schema.columns.keys(),
        snapshot_id,
        spec_version,
    );
    pool.fetch_all_arrow(&query, &schema.to_arrow()).await
}

/* --------------------------------------------------------------------------------------------- */
/*                                            QUERIES                                            */
/* --------------------------------------------------------------------------------------------- */

fn build_data_files_query(table_id: i64, snapshot_id: i64) -> SelectStatement {
    Query::select()
        .column(Asterisk)
        .from(ducklake_data_file::Table)
        .and_where(ducklake_data_file::Column::TableId.col().eq(table_id))
        .filter_for_snapshot(
            ducklake_data_file::Column::BeginSnapshot.col(),
            ducklake_data_file::Column::EndSnapshot.col(),
            snapshot_id,
        )
        .to_owned()
}

fn build_partition_values_query(table_id: i64) -> SelectStatement {
    Query::select()
        .column(Asterisk)
        .from(ducklake_file_partition_value::Table)
        .and_where(
            ducklake_file_partition_value::Column::TableId
                .col()
                .eq(table_id),
        )
        .to_owned()
}

fn build_column_stats_query(table_id: i64, snapshot_id: i64) -> SelectStatement {
    Query::select()
        .column((ducklake_file_column_stats::Table, Asterisk))
        .from(ducklake_file_column_stats::Table)
        .join(
            JoinType::InnerJoin,
            ducklake_data_file::Table,
            Expr::col((
                ducklake_file_column_stats::Table,
                ducklake_file_column_stats::Column::DataFileId,
            ))
            .equals((
                ducklake_data_file::Table,
                ducklake_data_file::Column::DataFileId,
            )),
        )
        .and_where(
            Expr::col((
                ducklake_file_column_stats::Table,
                ducklake_file_column_stats::Column::TableId,
            ))
            .eq(table_id),
        )
        .filter_for_snapshot(
            ducklake_data_file::Column::BeginSnapshot.col(),
            ducklake_data_file::Column::EndSnapshot.col(),
            snapshot_id,
        )
        .to_owned()
}

fn build_delete_files_query(table_id: i64, snapshot_id: i64) -> SelectStatement {
    Query::select()
        .column(Asterisk)
        .from(ducklake_delete_file::Table)
        .and_where(ducklake_delete_file::Column::TableId.col().eq(table_id))
        .filter_for_snapshot(
            ducklake_delete_file::Column::BeginSnapshot.col(),
            ducklake_delete_file::Column::EndSnapshot.col(),
            snapshot_id,
        )
        .to_owned()
}

fn build_inlined_data_tables_query(table_id: i64) -> SelectStatement {
    Query::select()
        .column(Asterisk)
        .from(ducklake_inlined_data_tables::Table)
        .and_where(
            ducklake_inlined_data_tables::Column::TableId
                .col()
                .eq(table_id),
        )
        .to_owned()
}

fn build_inlined_data_query<'a>(
    table_name: &str,
    columns: impl Iterator<Item = &'a String>,
    snapshot_id: i64,
    version: SpecVersion,
) -> SelectStatement {
    use ducklake_inlined_data::Column::*;

    let column = |column| Expr::col(DucklakeInlinedData::column_name(column, version));
    Query::select()
        .columns(columns.map(|c| c.to_string()).collect::<Vec<_>>())
        .from(table_name.to_string())
        .filter_for_snapshot(column(BeginSnapshot), column(EndSnapshot), snapshot_id)
        .order_by_expr(column(RowId), Order::Asc)
        .to_owned()
}

fn build_inlined_deletes_query(table_id: i64, snapshot_id: i64) -> SelectStatement {
    Query::select()
        .column(Asterisk)
        .from(DucklakeInlinedDelete::table_name(table_id))
        .and_where(
            ducklake_inlined_delete::Column::BeginSnapshot
                .col()
                .lte(snapshot_id),
        )
        .to_owned()
}
