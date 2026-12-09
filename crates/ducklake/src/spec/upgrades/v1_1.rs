use std::collections::{BTreeSet, HashSet};

use itertools::Itertools;
use sea_query::{Alias, ColumnDef, Expr, ExprTrait, Func, JoinType, Query, Table, Value};

use crate::spec::{SpecVersion, ducklake_column};
use crate::{DucklakeError, DucklakeResult, db};

const INLINED_COLUMNS: [&str; 3] = ["row_id", "begin_snapshot", "end_snapshot"];
const INLINED_COLUMN_PREFIX: &str = "_ducklake_";

pub(super) async fn upgrade(tx: &mut db::Transaction<'_>) -> DucklakeResult<()> {
    // NOTE: Renaming the columns of inlined data tables fails if user columns clash with the new
    //  names. It runs first such that no other changes are applied in this case.
    ensure_no_reserved_user_columns(tx).await?;
    rename_inlined_columns(tx).await?;
    update_schema(tx).await?;
    upgrade_data(tx).await?;
    Ok(())
}

async fn update_schema(tx: &mut db::Transaction<'_>) -> DucklakeResult<()> {
    let dialect = tx.dialect();
    add_table_columns!(
        tx,
        "ducklake_data_file",
        ColumnDef::new_with_type("row_group_count", dialect.column_type_i64()),
    );
    add_table_columns!(
        tx,
        "ducklake_delete_file",
        ColumnDef::new_with_type("row_group_count", dialect.column_type_i64()),
    );
    add_table_columns!(
        tx,
        "ducklake_file_column_stats",
        ColumnDef::new_with_type("min_is_exact", dialect.column_type_bool()),
        ColumnDef::new_with_type("max_is_exact", dialect.column_type_bool()),
    );
    add_table_columns!(
        tx,
        "ducklake_table_column_stats",
        ColumnDef::new_with_type("min_is_exact", dialect.column_type_bool()),
        ColumnDef::new_with_type("max_is_exact", dialect.column_type_bool()),
    );
    add_table_columns!(
        tx,
        "ducklake_schema",
        ColumnDef::new_with_type("parent_schema_id", dialect.column_type_i64()),
    );
    create_table!(
        tx,
        "ducklake_view_column_tag",
        ColumnDef::new_with_type("view_id", dialect.column_type_i64()),
        ColumnDef::new_with_type("column_name", dialect.column_type_string()),
        ColumnDef::new_with_type("begin_snapshot", dialect.column_type_i64()),
        ColumnDef::new_with_type("end_snapshot", dialect.column_type_i64()),
        ColumnDef::new_with_type("key", dialect.column_type_string()),
        ColumnDef::new_with_type("value", dialect.column_type_string()),
    );
    Ok(())
}

async fn upgrade_data(tx: &mut db::Transaction<'_>) -> DucklakeResult<()> {
    add_inlined_schema_versions(tx).await?;
    restore_renamed_field_defaults(tx).await?;
    Ok(())
}

/* -------------------------------------- INLINED COLUMNS -------------------------------------- */

/// Ensure that no top-level column of a table clashes with the new names of the internal columns
/// of inlined data tables. Inlining data into such tables would otherwise fail after the upgrade.
async fn ensure_no_reserved_user_columns(tx: &mut db::Transaction<'_>) -> DucklakeResult<()> {
    let reserved = INLINED_COLUMNS.map(|name| format!("{INLINED_COLUMN_PREFIX}{name}"));
    let query = Query::select()
        .expr(Expr::col(("ducklake_table", "table_name")))
        .expr(Expr::col(("ducklake_column", "column_name")))
        .from("ducklake_column")
        .join(
            JoinType::InnerJoin,
            "ducklake_table",
            Expr::col(("ducklake_column", "table_id"))
                .equals(("ducklake_table", "table_id"))
                .and(Expr::col(("ducklake_table", "end_snapshot")).is_null()),
        )
        .and_where(Expr::col(("ducklake_column", "end_snapshot")).is_null())
        .and_where(Expr::col(("ducklake_column", "parent_column")).is_null())
        .and_where(
            Expr::expr(Func::lower(Expr::col(("ducklake_column", "column_name")))).is_in(reserved),
        )
        .limit(1)
        .to_owned();
    let clash: Option<(String, String)> = tx.fetch_all(&query).await?.into_iter().next();
    match clash {
        Some((table, column)) => Err(DucklakeError::upgrade_failed(
            "1.1",
            format_args!(
                "table '{table}' has a column '{column}' which clashes with an internal column of inlined data, rename the column before upgrading"
            ),
        )),
        None => Ok(()),
    }
}

/// Prefix the internal columns of all inlined data tables.
async fn rename_inlined_columns(tx: &mut db::Transaction<'_>) -> DucklakeResult<()> {
    let query = Query::select()
        .expr(Expr::col(("ducklake_inlined_data_tables", "table_name")))
        .expr(Expr::col(("ducklake_table", "table_name")))
        .from("ducklake_inlined_data_tables")
        .join(
            JoinType::InnerJoin,
            "ducklake_table",
            Expr::col(("ducklake_inlined_data_tables", "table_id"))
                .equals(("ducklake_table", "table_id"))
                .and(Expr::col(("ducklake_table", "end_snapshot")).is_null()),
        )
        .to_owned();
    let tables: Vec<(String, Option<String>)> = tx.fetch_all(&query).await?;
    for (inlined_table, user_table) in tables {
        // NOTE: The internal columns are always the first columns, user columns follow
        let columns = tx.column_names(&inlined_table).await?;
        if columns.is_empty() {
            // The registered table does not exist (anymore), there is nothing to rename
            continue;
        }
        if columns.len() < INLINED_COLUMNS.len() {
            return Err(unexpected_layout(&inlined_table));
        }
        let (internal_columns, user_columns) = columns.split_at(INLINED_COLUMNS.len());
        for (column, old_name) in internal_columns.iter().zip(INLINED_COLUMNS) {
            let new_name = format!("{INLINED_COLUMN_PREFIX}{old_name}");
            if *column == new_name {
                continue;
            }
            if column != old_name {
                return Err(unexpected_layout(&inlined_table));
            }
            if user_columns.contains(&new_name) {
                return Err(DucklakeError::upgrade_failed(
                    "1.1",
                    format_args!(
                        "table '{}' has a column '{new_name}' which clashes with an internal column of inlined data, rename the column and flush the inlined data before upgrading",
                        user_table.as_deref().unwrap_or(&inlined_table)
                    ),
                ));
            }
            execute_upgrade!(
                tx,
                Table::alter()
                    .table(Alias::new(&inlined_table))
                    .rename_column(old_name, new_name)
            );
        }
    }
    Ok(())
}

fn unexpected_layout(inlined_table: &str) -> DucklakeError {
    DucklakeError::upgrade_failed(
        "1.1",
        format_args!("inlined data table '{inlined_table}' has an unexpected column layout"),
    )
}

/* -------------------------------------- SCHEMA VERSIONS -------------------------------------- */

/// Register schema versions for inlined data tables which were registered at the catalog-wide
/// schema version of their commit rather than at a schema version of the table.
async fn add_inlined_schema_versions(tx: &mut db::Transaction<'_>) -> DucklakeResult<()> {
    // NOTE: The commit of an inlined data table is only known if the snapshot before the commit
    //  still exists. Find all commits that changed the schema version of the catalog.
    let commits_query = Query::select()
        .expr(Expr::col(("current", "snapshot_id")))
        .expr(Expr::col(("previous", "schema_version")))
        .expr(Expr::col(("current", "schema_version")))
        .from_as("ducklake_snapshot", "current")
        .join_as(
            JoinType::InnerJoin,
            "ducklake_snapshot",
            "previous",
            Expr::col(("previous", "snapshot_id"))
                .eq(Expr::col(("current", "snapshot_id")).sub(1))
                .and(
                    Expr::col(("previous", "schema_version"))
                        .lt(Expr::col(("current", "schema_version"))),
                ),
        )
        .to_owned();
    let commits: Vec<(i64, i64, i64)> = tx.fetch_all(&commits_query).await?;
    let inlined_tables_query = Query::select()
        .columns(["table_id", "schema_version"])
        .from("ducklake_inlined_data_tables")
        .to_owned();
    let inlined_tables: Vec<(i64, i64)> = tx.fetch_all(&inlined_tables_query).await?;
    let schema_versions_query = Query::select()
        .columns(["table_id", "begin_snapshot", "schema_version"])
        .from("ducklake_schema_versions")
        .and_where(Expr::col("table_id").is_not_null())
        .to_owned();
    let schema_versions: Vec<(i64, i64, i64)> = tx.fetch_all(&schema_versions_query).await?;

    let registered: HashSet<_> = schema_versions
        .iter()
        .map(|&(table_id, _, schema_version)| (table_id, schema_version))
        .collect();
    let begin_snapshots = schema_versions
        .iter()
        .map(|&(table_id, begin_snapshot, _)| (table_id, begin_snapshot))
        .into_group_map();

    let mut missing = BTreeSet::new();
    for (snapshot_id, previous_version, current_version) in commits {
        for &(table_id, schema_version) in &inlined_tables {
            if schema_version <= previous_version
                || schema_version > current_version
                || registered.contains(&(table_id, schema_version))
            {
                continue;
            }
            let num_versions = begin_snapshots
                .get(&table_id)
                .map(|snapshots| snapshots.iter().filter(|&&s| s <= snapshot_id).count())
                .unwrap_or_default();
            if num_versions > 1 {
                missing.insert((snapshot_id, schema_version, table_id));
            }
        }
    }
    if missing.is_empty() {
        return Ok(());
    }

    let mut query = Query::insert();
    query.into_table("ducklake_schema_versions").columns([
        "begin_snapshot",
        "schema_version",
        "table_id",
    ]);
    for (begin_snapshot, schema_version, table_id) in missing {
        query.values_panic([
            begin_snapshot.into(),
            schema_version.into(),
            table_id.into(),
        ]);
    }
    execute_upgrade!(tx, query);
    Ok(())
}

/* --------------------------------------- FIELD DEFAULTS -------------------------------------- */

/// Restore the defaults of struct fields which lost their defaults when they were renamed. As the
/// defaults of struct fields cannot change, a renamed field takes the defaults of the most recent
/// earlier row of the field that has defaults.
///
/// NOTE: This is only necessary because a previous bug in the official DuckDB extension. The SDK
///  never had this bug.
async fn restore_renamed_field_defaults(tx: &mut db::Transaction<'_>) -> DucklakeResult<()> {
    #[derive(sqlx::FromRow)]
    struct FieldRow {
        table_id: i64,
        column_id: i64,
        begin_snapshot: i64,
        parent_column: Option<i64>,
        initial_default: Option<String>,
        default_value: Option<String>,
        default_value_type: Option<String>,
        default_value_dialect: Option<String>,
    }

    let query = Query::select()
        .columns([
            "table_id",
            "column_id",
            "begin_snapshot",
            "parent_column",
            "initial_default",
            "default_value",
            "default_value_type",
            "default_value_dialect",
        ])
        .from("ducklake_column")
        .cond_where(
            Expr::col("parent_column")
                .is_not_null()
                .or(Expr::col("initial_default").is_not_null()),
        )
        .to_owned();
    let rows: Vec<FieldRow> = tx.fetch_all(&query).await?;
    let grouped = rows
        .into_iter()
        .map(|row| ((row.table_id, row.column_id), row))
        .into_group_map();

    let mut updates = Vec::new();
    for mut field_rows in grouped.into_values() {
        field_rows.sort_by_key(|row| row.begin_snapshot);
        let mut defaults = None;
        for row in field_rows {
            if row.initial_default.is_some() {
                defaults = Some([
                    Value::from(row.initial_default),
                    Value::from(row.default_value),
                    Value::from(row.default_value_type),
                    Value::from(row.default_value_dialect),
                ]);
            } else if row.parent_column.is_some()
                && let Some(defaults) = &defaults
            {
                updates.push((
                    [
                        Value::from(row.table_id),
                        Value::from(row.column_id),
                        Value::from(row.begin_snapshot),
                    ],
                    defaults.clone(),
                ));
            }
        }
    }
    use ducklake_column::Column;
    tx.update_rows(
        ducklake_column::Table,
        [Column::TableId, Column::ColumnId, Column::BeginSnapshot],
        [
            Column::InitialDefault,
            Column::DefaultValue,
            Column::DefaultValueType,
            Column::DefaultValueDialect,
        ],
        updates,
        SpecVersion::V1_1,
    )
    .await
}
