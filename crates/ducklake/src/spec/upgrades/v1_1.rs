use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use itertools::Itertools;
use sea_query::{
    Alias,
    ColumnDef,
    Condition,
    Expr,
    ExprTrait,
    Func,
    JoinType,
    Query,
    Table,
    Value,
};

use crate::spec::{
    SpecVersion,
    ducklake_column,
    ducklake_file_column_stats,
    ducklake_table_column_stats,
};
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
    clear_retyped_bounds(tx).await?;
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

/* --------------------------------------- RETYPED BOUNDS -------------------------------------- */

const FLOAT_TYPE: &str = "float64";
const TIMESTAMPTZ_TYPE: &str = "timestamptz";
/// The timestamp types along with the number of fractional digits of their values.
const TIMESTAMP_PRECISIONS: [(&str, usize); 3] =
    [("timestamp_s", 0), ("timestamp_ms", 3), ("timestamp", 6)];

/// The types that a column had over its history.
#[derive(Default)]
struct ColumnTypes {
    /// Whether the column was a double.
    float: bool,
    /// Whether the column had a type other than double.
    other_type: bool,
    /// The minimum number of fractional digits of any timestamp type of the column.
    timestamp_precision: Option<usize>,
    /// Whether the column was a timestamp with time zone.
    timestamptz: bool,
}

impl ColumnTypes {
    /// Whether bounds of the column may have been recorded in a different type, provided whether
    /// they belong to added files (or, for table bounds, to a table with added files).
    fn may_be_retyped(&self, added: bool) -> bool {
        (self.float && (self.other_type || added))
            || (added && (self.timestamp_precision.is_some() || self.timestamptz))
    }

    /// Whether the provided bound of a file was recorded in a different type.
    fn is_retyped_bound(&self, bound: &str, added: bool) -> bool {
        (self.float && (self.other_type || added) && is_float_bound(bound))
            || (added
                && self
                    .timestamp_precision
                    .is_some_and(|precision| fractional_digits(bound) > precision))
            || (added && self.timestamptz)
    }
}

/// Clear the bounds which cannot be trusted after the upgrade. Older versions recorded the bounds
/// of added files in the type of the file rather than the type of the column, and kept the bounds
/// of files across type changes. As the type of each file is unknown, the bounds become unknown.
async fn clear_retyped_bounds(tx: &mut db::Transaction<'_>) -> DucklakeResult<()> {
    let column_types = load_column_types(tx).await?;
    let added_files_query = |columns: &[&'static str]| {
        Query::select()
            .columns(columns.iter().copied())
            .from("ducklake_data_file")
            .and_where(Expr::col("mapping_id").is_not_null())
            .to_owned()
    };
    let added_files: Vec<(i64, i64)> = tx
        .fetch_all(&added_files_query(&["data_file_id", "table_id"]))
        .await?;
    let added_tables: HashSet<_> = added_files.iter().map(|&(_, table_id)| table_id).collect();
    let added_files: HashSet<_> = added_files
        .into_iter()
        .map(|(file_id, _)| file_id)
        .collect();

    // Clear the bounds of files which were recorded in a different type. NOTE: The query
    //  pre-filters the statistics by `ColumnTypes::may_be_retyped`. Its subqueries are
    //  uncorrelated such that databases evaluate them once rather than scanning the (unindexed)
    //  column table for every row of the file statistics.
    let stats_column = || {
        Expr::tuple([
            Expr::col(("stats", "table_id")),
            Expr::col(("stats", "column_id")),
        ])
    };
    let has_type = |condition: Expr| {
        stats_column().in_subquery(
            Query::select()
                .columns(["table_id", "column_id"])
                .from("ducklake_column")
                .and_where(condition)
                .to_owned(),
        )
    };
    let all_types = [FLOAT_TYPE, TIMESTAMPTZ_TYPE]
        .into_iter()
        .chain(TIMESTAMP_PRECISIONS.map(|(name, _)| name));
    let file_stats_query = Query::select()
        .columns([
            ("stats", "data_file_id"),
            ("stats", "table_id"),
            ("stats", "column_id"),
            ("stats", "min_value"),
            ("stats", "max_value"),
        ])
        .from_as("ducklake_file_column_stats", "stats")
        .cond_where(
            Expr::col(("stats", "min_value"))
                .is_not_null()
                .or(Expr::col(("stats", "max_value")).is_not_null()),
        )
        .cond_where(
            has_type(Expr::col("column_type").eq(FLOAT_TYPE))
                .and(has_type(Expr::col("column_type").ne(FLOAT_TYPE)))
                .or(Expr::col(("stats", "data_file_id"))
                    .in_subquery(added_files_query(&["data_file_id"]))
                    .and(has_type(Expr::col("column_type").is_in(all_types)))),
        )
        .to_owned();
    #[allow(clippy::type_complexity)]
    let file_stats: Vec<(i64, i64, i64, Option<String>, Option<String>)> =
        tx.fetch_all(&file_stats_query).await?;

    // NOTE: Cleared bounds are grouped by column and the bounds to clear to update them via
    //  simple `IN` filters.
    let mut cleared_file_stats: BTreeMap<_, Vec<[Value; 1]>> = BTreeMap::new();
    for (data_file_id, table_id, column_id, min_value, max_value) in file_stats {
        let Some(types) = column_types.get(&(table_id, column_id)) else {
            continue;
        };
        let added = added_files.contains(&data_file_id);
        let is_retyped = |bound: Option<String>| {
            bound.is_some_and(|bound| types.is_retyped_bound(&bound, added))
        };
        let cleared = (is_retyped(min_value), is_retyped(max_value));
        if cleared.0 || cleared.1 {
            cleared_file_stats
                .entry((column_id, cleared))
                .or_default()
                .push([data_file_id.into()]);
        }
    }
    use ducklake_file_column_stats::Column as FileColumn;
    let null = || Value::String(None);
    for ((column_id, cleared), data_files) in cleared_file_stats {
        let table = ducklake_file_column_stats::Table;
        let keys = [FileColumn::DataFileId];
        let filter = Condition::all().add(Expr::col(FileColumn::ColumnId).eq(column_id));
        match cleared {
            (true, true) => {
                let values = [
                    (FileColumn::MinValue, null()),
                    (FileColumn::MaxValue, null()),
                ];
                tx.update_matching_rows(table, keys, &data_files, values, filter)
                    .await?
            }
            (true, false) => {
                let values = [(FileColumn::MinValue, null())];
                tx.update_matching_rows(table, keys, &data_files, values, filter)
                    .await?
            }
            _ => {
                let values = [(FileColumn::MaxValue, null())];
                tx.update_matching_rows(table, keys, &data_files, values, filter)
                    .await?
            }
        }
    }

    // Clear the table bounds which were merged from these bounds, they may hide larger values
    use ducklake_table_column_stats::Column as TableColumn;
    let table_stats_query = Query::select()
        .columns([TableColumn::TableId, TableColumn::ColumnId])
        .from(ducklake_table_column_stats::Table)
        .cond_where(
            Expr::col(TableColumn::MinValue)
                .is_not_null()
                .or(Expr::col(TableColumn::MaxValue).is_not_null()),
        )
        .to_owned();
    let table_stats: Vec<(i64, i64)> = tx.fetch_all(&table_stats_query).await?;
    let cleared_table_stats: Vec<_> = table_stats
        .into_iter()
        .filter(|key| {
            column_types
                .get(key)
                .is_some_and(|types| types.may_be_retyped(added_tables.contains(&key.0)))
        })
        .map(|(table_id, column_id)| [table_id.into(), column_id.into()])
        .collect();
    tx.update_matching_rows(
        ducklake_table_column_stats::Table,
        [TableColumn::TableId, TableColumn::ColumnId],
        &cleared_table_stats,
        [
            (TableColumn::MinValue, null()),
            (TableColumn::MaxValue, null()),
        ],
        Condition::all(),
    )
    .await
}

/// Load the types that each column had over its history.
async fn load_column_types(
    tx: &mut db::Transaction<'_>,
) -> DucklakeResult<HashMap<(i64, i64), ColumnTypes>> {
    use ducklake_column::Column;
    let query = Query::select()
        .distinct()
        .columns([Column::TableId, Column::ColumnId, Column::ColumnType])
        .from(ducklake_column::Table)
        .to_owned();
    let rows: Vec<(i64, i64, String)> = tx.fetch_all(&query).await?;
    let mut column_types: HashMap<_, ColumnTypes> = HashMap::new();
    for (table_id, column_id, column_type) in rows {
        let types = column_types.entry((table_id, column_id)).or_default();
        types.float |= column_type == FLOAT_TYPE;
        types.other_type |= column_type != FLOAT_TYPE;
        types.timestamptz |= column_type == TIMESTAMPTZ_TYPE;
        if let Some((_, precision)) = TIMESTAMP_PRECISIONS
            .into_iter()
            .find(|(name, _)| *name == column_type)
        {
            types.timestamp_precision = Some(
                types
                    .timestamp_precision
                    .map_or(precision, |current| current.min(precision)),
            );
        }
    }
    Ok(column_types)
}

/// Whether the bound was written for a FLOAT value but reads differently as a DOUBLE.
fn is_float_bound(bound: &str) -> bool {
    let (Ok(float), Ok(double)) = (bound.parse::<f32>(), bound.parse::<f64>()) else {
        return false;
    };
    // NOTE: A bound written for a FLOAT value is the shortest representation of the value.
    let written_as_float = float.to_string().parse::<f64>() == Ok(double);
    written_as_float && f64::from(float) != double
}

/// The number of fractional digits of the seconds of a timestamp bound.
fn fractional_digits(bound: &str) -> usize {
    bound
        .match_indices('.')
        .map(|(index, _)| {
            bound[index + 1..]
                .bytes()
                .take_while(u8::is_ascii_digit)
                .count()
        })
        .find(|&digits| digits > 0)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    #[case("1.1", true)]
    #[case("19.1", true)]
    #[case("-0.1", true)]
    #[case("0.5", false)]
    #[case("1.100000023841858", false)]
    #[case("1e40", false)]
    #[case("inf", false)]
    #[case("nan", false)]
    #[case("abc", false)]
    fn test_is_float_bound(#[case] bound: &str, #[case] expected: bool) {
        assert_eq!(is_float_bound(bound), expected);
    }

    #[rstest]
    #[case("2020-01-01 00:00:00", 0)]
    #[case("2020-01-01 00:00:00.123", 3)]
    #[case("2020-01-01 00:00:00.123456+00", 6)]
    #[case("2020-01-01 00:00:00.+00.5", 1)]
    fn test_fractional_digits(#[case] bound: &str, #[case] expected: usize) {
        assert_eq!(fractional_digits(bound), expected);
    }
}
