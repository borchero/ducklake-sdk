use std::collections::{BTreeSet, HashMap, HashSet};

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

#[cfg(feature = "postgres")]
use crate::DataType;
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
    #[cfg(feature = "postgres")]
    if matches!(tx.dialect(), db::Dialect::Postgres) {
        convert_native_inlined_types(tx).await?;
    }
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

/* --------------------------------------- INLINED TYPES --------------------------------------- */

/// Convert the columns of inlined data tables on Postgres which were created with the native
/// Postgres type of their DuckLake type, as done by DuckLake 0.3, to the type used for storage.
#[cfg(feature = "postgres")]
async fn convert_native_inlined_types(tx: &mut db::Transaction<'_>) -> DucklakeResult<()> {
    // NOTE: An inlined data table stores the columns of its table at its schema version, i.e. at
    //  the latest schema change of the table up to this schema version. If the table did not
    //  register any schema version, its columns are the ones at its creation.
    let snapshot = Expr::cust(
        "COALESCE((SELECT MAX(sv.begin_snapshot) FROM ducklake_schema_versions sv WHERE sv.table_id = idt.table_id AND sv.schema_version <= idt.schema_version), (SELECT MIN(t.begin_snapshot) FROM ducklake_table t WHERE t.table_id = idt.table_id))",
    );
    let query = Query::select()
        .expr(Expr::col(("idt", "table_name")))
        .expr(Expr::col(("col", "column_name")))
        .expr(Expr::col(("col", "column_type")))
        .expr(Expr::cust("isc.data_type::text"))
        .from_as("ducklake_inlined_data_tables", "idt")
        .join_as(
            JoinType::InnerJoin,
            "ducklake_column",
            "col",
            Expr::col(("col", "table_id"))
                .equals(("idt", "table_id"))
                .and(Expr::col(("col", "parent_column")).is_null()),
        )
        .join_as(
            JoinType::InnerJoin,
            ("information_schema", "columns"),
            "isc",
            Expr::cust("isc.table_schema = current_schema()")
                .and(Expr::col(("isc", "table_name")).equals(("idt", "table_name")))
                .and(Expr::col(("isc", "column_name")).equals(("col", "column_name"))),
        )
        .and_where(Expr::col(("col", "begin_snapshot")).lte(snapshot.clone()))
        .cond_where(
            Condition::any()
                .add(Expr::col(("col", "end_snapshot")).is_null())
                .add(Expr::col(("col", "end_snapshot")).gt(snapshot)),
        )
        .to_owned();
    let columns: Vec<(String, String, String, String)> = tx.fetch_all(&query).await?;
    let conversions = columns
        .into_iter()
        .filter_map(|(table, column, ducklake_type, stored_type)| {
            let dtype = DataType::parse_primitive(&ducklake_type).ok()?;
            let conversion = native_type_conversion(&dtype, &stored_type)?;
            Some((table, (column, dtype, conversion)))
        })
        .into_group_map();

    for (inlined_table, columns) in conversions {
        let mut alter = Table::alter();
        alter.table(Alias::new(&inlined_table));
        for (column, dtype, conversion) in columns {
            let column_type = tx.dialect().column_type_for_data_inlining(&dtype)?;
            alter.modify_column(
                ColumnDef::new_with_type(Alias::new(&column), column_type).using(
                    Expr::cust_with_expr(conversion, Expr::col(Alias::new(&column))),
                ),
            );
        }
        execute_upgrade!(tx, alter);
    }
    Ok(())
}

/// Get the expression that converts values of the provided DuckLake type that are stored with
/// the provided native Postgres type to their representation for storage, if a conversion is
/// required.
#[cfg(feature = "postgres")]
fn native_type_conversion(dtype: &DataType, stored_type: &str) -> Option<&'static str> {
    // NOTE: `to_char` yields NULL for non-finite values, these are kept as `[-]infinity`.
    Some(match (dtype, stored_type) {
        // NOTE: Postgres stores strings as BYTEA to preserve NUL bytes.
        (DataType::Varchar | DataType::Json, "character varying" | "text" | "json" | "jsonb") => {
            "convert_to($1::text, 'UTF8')"
        }
        (DataType::Date, "date") => {
            "CASE WHEN isfinite($1) THEN to_char($1::timestamp, 'YYYY-MM-DD') ELSE $1::text END"
        }
        (DataType::Timestamp { .. }, "timestamp without time zone") => {
            "CASE WHEN isfinite($1) THEN to_char($1, 'YYYY-MM-DD HH24:MI:SS.US') ELSE $1::text END"
        }
        (DataType::TimestampTz, "timestamp with time zone") => {
            "CASE WHEN isfinite($1) THEN to_char($1 AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US') || '+00' ELSE $1::text END"
        }
        (DataType::UInt64 | DataType::Int128 | DataType::UInt128, "numeric") => "$1::text",
        _ => return None,
    })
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
const TIMESTAMP_TYPES: [(&str, usize); 3] =
    [("timestamp_s", 0), ("timestamp_ms", 3), ("timestamp", 6)];

/// The types that a column had over its history.
struct ColumnTypes {
    /// Whether the column was a double.
    float: bool,
    /// Whether the column had a type other than double, i.e. a double column was retyped.
    retyped: bool,
    /// Whether the column was a timestamp with time zone.
    timestamptz: bool,
    /// The fewest fractional digits of any timestamp type of the column.
    timestamp_precision: Option<usize>,
}

impl ColumnTypes {
    fn new(types: &[String]) -> Self {
        Self {
            float: types.iter().any(|t| t == FLOAT_TYPE),
            retyped: types.iter().any(|t| t != FLOAT_TYPE),
            timestamptz: types.iter().any(|t| t == TIMESTAMPTZ_TYPE),
            timestamp_precision: TIMESTAMP_TYPES
                .into_iter()
                .filter(|(name, _)| types.iter().any(|t| t == name))
                .map(|(_, precision)| precision)
                .min(),
        }
    }

    /// Whether bounds of the column may have been recorded in a different type, given whether
    /// they stem from added files.
    fn may_be_retyped(&self, added: bool) -> bool {
        (self.float && (self.retyped || added))
            || (added && (self.timestamptz || self.timestamp_precision.is_some()))
    }

    /// Whether a bound of a file was recorded in a different type.
    fn is_retyped(&self, bound: &str, added: bool) -> bool {
        (self.float && (self.retyped || added) && is_float_bound(bound))
            || (added
                && (self.timestamptz
                    || self
                        .timestamp_precision
                        .is_some_and(|precision| fractional_digits(bound) > precision)))
    }
}

/// Clear the bounds which cannot be trusted after the upgrade. Older versions recorded the bounds
/// of added files in the type of the file rather than the type of the column, and kept the bounds
/// of files across type changes. As the type of each file is unknown, these bounds become unknown.
async fn clear_retyped_bounds(tx: &mut db::Transaction<'_>) -> DucklakeResult<()> {
    let column_types_query = Query::select()
        .distinct()
        .columns(["table_id", "column_id", "column_type"])
        .from("ducklake_column")
        .to_owned();
    let column_types: Vec<(i64, i64, String)> = tx.fetch_all(&column_types_query).await?;
    let column_types: HashMap<_, _> = column_types
        .into_iter()
        .map(|(table_id, column_id, column_type)| ((table_id, column_id), column_type))
        .into_group_map()
        .into_iter()
        .map(|(key, types)| (key, ColumnTypes::new(&types)))
        .collect();

    // Clear the bounds of files. NOTE: The query pre-filters the bounds by
    //  `ColumnTypes::may_be_retyped`. Its subqueries are uncorrelated such that databases evaluate
    //  them once rather than scanning the (unindexed) column table for every row.
    let has_type = |condition: Expr| {
        Expr::tuple([
            Expr::col(("stats", "table_id")),
            Expr::col(("stats", "column_id")),
        ])
        .in_subquery(
            Query::select()
                .columns(["table_id", "column_id"])
                .from("ducklake_column")
                .and_where(condition)
                .to_owned(),
        )
    };
    let column_type = || Expr::col("column_type");
    let types = [FLOAT_TYPE, TIMESTAMPTZ_TYPE]
        .into_iter()
        .chain(TIMESTAMP_TYPES.map(|(name, _)| name));
    let file_stats_query = Query::select()
        .columns([
            ("stats", "data_file_id"),
            ("stats", "table_id"),
            ("stats", "column_id"),
            ("stats", "min_value"),
            ("stats", "max_value"),
            ("file", "mapping_id"),
        ])
        .from_as("ducklake_file_column_stats", "stats")
        .join_as(
            JoinType::InnerJoin,
            "ducklake_data_file",
            "file",
            Expr::col(("file", "data_file_id")).equals(("stats", "data_file_id")),
        )
        .cond_where(
            Expr::col(("stats", "min_value"))
                .is_not_null()
                .or(Expr::col(("stats", "max_value")).is_not_null()),
        )
        .cond_where(
            has_type(column_type().eq(FLOAT_TYPE))
                .and(has_type(column_type().ne(FLOAT_TYPE)))
                .or(Expr::col(("file", "mapping_id"))
                    .is_not_null()
                    .and(has_type(column_type().is_in(types)))),
        )
        .to_owned();
    #[allow(clippy::type_complexity)]
    let file_stats: Vec<(i64, i64, i64, Option<String>, Option<String>, Option<i64>)> =
        tx.fetch_all(&file_stats_query).await?;
    let updates = file_stats
        .into_iter()
        .filter_map(|(file_id, table_id, column_id, min, max, mapping_id)| {
            let types = &column_types[&(table_id, column_id)];
            let is_retyped = |bound: &Option<String>| {
                bound
                    .as_deref()
                    .is_some_and(|bound| types.is_retyped(bound, mapping_id.is_some()))
            };
            let (clear_min, clear_max) = (is_retyped(&min), is_retyped(&max));
            (clear_min || clear_max).then(|| {
                (
                    [file_id.into(), column_id.into()],
                    [
                        min.filter(|_| !clear_min).into(),
                        max.filter(|_| !clear_max).into(),
                    ],
                )
            })
        })
        .collect();
    use ducklake_file_column_stats::Column as FileColumn;
    tx.update_rows(
        ducklake_file_column_stats::Table,
        [FileColumn::DataFileId, FileColumn::ColumnId],
        [FileColumn::MinValue, FileColumn::MaxValue],
        updates,
        SpecVersion::V1_1,
    )
    .await?;

    // Clear the table bounds which were merged from these bounds, they may hide larger values
    let added_tables_query = Query::select()
        .distinct()
        .column("table_id")
        .from("ducklake_data_file")
        .and_where(Expr::col("mapping_id").is_not_null())
        .to_owned();
    let added_tables: Vec<(i64,)> = tx.fetch_all(&added_tables_query).await?;
    let added_tables: HashSet<_> = added_tables.into_iter().map(|(id,)| id).collect();
    let cleared_columns: Vec<_> = column_types
        .iter()
        .filter(|((table_id, _), types)| types.may_be_retyped(added_tables.contains(table_id)))
        .map(|(&(table_id, column_id), _)| [table_id.into(), column_id.into()])
        .collect();
    use ducklake_table_column_stats::Column as TableColumn;
    let null = || Value::String(None);
    tx.update_matching_rows(
        ducklake_table_column_stats::Table,
        [TableColumn::TableId, TableColumn::ColumnId],
        &cleared_columns,
        [
            (TableColumn::MinValue, null()),
            (TableColumn::MaxValue, null()),
        ],
        Condition::all(),
    )
    .await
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
    bound.split_once('.').map_or(0, |(_, fraction)| {
        fraction.bytes().take_while(u8::is_ascii_digit).count()
    })
}

/* --------------------------------------------------------------------------------------------- */
/*                                             TESTS                                             */
/* --------------------------------------------------------------------------------------------- */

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
    fn test_fractional_digits(#[case] bound: &str, #[case] expected: usize) {
        assert_eq!(fractional_digits(bound), expected);
    }
}
