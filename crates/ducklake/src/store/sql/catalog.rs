use std::collections::HashSet;
use std::ops::Range;

use sea_query::{Asterisk, Expr, ExprTrait, JoinType, Order, Query};

use super::db;
use super::db::sea_query_ext::CreatableEntity;
use super::query_clauses::FilterForSnapshot;
use crate::DucklakeResult;
use crate::spec::*;
use crate::store::{CatalogEntities, ColumnMappings, MetadataScope};

macro_rules! snapshot_query {
    ($entity:ident, $snapshot_id:expr) => {
        Query::select()
            .column(Asterisk)
            .from($entity::Table)
            .filter_for_snapshot(
                $entity::Column::BeginSnapshot.col(),
                $entity::Column::EndSnapshot.col(),
                $snapshot_id,
            )
            .to_owned()
    };
}

// NOTE: DuckDB removes tags by recording them with a NULL value.
macro_rules! snapshot_query_tags {
    ($entity:ident, $snapshot_id:expr) => {
        snapshot_query!($entity, $snapshot_id)
            .and_where($entity::Column::Value.col().is_not_null())
            .to_owned()
    };
}

/* --------------------------------------------------------------------------------------------- */
/*                                            ENTITIES                                           */
/* --------------------------------------------------------------------------------------------- */

/// Load all catalog entities that exist in the provided snapshot.
pub(super) async fn entities(
    pool: &db::Pool,
    spec_version: SpecVersion,
    snapshot_id: i64,
) -> DucklakeResult<CatalogEntities> {
    // Fetch all relevant data in parallel. Since we're using snapshot filtering,
    // we don't need a transaction for consistency - each query filters by the same
    // snapshot_id which ensures we get a consistent view of the data.
    let schemas_query = snapshot_query!(ducklake_schema, snapshot_id);
    let tables_query = snapshot_query!(ducklake_table, snapshot_id);
    let views_query = snapshot_query!(ducklake_view, snapshot_id);
    let macros_query = snapshot_query!(ducklake_macro, snapshot_id);
    let active_macro_ids = macros_query
        .clone()
        .clear_selects()
        .column(ducklake_macro::Column::MacroId)
        .to_owned();
    let macro_impls_query = Query::select()
        .column(Asterisk)
        .from(ducklake_macro_impl::Table)
        .and_where(
            ducklake_macro_impl::Column::MacroId
                .col()
                .in_subquery(active_macro_ids.clone()),
        )
        .to_owned();
    let macro_parameters_query = Query::select()
        .column(Asterisk)
        .from(ducklake_macro_parameters::Table)
        .and_where(
            ducklake_macro_parameters::Column::MacroId
                .col()
                .in_subquery(active_macro_ids),
        )
        .to_owned();
    let columns_query = snapshot_query!(ducklake_column, snapshot_id);
    let tags_query = snapshot_query_tags!(ducklake_tag, snapshot_id);
    let column_tags_query = snapshot_query_tags!(ducklake_column_tag, snapshot_id);
    let view_column_tags_query = snapshot_query_tags!(ducklake_view_column_tag, snapshot_id);
    let partition_infos_query = snapshot_query!(ducklake_partition_info, snapshot_id);
    let partition_columns_query = Query::select()
        .column(Asterisk)
        .from(ducklake_partition_column::Table)
        .to_owned();
    let sort_infos_query = snapshot_query!(ducklake_sort_info, snapshot_id);
    let active_sort_ids = Query::select()
        .column(ducklake_sort_info::Column::SortId)
        .from(ducklake_sort_info::Table)
        .filter_for_snapshot(
            ducklake_sort_info::Column::BeginSnapshot.col(),
            ducklake_sort_info::Column::EndSnapshot.col(),
            snapshot_id,
        )
        .to_owned();
    let sort_expressions_query = Query::select()
        .column(Asterisk)
        .from(ducklake_sort_expression::Table)
        .and_where(
            ducklake_sort_expression::Column::SortId
                .col()
                .in_subquery(active_sort_ids),
        )
        .to_owned();

    let (
        schemas,
        tables,
        views,
        macros,
        macro_impls,
        macro_parameters,
        columns,
        tags,
        column_tags,
        view_column_tags,
        partition_infos,
        partition_columns,
        sort_infos,
        sort_expressions,
    ) = tokio::try_join!(
        pool.fetch_all(&schemas_query),
        pool.fetch_all(&tables_query),
        pool.fetch_all(&views_query),
        pool.fetch_all(&macros_query),
        pool.fetch_all(&macro_impls_query),
        pool.fetch_all(&macro_parameters_query),
        pool.fetch_all(&columns_query),
        pool.fetch_all(&tags_query),
        pool.fetch_all(&column_tags_query),
        fetch_all_since::<DucklakeViewColumnTag>(pool, spec_version, &view_column_tags_query),
        pool.fetch_all(&partition_infos_query),
        pool.fetch_all(&partition_columns_query),
        pool.fetch_all(&sort_infos_query),
        pool.fetch_all(&sort_expressions_query),
    )?;
    Ok(CatalogEntities {
        schemas,
        tables,
        views,
        macros,
        macro_impls,
        macro_parameters,
        columns,
        tags,
        column_tags,
        view_column_tags,
        partition_infos,
        partition_columns,
        sort_infos,
        sort_expressions,
    })
}

/// Fetch all rows of the entity selected by the provided query, or none if the entity's backing
/// table does not exist in the provided version of the specification.
async fn fetch_all_since<E: CreatableEntity + db::RowType>(
    pool: &db::Pool,
    spec_version: SpecVersion,
    query: &sea_query::SelectStatement,
) -> DucklakeResult<Vec<E>> {
    if E::SINCE <= spec_version {
        pool.fetch_all(query).await
    } else {
        Ok(Vec::new())
    }
}

/* --------------------------------------------------------------------------------------------- */
/*                                            COLUMNS                                            */
/* --------------------------------------------------------------------------------------------- */

pub(super) async fn next_column_id(pool: &db::Pool, table_id: i64) -> DucklakeResult<i64> {
    let query = Query::select()
        .expr(ducklake_column::Column::ColumnId.col().max())
        .from(ducklake_column::Table)
        .and_where(ducklake_column::Column::TableId.col().eq(table_id))
        .to_owned();
    let (max_col,): (i64,) = pool.fetch_one(&query).await?;
    Ok(max_col + 1)
}

pub(super) async fn column_history(
    pool: &db::Pool,
    table_id: i64,
) -> DucklakeResult<Vec<DucklakeColumn>> {
    let query = Query::select()
        .column(Asterisk)
        .from(ducklake_column::Table)
        .and_where(ducklake_column::Column::TableId.col().eq(table_id))
        .order_by(ducklake_column::Column::BeginSnapshot, Order::Desc)
        .to_owned();
    pool.fetch_all(&query).await
}

/* --------------------------------------------------------------------------------------------- */
/*                                         COLUMN MAPPINGS                                       */
/* --------------------------------------------------------------------------------------------- */

/// A `ducklake_column_mapping` row joined with one of its `ducklake_name_mapping` rows, if any:
/// the mapping's ID, table ID and type, followed by the name's column ID, source name, target
/// field ID, parent column and Hive partition flag.
type MappingRow = (
    i64,
    i64,
    Option<String>,
    Option<i64>,
    Option<String>,
    Option<i64>,
    Option<i64>,
    Option<bool>,
);

pub(super) async fn column_mappings(
    pool: &db::Pool,
    mapping_ids: Range<i64>,
) -> DucklakeResult<ColumnMappings> {
    use ducklake_column_mapping as mappings;
    use ducklake_name_mapping as names;

    // Filter by ID range rather than ID list to stay within bind parameter limits. A single
    // left join fetches the mappings along with their names, retaining empty mappings.
    let query = Query::select()
        .columns(
            [
                mappings::Column::MappingId,
                mappings::Column::TableId,
                mappings::Column::Type,
            ]
            .map(|column| (mappings::Table, column)),
        )
        .columns(
            [
                names::Column::ColumnId,
                names::Column::SourceName,
                names::Column::TargetFieldId,
                names::Column::ParentColumn,
                names::Column::IsPartition,
            ]
            .map(|column| (names::Table, column)),
        )
        .from(mappings::Table)
        .join(
            JoinType::LeftJoin,
            names::Table,
            Expr::col((mappings::Table, mappings::Column::MappingId))
                .equals((names::Table, names::Column::MappingId)),
        )
        .and_where(
            Expr::col((mappings::Table, mappings::Column::MappingId))
                .between(mapping_ids.start, mapping_ids.end - 1),
        )
        .to_owned();
    let rows: Vec<MappingRow> = pool.fetch_all(&query).await?;

    let mut mapping_ids = HashSet::new();
    let mut result = ColumnMappings {
        mappings: Vec::new(),
        names: Vec::new(),
    };
    for (
        mapping_id,
        table_id,
        r#type,
        column_id,
        source_name,
        target_field_id,
        parent_column,
        is_partition,
    ) in rows
    {
        if mapping_ids.insert(mapping_id) {
            result.mappings.push(DucklakeColumnMapping {
                mapping_id,
                table_id,
                r#type,
            });
        }
        if let Some(column_id) = column_id {
            result.names.push(DucklakeNameMapping {
                mapping_id,
                column_id,
                source_name,
                target_field_id,
                parent_column,
                is_partition,
            });
        }
    }
    Ok(result)
}

/* --------------------------------------------------------------------------------------------- */
/*                                            METADATA                                           */
/* --------------------------------------------------------------------------------------------- */

pub(super) async fn metadata(conn: &mut db::Connection) -> DucklakeResult<Vec<DucklakeMetadata>> {
    let query = Query::select()
        .column(Asterisk)
        .from(ducklake_metadata::Table)
        .to_owned();
    conn.fetch_all(&query).await
}

pub(super) async fn update_metadata(
    pool: &db::Pool,
    spec_version: SpecVersion,
    scope: MetadataScope,
    key: &str,
    value: Option<&str>,
) -> DucklakeResult<()> {
    let (scope, scope_id) = scope.to_entity();
    let mut tx = pool.begin().await?;

    // Delete existing entry
    let mut delete = Query::delete();
    delete
        .from_table(ducklake_metadata::Table)
        .and_where(ducklake_metadata::Column::Key.col().eq(key));
    if let Some(s) = scope {
        delete.and_where(ducklake_metadata::Column::Scope.col().eq(s));
    } else {
        delete.and_where(ducklake_metadata::Column::Scope.col().is_null());
    }
    if let Some(id) = scope_id {
        delete.and_where(ducklake_metadata::Column::ScopeId.col().eq(id));
    } else {
        delete.and_where(ducklake_metadata::Column::ScopeId.col().is_null());
    }
    tx.execute(&delete).await?;

    // Insert new entry if the update actually inserts a value
    if let Some(value) = value {
        tx.insert_entity(
            DucklakeMetadata {
                key: key.to_string(),
                value: value.to_string(),
                scope: scope.map(|s| s.to_string()),
                scope_id,
            },
            spec_version,
        )
        .await?;
    }

    tx.commit().await?;
    Ok(())
}
