use std::borrow::Cow;
use std::collections::HashMap;

use itertools::Itertools;
use sea_query::{Asterisk, ExprTrait, Query};

use super::*;
use crate::db::sea_query_ext::CreatableEntity;
use crate::spec::*;
use crate::{db, io};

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

impl Catalog {
    /// Create a new, empty catalog.
    ///
    /// This is reserved for unit testing. Consumers should always use `Catalog::load`.
    pub(crate) fn new() -> Self {
        Self {
            schema_arena: Arena::new(),
            table_arena: Arena::new(),
            view_arena: Arena::new(),
            macro_arena: Arena::new(),
            schemas: HashMap::new(),
        }
    }

    /// Load the current catalog from the DuckLake catalog database referenced by the pool, at the
    /// given snapshot.
    pub(crate) async fn load(
        pool: &db::Pool,
        spec_version: SpecVersion,
        snapshot_id: i64,
    ) -> DucklakeResult<Self> {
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

        #[allow(clippy::type_complexity)]
        let (
            fetched_schemas,
            fetched_tables,
            fetched_views,
            fetched_macros,
            fetched_macro_impls,
            fetched_macro_parameters,
            fetched_columns,
            fetched_tags,
            fetched_column_tags,
            fetched_view_column_tags,
            fetched_partition_infos,
            fetched_partition_columns,
            fetched_sort_infos,
            fetched_sort_expressions,
        ): (
            Vec<DucklakeSchema>,
            Vec<DucklakeTable>,
            Vec<DucklakeView>,
            Vec<DucklakeMacro>,
            Vec<DucklakeMacroImpl>,
            Vec<DucklakeMacroParameters>,
            Vec<DucklakeColumn>,
            Vec<DucklakeTag>,
            Vec<DucklakeColumnTag>,
            Vec<DucklakeViewColumnTag>,
            Vec<DucklakePartitionInfo>,
            Vec<DucklakePartitionColumn>,
            Vec<DucklakeSortInfo>,
            Vec<DucklakeSortExpression>,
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

        // Group all relevant data by the keys we need to filter by below. This avoids a bunch
        // of linear searches and memcopies later on.
        let mut grouped_columns = fetched_columns
            .into_iter()
            .into_group_map_by(|c| c.table_id);
        let mut grouped_tags = fetched_tags.into_iter().into_group_map_by(|t| t.object_id);
        let mut grouped_view_column_tags: HashMap<i64, HashMap<String, crate::Tags>> =
            HashMap::new();
        for tag in fetched_view_column_tags {
            grouped_view_column_tags
                .entry(tag.view_id)
                .or_default()
                .entry(tag.column_name.clone())
                .or_default()
                .insert(tag.into());
        }
        let mut grouped_column_tags = fetched_column_tags
            .into_iter()
            .into_group_map_by(|ct| ct.table_id);
        let mut grouped_partition_infos = fetched_partition_infos
            .into_iter()
            .into_group_map_by(|pi| pi.table_id);
        let mut grouped_partition_columns = fetched_partition_columns
            .into_iter()
            .into_group_map_by(|pc| pc.table_id);
        let mut grouped_sort_infos = fetched_sort_infos
            .into_iter()
            .into_group_map_by(|s| s.table_id);
        let mut grouped_sort_expressions = fetched_sort_expressions
            .into_iter()
            .into_group_map_by(|s| s.table_id);
        let mut grouped_macro_impls = fetched_macro_impls
            .into_iter()
            .into_group_map_by(|implementation| implementation.macro_id);
        let mut grouped_macro_parameters = fetched_macro_parameters
            .into_iter()
            .into_group_map_by(|parameter| (parameter.macro_id, parameter.impl_id));

        // Initialize a new catalog and populate it with the fetched data
        let mut catalog = Catalog::new();
        catalog.set_schemas(fetched_schemas);
        catalog.set_tables(
            fetched_tables,
            &mut grouped_columns,
            &mut grouped_column_tags,
            &mut grouped_partition_infos,
            &mut grouped_partition_columns,
            &mut grouped_sort_infos,
            &mut grouped_sort_expressions,
            &mut grouped_tags,
        )?;
        catalog.set_views(
            fetched_views,
            &mut grouped_tags,
            &mut grouped_view_column_tags,
        )?;
        catalog.set_macros(
            fetched_macros,
            &mut grouped_macro_impls,
            &mut grouped_macro_parameters,
        )?;

        Ok(catalog)
    }

    fn set_schemas(&mut self, schemas: Vec<DucklakeSchema>) {
        let by_id: HashMap<i64, &DucklakeSchema> =
            schemas.iter().map(|s| (s.schema_id, s)).collect();
        for schema in &schemas {
            // Resolve the full name of the schema by following its parent schemas
            let mut components = vec![schema.schema_name.clone()];
            let mut current = schema;
            while let Some(parent_id) = current.parent_schema_id {
                current = by_id[&parent_id];
                components.push(current.schema_name.clone());
            }
            components.reverse();
            let name = crate::SchemaName::new(components);

            // 1) Create the catalog schema
            let catalog_schema = CatalogSchema {
                id: Some(schema.schema_id),
                name: name.clone(),
                tables: HashMap::new(),
                views: HashMap::new(),
                macros: HashMap::new(),
                path: io::DucklakePath::new(
                    &default_empty_string(&schema.path, || format!("{}/", schema.schema_name)),
                    schema.path_is_relative,
                ),
            };

            // 2) Add the schema to the catalog
            let idx = self
                .schema_arena
                .push(catalog_schema, Some(schema.schema_id));
            self.schemas.insert(name, idx);
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn set_tables(
        &mut self,
        tables: Vec<DucklakeTable>,
        columns: &mut HashMap<i64, Vec<DucklakeColumn>>,
        column_tags: &mut HashMap<i64, Vec<DucklakeColumnTag>>,
        partition_infos: &mut HashMap<i64, Vec<DucklakePartitionInfo>>,
        partition_columns: &mut HashMap<i64, Vec<DucklakePartitionColumn>>,
        sort_infos: &mut HashMap<i64, Vec<DucklakeSortInfo>>,
        sort_expressions: &mut HashMap<i64, Vec<DucklakeSortExpression>>,
        tags: &mut HashMap<i64, Vec<DucklakeTag>>,
    ) -> DucklakeResult<()> {
        for table in tables {
            let table_name = table.table_name;

            // 1) Get the schema this table belongs to
            let schema = self
                .schema(table.schema_id)
                .expect("table references the ID of non-existent schema");

            // 2) Collect the columns for this table along with their tags
            let table_columns = columns.remove(&table.table_id).unwrap_or_default();
            let table_column_tags = column_tags.remove(&table.table_id).unwrap_or_default();
            let table_columns = CatalogColumns::from_ducklake(table_columns, table_column_tags)?;

            // 3) Collect the partition info for this table
            let mut table_partition_info =
                partition_infos.remove(&table.table_id).unwrap_or_default();
            if table_partition_info.len() > 1 {
                return Err(DucklakeError::InvalidPartitions(format!(
                    "expected at most one partition for table {table_name} but found {}",
                    table_partition_info.len()
                )));
            }
            let table_partition = if let Some(partition_info) = table_partition_info.pop() {
                let table_partition_columns: Vec<_> = partition_columns
                    .remove(&table.table_id)
                    .map(|cols| {
                        cols.into_iter()
                            .filter(|col| col.partition_id == partition_info.partition_id)
                            .collect()
                    })
                    .unwrap_or_default();
                if table_partition_columns.is_empty() {
                    return Err(DucklakeError::InvalidPartitions(format!(
                        "partition info exists for table {table_name} but no partition columns found"
                    )));
                }
                Some(CatalogTablePartition::from_ducklake(
                    partition_info,
                    table_partition_columns,
                    &table_columns,
                )?)
            } else {
                None
            };

            let mut table_sort_infos = sort_infos.remove(&table.table_id).unwrap_or_default();
            if table_sort_infos.len() > 1 {
                return Err(DucklakeError::InvalidChanges(format!(
                    "expected at most one active sort for table {table_name}"
                )));
            }
            let table_sort_info = if let Some(info) = table_sort_infos.pop() {
                let expressions = sort_expressions
                    .remove(&table.table_id)
                    .unwrap_or_default()
                    .into_iter()
                    .filter(|expr| expr.sort_id == info.sort_id)
                    .collect();
                Some(CatalogTableSortInfo::from_ducklake(
                    info,
                    expressions,
                    &table_columns,
                )?)
            } else {
                None
            };

            // 4) Construct the full table catalog object
            let catalog_table = CatalogTable {
                id: Some(table.table_id),
                name: crate::QualifiedName {
                    schema: schema.name().clone(),
                    name: table_name.clone(),
                },
                columns: table_columns,
                partition: table_partition,
                sort_info: table_sort_info,
                tags: tags
                    .remove(&table.table_id)
                    .map(|v| v.into_iter().map(crate::Tag::from).collect())
                    .unwrap_or_default(),
                path: io::DucklakePath::new(
                    &default_empty_string(&table.path, || format!("{}/", table_name)),
                    table.path_is_relative,
                ),
            };

            // 5) Add the table to the catalog
            let arena_idx = self.table_arena.push(catalog_table, Some(table.table_id));
            self.schema_mut(table.schema_id)
                .unwrap() // SAFETY: we already verified existence above
                .inner_mut()
                .tables
                .insert(table_name, arena_idx);
        }
        Ok(())
    }

    fn set_views(
        &mut self,
        views: Vec<DucklakeView>,
        tags: &mut HashMap<i64, Vec<DucklakeTag>>,
        column_tags: &mut HashMap<i64, HashMap<String, crate::Tags>>,
    ) -> DucklakeResult<()> {
        for view in views {
            let view_name = view.view_name;

            // 1) Get the schema this view belongs to
            let schema = self
                .schema(view.schema_id)
                .expect("view references the ID of non-existent schema");

            // 2) Construct the full view catalog object
            let catalog_view = CatalogView {
                id: Some(view.view_id),
                name: crate::QualifiedName {
                    schema: schema.name().clone(),
                    name: view_name.clone(),
                },
                sql: view.sql,
                dialect: view.dialect,
                column_aliases: view
                    .column_aliases
                    .as_deref()
                    .filter(|aliases| !aliases.is_empty())
                    .map(|aliases| {
                        crate::utils::parse_identifier_list(aliases)
                            .expect("column_aliases must be a list of quoted identifiers")
                    }),
                tags: tags
                    .remove(&view.view_id)
                    .map(|v| v.into_iter().map(crate::Tag::from).collect())
                    .unwrap_or_default(),
                column_tags: column_tags.remove(&view.view_id).unwrap_or_default(),
            };

            // 3) Add the view to the catalog
            let arena_idx = self.view_arena.push(catalog_view, Some(view.view_id));
            self.schema_mut(view.schema_id)
                .unwrap() // SAFETY: we already verified existence above
                .inner_mut()
                .views
                .insert(view_name, arena_idx);
        }
        Ok(())
    }

    fn set_macros(
        &mut self,
        macros: Vec<DucklakeMacro>,
        implementations: &mut HashMap<i64, Vec<DucklakeMacroImpl>>,
        parameters: &mut HashMap<(i64, i64), Vec<DucklakeMacroParameters>>,
    ) -> DucklakeResult<()> {
        for macro_ in macros {
            // 1) Get the schema this macro belongs to
            let schema = self
                .schema(macro_.schema_id)
                .expect("macro references the ID of a non-existent schema");

            // 2) Construct the full macro catalog object
            let catalog_macro = CatalogMacro::from_ducklake(
                macro_.macro_id,
                crate::QualifiedName {
                    schema: schema.name().clone(),
                    name: macro_.macro_name.clone(),
                },
                implementations.remove(&macro_.macro_id).unwrap_or_default(),
                parameters,
            )?;

            // 3) Add the macro to the catalog
            let macro_type = catalog_macro.macro_type;
            let arena_idx = self.macro_arena.push(catalog_macro, Some(macro_.macro_id));
            self.schema_mut(macro_.schema_id)
                .unwrap() // SAFETY: we already verified existence above
                .inner_mut()
                .macros
                .insert(
                    (macro_.macro_name.to_ascii_lowercase(), macro_type),
                    arena_idx,
                );
        }
        Ok(())
    }
}

fn default_empty_string(s: &str, on_empty: impl FnOnce() -> String) -> Cow<'_, str> {
    if s.is_empty() {
        Cow::Owned(on_empty())
    } else {
        Cow::Borrowed(s)
    }
}

/* ----------------------------------------- ON-DEMAND ----------------------------------------- */

impl Catalog {
    pub(super) async fn load_next_column_id(
        &self,
        pool: &db::Pool,
        table_id: i64,
    ) -> DucklakeResult<i64> {
        let query = Query::select()
            .expr(ducklake_column::Column::ColumnId.col().max())
            .from(ducklake_column::Table)
            .and_where(ducklake_column::Column::TableId.col().eq(table_id))
            .to_owned();
        let (max_col,): (i64,) = pool.fetch_one(&query).await?;
        Ok(max_col + 1)
    }
}

/* ------------------------------------------- UTILS ------------------------------------------- */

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
