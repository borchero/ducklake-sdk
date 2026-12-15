use std::borrow::Cow;
use std::collections::HashMap;

use itertools::Itertools;

use super::*;
use crate::io;
use crate::spec::*;
use crate::store::{CatalogEntities, CatalogStore};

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

    /// Load the catalog at the given snapshot from the provided catalog store.
    pub(crate) async fn load(store: &dyn CatalogStore, snapshot_id: i64) -> DucklakeResult<Self> {
        let CatalogEntities {
            schemas: fetched_schemas,
            tables: fetched_tables,
            views: fetched_views,
            macros: fetched_macros,
            macro_impls: fetched_macro_impls,
            macro_parameters: fetched_macro_parameters,
            columns: fetched_columns,
            tags: fetched_tags,
            column_tags: fetched_column_tags,
            view_column_tags: fetched_view_column_tags,
            partition_infos: fetched_partition_infos,
            partition_columns: fetched_partition_columns,
            sort_infos: fetched_sort_infos,
            sort_expressions: fetched_sort_expressions,
        } = store.catalog_entities(snapshot_id).await?;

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
            let name = crate::QualifiedName::new(components);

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
                name: schema.name().child(&table_name),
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
                name: schema.name().child(&view_name),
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
                schema.name().child(&macro_.macro_name),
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
