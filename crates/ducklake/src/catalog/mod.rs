use std::collections::HashMap;

use crate::{DucklakeError, DucklakeResult, io};

mod arena;
mod load;
mod refs;
mod typedefs;
mod views;

use arena::{Arena, ArenaIdx};
pub(crate) use refs::{ColumnRef, MacroRef, SchemaRef, TableRef, ViewRef};
use typedefs::*;
pub(crate) use views::{SchemaView, TableView};

/// Point-in-time capture of the DuckLake schema. This includes all schemas, tables, their
/// columns, etc.
///
/// The catalog may be altered within a transaction, hence, this type exposes numerous methods to
/// modify the catalog. Entities (i.e. schemas/tables) which are created "locally" (i.e. within
/// the transaction) are not immediately assigned an ID. Hence, they can only be referred to by
/// their name as opposed to an entity ID.
#[derive(Debug, Clone)]
pub(crate) struct Catalog {
    // Storage of schemas.
    schema_arena: Arena<CatalogSchema>,
    // Storage of tables across schemas.
    table_arena: Arena<CatalogTable>,
    // Storage of views across schemas.
    view_arena: Arena<CatalogView>,
    // Storage of macros across schemas.
    macro_arena: Arena<CatalogMacro>,
    // Mapping from schema name to arena index for quick lookup by schema name.
    schemas: HashMap<crate::QualifiedName, ArenaIdx>,
}

/* ------------------------------------------- SCHEMA ------------------------------------------ */

impl Catalog {
    /// Insert a new schema with the given name as a pending schema.
    ///
    /// This method returns a reference to the newly created schema and errors if the schema
    /// already exists.
    pub(crate) fn add_schema(
        &mut self,
        name: &crate::QualifiedName,
        path: io::DucklakePath,
    ) -> DucklakeResult<SchemaRef> {
        // If the schema exists already, we need to raise some kind of error
        if self.schema(name).is_ok() {
            return Err(DucklakeError::schema_already_exists(name));
        }

        // If the schema does not yet exist, create a new pending schema
        let schema = CatalogSchema {
            id: None,
            name: name.clone(),
            tables: HashMap::new(),
            views: HashMap::new(),
            macros: HashMap::new(),
            path,
        };
        let idx = self.schema_arena.push(schema, None);
        self.schemas.insert(name.clone(), idx);
        Ok(idx.into())
    }
}

/* ------------------------------------------- MACRO ------------------------------------------- */

impl Catalog {
    /// Add a new macro with the given name as a pending macro.
    pub(crate) fn add_macro(
        &mut self,
        macro_: crate::MacroInfo,
    ) -> DucklakeResult<(SchemaRef, MacroRef)> {
        if let Ok(existing) = self.macro_((&macro_.name, macro_.macro_type)) {
            return Err(DucklakeError::macro_already_exists(existing.name()));
        }

        let catalog_macro = CatalogMacro {
            id: None,
            name: macro_.name.clone(),
            macro_type: macro_.macro_type,
            implementations: macro_.implementations,
        };
        let macro_idx = self.macro_arena.push(catalog_macro, None);

        let mut schema = self.schema_mut(macro_.name.parent())?;
        schema.inner_mut().macros.insert(
            (macro_.name.name().to_ascii_lowercase(), macro_.macro_type),
            macro_idx,
        );
        Ok((schema.ref_(), macro_idx.into()))
    }
}

/* ------------------------------------------- TABLE ------------------------------------------- */

impl Catalog {
    /// Add a new table with the given name as a pending table.
    ///
    /// This method returns references for all relevant entities associated with the insert:
    ///  - A reference to the schema the table was created in
    ///  - A reference to the newly created table
    ///  - References to all created columns (organized by root column)
    ///  - References to all created partition columns (if any)
    ///
    /// When transferring a table, preserve its schema's field IDs and use the supplied next
    /// column ID, which also accounts for dropped columns.
    ///
    /// Returns an error if the schema does not exist or the table already exists.
    #[allow(clippy::type_complexity)]
    pub(crate) fn add_table(
        &mut self,
        table: crate::TableInfo,
        path: io::DucklakePath,
        next_column_id: Option<i64>,
    ) -> DucklakeResult<(
        SchemaRef,
        TableRef,
        Vec<Vec<ColumnRef>>,
        Option<Vec<ColumnRef>>,
    )> {
        // If the table name exists already, we need to raise some kind of error
        if let Ok(table) = self.table(&table.name) {
            return Err(DucklakeError::table_already_exists(table.name()));
        }
        if let Ok(view) = self.view(&table.name) {
            return Err(DucklakeError::view_already_exists(view.name()));
        }

        // If the table does not yet exist, create a new pending table
        // NOTE: We might still return an error at this point as we didn't check explicitly
        //  above whether the schema exists. This is not an issue, however, as it's transparent to
        //  the caller.
        let columns = CatalogColumns::from_schema(table.schema, next_column_id);
        let partition = table
            .partitioning
            .map(|p| CatalogTablePartition::from_partition(p, &columns))
            .transpose()?;
        let sort_info = table
            .sort_info
            .map(|sort| CatalogTableSortInfo::from_sort_info(sort, &columns))
            .transpose()?;
        let catalog_table = CatalogTable {
            id: None,
            name: table.name.clone(),
            columns,
            partition: partition.clone(),
            sort_info,
            tags: table.tags,
            path,
        };
        let column_idxs = catalog_table.columns.root_column_indices();
        let table_idx = self.table_arena.push(catalog_table, None);

        let mut schema = self.schema_mut(table.name.parent())?;
        let catalog_schema = schema.inner_mut();
        catalog_schema
            .tables
            .insert(table.name.name().to_string(), table_idx);

        // Collect all references and return
        let column_refs = column_idxs
            .into_iter()
            .map(|idxs| {
                idxs.into_iter()
                    .map(|idx| (table_idx, idx).into())
                    .collect()
            })
            .collect();
        let partition_refs = partition.map(|p| {
            p.columns
                .iter()
                .map(|col| (table_idx, col.column).into())
                .collect()
        });
        Ok((schema.ref_(), table_idx.into(), column_refs, partition_refs))
    }
}

/* -------------------------------------------- VIEW ------------------------------------------- */

impl Catalog {
    /// Add a new view with the given name as a pending view.
    ///
    /// This method returns references for the schema the view was created in as well as the newly
    /// created view. Returns an error if the schema does not exist or the view already exists.
    pub(crate) fn add_view(
        &mut self,
        view: crate::ViewInfo,
    ) -> DucklakeResult<(SchemaRef, ViewRef)> {
        // If the view name exists already, we need to raise some kind of error
        if let Ok(view) = self.view(&view.name) {
            return Err(DucklakeError::view_already_exists(view.name()));
        }
        if let Ok(table) = self.table(&view.name) {
            return Err(DucklakeError::table_already_exists(table.name()));
        }

        // If the view does not yet exist, create a new pending view.
        // NOTE: We might still return an error at this point as we didn't check explicitly above
        //  whether the schema exists. This is not an issue, however, as it's transparent to the
        //  caller.
        let catalog_view = CatalogView {
            id: None,
            name: view.name.clone(),
            sql: view.sql,
            dialect: view.dialect,
            column_aliases: view.column_aliases,
            tags: view.tags,
            column_tags: view.column_tags,
        };
        let view_idx = self.view_arena.push(catalog_view, None);

        let mut schema = self.schema_mut(view.name.parent())?;
        schema
            .inner_mut()
            .views
            .insert(view.name.name().to_string(), view_idx);

        Ok((schema.ref_(), view_idx.into()))
    }
}
