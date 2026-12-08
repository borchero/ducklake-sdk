use super::changes::Change;
use super::{IfExistsStrategy, Transaction};
use crate::{DucklakeError, DucklakeResult, io};

impl<'a> Transaction<'a> {
    /// Create a new schema in the catalog.
    pub fn create_schema(
        &mut self,
        name: &str,
        path: Option<String>,
        if_exists: IfExistsStrategy,
    ) -> DucklakeResult<()> {
        // If the schema already exists and the strategy is specified accordingly, simply
        // return without making any changes
        if matches!(if_exists, IfExistsStrategy::Skip) && self.catalog().schema(name).is_ok() {
            return Ok(());
        }

        let path: io::DucklakePath = path.unwrap_or_else(|| name.to_string()).parse()?;
        let path = path.ensure_directory();
        let schema_ref = self.catalog_mut().add_schema(name, path.clone())?;
        let change = Change::CreateSchema {
            schema_ref,
            name: name.to_string(),
            path,
        };
        self.changes.push(change);
        Ok(())
    }

    /// Delete an existing schema from the catalog, optionally deleting all of its tables and
    /// views.
    pub fn delete_schema(
        &mut self,
        name: &str,
        cascade: bool,
        if_not_exists: IfExistsStrategy,
    ) -> DucklakeResult<()> {
        // If the schema does not exist and the strategy is specified accordingly, simply
        // return without making any changes
        if matches!(if_not_exists, IfExistsStrategy::Skip) && self.catalog().schema(name).is_err()
        {
            return Ok(());
        }

        // NOTE: Nested schemas are hidden from the catalog and cannot be deleted along with their
        //  parent, deleting the parent would leave them (and their contents) dangling.
        if self.catalog().schema(name)?.has_nested_schemas() {
            return Err(DucklakeError::NestedSchemasUnsupported);
        }

        if cascade {
            for table_name in self.list_tables(Some(name))? {
                self.delete_table(table_name, IfExistsStrategy::Fail)?;
            }
            for view_name in self.list_views(Some(name))? {
                self.delete_view(view_name, IfExistsStrategy::Fail)?;
            }
            for (macro_name, macro_type) in self.list_macros(Some(name))? {
                self.delete_macro(macro_name, macro_type, IfExistsStrategy::Fail)?;
            }
        }

        let mut schema = self.catalog_mut().schema_mut(name)?;
        schema.delete()?;
        let change = Change::DeleteSchema {
            schema_ref: schema.ref_(),
        };
        self.changes.push(change);
        Ok(())
    }
}
