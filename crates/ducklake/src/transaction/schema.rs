use super::changes::Change;
use super::{IfExistsStrategy, Transaction};
use crate::db::sea_query_ext::EntityColumn;
use crate::spec::{SpecVersion, VersionedFeature, ducklake_schema};
use crate::{DucklakeResult, IntoQualifiedName, QualifiedName, db, io};

/// Schemas nested in other schemas, introduced in DuckLake v1.1.
struct NestedSchemas;

impl VersionedFeature for NestedSchemas {
    fn since(&self) -> SpecVersion {
        ducklake_schema::Column::ParentSchemaId.since()
    }

    fn describe(&self) -> String {
        "nested schemas".to_string()
    }
}

impl<'a> Transaction<'a> {
    /// Create a new schema in the catalog.
    ///
    /// A nested schema can be created by providing a dotted name (e.g. `sales.europe`) whose
    /// parent schema must already exist. If no path is provided, a top-level schema is stored
    /// in a directory named after the schema while a nested schema is stored in a directory
    /// named after its UUID.
    pub fn create_schema(
        &mut self,
        name: impl IntoQualifiedName,
        path: Option<String>,
        if_exists: IfExistsStrategy,
    ) -> DucklakeResult<()> {
        let name: QualifiedName = name.try_into().map_err(|e| e.into())?;

        // If the schema already exists and the strategy is specified accordingly, simply
        // return without making any changes
        if matches!(if_exists, IfExistsStrategy::Skip) && self.catalog().schema(&name).is_ok() {
            return Ok(());
        }
        let is_nested = !name.parent().is_empty();
        if is_nested {
            self.spec_version.check_supports(&NestedSchemas)?;
        }

        let parent_ref = match is_nested {
            true => Some(self.catalog().schema(name.parent())?.ref_()),
            false => None,
        };

        let uuid = db::UuidText::now_v7();
        let path = path.unwrap_or_else(|| match is_nested {
            true => uuid.0.to_string(),
            false => name.name().to_string(),
        });
        let path = path.parse::<io::DucklakePath>()?.ensure_directory();
        let schema_ref = self.catalog_mut().add_schema(&name, path.clone())?;
        let change = Change::CreateSchema {
            schema_ref,
            parent_ref,
            name,
            uuid,
            path,
        };
        self.changes.push(change);
        Ok(())
    }

    /// Delete an existing schema from the catalog, optionally deleting all of its tables,
    /// views, macros and nested schemas.
    pub fn delete_schema(
        &mut self,
        name: impl IntoQualifiedName,
        cascade: bool,
        if_not_exists: IfExistsStrategy,
    ) -> DucklakeResult<()> {
        let name: QualifiedName = name.try_into().map_err(|e| e.into())?;

        // If the schema does not exist and the strategy is specified accordingly, simply
        // return without making any changes
        if matches!(if_not_exists, IfExistsStrategy::Skip) && self.catalog().schema(&name).is_err()
        {
            return Ok(());
        }

        if !cascade {
            return self.delete_empty_schema(&name);
        }

        // Delete the most deeply nested schemas first such that each schema is empty once it is
        // deleted.
        let mut schemas = self.catalog().schema(&name)?.descendants();
        schemas.push(name);
        schemas.sort_by_key(|schema| std::cmp::Reverse(schema.components().len()));
        for schema in &schemas {
            self.delete_schema_contents(schema)?;
            self.delete_empty_schema(schema)?;
        }
        Ok(())
    }

    fn delete_schema_contents(&mut self, name: &QualifiedName) -> DucklakeResult<()> {
        for table_name in self.list_tables(Some(name))? {
            self.delete_table(table_name, IfExistsStrategy::Fail)?;
        }
        for view_name in self.list_views(Some(name))? {
            self.delete_view(view_name, IfExistsStrategy::Fail)?;
        }
        for (macro_name, macro_type) in self.list_macros(Some(name))? {
            self.delete_macro(macro_name, macro_type, IfExistsStrategy::Fail)?;
        }
        Ok(())
    }

    fn delete_empty_schema(&mut self, name: &QualifiedName) -> DucklakeResult<()> {
        let mut schema = self.catalog_mut().schema_mut(name)?;
        schema.delete()?;
        let change = Change::DeleteSchema {
            schema_ref: schema.ref_(),
        };
        self.changes.push(change);
        Ok(())
    }
}
