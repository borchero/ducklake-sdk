use std::collections::{HashMap, HashSet};

use itertools::Itertools;

use super::changes::Change;
use super::{IfExistsStrategy, Transaction};
use crate::db::sea_query_ext::CreatableEntity;
use crate::spec::{DUCKDB_DIALECT, DucklakeViewColumnTag, SpecVersion, VersionedFeature};
use crate::{DucklakeError, DucklakeResult, QualifiedName, Tag, Tags, ViewInfo, view};

/* --------------------------------------------------------------------------------------------- */
/*                                           LIFECYCLE                                           */
/* --------------------------------------------------------------------------------------------- */

/* ------------------------------------------- CREATE ------------------------------------------ */

impl<'a> Transaction<'a> {
    /// Create a new view in the catalog.
    ///
    /// The provided SQL must be a single `SELECT` query (not a `CREATE VIEW` statement).
    /// Column tags are keyed by (case-insensitive) column name and are not validated against
    /// the view's query.
    pub fn create_view(
        &mut self,
        name: impl TryInto<QualifiedName, Error = impl Into<DucklakeError>>,
        sql: String,
        column_aliases: Option<Vec<String>>,
        tags: Option<Tags>,
        column_tags: Option<HashMap<String, Tags>>,
        if_exists: IfExistsStrategy,
    ) -> DucklakeResult<()> {
        let name = name.try_into().map_err(|e| e.into())?;

        // If the view already exists and the strategy is specified accordingly, simply
        // return without making any changes
        if matches!(if_exists, IfExistsStrategy::Skip) && self.catalog().view(&name).is_ok() {
            return Ok(());
        }

        // Validate that the provided SQL is a single SELECT query and normalize it
        let statement = view::parse_select_query(&sql, DUCKDB_DIALECT)?;
        let sql = format!("{statement:#}");
        let column_tags = self.validate_view_column_tags(column_tags.unwrap_or_default())?;

        // Insert the view into the catalog
        let tags = tags.unwrap_or_default();
        let dialect = DUCKDB_DIALECT.to_string();
        let info = ViewInfo {
            name: name.clone(),
            sql: sql.clone(),
            dialect: dialect.clone(),
            column_aliases: column_aliases.clone(),
            tags: tags.clone(),
            column_tags: column_tags.clone(),
        };
        let (schema_ref, view_ref) = self.catalog_mut().add_view(info)?;

        // Create the change object
        let change = Change::CreateView {
            schema_ref,
            view_ref,
            name,
            sql,
            dialect,
            column_aliases,
            tags,
            column_tags,
        };
        self.changes.push(change);
        Ok(())
    }

    /// Validate the column tags of a view to be created, dropping columns without tags.
    fn validate_view_column_tags(
        &self,
        column_tags: HashMap<String, Tags>,
    ) -> DucklakeResult<HashMap<String, Tags>> {
        let column_tags: HashMap<_, _> = column_tags
            .into_iter()
            .filter(|(_, tags)| !tags.is_empty())
            .collect();
        if column_tags.is_empty() {
            return Ok(column_tags);
        }
        self.spec_version.check_supports(&ViewColumnTags)?;

        // Like in DuckDB, column names are case-insensitive.
        let mut seen = HashSet::new();
        for column in column_tags.keys().sorted() {
            if !seen.insert(column.to_ascii_lowercase()) {
                return Err(DucklakeError::InvalidView {
                    reason: format!(
                        "tags are provided multiple times for column '{column}' (column names \
                         are case-insensitive)"
                    ),
                });
            }
        }
        Ok(column_tags)
    }
}

/* ------------------------------------------- DELETE ------------------------------------------ */

impl<'a> Transaction<'a> {
    /// Delete the view with the given name from the catalog.
    pub fn delete_view(
        &mut self,
        name: impl TryInto<QualifiedName, Error = impl Into<DucklakeError>>,
        if_not_exists: IfExistsStrategy,
    ) -> DucklakeResult<()> {
        let name = name.try_into().map_err(|e| e.into())?;
        // If the view does not exist and the strategy is specified accordingly, simply return
        // without making any changes
        if matches!(if_not_exists, IfExistsStrategy::Skip) && self.catalog().view(&name).is_err() {
            return Ok(());
        }

        let mut view = self.catalog_mut().view_mut(&name)?;
        view.delete();
        let change = Change::DeleteView {
            view_ref: view.ref_(),
        };
        self.changes.push(change);
        Ok(())
    }
}

/* ------------------------------------------- COLUMN ------------------------------------------ */

/// Tags on the columns of views, introduced in DuckLake v1.1.
struct ViewColumnTags;

impl VersionedFeature for ViewColumnTags {
    fn since(&self) -> SpecVersion {
        DucklakeViewColumnTag::SINCE
    }

    fn describe(&self) -> String {
        "tags on view columns".to_string()
    }
}

impl<'a> Transaction<'a> {
    /// Add a tag to a column of the view with the given name, overwriting any existing tag with
    /// the same key.
    ///
    /// The column is referenced by its (case-insensitive) name and is not validated against the
    /// view's query.
    pub fn add_view_column_tag(
        &mut self,
        name: impl TryInto<QualifiedName, Error = impl Into<DucklakeError>>,
        column: &str,
        key: &str,
        value: &str,
    ) -> DucklakeResult<()> {
        let name = name.try_into().map_err(|e| e.into())?;
        self.spec_version.check_supports(&ViewColumnTags)?;
        let tag = Tag {
            key: key.to_string(),
            value: value.to_string(),
        };
        let mut view = self.catalog_mut().view_mut(&name)?;
        let column = view.add_column_tag(column, tag.clone());
        let change = Change::AddViewColumnTag {
            view_ref: view.ref_(),
            column,
            tag,
        };
        self.changes.push(change);
        Ok(())
    }

    /// Remove a tag from a column of the view with the given name.
    pub fn remove_view_column_tag(
        &mut self,
        name: impl TryInto<QualifiedName, Error = impl Into<DucklakeError>>,
        column: &str,
        key: &str,
    ) -> DucklakeResult<()> {
        let name = name.try_into().map_err(|e| e.into())?;
        self.spec_version.check_supports(&ViewColumnTags)?;
        let mut view = self.catalog_mut().view_mut(&name)?;
        let column = view.remove_column_tag(column, key)?;
        let change = Change::RemoveViewColumnTag {
            view_ref: view.ref_(),
            column,
            key: key.to_string(),
        };
        self.changes.push(change);
        Ok(())
    }
}
