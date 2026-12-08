use std::collections::HashMap;

use super::*;
use crate::io;

/// A schema in a catalog.
#[derive(Debug, Clone)]
pub(in crate::catalog) struct CatalogSchema {
    pub id: Option<i64>,
    pub name: String,
    pub tables: HashMap<String, ArenaIdx>,
    pub views: HashMap<String, ArenaIdx>,
    pub macros: HashMap<(String, crate::MacroType), ArenaIdx>,
    pub path: io::DucklakePath,
    /// Whether the schema contains nested schemas. Nested schemas (introduced in DuckLake v1.1)
    /// are not supported yet and hidden from the catalog.
    pub has_nested_schemas: bool,
}
