use std::fmt::Display;
use std::str::FromStr;

use ducklake_macros::visibility_if;
use sqlparser::ast::ObjectName;

use crate::utils::{format_identifier, format_path, parse_identifier, parse_path};
use crate::{DucklakeError, DucklakeResult};

/* ------------------------------------------- SCHEMA ------------------------------------------ */

/// Convenience trait alias for any type that can be converted into a [`SchemaName`].
pub trait IntoSchemaName: TryInto<SchemaName, Error: Into<DucklakeError>> {}
impl<T: TryInto<SchemaName, Error: Into<DucklakeError>>> IntoSchemaName for T {}

/// Path to a schema, consisting of the name of a top-level schema and the names of zero or more
/// nested schemas.
///
/// When parsed from a string, the path is split at dots which are not enclosed in double quotes:
/// `a.b` refers to schema `b` nested in schema `a` while `"a.b"` refers to the top-level schema
/// named `a.b`. Unquoted components are taken verbatim (e.g. `my-schema`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SchemaName(Vec<String>);

impl SchemaName {
    /// Create a new schema name from its (non-empty) components.
    pub fn new(components: Vec<String>) -> Self {
        Self(components)
    }

    /// The name of the default schema.
    pub fn main() -> Self {
        Self::named("main")
    }

    /// Create a new schema name referencing the top-level schema with the provided name.
    pub fn named(name: &str) -> Self {
        Self(vec![name.to_string()])
    }

    /// The components of the schema name, starting with the name of the top-level schema.
    pub fn components(&self) -> &[String] {
        &self.0
    }

    /// The name of the schema within its parent, i.e. the last component of the schema name.
    pub fn leaf(&self) -> &str {
        self.0.last().expect("schema names are never empty")
    }

    /// The name of the parent schema if the schema is nested.
    pub fn parent(&self) -> Option<SchemaName> {
        (self.0.len() > 1).then(|| Self(self.0[..self.0.len() - 1].to_vec()))
    }

    /// Whether the schema is nested in another schema.
    pub fn is_nested(&self) -> bool {
        self.0.len() > 1
    }

    /// Whether this schema is (transitively) nested in the provided schema.
    pub fn is_descendant_of(&self, other: &SchemaName) -> bool {
        self.0.len() > other.0.len() && self.0.starts_with(&other.0)
    }

    /// Whether the schema name equals the provided one, ignoring ASCII case.
    pub(crate) fn eq_ignore_ascii_case(&self, other: &SchemaName) -> bool {
        self.0.len() == other.0.len()
            && self
                .0
                .iter()
                .zip(&other.0)
                .all(|(a, b)| a.eq_ignore_ascii_case(b))
    }

    /// Format the schema name as a path, quoting only those components which contain dots or
    /// start with a double quote.
    pub fn to_unquoted_string(&self) -> String {
        format_path(&self.0)
    }
}

impl TryFrom<&str> for SchemaName {
    type Error = DucklakeError;

    fn try_from(s: &str) -> DucklakeResult<Self> {
        s.parse()
    }
}

impl TryFrom<&String> for SchemaName {
    type Error = DucklakeError;

    fn try_from(s: &String) -> DucklakeResult<Self> {
        s.parse()
    }
}

impl TryFrom<String> for SchemaName {
    type Error = DucklakeError;

    fn try_from(s: String) -> DucklakeResult<Self> {
        s.parse()
    }
}

impl From<&SchemaName> for SchemaName {
    fn from(name: &SchemaName) -> Self {
        name.clone()
    }
}

impl FromStr for SchemaName {
    type Err = crate::DucklakeError;

    fn from_str(s: &str) -> DucklakeResult<Self> {
        parse_path(s)
            .map(Self)
            .ok_or_else(|| DucklakeError::InvalidSchemaName {
                name: s.into(),
                reason: "expected non-empty schema names separated by dots (potentially escaped \
                         via \")",
            })
    }
}

impl Display for SchemaName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&format_identifier(&self.0))
    }
}

/* ------------------------------------------- OBJECT ------------------------------------------ */

/// Fully-qualified name of an object, consisting of a schema and an object name.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct QualifiedName {
    /// The name of the schema containing the object.
    pub schema: SchemaName,
    /// The name of the object within its schema.
    pub name: String,
}

impl QualifiedName {
    /// Create a qualified name from a SQL object name, resolving an unqualified name against the
    /// provided default schema.
    #[visibility_if(feature = "python", pub)]
    pub(crate) fn from_object_name(
        name: &ObjectName,
        default_schema: &SchemaName,
    ) -> Option<Self> {
        match name.0.as_slice() {
            [name] => Some(Self {
                schema: default_schema.clone(),
                name: name.as_ident()?.value.clone(),
            }),
            [schema @ .., name] => Some(Self {
                schema: SchemaName(
                    schema
                        .iter()
                        .map(|part| Some(part.as_ident()?.value.clone()))
                        .collect::<Option<_>>()?,
                ),
                name: name.as_ident()?.value.clone(),
            }),
            [] => None,
        }
    }
}

impl TryFrom<&str> for QualifiedName {
    type Error = DucklakeError;

    fn try_from(s: &str) -> DucklakeResult<Self> {
        s.parse()
    }
}

impl TryFrom<&String> for QualifiedName {
    type Error = DucklakeError;

    fn try_from(s: &String) -> DucklakeResult<Self> {
        s.parse()
    }
}

impl TryFrom<String> for QualifiedName {
    type Error = DucklakeError;

    fn try_from(s: String) -> DucklakeResult<Self> {
        s.parse()
    }
}

impl FromStr for QualifiedName {
    type Err = crate::DucklakeError;

    fn from_str(s: &str) -> DucklakeResult<Self> {
        if let Some(mut components) = parse_identifier(s)
            && let Some(name) = components.pop()
        {
            let schema = if components.is_empty() {
                SchemaName::main()
            } else {
                SchemaName(components)
            };
            return Ok(QualifiedName { schema, name });
        }
        Err(DucklakeError::InvalidQualifiedName {
            name: s.into(),
            reason: "expected format 'name' or 'schema.name' with arbitrarily nested schemas \
                     (potentially escaped via \")",
        })
    }
}

impl Display for QualifiedName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut components = self.schema.components().iter().collect::<Vec<_>>();
        components.push(&self.name);
        f.write_str(&format_identifier(&components))
    }
}

/* ------------------------------------------- COLUMN ------------------------------------------ */

/// Convenience trait alias for any type that can be converted into a [`ColumnName`].
pub trait IntoColumnName: TryInto<ColumnName, Error: Into<DucklakeError>> {}
impl<T: TryInto<ColumnName, Error: Into<DucklakeError>>> IntoColumnName for T {}

/// Path to a column in a table, consisting of a top-level column name and zero or more nested
/// component names.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Default)]
#[repr(transparent)]
pub struct ColumnName(pub Vec<String>);

impl ColumnName {
    /// Create a new column name referencing the top-level column with the provided name.
    pub fn named(name: &str) -> Self {
        ColumnName(vec![name.to_string()])
    }

    /// Append a nested component to the column name and return the resulting column name.
    pub fn add_component(&self, component: &str) -> Self {
        let mut vec = Vec::with_capacity(self.0.len() + 1);
        vec.extend_from_slice(&self.0);
        vec.push(component.to_string());
        ColumnName(vec)
    }
}

impl TryFrom<&str> for ColumnName {
    type Error = DucklakeError;

    fn try_from(s: &str) -> DucklakeResult<Self> {
        s.parse()
    }
}

impl TryFrom<&String> for ColumnName {
    type Error = DucklakeError;

    fn try_from(s: &String) -> DucklakeResult<Self> {
        s.parse()
    }
}

impl TryFrom<String> for ColumnName {
    type Error = DucklakeError;

    fn try_from(s: String) -> DucklakeResult<Self> {
        s.parse()
    }
}

impl From<&[String]> for ColumnName {
    fn from(v: &[String]) -> Self {
        ColumnName(v.to_vec())
    }
}

impl From<Vec<String>> for ColumnName {
    fn from(v: Vec<String>) -> Self {
        ColumnName(v)
    }
}

impl AsRef<[String]> for ColumnName {
    fn as_ref(&self) -> &[String] {
        &self.0
    }
}

impl FromStr for ColumnName {
    type Err = crate::DucklakeError;

    fn from_str(s: &str) -> DucklakeResult<Self> {
        if let Some(components) = parse_identifier(s)
            && !components.is_empty()
        {
            return Ok(ColumnName(components));
        }
        Err(DucklakeError::InvalidColumnName {
            name: s.into(),
            reason: "expected format 'column' or 'struct_column.nested_column' (with arbitrary nesting and potentially escaped via \")",
        })
    }
}

impl Display for ColumnName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&format_identifier(&self.0))
    }
}

/* --------------------------------------------------------------------------------------------- */
/*                                             TESTS                                             */
/* --------------------------------------------------------------------------------------------- */

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    #[case("users", vec!["main"], "users")]
    #[case("my_table", vec!["main"], "my_table")]
    #[case("_table123", vec!["main"], "_table123")]
    #[case("\"users\"", vec!["main"], "users")]
    #[case("\"my table\"", vec!["main"], "my table")]
    #[case("\"table\"\"with\"\"quotes\"", vec!["main"], "table\"with\"quotes")]
    #[case("schema.table", vec!["schema"], "table")]
    #[case("my_schema.my_table", vec!["my_schema"], "my_table")]
    #[case("\"schema\".\"table\"", vec!["schema"], "table")]
    #[case("\"my schema\".\"my table\"", vec!["my schema"], "my table")]
    #[case("\"schema\"\"x\".\"table\"\"y\"", vec!["schema\"x"], "table\"y")]
    #[case("a.b.c", vec!["a", "b"], "c")]
    #[case("\"a.b\".\"c\"", vec!["a.b"], "c")]
    #[case("\"a\".\"b\".\"c\".\"d\"", vec!["a", "b", "c"], "d")]
    fn test_qualified_name_parsing(
        #[case] input: &str,
        #[case] expected_schema: Vec<&str>,
        #[case] expected_name: &str,
    ) {
        let table: QualifiedName = input.parse().unwrap();
        assert_eq!(table.schema.components(), expected_schema);
        assert_eq!(table.name, expected_name);
    }

    #[rstest]
    #[case("main", vec!["main"])]
    #[case("sales.europe", vec!["sales", "europe"])]
    #[case("\"sales.europe\"", vec!["sales.europe"])]
    #[case("my-schema", vec!["my-schema"])]
    #[case("my schema", vec!["my schema"])]
    #[case("sales.my-region", vec!["sales", "my-region"])]
    #[case("\"a\"\"b\".c", vec!["a\"b", "c"])]
    #[case("with\"quote", vec!["with\"quote"])]
    fn test_schema_name_parsing(#[case] input: &str, #[case] expected: Vec<&str>) {
        let schema: SchemaName = input.parse().unwrap();
        assert_eq!(schema.components(), expected);
        assert_eq!(
            schema.to_unquoted_string().parse::<SchemaName>().unwrap(),
            schema
        );
    }

    #[rstest]
    #[case("")]
    #[case("a..b")]
    #[case("a.")]
    #[case("\"a")]
    #[case("\"a\"b")]
    #[case("\"\"")]
    fn test_schema_name_parsing_invalid(#[case] input: &str) {
        assert!(input.parse::<SchemaName>().is_err());
    }

    #[rstest]
    #[case(vec!["main"], "main", "\"main\"")]
    #[case(vec!["sales", "europe"], "sales.europe", "\"sales\".\"europe\"")]
    #[case(vec!["sales.europe"], "\"sales.europe\"", "\"sales.europe\"")]
    #[case(vec!["a", "b c"], "a.b c", "\"a\".\"b c\"")]
    #[case(vec!["my-schema"], "my-schema", "\"my-schema\"")]
    #[case(vec!["\"x"], "\"\"\"x\"", "\"\"\"x\"")]
    fn test_schema_name_display(
        #[case] components: Vec<&str>,
        #[case] expected_unquoted: &str,
        #[case] expected: &str,
    ) {
        let schema = SchemaName::new(components.into_iter().map(String::from).collect());
        assert_eq!(schema.to_unquoted_string(), expected_unquoted);
        assert_eq!(schema.to_string(), expected);
    }

    #[rstest]
    #[case("main", "users", "\"main\".\"users\"")]
    #[case("my_schema", "my_table", "\"my_schema\".\"my_table\"")]
    #[case(
        "schema with spaces",
        "table with spaces",
        "\"schema with spaces\".\"table with spaces\""
    )]
    #[case("schema\"x", "table\"y", "\"schema\"\"x\".\"table\"\"y\"")]
    fn test_qualified_name_display(
        #[case] schema: &str,
        #[case] name: &str,
        #[case] expected: &str,
    ) {
        let table = QualifiedName {
            schema: SchemaName::named(schema),
            name: name.to_string(),
        };
        assert_eq!(table.to_string(), expected);
    }
}
