use std::borrow::Borrow;
use std::fmt::Display;
use std::str::FromStr;

use ducklake_macros::visibility_if;
use sqlparser::ast::ObjectName;

use crate::utils::{format_identifier, format_identifier_minimal, parse_identifier};
use crate::{DucklakeError, DucklakeResult};

/* --------------------------------------- QUALIFIED NAME -------------------------------------- */

/// Convenience trait alias for any type that can be converted into a [`QualifiedName`].
pub trait IntoQualifiedName: TryInto<QualifiedName, Error: Into<DucklakeError>> {}
impl<T: TryInto<QualifiedName, Error: Into<DucklakeError>>> IntoQualifiedName for T {}

/// Fully-qualified name of a schema or of an object (i.e. a table, view or macro) in a schema.
///
/// The name consists of one or more components: the name of a top-level schema, followed by the
/// names of zero or more nested schemas and, for objects, the name of the object. For example,
/// `sales.europe` refers to the schema `europe` nested in the top-level schema `sales` while
/// `sales.europe.revenue` refers to the object `revenue` in that schema. Referring to an object by
/// a single component (e.g. `revenue`) resolves it in the `main` schema.
///
/// When parsed from a string, components are separated by dots and may be quoted with double
/// quotes: `a.b` consists of the components `a` and `b` while `"a.b"` consists of the single
/// component `a.b`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct QualifiedName(Vec<String>);

impl QualifiedName {
    /// Create a new qualified name from its components.
    ///
    /// # Panics
    ///
    /// Panics if no components are provided.
    pub fn new(components: Vec<String>) -> Self {
        assert!(!components.is_empty(), "qualified names must not be empty");
        Self(components)
    }

    /// The name of the default schema.
    pub fn main() -> Self {
        Self::named("main")
    }

    /// Create a new qualified name consisting of a single component, i.e. referencing a
    /// top-level schema.
    pub fn named(name: &str) -> Self {
        Self(vec![name.to_string()])
    }

    /// The components of the qualified name, starting with the name of the top-level schema.
    pub fn components(&self) -> &[String] {
        &self.0
    }

    /// The name of the schema or object within its parent, i.e. the last component.
    pub fn name(&self) -> &str {
        self.0.last().expect("qualified names are never empty")
    }

    /// The components of the parent schema, i.e. all but the last component. This is empty for
    /// top-level schemas.
    pub fn parent(&self) -> &[String] {
        &self.0[..self.0.len() - 1]
    }

    /// Create the qualified name of the schema or object with the provided name within this
    /// schema.
    pub fn child(&self, name: &str) -> Self {
        let mut components = self.0.clone();
        components.push(name.to_string());
        Self(components)
    }

    /// Create the qualified name of the schema or object with the provided name within the same
    /// parent.
    pub fn with_name(&self, name: &str) -> Self {
        let mut components = self.0.clone();
        *components
            .last_mut()
            .expect("qualified names are never empty") = name.to_string();
        Self(components)
    }

    /// Whether this name is (transitively) nested in the provided name.
    pub fn is_descendant_of(&self, other: &QualifiedName) -> bool {
        self.0.len() > other.0.len() && self.0.starts_with(&other.0)
    }

    /// Whether the qualified name equals the provided one, ignoring ASCII case.
    pub(crate) fn eq_ignore_ascii_case(&self, other: &QualifiedName) -> bool {
        self.0.len() == other.0.len()
            && self
                .0
                .iter()
                .zip(&other.0)
                .all(|(a, b)| a.eq_ignore_ascii_case(b))
    }

    /// Format the qualified name, quoting only those components which require quoting.
    pub fn to_unquoted_string(&self) -> String {
        format_identifier_minimal(&self.0)
    }

    /// Convert the provided value into the name of an object (i.e. a table, view or macro),
    /// resolving a name with a single component in the `main` schema.
    pub(crate) fn object(name: impl IntoQualifiedName) -> DucklakeResult<Self> {
        let name: Self = name.try_into().map_err(Into::into)?;
        Ok(name.into_object())
    }

    /// Interpret this name as the name of an object (i.e. a table, view or macro), resolving a
    /// name with a single component in the `main` schema.
    #[visibility_if(feature = "python", pub)]
    pub(crate) fn into_object(self) -> Self {
        match self.0.len() {
            1 => Self::main().child(self.name()),
            _ => self,
        }
    }

    /// Create the name of an object from a SQL object name, resolving an unqualified name in the
    /// provided default schema.
    #[visibility_if(feature = "python", pub)]
    pub(crate) fn from_object_name(
        name: &ObjectName,
        default_schema: &QualifiedName,
    ) -> Option<Self> {
        let components = name
            .0
            .iter()
            .map(|part| Some(part.as_ident()?.value.clone()))
            .collect::<Option<Vec<_>>>()?;
        match components.as_slice() {
            [] => None,
            [name] => Some(default_schema.child(name)),
            _ => Some(Self(components)),
        }
    }
}

impl Borrow<[String]> for QualifiedName {
    fn borrow(&self) -> &[String] {
        &self.0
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

impl From<&QualifiedName> for QualifiedName {
    fn from(name: &QualifiedName) -> Self {
        name.clone()
    }
}

impl FromStr for QualifiedName {
    type Err = crate::DucklakeError;

    fn from_str(s: &str) -> DucklakeResult<Self> {
        parse_identifier(s)
            .filter(|components| !components.is_empty())
            .map(Self)
            .ok_or_else(|| DucklakeError::InvalidQualifiedName {
                name: s.into(),
                reason: "expected format 'name' or 'schema.name' with arbitrarily nested schemas \
                         (potentially escaped via \")",
            })
    }
}

impl Display for QualifiedName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&format_identifier(&self.0))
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
    #[case("users", vec!["users"])]
    #[case("_table123", vec!["_table123"])]
    #[case("\"my table\"", vec!["my table"])]
    #[case("\"table\"\"with\"\"quotes\"", vec!["table\"with\"quotes"])]
    #[case("schema.table", vec!["schema", "table"])]
    #[case("\"my schema\".\"my table\"", vec!["my schema", "my table"])]
    #[case("a.b.c", vec!["a", "b", "c"])]
    #[case("\"a.b\".c", vec!["a.b", "c"])]
    #[case("a.\"b-c\".d", vec!["a", "b-c", "d"])]
    fn test_qualified_name_parsing(#[case] input: &str, #[case] expected: Vec<&str>) {
        // Act
        let name: QualifiedName = input.parse().unwrap();

        // Assert
        assert_eq!(name.components(), expected);
    }

    #[rstest]
    #[case("")]
    #[case("a..b")]
    #[case("a.")]
    #[case("\"a")]
    #[case("\"a\"b")]
    #[case("\"\"")]
    #[case("my-schema")]
    #[case("my schema")]
    fn test_qualified_name_parsing_invalid(#[case] input: &str) {
        // Act
        let result = input.parse::<QualifiedName>();

        // Assert
        assert!(result.is_err());
    }

    #[rstest]
    #[case(vec!["main"], "main", "\"main\"")]
    #[case(vec!["sales", "europe"], "sales.europe", "\"sales\".\"europe\"")]
    #[case(vec!["sales.europe"], "\"sales.europe\"", "\"sales.europe\"")]
    #[case(vec!["a", "b c"], "a.\"b c\"", "\"a\".\"b c\"")]
    #[case(vec!["schema\"x", "table\"y"], "\"schema\"\"x\".\"table\"\"y\"", "\"schema\"\"x\".\"table\"\"y\"")]
    fn test_qualified_name_display(
        #[case] components: Vec<&str>,
        #[case] expected_unquoted: &str,
        #[case] expected: &str,
    ) {
        // Arrange
        let name = QualifiedName::new(components.into_iter().map(String::from).collect());

        // Act
        let unquoted = name.to_unquoted_string();
        let quoted = name.to_string();

        // Assert
        assert_eq!(unquoted, expected_unquoted);
        assert_eq!(quoted, expected);
        assert_eq!(unquoted.parse::<QualifiedName>().unwrap(), name);
        assert_eq!(quoted.parse::<QualifiedName>().unwrap(), name);
    }

    #[rstest]
    #[case("users", vec!["main", "users"])]
    #[case("analytics.users", vec!["analytics", "users"])]
    #[case("a.b.users", vec!["a", "b", "users"])]
    fn test_qualified_name_object(#[case] input: &str, #[case] expected: Vec<&str>) {
        // Act
        let name = QualifiedName::object(input).unwrap();

        // Assert
        assert_eq!(name.components(), expected);
    }

    #[rstest]
    #[case("a", vec![], "a")]
    #[case("a.b", vec!["a"], "b")]
    #[case("a.b.c", vec!["a", "b"], "c")]
    fn test_qualified_name_parent_and_name(
        #[case] input: &str,
        #[case] expected_parent: Vec<&str>,
        #[case] expected_name: &str,
    ) {
        // Act
        let name: QualifiedName = input.parse().unwrap();

        // Assert
        assert_eq!(name.parent(), expected_parent);
        assert_eq!(name.name(), expected_name);
    }
}
