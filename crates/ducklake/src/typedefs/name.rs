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

/// Fully-qualified name of a schema or of an object (table, view or macro), given as the path of
/// its components starting at a top-level schema, e.g. `sales.europe.revenue`.
///
/// An object name with a single component refers to an object in the `main` schema.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct QualifiedName(Vec<String>);

impl QualifiedName {
    /// Create a new qualified name from its (non-empty) components.
    pub fn new(components: Vec<String>) -> Self {
        assert!(!components.is_empty(), "qualified names must not be empty");
        Self(components)
    }

    /// The name of the default schema.
    pub fn main() -> Self {
        Self::named("main")
    }

    /// Create a qualified name with a single component.
    pub fn named(name: &str) -> Self {
        Self(vec![name.to_string()])
    }

    /// The components, starting with the top-level schema.
    pub fn components(&self) -> &[String] {
        &self.0
    }

    /// The last component.
    pub fn name(&self) -> &str {
        self.0.last().expect("qualified names are never empty")
    }

    /// All but the last component, i.e. the path of the parent schema.
    pub fn parent(&self) -> &[String] {
        &self.0[..self.0.len() - 1]
    }

    /// The name of the parent schema, if any.
    pub fn parent_name(&self) -> Option<Self> {
        (self.0.len() > 1).then(|| Self(self.parent().to_vec()))
    }

    /// Append a component.
    pub fn child(&self, name: &str) -> Self {
        let mut components = Vec::with_capacity(self.0.len() + 1);
        components.extend_from_slice(&self.0);
        components.push(name.to_string());
        Self(components)
    }

    /// Replace the last component.
    pub fn with_name(&self, name: &str) -> Self {
        let mut result = Self(self.parent().to_vec());
        result.0.push(name.to_string());
        result
    }

    /// Replace the last component in place.
    pub fn set_name(&mut self, name: &str) {
        *self.0.last_mut().expect("qualified names are never empty") = name.to_string();
    }

    /// Whether this name is (transitively) nested in `other`.
    pub fn is_descendant_of(&self, other: &QualifiedName) -> bool {
        self.0.len() > other.0.len() && self.0.starts_with(&other.0)
    }

    /// Format the name, quoting only components that require it.
    pub fn to_unquoted_string(&self) -> String {
        format_identifier_minimal(&self.0)
    }

    /// Convert into an object name, see [`Self::into_object`].
    pub(crate) fn object(name: impl IntoQualifiedName) -> DucklakeResult<Self> {
        let name: Self = name.try_into().map_err(Into::into)?;
        Ok(name.into_object())
    }

    /// Resolve an object name with a single component in the `main` schema.
    pub(crate) fn into_object(mut self) -> Self {
        if self.0.len() == 1 {
            self.0.insert(0, "main".to_string());
        }
        self
    }

    /// Create an object name from a SQL object name, resolving unqualified names in
    /// `default_schema`.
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
