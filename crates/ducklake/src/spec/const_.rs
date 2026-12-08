//! Values of the specification's columns that only allow a fixed set of values.

/// The [`DucklakeDataFile::file_format`](super::DucklakeDataFile) and
/// [`DucklakeDeleteFile::format`](super::DucklakeDeleteFile) of Parquet files.
pub(crate) const PARQUET_FORMAT: &str = "parquet";

/// The only [`DucklakeColumnMapping::type`](super::DucklakeColumnMapping) in the specification.
pub(crate) const MAP_BY_NAME: &str = "map_by_name";

/// The [`DucklakeColumn::default_value_type`](super::DucklakeColumn) of literal defaults.
pub(crate) const LITERAL_DEFAULT: &str = "literal";

/// The [`DucklakeColumn::default_value_type`](super::DucklakeColumn) of expression defaults.
pub(crate) const EXPRESSION_DEFAULT: &str = "expression";

/// The SQL dialect of DuckDB, used for views, macros, sort expressions and default values.
pub(crate) const DUCKDB_DIALECT: &str = "duckdb";

/// The prefix of the names of the internal columns of inlined data tables. Starting with DuckLake
/// v1.1, names of user columns must not start with this prefix.
pub(crate) const INLINED_COLUMN_PREFIX: &str = "_ducklake_";
