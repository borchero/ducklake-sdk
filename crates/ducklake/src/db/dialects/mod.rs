#[cfg(feature = "mysql")]
mod mysql;
#[cfg(feature = "postgres")]
mod postgres;
#[cfg(feature = "sqlite")]
mod sqlite;

#[cfg(feature = "mysql")]
use sea_query::MysqlQueryBuilder;
#[cfg(feature = "postgres")]
use sea_query::PostgresQueryBuilder;
#[cfg(feature = "sqlite")]
use sea_query::SqliteQueryBuilder;
use sea_query::{
    ColumnType,
    DeleteStatement,
    Expr,
    InsertStatement,
    SelectStatement,
    TableAlterStatement,
    TableCreateStatement,
    TableDropStatement,
    TableRenameStatement,
    UpdateStatement,
};
use sea_query_sqlx::{SqlxBinder, SqlxValues};
use sqlx::SqlSafeStr;

use crate::DucklakeError;
use crate::spec::SpecVersion;

#[derive(Clone, Copy)]
pub(crate) enum Dialect {
    #[cfg(feature = "postgres")]
    Postgres,
    #[cfg(feature = "mysql")]
    MySql,
    #[cfg(feature = "sqlite")]
    Sqlite,
}

impl Dialect {
    pub(super) fn begin_statement(&self) -> &'static str {
        match self {
            #[cfg(feature = "postgres")]
            Self::Postgres => "BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ",
            #[cfg(feature = "mysql")]
            Self::MySql => "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ; START TRANSACTION",
            #[cfg(feature = "sqlite")]
            Self::Sqlite => "BEGIN IMMEDIATE",
        }
    }

    /// Whether this catalog backend can store the entire schema in an inline data table.
    pub(crate) fn supports_data_inlining(
        &self,
        schema: &crate::Schema,
        version: SpecVersion,
    ) -> bool {
        let max_columns = match self {
            // SQLite's default SQLITE_MAX_COLUMN, including DuckLake's three system columns.
            #[cfg(feature = "sqlite")]
            Dialect::Sqlite => 2000,
            #[cfg(feature = "postgres")]
            Dialect::Postgres => 1600,
            #[cfg(feature = "mysql")]
            Dialect::MySql => 0,
        };
        schema.columns.len() + 3 <= max_columns
            && schema
                .columns
                .values()
                .all(|column| column.dtype.supports_data_inlining(version))
            && match self {
                #[cfg(feature = "postgres")]
                Dialect::Postgres => postgres::inline_row_fits(schema),
                #[allow(unreachable_patterns)]
                _ => true,
            }
    }

    /// The column type of an inline data table for a type that supports data inlining as
    /// determined by [`Self::supports_data_inlining`].
    pub(crate) fn column_type_for_data_inlining(
        &self,
        data_type: &crate::DataType,
    ) -> crate::DucklakeResult<ColumnType> {
        Ok(match self {
            #[cfg(feature = "postgres")]
            Dialect::Postgres => postgres::column_type_for_data_type(data_type),
            #[cfg(feature = "mysql")]
            Dialect::MySql => {
                return Err(DucklakeError::InvalidDataType(
                    "data inlining is not supported for MySQL".into(),
                ));
            }
            #[cfg(feature = "sqlite")]
            Dialect::Sqlite => sqlite::column_type_for_data_type(data_type),
        })
    }

    /// The maximum number of bind parameters that may be used within a single statement for this
    /// dialect.
    pub(in crate::db) fn max_bind_params(&self) -> usize {
        match self {
            // https://www.postgresql.org/docs/current/limits.html
            #[cfg(feature = "postgres")]
            Dialect::Postgres => 65535,
            #[cfg(feature = "mysql")]
            Dialect::MySql => 65535,
            // https://sqlite.org/limits.html
            #[cfg(feature = "sqlite")]
            Dialect::Sqlite => 32766,
        }
    }

    /// Maximum rows per key-matching batch, before checking the statement's actual bind count.
    pub(in crate::db) fn max_rows_per_key_batch(&self, key_columns: usize) -> usize {
        assert!(key_columns > 0, "row matching requires at least one key");
        #[cfg(feature = "sqlite")]
        if key_columns > 1 && matches!(self, Dialect::Sqlite) {
            // Compound keys generate OR chains; leave room below SQLite's expression limit.
            return 256;
        }
        self.max_bind_params()
    }
}

/* ---------------------------------- DUCKDB TYPE EQUIVALENCE ---------------------------------- */
// The DuckDB extensions do not necessarily map data types to the same types as `sea_query` does.
// Since we want to be fully compatible with that the DuckDB DuckLake extension is doing though,
// we replicate the data types here. Equivalence is ensured through differential tests.

impl Dialect {
    pub(crate) fn column_type_string(&self) -> ColumnType {
        match self {
            #[cfg(feature = "mysql")]
            Dialect::MySql => ColumnType::Text,
            #[cfg(any(feature = "postgres", feature = "sqlite"))]
            _ => ColumnType::string(None),
        }
    }

    pub(crate) fn column_type_i64(&self) -> ColumnType {
        match self {
            #[cfg(feature = "sqlite")]
            Dialect::Sqlite => ColumnType::custom("bigint"),
            #[cfg(any(feature = "postgres", feature = "mysql"))]
            _ => ColumnType::BigInteger,
        }
    }

    pub(crate) fn column_type_bool(&self) -> ColumnType {
        match self {
            #[cfg(feature = "sqlite")]
            Dialect::Sqlite => ColumnType::custom("bigint"),
            #[cfg(any(feature = "postgres", feature = "mysql"))]
            _ => ColumnType::Boolean,
        }
    }

    pub(crate) fn column_type_date_time_with_time_zone(&self) -> ColumnType {
        match self {
            #[cfg(feature = "sqlite")]
            Dialect::Sqlite => ColumnType::string(None),
            #[cfg(any(feature = "postgres", feature = "mysql"))]
            _ => ColumnType::TimestampWithTimeZone,
        }
    }

    pub(crate) fn column_type_uuid(&self) -> ColumnType {
        match self {
            #[cfg(feature = "sqlite")]
            Dialect::Sqlite => ColumnType::string(None),
            #[cfg(feature = "mysql")]
            Dialect::MySql => ColumnType::Text,
            #[cfg(feature = "postgres")]
            _ => ColumnType::Uuid,
        }
    }

    pub(crate) fn default_value_string(&self, value: &str) -> Expr {
        match self {
            #[cfg(feature = "mysql")]
            Dialect::MySql => Expr::cust(format!("'{}'", value.replace('\'', "''"))),
            _ => Expr::val(value),
        }
    }
}

/* -------------------------------------- SQL CONVERTIBLE -------------------------------------- */

pub(crate) trait SqlConvertible: Send + Sync {
    fn to_sql(&self, dialect: Dialect) -> (sqlx::SqlStr, SqlxValues);
}

macro_rules! impl_sql_convertible_sqlx_binder {
    ($s:ident) => {
        impl SqlConvertible for $s {
            fn to_sql(&self, dialect: Dialect) -> (sqlx::SqlStr, SqlxValues) {
                let (sql, values) = match dialect {
                    #[cfg(feature = "postgres")]
                    Dialect::Postgres => self.build_sqlx(PostgresQueryBuilder),
                    #[cfg(feature = "mysql")]
                    Dialect::MySql => {
                        let (sql, values) = self.build_sqlx(MysqlQueryBuilder);
                        (sql, mysql::adapt_values(values))
                    }
                    #[cfg(feature = "sqlite")]
                    Dialect::Sqlite => {
                        let (sql, values) = self.build_sqlx(SqliteQueryBuilder);
                        (sql, sqlite::adapt_values(values))
                    }
                };
                (sqlx::AssertSqlSafe(sql).into_sql_str(), values)
            }
        }
    };
}

macro_rules! impl_sql_convertible_other {
    ($s:ident) => {
        impl SqlConvertible for $s {
            fn to_sql(&self, dialect: Dialect) -> (sqlx::SqlStr, SqlxValues) {
                let sql: String = match dialect {
                    #[cfg(feature = "postgres")]
                    Dialect::Postgres => self.to_string(PostgresQueryBuilder),
                    #[cfg(feature = "mysql")]
                    Dialect::MySql => self.to_string(MysqlQueryBuilder),
                    #[cfg(feature = "sqlite")]
                    Dialect::Sqlite => self.to_string(SqliteQueryBuilder),
                };
                let values = SqlxValues(sea_query::Values(vec![]));
                (sqlx::AssertSqlSafe(sql).into_sql_str(), values)
            }
        }
    };
}

impl_sql_convertible_sqlx_binder!(SelectStatement);
impl_sql_convertible_sqlx_binder!(InsertStatement);
impl_sql_convertible_sqlx_binder!(UpdateStatement);
impl_sql_convertible_sqlx_binder!(DeleteStatement);
impl_sql_convertible_other!(TableCreateStatement);
impl_sql_convertible_other!(TableDropStatement);
impl_sql_convertible_other!(TableAlterStatement);
impl_sql_convertible_other!(TableRenameStatement);

/// Drops a session-scoped temporary lookup table without triggering an implicit commit on MySQL.
pub(crate) struct DropTemporaryTable(pub(crate) String);

impl SqlConvertible for DropTemporaryTable {
    fn to_sql(&self, dialect: Dialect) -> (sqlx::SqlStr, SqlxValues) {
        let sql: String = match dialect {
            #[cfg(feature = "postgres")]
            Dialect::Postgres => sea_query::Table::drop()
                .table(self.0.clone())
                .to_string(PostgresQueryBuilder),
            #[cfg(feature = "mysql")]
            Dialect::MySql => format!("DROP TEMPORARY TABLE `{}`", self.0.replace('`', "``")),
            #[cfg(feature = "sqlite")]
            Dialect::Sqlite => sea_query::Table::drop()
                .table(self.0.clone())
                .to_string(SqliteQueryBuilder),
        };
        let values = SqlxValues(sea_query::Values(vec![]));
        (sqlx::AssertSqlSafe(sql).into_sql_str(), values)
    }
}

/* ------------------------------------------- ERRORS ------------------------------------------ */

impl Dialect {
    pub(crate) fn is_table_not_found_error(&self, err: &DucklakeError) -> bool {
        match err {
            DucklakeError::Database(db_err) => match self {
                #[cfg(feature = "postgres")]
                Dialect::Postgres => db_err
                    .as_database_error()
                    .is_some_and(|err| err.code() == Some("42P01".into())),
                #[cfg(feature = "mysql")]
                Dialect::MySql => db_err
                    .as_database_error()
                    .is_some_and(|err| err.code() == Some("42S02".into())),
                #[cfg(feature = "sqlite")]
                Dialect::Sqlite => db_err.as_database_error().is_some_and(|err| {
                    err.code() == Some("1".into()) && err.message().contains("no such table")
                }),
            },
            _ => false,
        }
    }

    pub(crate) fn is_table_already_exists_error(&self, err: &DucklakeError) -> bool {
        match err {
            DucklakeError::Database(db_err) => match self {
                #[cfg(feature = "postgres")]
                Dialect::Postgres => db_err
                    .as_database_error()
                    .is_some_and(|err| err.code() == Some("42P07".into())),
                #[cfg(feature = "mysql")]
                Dialect::MySql => db_err
                    .as_database_error()
                    .is_some_and(|err| err.code() == Some("42S01".into())),
                #[cfg(feature = "sqlite")]
                Dialect::Sqlite => db_err.as_database_error().is_some_and(|err| {
                    err.code() == Some("1".into()) && err.message().contains("already exists")
                }),
            },
            _ => false,
        }
    }
}
