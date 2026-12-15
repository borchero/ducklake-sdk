mod arrow;
mod connection;
pub(crate) use connection::Connection;
mod dialects;
mod options;
#[cfg(feature = "postgres")]
mod postgres_copy;
pub(crate) mod sea_query_ext;
mod types;

use std::sync::OnceLock;

use arrow_array::RecordBatch;
use arrow_schema::Schema;
pub(crate) use dialects::Dialect;
use dialects::SqlConvertible;
use sea_query::Expr;
use sqlx::prelude::*;

use crate::spec::SpecVersion;
use crate::{CatalogStoreError, DatabaseOptions, DucklakeError, DucklakeResult};

/* ------------------------------------------ DISPATCH ----------------------------------------- */

/// Dispatches an operation over the concrete database backend behind a [`Pool`].
macro_rules! dispatch_pool {
    ($self:ident, $pool:ident => $call:expr) => {
        match &$self.0 {
            #[cfg(feature = "postgres")]
            AnyPool::Postgres($pool) => $call,
            #[cfg(feature = "mysql")]
            AnyPool::MySql($pool) => $call,
            #[cfg(feature = "sqlite")]
            AnyPool::Sqlite($pool) => $call,
        }
    };
}

/// Dispatches an operation over the concrete database backend behind a [`Transaction`].
macro_rules! dispatch_tx {
    ($self:ident, $tx:ident => $call:expr) => {
        match &mut $self.0 {
            #[cfg(feature = "postgres")]
            AnyTransaction::Postgres($tx) => $call,
            #[cfg(feature = "mysql")]
            AnyTransaction::MySql($tx) => $call,
            #[cfg(feature = "sqlite")]
            AnyTransaction::Sqlite($tx) => $call,
        }
    };
}

mod batch;

/* -------------------------------------------- POOL ------------------------------------------- */

/// Connection pool to a dynamic database backend (Postgres, MySQL, SQLite).
#[derive(Clone)]
pub(crate) struct Pool(AnyPool);

#[derive(Clone)]
enum AnyPool {
    #[cfg(feature = "postgres")]
    Postgres(sqlx::Pool<sqlx::Postgres>),
    #[cfg(feature = "mysql")]
    MySql(sqlx::Pool<sqlx::MySql>),
    #[cfg(feature = "sqlite")]
    Sqlite(sqlx::Pool<sqlx::Sqlite>),
}

impl Pool {
    pub(crate) fn dialect(&self) -> Dialect {
        match self.0 {
            #[cfg(feature = "postgres")]
            AnyPool::Postgres(_) => Dialect::Postgres,
            #[cfg(feature = "mysql")]
            AnyPool::MySql(_) => Dialect::MySql,
            #[cfg(feature = "sqlite")]
            AnyPool::Sqlite(_) => Dialect::Sqlite,
        }
    }

    /// Whether two pools connect to the same catalog database.
    pub(crate) fn is_same_catalog(&self, other: &Self) -> bool {
        match (&self.0, &other.0) {
            #[cfg(feature = "postgres")]
            (AnyPool::Postgres(this), AnyPool::Postgres(other)) => {
                let this = this.connect_options();
                let other = other.connect_options();
                ServerCatalogKey::from_postgres(this.as_ref())
                    == ServerCatalogKey::from_postgres(other.as_ref())
            }
            #[cfg(feature = "mysql")]
            (AnyPool::MySql(this), AnyPool::MySql(other)) => {
                let this = this.connect_options();
                let other = other.connect_options();
                ServerCatalogKey::from_mysql(this.as_ref())
                    == ServerCatalogKey::from_mysql(other.as_ref())
            }
            #[cfg(feature = "sqlite")]
            (AnyPool::Sqlite(this), AnyPool::Sqlite(other)) => {
                let this = this.connect_options();
                let other = other.connect_options();
                normalized_path(this.get_filename()) == normalized_path(other.get_filename())
            }
            _ => false,
        }
    }

    pub(crate) async fn new(url: &str, options: &DatabaseOptions) -> DucklakeResult<Self> {
        let pool = if url.starts_with("postgresql://") || url.starts_with("postgres://") {
            #[cfg(feature = "postgres")]
            {
                let pool = options
                    .pool_options::<sqlx::Postgres>(4)?
                    .connect(url)
                    .await
                    .map_err(driver_error)?;
                AnyPool::Postgres(pool)
            }
            #[cfg(not(feature = "postgres"))]
            panic!("Postgres support is not enabled. Enable the 'postgres' feature.");
        } else if url.starts_with("mysql://") {
            #[cfg(feature = "mysql")]
            {
                let pool = options
                    .pool_options::<sqlx::MySql>(4)?
                    .connect(url)
                    .await
                    .map_err(driver_error)?;
                AnyPool::MySql(pool)
            }
            #[cfg(not(feature = "mysql"))]
            panic!("MySQL support is not enabled. Enable the 'mysql' feature.");
        } else if url.starts_with("sqlite://") {
            #[cfg(feature = "sqlite")]
            {
                use sqlx::sqlite::SqliteConnectOptions;

                let connect_options = url
                    .parse::<SqliteConnectOptions>()
                    .map_err(driver_error)?
                    .create_if_missing(true);
                let pool = options
                    .pool_options::<sqlx::Sqlite>(1)?
                    .connect_with(connect_options)
                    .await
                    .map_err(driver_error)?;
                AnyPool::Sqlite(pool)
            }
            #[cfg(not(feature = "sqlite"))]
            panic!("SQLite support is not enabled. Enable the 'sqlite' feature.");
        } else {
            return Err(DucklakeError::UnsupportedDatabase(url.to_string()));
        };
        Ok(Pool(pool))
    }

    pub(crate) async fn close(&self) {
        dispatch_pool!(self, pool => {
            pool.close().await
        })
    }

    pub(crate) async fn list_tables(&self) -> DucklakeResult<Vec<String>> {
        let tables: Vec<(String,)> = match &self.0 {
            #[cfg(feature = "postgres")]
            AnyPool::Postgres(pool) => {
                let sql = "SELECT tablename FROM pg_tables WHERE schemaname = current_schema()";
                log_sql(sql, None);
                sqlx::query_as(sql)
                    .fetch_all(pool)
                    .await
                    .map_err(driver_error)?
            }
            #[cfg(feature = "mysql")]
            AnyPool::MySql(pool) => {
                let sql = "SELECT table_name FROM information_schema.tables WHERE table_schema = DATABASE() AND table_type = 'BASE TABLE'";
                log_sql(sql, None);
                sqlx::query_as(sql)
                    .fetch_all(pool)
                    .await
                    .map_err(driver_error)?
            }
            #[cfg(feature = "sqlite")]
            AnyPool::Sqlite(pool) => {
                let sql = "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT GLOB 'sqlite_*'";
                log_sql(sql, None);
                sqlx::query_as(sql)
                    .fetch_all(pool)
                    .await
                    .map_err(driver_error)?
            }
        };
        Ok(tables.into_iter().map(|(name,)| name).collect())
    }

    pub(crate) async fn table_exists(&self, table_name: &str) -> DucklakeResult<bool> {
        let result: (bool,) = match &self.0 {
            #[cfg(feature = "postgres")]
            AnyPool::Postgres(pool) => {
                let sql = "SELECT to_regclass($1) IS NOT NULL";
                log_sql(sql, None);
                sqlx::query_as(sql)
                    .bind(table_name)
                    .fetch_one(pool)
                    .await
                    .map_err(driver_error)?
            }
            #[cfg(feature = "mysql")]
            AnyPool::MySql(pool) => {
                let sql = r#"SELECT COUNT(*) > 0
                   FROM information_schema.tables
                   WHERE table_schema = DATABASE() AND table_name = ?"#;
                log_sql(sql, None);
                sqlx::query_as(sql)
                    .bind(table_name)
                    .fetch_one(pool)
                    .await
                    .map_err(driver_error)?
            }
            #[cfg(feature = "sqlite")]
            AnyPool::Sqlite(pool) => {
                let sql = r#"SELECT COUNT(*) > 0
                   FROM sqlite_master
                   WHERE type = 'table' AND name = ?"#;
                log_sql(sql, None);
                sqlx::query_as(sql)
                    .bind(table_name)
                    .fetch_one(pool)
                    .await
                    .map_err(driver_error)?
            }
        };
        Ok(result.0)
    }

    /// Names of tables visible to unqualified queries on this connection.
    pub(crate) async fn table_names(&self) -> DucklakeResult<std::collections::HashSet<String>> {
        let sql = match self.dialect() {
            #[cfg(feature = "postgres")]
            Dialect::Postgres => {
                "SELECT relname FROM pg_catalog.pg_class WHERE relkind IN ('r', 'p') AND pg_catalog.pg_table_is_visible(oid)"
            }
            #[cfg(feature = "mysql")]
            Dialect::MySql => {
                "SELECT table_name FROM information_schema.tables WHERE table_schema = DATABASE()"
            }
            #[cfg(feature = "sqlite")]
            Dialect::Sqlite => "SELECT name FROM sqlite_master WHERE type = 'table'",
        };
        log_sql(sql, None);
        let rows: Vec<(String,)> = dispatch_pool!(self, pool => {
            sqlx::query_as(sql).fetch_all(pool).await.map_err(driver_error)?
        });
        Ok(rows.into_iter().map(|(name,)| name).collect())
    }

    pub(crate) async fn fetch_one<O>(&self, query: &impl SqlConvertible) -> DucklakeResult<O>
    where
        O: RowType,
    {
        let (sql, values) = query.to_sql(self.dialect());
        log_sql(sql.as_str(), Some(&values));
        let result = dispatch_pool!(self, pool => {
            sqlx::query_as_with(sql, values).fetch_one(pool).await.map_err(driver_error)?
        });
        Ok(result)
    }

    pub(crate) async fn fetch_all<O>(&self, query: &impl SqlConvertible) -> DucklakeResult<Vec<O>>
    where
        O: RowType,
    {
        let (sql, values) = query.to_sql(self.dialect());
        log_sql(sql.as_str(), Some(&values));
        let result = dispatch_pool!(self, pool => {
            sqlx::query_as_with(sql, values).fetch_all(pool).await.map_err(driver_error)?
        });
        Ok(result)
    }

    pub(crate) async fn fetch_optional<O>(
        &self,
        query: &impl SqlConvertible,
    ) -> DucklakeResult<Option<O>>
    where
        O: RowType,
    {
        let (sql, values) = query.to_sql(self.dialect());
        log_sql(sql.as_str(), Some(&values));
        let result = dispatch_pool!(self, pool => {
            sqlx::query_as_with(sql, values).fetch_optional(pool).await.map_err(driver_error)?
        });
        Ok(result)
    }

    pub(crate) async fn fetch_all_arrow(
        &self,
        query: &impl SqlConvertible,
        schema: &Schema,
    ) -> DucklakeResult<RecordBatch> {
        let (sql, values) = query.to_sql(self.dialect());
        log_sql(sql.as_str(), Some(&values));
        match &self.0 {
            #[cfg(feature = "postgres")]
            AnyPool::Postgres(pool) => {
                let rows = sqlx::query_with(sql, values).fetch(pool);
                arrow::decode_rows(rows, schema).await
            }
            #[cfg(feature = "mysql")]
            AnyPool::MySql(_) => unimplemented!("data inlining is not yet implemented for MySQL"),
            #[cfg(feature = "sqlite")]
            AnyPool::Sqlite(pool) => {
                let rows = sqlx::query_with(sql, values).fetch(pool);
                arrow::decode_rows(rows, schema).await
            }
        }
    }

    pub(crate) async fn begin(&self) -> DucklakeResult<Transaction<'static>> {
        let sql = self.dialect().begin_statement();
        log_sql(sql, None);
        let tx = match &self.0 {
            #[cfg(feature = "postgres")]
            AnyPool::Postgres(pool) => {
                AnyTransaction::Postgres(pool.begin_with(sql).await.map_err(driver_error)?)
            }
            #[cfg(feature = "mysql")]
            AnyPool::MySql(pool) => {
                AnyTransaction::MySql(pool.begin_with(sql).await.map_err(driver_error)?)
            }
            #[cfg(feature = "sqlite")]
            AnyPool::Sqlite(pool) => {
                AnyTransaction::Sqlite(pool.begin_with(sql).await.map_err(driver_error)?)
            }
        };
        Ok(Transaction(tx))
    }
}

/* ---------------------------------------- TRANSACTION ---------------------------------------- */

pub(crate) struct Transaction<'c>(AnyTransaction<'c>);

enum AnyTransaction<'c> {
    #[cfg(feature = "postgres")]
    Postgres(sqlx::Transaction<'c, sqlx::Postgres>),
    #[cfg(feature = "mysql")]
    MySql(sqlx::Transaction<'c, sqlx::MySql>),
    #[cfg(feature = "sqlite")]
    Sqlite(sqlx::Transaction<'c, sqlx::Sqlite>),
}

impl Transaction<'_> {
    pub(crate) fn dialect(&self) -> Dialect {
        match self.0 {
            #[cfg(feature = "postgres")]
            AnyTransaction::Postgres(_) => Dialect::Postgres,
            #[cfg(feature = "mysql")]
            AnyTransaction::MySql(_) => Dialect::MySql,
            #[cfg(feature = "sqlite")]
            AnyTransaction::Sqlite(_) => Dialect::Sqlite,
        }
    }

    pub(crate) async fn execute(&mut self, query: &impl SqlConvertible) -> DucklakeResult<()> {
        let (sql, values) = query.to_sql(self.dialect());
        log_sql(sql.as_str(), Some(&values));
        dispatch_tx!(self, tx => {
            sqlx::query_with(sql, values).execute(&mut **tx).await.map_err(driver_error)?;
        });
        Ok(())
    }

    /// Insert a single entity into its backing table, writing the columns that exist in the
    /// provided version of the DuckLake specification.
    pub(crate) async fn insert_entity(
        &mut self,
        entity: impl sea_query_ext::InsertableEntity,
        spec_version: SpecVersion,
    ) -> DucklakeResult<()> {
        let query = entity.insert_into_table(spec_version);
        self.execute(&query).await
    }

    /// Insert the given entities into their backing table, writing the columns that exist in the
    /// provided version of the DuckLake specification.
    ///
    /// Uses the same batching to respect the database's bind parameter limit.
    pub(crate) async fn insert_entities<E>(
        &mut self,
        entities: impl IntoIterator<Item = E>,
        spec_version: SpecVersion,
    ) -> DucklakeResult<()>
    where
        E: sea_query_ext::InsertableEntity,
    {
        self.insert_entities_into(E::TABLE, entities, spec_version)
            .await
    }

    /// Insert the given entities into a dynamically named table.
    pub(crate) async fn insert_entities_into<E>(
        &mut self,
        table: &str,
        entities: impl IntoIterator<Item = E>,
        spec_version: SpecVersion,
    ) -> DucklakeResult<()>
    where
        E: sea_query_ext::InsertableEntity,
    {
        // Materialize owned rows before awaiting so borrowing iterators remain supported.
        let rows = entities
            .into_iter()
            .map(|entity| entity.into_values_for(spec_version))
            .collect();
        self.insert_rows(table, &E::columns(spec_version), rows)
            .await
    }

    pub(crate) async fn insert_all_arrow(
        &mut self,
        table: &str,
        data: RecordBatch,
    ) -> DucklakeResult<()> {
        if data.num_rows() == 0 || data.num_columns() == 0 {
            return Ok(());
        }

        // Build the insertion query
        let mut stmt = sea_query::Query::insert();
        stmt.into_table(table.to_string())
            .columns(data.schema().fields().iter().map(|f| f.name().clone()));
        // NOTE: We use dummy values for the placeholders here and replace them with the Arrow
        //  data below. This way, we are not dependent on data types supported by sea-query.
        //  For example,
        (0..data.num_rows()).for_each(|_| {
            let row = (0..data.num_columns())
                .map(|_| Expr::value(false))
                .collect::<Vec<_>>();
            stmt.values_panic(row);
        });
        let (sql, _) = stmt.to_sql(self.dialect());
        log_sql(sql.as_str(), None);

        // Execute the insertion query with the appropriate arguments built from the Arrow data
        match &mut self.0 {
            #[cfg(feature = "postgres")]
            AnyTransaction::Postgres(tx) => {
                let args: sqlx::postgres::PgArguments = arrow::encode_record_batch(&data)?;
                sqlx::query_with(sql, args)
                    .execute(&mut **tx)
                    .await
                    .map_err(driver_error)?;
            }
            #[cfg(feature = "mysql")]
            AnyTransaction::MySql(_) => {
                unimplemented!("data inlining is not yet implemented for MySQL")
            }
            #[cfg(feature = "sqlite")]
            AnyTransaction::Sqlite(tx) => {
                let args: sqlx::sqlite::SqliteArguments = arrow::encode_record_batch(&data)?;
                sqlx::query_with(sql, args)
                    .execute(&mut **tx)
                    .await
                    .map_err(driver_error)?;
            }
        };
        Ok(())
    }

    /// The names of the columns of the provided table in the order of their definition. The
    /// result is empty if the table does not exist.
    pub(crate) async fn column_names(&mut self, table_name: &str) -> DucklakeResult<Vec<String>> {
        let sql = match self.dialect() {
            #[cfg(feature = "postgres")]
            Dialect::Postgres => {
                "SELECT column_name::text FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = $1 ORDER BY ordinal_position"
            }
            #[cfg(feature = "mysql")]
            Dialect::MySql => {
                "SELECT column_name FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = ? ORDER BY ordinal_position"
            }
            #[cfg(feature = "sqlite")]
            Dialect::Sqlite => "SELECT name FROM pragma_table_info(?) ORDER BY cid",
        };
        log_sql(sql, None);
        let columns: Vec<(String,)> = dispatch_tx!(self, tx => {
            sqlx::query_as(sql).bind(table_name).fetch_all(&mut **tx).await.map_err(driver_error)?
        });
        Ok(columns.into_iter().map(|(name,)| name).collect())
    }

    pub(crate) async fn fetch_one<O>(&mut self, query: &impl SqlConvertible) -> DucklakeResult<O>
    where
        O: RowType,
    {
        let (sql, values) = query.to_sql(self.dialect());
        log_sql(sql.as_str(), Some(&values));
        let result = dispatch_tx!(self, tx => {
            sqlx::query_as_with(sql, values).fetch_one(&mut **tx).await.map_err(driver_error)?
        });
        Ok(result)
    }

    pub(crate) async fn fetch_all<O>(
        &mut self,
        query: &impl SqlConvertible,
    ) -> DucklakeResult<Vec<O>>
    where
        O: RowType,
    {
        let (sql, values) = query.to_sql(self.dialect());
        log_sql(sql.as_str(), Some(&values));
        let result = dispatch_tx!(self, tx => {
            sqlx::query_as_with(sql, values).fetch_all(&mut **tx).await.map_err(driver_error)?
        });
        Ok(result)
    }

    pub(crate) async fn commit(self) -> DucklakeResult<()> {
        log_sql("COMMIT", None);
        match self.0 {
            #[cfg(feature = "postgres")]
            AnyTransaction::Postgres(tx) => tx.commit().await.map_err(driver_error)?,
            #[cfg(feature = "mysql")]
            AnyTransaction::MySql(tx) => tx.commit().await.map_err(driver_error)?,
            #[cfg(feature = "sqlite")]
            AnyTransaction::Sqlite(tx) => tx.commit().await.map_err(driver_error)?,
        };
        Ok(())
    }

    pub(crate) async fn rollback(self) -> DucklakeResult<()> {
        log_sql("ROLLBACK", None);
        match self.0 {
            #[cfg(feature = "postgres")]
            AnyTransaction::Postgres(tx) => tx.rollback().await.map_err(driver_error)?,
            #[cfg(feature = "mysql")]
            AnyTransaction::MySql(tx) => tx.rollback().await.map_err(driver_error)?,
            #[cfg(feature = "sqlite")]
            AnyTransaction::Sqlite(tx) => tx.rollback().await.map_err(driver_error)?,
        };
        Ok(())
    }
}

/* --------------------------------------------------------------------------------------------- */
/*                                             UTILS                                             */
/* --------------------------------------------------------------------------------------------- */

/* ------------------------------------------- ERRORS ------------------------------------------ */

/// Turn an error of the database driver into an error of the catalog store.
pub(crate) fn driver_error(error: sqlx::Error) -> DucklakeError {
    DucklakeError::CatalogStore(CatalogStoreError::new(error))
}

/// Turn an error raised when encoding a bind parameter into an error of the catalog store.
fn encode_error(error: sqlx::error::BoxDynError) -> DucklakeError {
    driver_error(sqlx::Error::Encode(error))
}

/// The error of the database driver which caused the provided error, if any.
fn as_driver_error(error: &DucklakeError) -> Option<&sqlx::Error> {
    match error {
        DucklakeError::CatalogStore(error) => error.downcast_ref(),
        _ => None,
    }
}

/// The error raised by the database itself which caused the provided error, if any.
fn as_database_error(error: &DucklakeError) -> Option<&dyn sqlx::error::DatabaseError> {
    as_driver_error(error).and_then(sqlx::Error::as_database_error)
}

/// Whether the provided error was caused by the violation of a unique constraint.
pub(crate) fn is_unique_violation(error: &DucklakeError) -> bool {
    as_database_error(error)
        .is_some_and(|error| error.kind() == sqlx::error::ErrorKind::UniqueViolation)
}

/// Whether the provided error was caused by the violation of a unique constraint of the provided
/// table.
pub(crate) fn is_unique_violation_of(error: &DucklakeError, table: &str) -> bool {
    // NOTE: The message of all supported databases contains the name of the table (or of the
    //  constraint, which includes the table name).
    as_database_error(error).is_some_and(|error| {
        error.kind() == sqlx::error::ErrorKind::UniqueViolation && error.message().contains(table)
    })
}

/* ------------------------------------------ LOGGING ------------------------------------------ */

#[allow(clippy::print_stdout)]
fn log_sql(sql: &str, values: Option<&sea_query_sqlx::SqlxValues>) {
    static VERBOSE: OnceLock<bool> = OnceLock::new();
    let verbose =
        *VERBOSE.get_or_init(|| std::env::var("DUCKLAKE_SQL_VERBOSE").as_deref() == Ok("1"));
    if verbose {
        match values {
            Some(values) if !values.0.0.is_empty() => {
                println!("[ducklake sql] {sql} -- values: {:?}", values.0.0)
            }
            _ => println!("[ducklake sql] {sql}"),
        }
    }
}

/* ----------------------------------------- CONNECTION ---------------------------------------- */

#[cfg(any(feature = "postgres", feature = "mysql"))]
#[derive(PartialEq, Eq)]
struct ServerCatalogKey<'a> {
    endpoint: ServerEndpoint,
    port: u16,
    database: Option<&'a str>,
}

#[cfg(any(feature = "postgres", feature = "mysql"))]
#[derive(PartialEq, Eq)]
enum ServerEndpoint {
    Host(String),
    Socket(std::path::PathBuf),
}

#[cfg(any(feature = "postgres", feature = "mysql"))]
impl<'a> ServerCatalogKey<'a> {
    fn new(
        host: &str,
        port: u16,
        socket: Option<&std::path::PathBuf>,
        database: Option<&'a str>,
    ) -> Self {
        let socket = socket
            .map(std::path::PathBuf::as_path)
            .or_else(|| host.starts_with('/').then(|| std::path::Path::new(host)));
        let endpoint = match socket {
            Some(socket) => ServerEndpoint::Socket(normalized_path(socket)),
            None => ServerEndpoint::Host(host.to_ascii_lowercase()),
        };
        Self {
            endpoint,
            port,
            database,
        }
    }

    #[cfg(feature = "postgres")]
    fn from_postgres(options: &'a sqlx::postgres::PgConnectOptions) -> Self {
        Self::new(
            options.get_host(),
            options.get_port(),
            options.get_socket(),
            options.get_database().or(Some(options.get_username())),
        )
    }

    #[cfg(feature = "mysql")]
    fn from_mysql(options: &'a sqlx::mysql::MySqlConnectOptions) -> Self {
        Self::new(
            options.get_host(),
            options.get_port(),
            options.get_socket(),
            options.get_database(),
        )
    }
}

fn normalized_path(path: &std::path::Path) -> std::path::PathBuf {
    std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

/* ------------------------------------------ ROW TYPE ----------------------------------------- */

#[cfg(not(any(feature = "postgres", feature = "mysql", feature = "sqlite")))]
pub(crate) trait RowType = Send + Unpin;

#[cfg(all(feature = "postgres", not(feature = "mysql"), not(feature = "sqlite")))]
pub(crate) trait RowType =
    Send + Unpin + for<'r> FromRow<'r, <sqlx::Postgres as sqlx::Database>::Row>;

#[cfg(all(not(feature = "postgres"), feature = "mysql", not(feature = "sqlite")))]
pub(crate) trait RowType =
    Send + Unpin + for<'r> FromRow<'r, <sqlx::MySql as sqlx::Database>::Row>;

#[cfg(all(not(feature = "postgres"), not(feature = "mysql"), feature = "sqlite"))]
pub(crate) trait RowType =
    Send + Unpin + for<'r> FromRow<'r, <sqlx::Sqlite as sqlx::Database>::Row>;

#[cfg(all(feature = "postgres", feature = "mysql", not(feature = "sqlite")))]
pub(crate) trait RowType = Send
    + Unpin
    + for<'r> FromRow<'r, <sqlx::Postgres as sqlx::Database>::Row>
    + for<'r> FromRow<'r, <sqlx::MySql as sqlx::Database>::Row>;

#[cfg(all(feature = "postgres", not(feature = "mysql"), feature = "sqlite"))]
pub(crate) trait RowType = Send
    + Unpin
    + for<'r> FromRow<'r, <sqlx::Postgres as sqlx::Database>::Row>
    + for<'r> FromRow<'r, <sqlx::Sqlite as sqlx::Database>::Row>;

#[cfg(all(not(feature = "postgres"), feature = "mysql", feature = "sqlite"))]
pub(crate) trait RowType = Send
    + Unpin
    + for<'r> FromRow<'r, <sqlx::MySql as sqlx::Database>::Row>
    + for<'r> FromRow<'r, <sqlx::Sqlite as sqlx::Database>::Row>;

#[cfg(all(feature = "postgres", feature = "mysql", feature = "sqlite"))]
pub(crate) trait RowType = Send
    + Unpin
    + for<'r> FromRow<'r, <sqlx::Postgres as sqlx::Database>::Row>
    + for<'r> FromRow<'r, <sqlx::MySql as sqlx::Database>::Row>
    + for<'r> FromRow<'r, <sqlx::Sqlite as sqlx::Database>::Row>;
