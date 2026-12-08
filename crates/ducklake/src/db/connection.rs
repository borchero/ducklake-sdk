use sqlx::Connection as _;

use super::{
    AnyPool,
    AnyTransaction,
    Dialect,
    Pool,
    RowType,
    SqlConvertible,
    Transaction,
    log_sql,
};
use crate::DucklakeResult;
use crate::spec::SpecVersion;

/// A connection retained across related operations without returning it to the pool.
pub(crate) struct Connection {
    inner: AnyConnection,
    spec_version: SpecVersion,
}

enum AnyConnection {
    #[cfg(feature = "postgres")]
    Postgres(sqlx::pool::PoolConnection<sqlx::Postgres>),
    #[cfg(feature = "mysql")]
    MySql(sqlx::pool::PoolConnection<sqlx::MySql>),
    #[cfg(feature = "sqlite")]
    Sqlite(sqlx::pool::PoolConnection<sqlx::Sqlite>),
}

macro_rules! dispatch_connection {
    ($self:ident, $conn:ident => $call:expr) => {
        match &mut $self.inner {
            #[cfg(feature = "postgres")]
            AnyConnection::Postgres($conn) => $call,
            #[cfg(feature = "mysql")]
            AnyConnection::MySql($conn) => $call,
            #[cfg(feature = "sqlite")]
            AnyConnection::Sqlite($conn) => $call,
        }
    };
}

impl Pool {
    pub(crate) async fn acquire(&self) -> DucklakeResult<Connection> {
        let inner = match &self.inner {
            #[cfg(feature = "postgres")]
            AnyPool::Postgres(pool) => AnyConnection::Postgres(pool.acquire().await?),
            #[cfg(feature = "mysql")]
            AnyPool::MySql(pool) => AnyConnection::MySql(pool.acquire().await?),
            #[cfg(feature = "sqlite")]
            AnyPool::Sqlite(pool) => AnyConnection::Sqlite(pool.acquire().await?),
        };
        Ok(Connection {
            inner,
            spec_version: self.spec_version,
        })
    }
}

impl Connection {
    pub(crate) fn dialect(&self) -> Dialect {
        match self.inner {
            #[cfg(feature = "postgres")]
            AnyConnection::Postgres(_) => Dialect::Postgres,
            #[cfg(feature = "mysql")]
            AnyConnection::MySql(_) => Dialect::MySql,
            #[cfg(feature = "sqlite")]
            AnyConnection::Sqlite(_) => Dialect::Sqlite,
        }
    }

    /// Bind the connection to the provided version of the DuckLake specification. This affects
    /// all transactions that are subsequently started from this connection.
    pub(crate) fn set_spec_version(&mut self, spec_version: SpecVersion) {
        self.spec_version = spec_version;
    }

    pub(crate) async fn fetch_one<O: RowType>(
        &mut self,
        query: &impl SqlConvertible,
    ) -> DucklakeResult<O> {
        let (sql, values) = query.to_sql(self.dialect());
        log_sql(sql.as_str(), Some(&values));
        Ok(dispatch_connection!(self, conn => {
            sqlx::query_as_with(sql, values).fetch_one(&mut **conn).await?
        }))
    }

    pub(crate) async fn fetch_all<O: RowType>(
        &mut self,
        query: &impl SqlConvertible,
    ) -> DucklakeResult<Vec<O>> {
        let (sql, values) = query.to_sql(self.dialect());
        log_sql(sql.as_str(), Some(&values));
        Ok(dispatch_connection!(self, conn => {
            sqlx::query_as_with(sql, values).fetch_all(&mut **conn).await?
        }))
    }

    pub(crate) async fn begin(&mut self) -> DucklakeResult<Transaction<'_>> {
        let sql = self.dialect().begin_statement();
        log_sql(sql, None);
        let inner = match &mut self.inner {
            #[cfg(feature = "postgres")]
            AnyConnection::Postgres(conn) => AnyTransaction::Postgres(conn.begin_with(sql).await?),
            #[cfg(feature = "mysql")]
            AnyConnection::MySql(conn) => AnyTransaction::MySql(conn.begin_with(sql).await?),
            #[cfg(feature = "sqlite")]
            AnyConnection::Sqlite(conn) => AnyTransaction::Sqlite(conn.begin_with(sql).await?),
        };
        Ok(Transaction {
            inner,
            spec_version: self.spec_version,
        })
    }
}
