use sea_query::{ExprTrait, Query};
use strum::IntoEnumIterator;

use super::{SpecVersion, ducklake_metadata, metadata};
use crate::{DucklakeResult, db};

macro_rules! execute_upgrade {
    ($tx:ident, $upgrade:expr) => {
        let query = $upgrade.to_owned();
        $tx.execute(&query).await?;
    };
}

macro_rules! create_table {
    ($tx:ident, $table:expr, $($column:expr),+ $(,)?) => {{
        execute_upgrade!(
            $tx,
            sea_query::Table::create()
                .table($table)
                $(.col($column))+
        );
    }};
}

macro_rules! add_table_columns {
    ($tx:ident, $table:expr, $($column:expr),+ $(,)?) => {{
        $(execute_upgrade!($tx, sea_query::Table::alter().table($table).add_column($column));)+
    }};
}

mod v0_2;
mod v0_3;
mod v0_4;
mod v1_0;

async fn upgrade(conn: &mut db::Connection, version: SpecVersion) -> DucklakeResult<()> {
    // NOTE: Statements of the upgrade must target the schema of the version that the catalog is
    //  being upgraded to rather than the version that the connection was bound to.
    let mut tx = conn.begin(version).await?;
    match version {
        SpecVersion::V0_1 => unreachable!("v0.1 is the initial version"),
        SpecVersion::V0_2 => v0_2::upgrade(&mut tx).await?,
        SpecVersion::V0_3 => v0_3::upgrade(&mut tx).await?,
        SpecVersion::V0_4 => v0_4::upgrade(&mut tx).await?,
        SpecVersion::V1_0 => v1_0::upgrade(&mut tx).await?,
    }
    set_version(&mut tx, version).await?;
    tx.commit().await?;
    Ok(())
}

async fn set_version(tx: &mut db::Transaction<'_>, version: SpecVersion) -> DucklakeResult<()> {
    execute_upgrade!(
        tx,
        Query::update()
            .table(ducklake_metadata::Table)
            .value(ducklake_metadata::Column::Value, version.as_str())
            .and_where(ducklake_metadata::Column::Key.col().eq(metadata::VERSION))
    );
    Ok(())
}

/* ------------------------------------------ UPGRADE ------------------------------------------ */

/// Upgrade the catalog database from the provided version to the provided target version of the
/// DuckLake specification. Each upgrade step runs in its own database transaction.
pub(crate) async fn upgrade_catalog(
    conn: &mut db::Connection,
    current_version: SpecVersion,
    target_version: SpecVersion,
) -> DucklakeResult<()> {
    for version in SpecVersion::iter().filter(|v| current_version < *v && *v <= target_version) {
        upgrade(conn, version).await?;
    }
    Ok(())
}
