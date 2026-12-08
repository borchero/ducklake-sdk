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

#[derive(strum::EnumIter)]
enum Upgrades {
    V0_2,
    V0_3,
    V0_4,
    V1_0,
}

impl Upgrades {
    fn version(&self) -> SpecVersion {
        use Upgrades::*;
        match self {
            V0_2 => SpecVersion::V0_2,
            V0_3 => SpecVersion::V0_3,
            V0_4 => SpecVersion::V0_4,
            V1_0 => SpecVersion::V1_0,
        }
    }

    async fn upgrade(&self, conn: &mut db::Connection) -> DucklakeResult<()> {
        // NOTE: Statements of the upgrade must target the schema of the version that the catalog
        //  is being upgraded to rather than the version that the connection was bound to.
        conn.set_spec_version(self.version());
        let mut tx = conn.begin().await?;
        self.upgrade_tables(&mut tx).await?;
        set_version(&mut tx, self.version()).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn upgrade_tables(&self, tx: &mut db::Transaction<'_>) -> DucklakeResult<()> {
        use Upgrades::*;
        match self {
            V0_2 => v0_2::upgrade(tx).await,
            V0_3 => v0_3::upgrade(tx).await,
            V0_4 => v0_4::upgrade(tx).await,
            V1_0 => v1_0::upgrade(tx).await,
        }
    }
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
    for upgrade in Upgrades::iter() {
        let version = upgrade.version();
        if current_version < version && version <= target_version {
            upgrade.upgrade(conn).await?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_upgrades_cover_all_versions() {
        // Arrange
        let expected = SpecVersion::iter().skip(1).collect::<Vec<_>>();

        // Act
        let versions = Upgrades::iter().map(|u| u.version()).collect::<Vec<_>>();

        // Assert
        assert_eq!(versions, expected);
    }
}
