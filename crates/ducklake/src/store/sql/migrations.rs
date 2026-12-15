use chrono::{DateTime, Utc};
use sea_query::Iden;
#[cfg(feature = "python")]
use sea_query::{Order, Query};

use super::db;
#[cfg(feature = "python")]
use super::db::sea_query_ext::CreateTable;
use crate::migrations::{AppliedMigration, MigrationRecord, applied_migration};
use crate::spec::SpecVersion;
use crate::{DucklakeError, DucklakeResult};

/// Record the provided migration as applied in its own database transaction.
pub(super) async fn record(
    pool: &db::Pool,
    spec_version: SpecVersion,
    migration: &MigrationRecord,
) -> DucklakeResult<()> {
    let mut tx = pool.begin().await?;
    insert(&mut tx, migration, Utc::now(), spec_version).await?;
    tx.commit().await
}

/// Insert the migration as applied at the provided time into the table of applied migrations as
/// part of the provided database transaction.
///
/// Fails with [`DucklakeError::MigrationConflict`] if the migration has already been recorded,
/// e.g. by a concurrent run.
pub(super) async fn insert(
    tx: &mut db::Transaction<'_>,
    migration: &MigrationRecord,
    applied_at: DateTime<Utc>,
    spec_version: SpecVersion,
) -> DucklakeResult<()> {
    let entity = AppliedMigration {
        name: migration.name.clone(),
        batch: migration.batch,
        applied_at,
    };
    tx.insert_entity(entity, spec_version)
        .await
        .map_err(|error| {
            // NOTE: The message of all supported databases contains the name of the table (or of
            //  the constraint, which includes the table name).
            if db::is_unique_violation_of(&error, &applied_migration::Table.to_string()) {
                DucklakeError::MigrationConflict(migration.name.clone())
            } else {
                error
            }
        })
}

/// Create the table which records applied migrations unless it already exists.
#[cfg(feature = "python")]
pub(super) async fn ensure_table(
    pool: &db::Pool,
    spec_version: SpecVersion,
) -> DucklakeResult<()> {
    let mut tx = pool.begin().await?;
    tx.execute(
        sea_query::Table::create_entity::<AppliedMigration>(tx.dialect(), spec_version)
            .if_not_exists(),
    )
    .await?;
    tx.commit().await
}

/// List all applied migrations ordered by batch and name. The result is empty if the table which
/// records applied migrations does not exist.
#[cfg(feature = "python")]
pub(super) async fn applied(pool: &db::Pool) -> DucklakeResult<Vec<AppliedMigration>> {
    use applied_migration::Column::*;

    let query = Query::select()
        .columns([Name, Batch, AppliedAt])
        .from(applied_migration::Table)
        .order_by(Batch, Order::Asc)
        .order_by(Name, Order::Asc)
        .to_owned();
    match pool.fetch_all::<AppliedMigration>(&query).await {
        Ok(migrations) => Ok(migrations),
        Err(error) if pool.dialect().is_table_not_found_error(&error) => Ok(Vec::new()),
        Err(error) => Err(error),
    }
}
