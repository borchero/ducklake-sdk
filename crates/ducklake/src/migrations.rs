use chrono::{DateTime, Utc};
use ducklake_macros::ducklake_table;

#[cfg(feature = "python")]
use crate::{Ducklake, DucklakeError, DucklakeResult};

/// The maximum length of a migration name.
#[cfg(feature = "python")]
const MAX_NAME_LENGTH: u32 = 255;

/// A migration which has been recorded as applied.
///
/// The backing table belongs to the SDK and is not part of the DuckLake specification. It is
/// therefore created on demand (see [`Ducklake::ensure_migrations_table`]) instead of by
/// [`Ducklake::create`], and catalog upgrades do not touch it.
#[ducklake_table(table_name = "_ducklake_sdk_migrations")]
pub struct AppliedMigration {
    /// The unique name of the migration.
    #[not_null]
    #[primary_key]
    #[max_length = 255]
    pub name: String,
    /// The batch in which the migration was applied.
    #[not_null]
    pub batch: i64,
    /// The time at which the migration was applied.
    #[not_null]
    pub applied_at: DateTime<Utc>,
}

/// A migration which is recorded as applied atomically with a commit.
#[derive(Clone)]
pub(crate) struct MigrationRecord {
    pub(crate) name: String,
    pub(crate) batch: i64,
}

impl MigrationRecord {
    #[cfg(feature = "python")]
    pub(crate) fn new(name: &str, batch: i64) -> DucklakeResult<Self> {
        let length = name.chars().count();
        if length == 0 || length > MAX_NAME_LENGTH as usize {
            return Err(DucklakeError::InvalidChanges(format!(
                "migration names must have between 1 and {MAX_NAME_LENGTH} characters but '{name}' has {length}"
            )));
        }
        Ok(Self {
            name: name.to_owned(),
            batch,
        })
    }
}

#[cfg(feature = "python")]
impl Ducklake {
    /// Create the table which records applied migrations in the catalog database, unless it
    /// already exists.
    ///
    /// This is idempotent and safe to call concurrently.
    pub async fn ensure_migrations_table(&self) -> DucklakeResult<()> {
        self.conn.store().ensure_migrations_table().await
    }

    /// List all applied migrations ordered by batch and name.
    ///
    /// If the table which records applied migrations does not exist, no migration has been applied
    /// and the result is empty. This never creates the table.
    pub async fn applied_migrations(&self) -> DucklakeResult<Vec<AppliedMigration>> {
        self.conn.store().applied_migrations().await
    }
}
