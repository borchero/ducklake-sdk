/* ---------------------------------- CREATE TABLE ---------------------------------- */

use crate::db::Dialect;
use crate::spec::SpecVersion;

/// A column of an entity's backing table.
pub(crate) trait EntityColumn: Copy + strum::IntoEnumIterator {
    /// The version of the specification which introduced the column.
    fn since(self) -> SpecVersion;

    /// All columns that exist in the provided version of the specification.
    fn iter_in(version: SpecVersion) -> impl Iterator<Item = Self> {
        Self::iter().filter(move |column| column.since() <= version)
    }
}

/// Simple trait to simplify the creation of ducklake tables.
pub(crate) trait CreateTable {
    fn create_entity<E: CreatableEntity>(
        dialect: Dialect,
        version: SpecVersion,
    ) -> sea_query::TableCreateStatement;
}

pub(crate) trait CreatableEntity {
    /// The version of the specification which introduced the entity's backing table.
    const SINCE: SpecVersion;

    /// Create the entity's backing table with all columns that exist in the provided version of
    /// the specification.
    fn create_table(dialect: Dialect, version: SpecVersion) -> sea_query::TableCreateStatement;
}

impl CreateTable for sea_query::Table {
    fn create_entity<E: CreatableEntity>(
        dialect: Dialect,
        version: SpecVersion,
    ) -> sea_query::TableCreateStatement {
        E::create_table(dialect, version)
    }
}

/* ------------------------------------- INSERT ------------------------------------- */

/// An entity's backing table, columns, and values, shared by direct and buffered inserts.
pub(crate) trait InsertableEntity: Sized {
    const TABLE: &'static str;
    /// All columns of the entity along with the version of the specification which introduced
    /// them.
    const COLUMNS: &'static [(&'static str, SpecVersion)];

    /// The values of all columns of the entity, in the order of [`Self::COLUMNS`].
    fn into_values(self) -> Vec<sea_query::Value>;

    /// The columns of the entity that exist in the provided version of the specification.
    fn columns(version: SpecVersion) -> Vec<&'static str> {
        Self::COLUMNS
            .iter()
            .filter(|(_, since)| *since <= version)
            .map(|(column, _)| *column)
            .collect()
    }

    /// The values of all columns of the entity that exist in the provided version of the
    /// specification, in the order of [`Self::columns`].
    fn into_values_for(self, version: SpecVersion) -> Vec<sea_query::Value> {
        let mut values = self.into_values();
        let mut columns = Self::COLUMNS.iter();
        values.retain(|_| columns.next().is_some_and(|(_, since)| *since <= version));
        values
    }

    fn insert_into_table(self, version: SpecVersion) -> sea_query::InsertStatement {
        Self::insert_all_into_table([self], version)
    }

    fn insert_all_into_table(
        entities: impl IntoIterator<Item = Self>,
        version: SpecVersion,
    ) -> sea_query::InsertStatement {
        let mut query = sea_query::Query::insert();
        query
            .into_table(Self::TABLE)
            .columns(Self::columns(version));
        for entity in entities {
            query.values_panic(
                entity
                    .into_values_for(version)
                    .into_iter()
                    .map(sea_query::Expr::val),
            );
        }
        query
    }
}

#[cfg(test)]
mod tests {
    use ducklake_macros::ducklake_table;
    use rstest::rstest;
    use sea_query::{Asterisk, Query, SqliteQueryBuilder};

    use super::*;
    use crate::db::{self, sea_query_ext};

    #[ducklake_table]
    pub(crate) struct VersionedEntity {
        pub id: i64,
        #[since = "1.0"]
        pub extra: Option<i64>,
    }

    #[ducklake_table(since = "1.0")]
    pub(crate) struct NewEntity {
        pub id: i64,
    }

    #[rstest]
    #[case(SpecVersion::V0_4, vec!["id"])]
    #[case(SpecVersion::V1_0, vec!["id", "extra"])]
    fn test_columns(#[case] version: SpecVersion, #[case] expected: Vec<&str>) {
        // Act
        let columns = VersionedEntity::columns(version);

        // Assert
        assert_eq!(columns, expected);
    }

    #[rstest]
    #[case(SpecVersion::V0_4, vec![1i64.into()])]
    #[case(SpecVersion::V1_0, vec![1i64.into(), 2i64.into()])]
    fn test_into_values_for(
        #[case] version: SpecVersion,
        #[case] expected: Vec<sea_query::Value>,
    ) {
        // Arrange
        let entity = VersionedEntity {
            id: 1,
            extra: Some(2),
        };

        // Act
        let values = entity.into_values_for(version);

        // Assert
        assert_eq!(values, expected);
    }

    #[rstest]
    #[case(
        SpecVersion::V0_4,
        r#"CREATE TABLE "versioned_entity" ( "id" bigint )"#
    )]
    #[case(
        SpecVersion::V1_0,
        r#"CREATE TABLE "versioned_entity" ( "id" bigint, "extra" bigint )"#
    )]
    fn test_create_table(#[case] version: SpecVersion, #[case] expected: &str) {
        // Act
        let statement = VersionedEntity::create_table(Dialect::Sqlite, version);

        // Assert
        assert_eq!(statement.to_string(SqliteQueryBuilder), expected);
    }

    #[test]
    fn test_table_since() {
        // Act
        let versioned_since = VersionedEntity::SINCE;
        let new_since = NewEntity::SINCE;

        // Assert
        assert_eq!(versioned_since, SpecVersion::V0_1);
        assert_eq!(new_since, SpecVersion::V1_0);
    }

    #[tokio::test]
    async fn test_missing_column_is_decoded_as_none() {
        // Arrange
        let pool = db::Pool::new("sqlite://:memory:", &Default::default())
            .await
            .unwrap()
            .with_spec_version(SpecVersion::V0_4);
        let mut tx = pool.begin().await.unwrap();
        tx.execute(&sea_query::Table::create_entity::<VersionedEntity>(
            tx.dialect(),
            tx.spec_version(),
        ))
        .await
        .unwrap();
        tx.insert_entity(VersionedEntity {
            id: 1,
            extra: Some(2),
        })
        .await
        .unwrap();
        tx.commit().await.unwrap();

        // Act
        let query = Query::select()
            .column(Asterisk)
            .from(versioned_entity::Table)
            .to_owned();
        let entities: Vec<VersionedEntity> = pool.fetch_all(&query).await.unwrap();

        // Assert
        assert_eq!(entities.len(), 1);
        assert_eq!(entities[0].id, 1);
        assert_eq!(entities[0].extra, None);
    }
}
