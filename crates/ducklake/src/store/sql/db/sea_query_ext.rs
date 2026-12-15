use crate::spec::SpecVersion;
use crate::store::sql::db::Dialect;

/* ------------------------------------------- COLUMN ------------------------------------------ */

/// A column of an entity's backing table.
pub(crate) trait EntityColumn: Copy + strum::IntoEnumIterator {
    /// The version of the specification which introduced the column.
    fn since(self) -> SpecVersion;

    /// All columns that exist in the provided version of the specification.
    fn iter_in(version: SpecVersion) -> impl Iterator<Item = Self> {
        Self::iter().filter(move |column| column.since() <= version)
    }
}

/* ---------------------------------------- CREATE TABLE --------------------------------------- */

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

/* ------------------------------------------- INSERT ------------------------------------------ */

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
