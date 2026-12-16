mod arrow;
mod column;
mod dtype;

use std::collections::{HashMap, HashSet};

pub use column::{Column, ColumnDefault};
pub use dtype::{DataType, TimestampPrecision};
use indexmap::IndexMap;
use indexmap::map::Entry;

use crate::{DucklakeError, DucklakeResult};

#[derive(Debug, Clone)]
pub(crate) struct Schema {
    pub columns: IndexMap<String, Column>,
}

impl Schema {
    pub(crate) fn columns_by_id(&self) -> HashMap<i64, &Column> {
        self.columns
            .values()
            .flat_map(Column::walk)
            .filter_map(|column| Some((column.field_id?, column)))
            .collect()
    }

    /// Get the field IDs of the leaf columns within the top-level columns with the provided field
    /// IDs, i.e. the columns which have statistics.
    pub(crate) fn leaf_field_ids_within(&self, top_level_ids: &[i64]) -> HashSet<i64> {
        self.columns
            .values()
            .filter(|column| {
                column
                    .field_id
                    .is_some_and(|id| top_level_ids.contains(&id))
            })
            .flat_map(Column::walk)
            .filter(|column| !column.dtype.is_nested())
            .filter_map(|column| column.field_id)
            .collect()
    }

    /// The IDs of all columns for which the null count of a Parquet leaf is *exactly* the number
    /// of null values.
    ///
    /// The null count of a Parquet leaf counts every slot with a definition level below the
    /// maximum. For columns nested in lists or maps, this includes empty and null lists/maps; for
    /// fields of nullable structs, it includes null structs. Neither contains a null *value* of
    /// the column. Only top-level columns and fields reachable exclusively via non-nullable
    /// structs are therefore safe to validate against their null count.
    pub(crate) fn column_ids_with_exact_null_count(&self) -> HashSet<i64> {
        fn walk(column: &Column, exact: bool, result: &mut HashSet<i64>) {
            if exact && let Some(id) = column.field_id {
                result.insert(id);
            }
            match column.dtype {
                DataType::List(ref inner) => walk(inner, false, result),
                DataType::Struct(ref inner) => {
                    for child in inner {
                        walk(child, exact && !column.nullable, result);
                    }
                }
                DataType::Map(ref key, ref value) => {
                    walk(key, false, result);
                    walk(value, false, result);
                }
                _ => {}
            }
        }

        let mut result = HashSet::new();
        for column in self.columns.values() {
            walk(column, true, &mut result);
        }
        result
    }
}

impl TryFrom<Vec<Column>> for Schema {
    type Error = DucklakeError;

    fn try_from(columns: Vec<Column>) -> DucklakeResult<Self> {
        let mut result = IndexMap::new();
        for col in columns {
            match result.entry(col.name.clone()) {
                Entry::Occupied(_) => {
                    return Err(DucklakeError::DuplicateColumnName(col.name));
                }
                Entry::Vacant(entry) => {
                    entry.insert(col);
                }
            }
        }
        Ok(Self { columns: result })
    }
}
