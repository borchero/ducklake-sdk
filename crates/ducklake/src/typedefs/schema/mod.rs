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
