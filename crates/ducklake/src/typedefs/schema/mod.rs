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
        fn walk<'a>(column: &'a Column, result: &mut HashMap<i64, &'a Column>) {
            if let Some(id) = column.field_id {
                result.insert(id, column);
            }
            match column.dtype {
                DataType::List(ref inner) => walk(inner, result),
                DataType::Struct(ref inner) => {
                    for child in inner {
                        walk(child, result);
                    }
                }
                DataType::Map(ref key, ref value) => {
                    walk(key, result);
                    walk(value, result);
                }
                _ => {}
            }
        }

        let mut result = HashMap::new();
        for column in self.columns.values() {
            walk(column, &mut result);
        }
        result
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
