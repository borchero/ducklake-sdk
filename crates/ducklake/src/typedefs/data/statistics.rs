use std::cmp::Ordering;
use std::collections::HashMap;

use crate::{DataType, DucklakeResult, Value};

/* -------------------------------------------- FILE ------------------------------------------- */

/// Statistics describing the contents of a data file.
#[derive(Debug, Clone)]
pub struct DataFileStatistics {
    /// The number of rows in the data file.
    pub num_rows: usize,
    /// The size of the data file in bytes.
    pub file_size_bytes: Option<usize>,
    /// The size of the data file's footer in bytes.
    pub footer_size_bytes: Option<usize>,
    /// The number of row groups in the data file.
    pub num_row_groups: Option<usize>,
    /// Per-column statistics, keyed by field ID.
    pub column_stats: HashMap<i64, FileColumnStats>,
}

/// Statistics describing a single column within a data file.
#[derive(Debug, Clone)]
pub struct FileColumnStats {
    /// The size of the column's data in bytes.
    pub size_bytes: Option<usize>,
    /// The minimum value of the column.
    pub min_value: Option<Value>,
    /// The maximum value of the column.
    pub max_value: Option<Value>,
    /// Whether `min_value` is the exact minimum rather than a lower bound, e.g. of truncated
    /// strings.
    pub min_is_exact: bool,
    /// Whether `max_value` is the exact maximum rather than an upper bound, e.g. of truncated
    /// strings.
    pub max_is_exact: bool,
    /// The number of null values in the column.
    pub null_count: Option<usize>,
    /// Whether the column contains any NaN values.
    pub contains_nan: Option<bool>,
}

impl FileColumnStats {
    pub(crate) fn min_bound(&self) -> Option<Bound> {
        let value = self.min_value.clone()?;
        Some(Bound {
            value,
            is_exact: self.min_is_exact,
        })
    }

    pub(crate) fn max_bound(&self) -> Option<Bound> {
        let value = self.max_value.clone()?;
        Some(Bound {
            value,
            is_exact: self.max_is_exact,
        })
    }
}

/* ------------------------------------------- BOUND ------------------------------------------- */

/// A bound of the values of a column along with whether it is exact. Inexact bounds are lower
/// bounds of minima and upper bounds of maxima, e.g. truncated strings.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Bound {
    pub value: Value,
    pub is_exact: bool,
}

impl Bound {
    pub(crate) fn exact(value: Value) -> Self {
        Self {
            value,
            is_exact: true,
        }
    }

    /// Parse a bound of type `dtype` from the catalog. Like DuckLake, bounds of types that are
    /// never truncated are exact regardless of the recorded exactness.
    pub(crate) fn parse(
        dtype: &DataType,
        value: Option<&str>,
        is_exact: Option<bool>,
    ) -> DucklakeResult<Option<Self>> {
        let Some(value) = value.map(|v| Value::parse(dtype, v)).transpose()?.flatten() else {
            return Ok(None);
        };
        let is_exact = is_exact == Some(true) || dtype.has_exact_bounds();
        Ok(Some(Self { value, is_exact }))
    }

    /// Merge with the bound `other`, keeping the bound that compares as `keep`. Like DuckLake,
    /// equal bounds are only exact if both are. Bounds that are not comparable are dropped.
    pub(crate) fn merge(self, other: Self, keep: Ordering) -> Option<Self> {
        self.value.partial_cmp(&other.value).map(|ord| match ord {
            Ordering::Equal => Self {
                is_exact: self.is_exact && other.is_exact,
                ..self
            },
            ord if ord == keep.reverse() => other,
            _ => self,
        })
    }
}

/* ---------------------------------------- RECORD BATCH --------------------------------------- */

#[derive(Debug, Clone)]
pub(crate) struct RecordBatchStatistics {
    pub column_stats: HashMap<i64, ArrayColumnStats>,
}

#[derive(Debug, Clone)]
pub(crate) struct ArrayColumnStats {
    pub min_value: Option<Value>,
    pub max_value: Option<Value>,
    pub null_count: Option<usize>,
    pub contains_nan: Option<bool>,
}
