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
    /// A lower bound of the column's values, i.e. its minimum if exact.
    pub min: Option<Bound>,
    /// An upper bound of the column's values, i.e. its maximum if exact.
    pub max: Option<Bound>,
    /// The number of non-null values in the column.
    pub value_count: Option<usize>,
    /// The number of null values in the column.
    pub null_count: Option<usize>,
    /// Whether the column contains any NaN values.
    pub contains_nan: Option<bool>,
}

/* ------------------------------------------- BOUND ------------------------------------------- */

/// A bound of the values of a column along with whether it is exact. Inexact bounds are lower
/// bounds of minima and upper bounds of maxima, e.g. truncated strings.
#[derive(Debug, Clone, PartialEq)]
pub struct Bound {
    /// The value of the bound.
    pub value: Value,
    /// Whether the bound is the exact minimum or maximum.
    pub is_exact: bool,
}

impl Bound {
    /// Create a bound that is exact as per `is_exact`. If its exactness is unknown, the bound is
    /// exact if its type is never truncated, e.g. unlike strings.
    pub fn new(value: Value, is_exact: Option<bool>) -> Self {
        let is_exact = is_exact.unwrap_or_else(|| value.has_exact_bounds());
        Self { value, is_exact }
    }

    /// Create an exact bound.
    pub fn exact(value: Value) -> Self {
        Self {
            value,
            is_exact: true,
        }
    }

    /// Create an inexact bound.
    #[cfg(test)]
    pub(crate) fn inexact(value: Value) -> Self {
        Self {
            value,
            is_exact: false,
        }
    }

    /// Parse a bound of type `dtype` from the catalog. See [`Bound::new`] for its exactness.
    pub(crate) fn parse(
        dtype: &DataType,
        value: Option<&str>,
        is_exact: Option<bool>,
    ) -> DucklakeResult<Option<Self>> {
        // NOTE: The DuckDB extension records bounds of the text representation of variants and
        //  geometries, which the SDK cannot parse and therefore ignores.
        if !dtype.has_scalar_bounds() {
            return Ok(None);
        }
        let Some(value) = value.map(|v| Value::parse(dtype, v)).transpose()?.flatten() else {
            return Ok(None);
        };
        Ok(Some(Self::new(value, is_exact)))
    }

    /// Merge with the bound `other`, keeping the bound that compares as `keep`. Like DuckLake,
    /// equal bounds are only exact if both are. Bounds that are not comparable are dropped.
    pub(crate) fn merge(self, other: Self, keep: Ordering) -> Option<Self> {
        self.value.partial_cmp(&other.value).map(|ord| match ord {
            Ordering::Equal => Self {
                is_exact: self.is_exact && other.is_exact,
                ..self
            },
            ord if ord == keep => self,
            _ => other,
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

/* --------------------------------------------------------------------------------------------- */
/*                                             TESTS                                             */
/* --------------------------------------------------------------------------------------------- */

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    #[case::fixed_width_unknown(Value::Int64(1), None, true)]
    #[case::fixed_width_inexact(Value::Int64(1), Some(false), false)]
    #[case::variable_width_unknown(Value::Varchar("a".into()), None, false)]
    #[case::variable_width_exact(Value::Varchar("a".into()), Some(true), true)]
    fn test_bound_new(
        #[case] value: Value,
        #[case] is_exact: Option<bool>,
        #[case] expected: bool,
    ) {
        // Act
        let bound = Bound::new(value, is_exact);

        // Assert
        assert_eq!(bound.is_exact, expected);
    }
}
