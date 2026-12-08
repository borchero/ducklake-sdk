use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::Arc;

use sea_query::{Asterisk, Expr, ExprTrait, JoinType, Query, SelectStatement, all};

use crate::catalog::Catalog;
use crate::primitives::{AsyncLazy, WeakCache};
use crate::spec::*;
use crate::{DucklakeResult, db};

type TableStatsMap = HashMap<i64, TableStats>;
pub(super) type LazyTableStats = AsyncLazy<Arc<TableStatsMap>, Arc<Catalog>>;

/* --------------------------------------------------------------------------------------------- */
/*                                             CACHE                                             */
/* --------------------------------------------------------------------------------------------- */

#[derive(Clone)]
pub(super) struct TableStatsCache {
    pool: db::Pool,
    table_stats: Arc<WeakCache<(i64, i64), LazyTableStats>>,
}

impl TableStatsCache {
    pub(super) fn new(pool: db::Pool) -> Self {
        Self {
            pool,
            table_stats: Arc::new(WeakCache::new()),
        }
    }

    pub(super) fn get(
        &self,
        snapshot_id: i64,
        schema_version: i64,
        next_file_id: i64,
    ) -> Arc<LazyTableStats> {
        // Loading statistics filters tables and columns through the snapshot's schema.
        let key = (schema_version, next_file_id);
        self.table_stats.get_or_insert_with(key, || {
            let pool = self.pool.clone();
            AsyncLazy::new(move |catalog: Arc<Catalog>| {
                let pool = pool.clone();
                async move {
                    SnapshotTableStats::load(&pool, &catalog, snapshot_id)
                        .await
                        .map(|stats| stats.0)
                }
            })
        })
    }
}

/* --------------------------------------------------------------------------------------------- */
/*                                             STATS                                             */
/* --------------------------------------------------------------------------------------------- */

#[repr(transparent)]
struct SnapshotTableStats(Arc<TableStatsMap>);

#[derive(Debug, Clone)]
pub(crate) struct TableStats {
    next_row_id: i64,
    record_count: Option<i64>,
    file_size_bytes: Option<i64>,
    column_stats: HashMap<i64, ColumnStats>,

    /// Whether the table stats have been persisted to the database. This is used to determine
    /// whether to insert or update upon changes.
    is_persisted: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ColumnStats {
    contains_null: Option<bool>,
    contains_nan: Option<bool>,
    min_value: Option<crate::Value>,
    max_value: Option<crate::Value>,
    /// Whether the bounds are unknown, i.e. absent although the table has rows. Unknown bounds
    /// remain unknown as the values that they are missing for cannot be recovered.
    bounds_unknown: bool,
    // TODO: Add support for `extra_stats`
    /// Whether the column stats have been persisted to the database. This is used to determine
    /// whether to insert or update upon changes.
    is_persisted: bool,
}

/* ------------------------------------------ DEFAULT ------------------------------------------ */

impl Default for TableStats {
    fn default() -> Self {
        Self {
            next_row_id: 0,
            record_count: Some(0),
            file_size_bytes: Some(0),
            column_stats: HashMap::new(),
            is_persisted: false,
        }
    }
}

impl Default for ColumnStats {
    fn default() -> Self {
        Self {
            contains_null: Some(false),
            contains_nan: Some(false),
            min_value: None,
            max_value: None,
            bounds_unknown: false,
            is_persisted: false,
        }
    }
}

/* -------------------------------------------- LOAD ------------------------------------------- */

impl SnapshotTableStats {
    async fn load(pool: &db::Pool, catalog: &Catalog, snapshot_id: i64) -> DucklakeResult<Self> {
        // Build queries for all active tables and active columns
        let table_stats_query = Self::build_table_stats_query(snapshot_id);
        let column_stats_query = Self::build_column_stats_query(snapshot_id);

        // Execute queries in parallel
        let (table_stats, column_stats): (Vec<DucklakeTableStats>, Vec<DucklakeTableColumnStats>) =
            tokio::try_join!(
                pool.fetch_all(&table_stats_query),
                pool.fetch_all(&column_stats_query)
            )?;

        // Build stats hashmap for tables
        let mut table_stats_map: HashMap<i64, TableStats> = table_stats
            .into_iter()
            .map(|stat| {
                (
                    stat.table_id,
                    TableStats {
                        next_row_id: stat.next_row_id,
                        record_count: stat.record_count,
                        file_size_bytes: stat.file_size_bytes,
                        column_stats: HashMap::new(),
                        is_persisted: true,
                    },
                )
            })
            .collect();

        // Populate column stats for each table
        let column_dtypes: HashMap<_, _> = table_stats_map
            .keys()
            .map(|id| catalog.table(*id).map(|t| (*id, t.column_data_types())))
            .collect::<DucklakeResult<_>>()?;
        for stat in column_stats {
            let dtype = column_dtypes
                .get(&stat.table_id)
                .and_then(|d| d.get(&stat.column_id))
                .expect("column dtype not found for column in statistics");
            let min_value = stat
                .min_value
                .and_then(|v| crate::Value::parse(dtype, &v).transpose())
                .transpose()?;
            let max_value = stat
                .max_value
                .and_then(|v| crate::Value::parse(dtype, &v).transpose())
                .transpose()?;
            let table_has_rows = table_stats_map[&stat.table_id].record_count != Some(0);
            let stats = ColumnStats {
                contains_null: stat.contains_null,
                contains_nan: stat.contains_nan,
                bounds_unknown: min_value.is_none() && max_value.is_none() && table_has_rows,
                min_value,
                max_value,
                is_persisted: true,
            };
            table_stats_map
                .get_mut(&stat.table_id)
                .unwrap()
                .column_stats
                .insert(stat.column_id, stats);
        }

        Ok(Self(Arc::new(table_stats_map)))
    }

    fn build_table_stats_query(snapshot_id: i64) -> SelectStatement {
        Query::select()
            .column((ducklake_table_stats::Table, Asterisk))
            .from(ducklake_table_stats::Table)
            .join(
                JoinType::InnerJoin,
                ducklake_table::Table,
                Expr::col((
                    ducklake_table_stats::Table,
                    ducklake_table_stats::Column::TableId,
                ))
                .equals((ducklake_table::Table, ducklake_table::Column::TableId)),
            )
            .filter_for_snapshot(
                Expr::col((ducklake_table::Table, ducklake_table::Column::BeginSnapshot)),
                Expr::col((ducklake_table::Table, ducklake_table::Column::EndSnapshot)),
                snapshot_id,
            )
            .to_owned()
    }

    fn build_column_stats_query(snapshot_id: i64) -> SelectStatement {
        Query::select()
            .column((ducklake_table_column_stats::Table, Asterisk))
            .from(ducklake_table_column_stats::Table)
            .join(
                JoinType::InnerJoin,
                ducklake_column::Table,
                all![
                    Expr::col((
                        ducklake_table_column_stats::Table,
                        ducklake_table_column_stats::Column::TableId,
                    ))
                    .equals((ducklake_column::Table, ducklake_column::Column::TableId)),
                    Expr::col((
                        ducklake_table_column_stats::Table,
                        ducklake_table_column_stats::Column::ColumnId,
                    ))
                    .equals((ducklake_column::Table, ducklake_column::Column::ColumnId))
                ],
            )
            .filter_for_snapshot(
                Expr::col((
                    ducklake_column::Table,
                    ducklake_column::Column::BeginSnapshot,
                )),
                Expr::col((ducklake_column::Table, ducklake_column::Column::EndSnapshot)),
                snapshot_id,
            )
            .to_owned()
    }
}

/* ----------------------------------------- ACCESSORS ----------------------------------------- */

impl TableStats {
    pub(crate) fn next_row_id(&self) -> i64 {
        self.next_row_id
    }

    pub(crate) fn record_count(&self) -> Option<i64> {
        self.record_count
    }

    pub(crate) fn file_size_bytes(&self) -> Option<i64> {
        self.file_size_bytes
    }

    pub(crate) fn is_persisted(&self) -> bool {
        self.is_persisted
    }

    pub(crate) fn column_stats(&self, column_id: i64) -> Option<&ColumnStats> {
        self.column_stats.get(&column_id)
    }
}

impl ColumnStats {
    pub(crate) fn contains_null(&self) -> Option<bool> {
        self.contains_null
    }

    pub(crate) fn contains_nan(&self) -> Option<bool> {
        self.contains_nan
    }

    pub(crate) fn min_value(&self) -> Option<&crate::Value> {
        self.min_value.as_ref()
    }

    pub(crate) fn max_value(&self) -> Option<&crate::Value> {
        self.max_value.as_ref()
    }

    pub(crate) fn is_persisted(&self) -> bool {
        self.is_persisted
    }
}

/* ----------------------------------------- EVOLUTION ----------------------------------------- */

impl TableStats {
    pub(crate) fn advance_row_id(&mut self, record_count: i64) {
        self.next_row_id += record_count;
    }

    pub(crate) fn add_record_count(&mut self, record_count: i64) {
        self.record_count = Some(self.record_count.unwrap_or_default() + record_count);
    }

    pub(crate) fn add_file_size_bytes(&mut self, file_size_bytes: Option<i64>) {
        self.file_size_bytes = match file_size_bytes {
            Some(n) => Some(self.file_size_bytes.unwrap_or_default() + n),
            None => self.file_size_bytes,
        };
    }

    pub(crate) fn column_stats_mut(&mut self, column_id: i64) -> &mut ColumnStats {
        self.column_stats.entry(column_id).or_default()
    }
}

impl ColumnStats {
    pub(crate) fn update_contains_null(&mut self, contains_null: Option<bool>) {
        self.contains_null = match (self.contains_null, contains_null) {
            (Some(old), Some(new)) => Some(old || new),
            (None, Some(true)) | (Some(true), None) => Some(true),
            _ => None,
        };
    }

    pub(crate) fn update_contains_nan(&mut self, contains_nan: Option<bool>) {
        self.contains_nan = match (self.contains_nan, contains_nan) {
            (Some(old), Some(new)) => Some(old || new),
            (None, Some(true)) | (Some(true), None) => Some(true),
            _ => None,
        };
    }

    /// Merge the bounds of new values into the bounds of the column. A bound that is absent
    /// while the other bound is present cannot be recovered and remains absent.
    pub(crate) fn update_bounds(
        &mut self,
        min_value: Option<&crate::Value>,
        max_value: Option<&crate::Value>,
    ) {
        if self.bounds_unknown {
            return;
        }
        let has_bounds = self.min_value.is_some() || self.max_value.is_some();
        self.min_value = merge_bound(self.min_value.take(), min_value, has_bounds, Ordering::Less);
        self.max_value = merge_bound(
            self.max_value.take(),
            max_value,
            has_bounds,
            Ordering::Greater,
        );
    }
}

/// Merge a bound with the bound of new values, keeping the bound that compares as `keep` and
/// dropping it if the bounds are not comparable.
fn merge_bound(
    old: Option<crate::Value>,
    new: Option<&crate::Value>,
    has_bounds: bool,
    keep: Ordering,
) -> Option<crate::Value> {
    match (old, new) {
        (Some(old), Some(new)) => old.partial_cmp(new).map(|ord| {
            if ord == keep.reverse() {
                new.clone()
            } else {
                old
            }
        }),
        (Some(old), None) => Some(old),
        (None, new) if !has_bounds => new.cloned(),
        (None, _) => None,
    }
}

/* --------------------------------------------------------------------------------------------- */
/*                                             TESTS                                             */
/* --------------------------------------------------------------------------------------------- */

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::Value;

    fn column_stats(min: Option<i64>, max: Option<i64>, bounds_unknown: bool) -> ColumnStats {
        ColumnStats {
            min_value: min.map(Value::Int64),
            max_value: max.map(Value::Int64),
            bounds_unknown,
            ..Default::default()
        }
    }

    #[rstest]
    #[case::empty(column_stats(None, None, false), Some(1), Some(5), (Some(1), Some(5)))]
    #[case::widen(column_stats(Some(2), Some(4), false), Some(1), Some(5), (Some(1), Some(5)))]
    #[case::narrow(column_stats(Some(0), Some(9), false), Some(1), Some(5), (Some(0), Some(9)))]
    #[case::all_null(column_stats(Some(2), Some(4), false), None, None, (Some(2), Some(4)))]
    #[case::missing_min(column_stats(None, Some(4), false), Some(1), Some(5), (None, Some(5)))]
    #[case::unknown(column_stats(None, None, true), Some(1), Some(5), (None, None))]
    fn test_update_bounds(
        #[case] mut stats: ColumnStats,
        #[case] min: Option<i64>,
        #[case] max: Option<i64>,
        #[case] expected: (Option<i64>, Option<i64>),
    ) {
        // Act
        stats.update_bounds(
            min.map(Value::Int64).as_ref(),
            max.map(Value::Int64).as_ref(),
        );

        // Assert
        let as_i64 = |value: Option<&Value>| match value {
            Some(Value::Int64(value)) => Some(*value),
            _ => None,
        };
        assert_eq!(
            (as_i64(stats.min_value()), as_i64(stats.max_value())),
            expected
        );
    }
}
