use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::Arc;

use sea_query::{Asterisk, Expr, ExprTrait, JoinType, Query, SelectStatement, all};

use crate::catalog::Catalog;
use crate::primitives::{AsyncLazy, WeakCache};
use crate::spec::*;
use crate::{Bound, DucklakeResult, db};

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
    min: Option<Bound>,
    max: Option<Bound>,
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
            min: None,
            max: None,
            bounds_unknown: false,
            is_persisted: false,
        }
    }
}

/* -------------------------------------------- LOAD ------------------------------------------- */

impl SnapshotTableStats {
    async fn load(pool: &db::Pool, catalog: &Catalog, snapshot_id: i64) -> DucklakeResult<Self> {
        Self::load_filtered(pool, catalog, snapshot_id, None).await
    }

    async fn load_filtered(
        pool: &db::Pool,
        catalog: &Catalog,
        snapshot_id: i64,
        table_ids: Option<&[i64]>,
    ) -> DucklakeResult<Self> {
        if table_ids.is_some_and(|ids| ids.is_empty()) {
            return Ok(Self(Arc::new(HashMap::new())));
        }
        let mut table_stats_query = Self::build_table_stats_query(snapshot_id);
        let mut column_stats_query = Self::build_column_stats_query(snapshot_id);
        if let Some(ids) = table_ids {
            table_stats_query.and_where(
                Expr::col((
                    ducklake_table_stats::Table,
                    ducklake_table_stats::Column::TableId,
                ))
                .is_in(ids.iter().copied()),
            );
            column_stats_query.and_where(
                Expr::col((
                    ducklake_table_column_stats::Table,
                    ducklake_table_column_stats::Column::TableId,
                ))
                .is_in(ids.iter().copied()),
            );
        }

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
            let min = Bound::parse(dtype, stat.min_value.as_deref(), stat.min_is_exact)?;
            let max = Bound::parse(dtype, stat.max_value.as_deref(), stat.max_is_exact)?;
            let table_has_rows = table_stats_map[&stat.table_id].record_count != Some(0);
            let stats = ColumnStats {
                contains_null: stat.contains_null,
                contains_nan: stat.contains_nan,
                bounds_unknown: table_has_rows && min.is_none() && max.is_none(),
                min,
                max,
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
    /// Load statistics only for tables participating in a write, retaining snapshot filtering.
    pub(crate) async fn load_for_tables(
        pool: &db::Pool,
        catalog: &Catalog,
        snapshot_id: i64,
        table_ids: &[i64],
    ) -> DucklakeResult<Arc<TableStatsMap>> {
        SnapshotTableStats::load_filtered(pool, catalog, snapshot_id, Some(table_ids))
            .await
            .map(|stats| stats.0)
    }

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

    pub(crate) fn min(&self) -> Option<&Bound> {
        self.min.as_ref()
    }

    pub(crate) fn max(&self) -> Option<&Bound> {
        self.max.as_ref()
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

    /// Forget the value statistics of the column, i.e. its bounds and whether it contains NaN
    /// values, because they are not tracked for new values.
    pub(crate) fn forget_value_stats(&mut self) {
        self.contains_nan = None;
        self.forget_bounds();
    }

    /// Forget the bounds of the column because the bounds of new values are unknown.
    pub(crate) fn forget_bounds(&mut self) {
        self.min = None;
        self.max = None;
        self.bounds_unknown = true;
    }

    /// Merge the bounds of new values into the bounds of the column. `has_values` indicates
    /// whether any of the new values is non-null: the bounds of non-null values are unknown if
    /// absent and, once absent, they cannot be recovered.
    pub(crate) fn update_bounds(
        &mut self,
        min: Option<Bound>,
        max: Option<Bound>,
        has_values: bool,
    ) {
        if self.bounds_unknown || !has_values {
            return;
        }
        if self.min.is_none() && self.max.is_none() {
            // The column does not have any non-null values yet
            self.min = min;
            self.max = max;
        } else {
            self.min = merge_bound(self.min.take(), min, Ordering::Less);
            self.max = merge_bound(self.max.take(), max, Ordering::Greater);
        }
        self.bounds_unknown = self.min.is_none() && self.max.is_none();
    }
}

/// Merge a bound with the bound of new values, keeping the bound that compares as `keep`.
fn merge_bound(old: Option<Bound>, new: Option<Bound>, keep: Ordering) -> Option<Bound> {
    old.zip(new).and_then(|(old, new)| old.merge(new, keep))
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
            min: min.map(|v| Bound::exact(Value::Int64(v))),
            max: max.map(|v| Bound::exact(Value::Int64(v))),
            bounds_unknown,
            ..Default::default()
        }
    }

    fn bound(value: Option<i64>) -> Option<Bound> {
        value.map(|v| Bound::exact(Value::Int64(v)))
    }

    fn bound_values(stats: &ColumnStats) -> (Option<Value>, Option<Value>) {
        let value = |bound: Option<&Bound>| bound.map(|bound| bound.value.clone());
        (value(stats.min()), value(stats.max()))
    }

    #[rstest]
    #[case::empty(column_stats(None, None, false), Some(1), Some(5), true, (Some(1), Some(5)))]
    #[case::empty_all_null(column_stats(None, None, false), None, None, false, (None, None))]
    #[case::widen(column_stats(Some(2), Some(4), false), Some(1), Some(5), true, (Some(1), Some(5)))]
    #[case::narrow(column_stats(Some(0), Some(9), false), Some(1), Some(5), true, (Some(0), Some(9)))]
    #[case::all_null(column_stats(Some(2), Some(4), false), None, None, false, (Some(2), Some(4)))]
    #[case::missing_bounds(column_stats(Some(2), Some(4), false), None, None, true, (None, None))]
    #[case::missing_max(column_stats(Some(2), Some(4), false), Some(1), None, true, (Some(1), None))]
    #[case::missing_min(column_stats(None, Some(4), false), Some(1), Some(5), true, (None, Some(5)))]
    #[case::unknown(column_stats(None, None, true), Some(1), Some(5), true, (None, None))]
    fn test_update_bounds(
        #[case] mut stats: ColumnStats,
        #[case] min: Option<i64>,
        #[case] max: Option<i64>,
        #[case] has_values: bool,
        #[case] expected: (Option<i64>, Option<i64>),
    ) {
        // Act
        stats.update_bounds(bound(min), bound(max), has_values);

        // Assert
        let expected = (expected.0.map(Value::Int64), expected.1.map(Value::Int64));
        assert_eq!(bound_values(&stats), expected);
    }

    #[rstest]
    #[case::bounds_first(false)]
    #[case::missing_bounds_first(true)]
    fn test_update_bounds_missing_bounds_remain_unknown(#[case] missing_bounds_first: bool) {
        // Arrange
        let mut stats = ColumnStats::default();
        let mut updates = [(bound(Some(2)), bound(Some(2))), (None, None)];
        if missing_bounds_first {
            updates.reverse();
        }

        // Act
        for (min, max) in updates {
            stats.update_bounds(min, max, true);
        }
        stats.update_bounds(bound(Some(1)), bound(Some(5)), true);

        // Assert
        assert_eq!(bound_values(&stats), (None, None));
    }

    #[rstest]
    #[case::replaced_by_inexact(true, "a", false, false)]
    #[case::replaced_by_exact(false, "a", true, true)]
    #[case::kept(false, "c", true, false)]
    #[case::equal_inexact(true, "b", false, false)]
    #[case::equal_exact(true, "b", true, true)]
    fn test_update_bounds_exactness(
        #[case] old_is_exact: bool,
        #[case] new_min: &str,
        #[case] new_is_exact: bool,
        #[case] expected: bool,
    ) {
        // Arrange
        let bound = |value: &str, is_exact| Bound {
            value: Value::Varchar(value.into()),
            is_exact,
        };
        let mut stats = ColumnStats {
            min: Some(bound("b", old_is_exact)),
            max: Some(bound("b", true)),
            ..Default::default()
        };

        // Act
        stats.update_bounds(Some(bound(new_min, new_is_exact)), None, true);

        // Assert
        assert_eq!(stats.min().map(|bound| bound.is_exact), Some(expected));
    }
}
