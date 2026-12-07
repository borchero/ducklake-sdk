use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use itertools::Itertools;
use sea_query::{Expr, ExprTrait, JoinType, Query};

use crate::spec::*;
use crate::{DucklakeError, DucklakeResult, NameMapping, db};

/// A table's name mapping, compared by content.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct NameMappingKey {
    table_id: i64,
    mapping: Arc<Vec<NameMapping>>,
}

impl NameMappingKey {
    pub(crate) fn new(table_id: i64, mut mapping: Vec<NameMapping>) -> Self {
        sort(&mut mapping);
        Self {
            table_id,
            mapping: Arc::new(mapping),
        }
    }
}

#[derive(Clone)]
pub(crate) struct NameMappingCache {
    pool: db::Pool,
    state: Arc<RwLock<CacheState>>,
}

#[derive(Default)]
struct CacheState {
    // All mappings below this file ID have been loaded.
    loaded_until: i64,
    by_id: HashMap<i64, Arc<Vec<NameMapping>>>,
    by_mapping: HashMap<NameMappingKey, i64>,
}

impl NameMappingCache {
    pub(super) fn new(pool: db::Pool) -> Self {
        Self {
            pool,
            state: Arc::new(RwLock::new(CacheState::default())),
        }
    }

    pub(crate) async fn get(
        &self,
        ids: impl IntoIterator<Item = i64>,
        next_file_id: i64,
    ) -> DucklakeResult<HashMap<i64, Arc<Vec<NameMapping>>>> {
        let ids = ids.into_iter().collect_vec();
        let is_cached = {
            let state = self.state.read().unwrap();
            ids.iter().all(|id| state.by_id.contains_key(id))
        };
        if !is_cached {
            self.load(next_file_id).await?;
        }
        let state = self.state.read().unwrap();
        ids.into_iter()
            .map(|id| {
                let mapping = state
                    .by_id
                    .get(&id)
                    .ok_or(DucklakeError::EntityNotFound { id })?;
                Ok((id, mapping.clone()))
            })
            .collect()
    }

    pub(crate) async fn find(
        &self,
        key: &NameMappingKey,
        next_file_id: i64,
    ) -> DucklakeResult<Option<i64>> {
        let is_cached = self.state.read().unwrap().by_mapping.contains_key(key);
        if !is_cached {
            self.load(next_file_id).await?;
        }
        Ok(self.state.read().unwrap().by_mapping.get(key).copied())
    }

    pub(crate) fn insert_committed(
        &self,
        previous_next_file_id: i64,
        next_file_id: i64,
        mappings: HashMap<NameMappingKey, i64>,
    ) {
        let mut state = self.state.write().unwrap();
        for (key, id) in mappings {
            state.insert(id, key);
        }
        // Our commit contains no unknown mappings, but earlier external commits might.
        if state.loaded_until >= previous_next_file_id {
            state.loaded_until = std::cmp::max(state.loaded_until, next_file_id);
        }
    }

    /// Load all mappings below `next_file_id` that have not been loaded yet.
    async fn load(&self, next_file_id: i64) -> DucklakeResult<()> {
        // NOTE: The lock is not held while querying, i.e. concurrent loads may query the same
        //  mappings.
        let loaded_until = self.state.read().unwrap().loaded_until;
        if next_file_id <= loaded_until {
            return Ok(());
        }
        use ducklake_column_mapping as mappings;
        use ducklake_name_mapping as names;

        // Filter by ID range rather than ID list to stay within bind parameter limits. A single
        // left join fetches the mappings along with their names, retaining empty mappings.
        let query = Query::select()
            .columns(
                [
                    mappings::Column::MappingId,
                    mappings::Column::TableId,
                    mappings::Column::Type,
                ]
                .map(|column| (mappings::Table, column)),
            )
            .columns(
                [
                    names::Column::ColumnId,
                    names::Column::SourceName,
                    names::Column::TargetFieldId,
                    names::Column::ParentColumn,
                    names::Column::IsPartition,
                ]
                .map(|column| (names::Table, column)),
            )
            .from(mappings::Table)
            .join(
                JoinType::LeftJoin,
                names::Table,
                Expr::col((mappings::Table, mappings::Column::MappingId))
                    .equals((names::Table, names::Column::MappingId)),
            )
            .and_where(
                Expr::col((mappings::Table, mappings::Column::MappingId))
                    .between(loaded_until, next_file_id - 1),
            )
            .to_owned();
        let rows: Vec<MappingRow> = self.pool.fetch_all(&query).await?;

        let mut loaded: HashMap<_, (_, _, Vec<_>)> = HashMap::new();
        for (
            mapping_id,
            table_id,
            r#type,
            column_id,
            source_name,
            target_field_id,
            parent_column,
            is_partition,
        ) in rows
        {
            let (_, _, names) = loaded
                .entry(mapping_id)
                .or_insert_with(|| (table_id, r#type, Vec::new()));
            if let Some(column_id) = column_id {
                names.push(DucklakeNameMapping {
                    mapping_id,
                    column_id,
                    source_name,
                    target_field_id,
                    parent_column,
                    is_partition,
                });
            }
        }
        let loaded = loaded
            .into_iter()
            .map(|(mapping_id, (table_id, r#type, names))| {
                if r#type.as_deref() != Some(MAP_BY_NAME) {
                    return Err(DucklakeError::Parsing(format!(
                        "unsupported column mapping type {type:?}"
                    )));
                }
                let names = parse(names).map_err(DucklakeError::Parsing)?;
                Ok((mapping_id, NameMappingKey::new(table_id, names)))
            })
            .collect::<DucklakeResult<Vec<_>>>()?;

        let mut state = self.state.write().unwrap();
        for (mapping_id, key) in loaded {
            state.insert(mapping_id, key);
        }
        state.loaded_until = std::cmp::max(state.loaded_until, next_file_id);
        Ok(())
    }
}

impl CacheState {
    fn insert(&mut self, mapping_id: i64, key: NameMappingKey) {
        self.by_id.insert(mapping_id, key.mapping.clone());
        self.by_mapping.insert(key, mapping_id);
    }
}

/// A `ducklake_column_mapping` row joined with one of its `ducklake_name_mapping` rows, if any:
/// the mapping's ID, table ID and type, followed by the name's column ID, source name, target
/// field ID, parent column and Hive partition flag.
type MappingRow = (
    i64,
    i64,
    Option<String>,
    Option<i64>,
    Option<String>,
    Option<i64>,
    Option<i64>,
    Option<bool>,
);

// DuckLake compares sibling mappings by name, independent of their physical column order.
fn sort(mapping: &mut [NameMapping]) {
    mapping.sort_unstable_by(|left, right| left.source_name.cmp(&right.source_name));
    for entry in mapping {
        sort(&mut entry.children);
    }
}

fn parse(names: Vec<DucklakeNameMapping>) -> Result<Vec<NameMapping>, String> {
    let mut by_parent = names
        .into_iter()
        .into_group_map_by(|name| name.parent_column);
    parse_children(None, &mut by_parent)
}

fn parse_children(
    parent: Option<i64>,
    by_parent: &mut HashMap<Option<i64>, Vec<DucklakeNameMapping>>,
) -> Result<Vec<NameMapping>, String> {
    by_parent
        .remove(&parent)
        .unwrap_or_default()
        .into_iter()
        .map(|name| {
            Ok(NameMapping {
                source_name: name.source_name.ok_or("missing name mapping source name")?,
                target_field_id: name
                    .target_field_id
                    .ok_or("missing name mapping target field ID")?,
                is_hive_partition: name.is_partition.unwrap_or(false),
                children: parse_children(Some(name.column_id), by_parent)?,
            })
        })
        .collect()
}

/* --------------------------------------------------------------------------------------------- */
/*                                             TESTS                                             */
/* --------------------------------------------------------------------------------------------- */

#[cfg(all(test, feature = "sqlite"))]
mod tests {
    use super::*;

    #[rstest::fixture]
    async fn pool() -> db::Pool {
        crate::caches::test_pool().await
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn mappings_are_loaded_incrementally_and_reused_without_queries(
        #[future] pool: db::Pool,
    ) {
        // Arrange
        let pool = pool.await;
        let cache = NameMappingCache::new(pool.clone());
        let mut loaded = Vec::new();
        for id in 0..2 {
            let mut tx = pool.begin().await.unwrap();
            tx.insert_entities([DucklakeColumnMapping {
                mapping_id: id,
                table_id: 0,
                r#type: Some(MAP_BY_NAME.into()),
            }])
            .await
            .unwrap();
            tx.insert_entities([DucklakeNameMapping {
                mapping_id: id,
                column_id: 0,
                source_name: Some(format!("field_{id}")),
                target_field_id: Some(0),
                parent_column: None,
                is_partition: Some(false),
            }])
            .await
            .unwrap();
            tx.commit().await.unwrap();
            loaded.push(cache.get(vec![id], id + 1).await.unwrap()[&id].clone());
        }
        let committed = NameMappingKey::new(
            0,
            vec![NameMapping {
                source_name: "committed".into(),
                target_field_id: 0,
                is_hive_partition: false,
                children: Vec::new(),
            }],
        );

        // Act
        cache.insert_committed(2, 3, HashMap::from([(committed.clone(), 2)]));
        pool.close().await;
        let mappings = cache.get(vec![0, 1, 2], 4).await.unwrap();
        let existing = cache
            .find(&NameMappingKey::new(0, loaded[0].to_vec()), 4)
            .await
            .unwrap();
        let new = cache.find(&committed, 4).await.unwrap();
        let missing = cache
            .find(&NameMappingKey::new(1, committed.mapping.to_vec()), 3)
            .await
            .unwrap();

        // Assert
        assert!(Arc::ptr_eq(&mappings[&0], &loaded[0]));
        assert!(Arc::ptr_eq(&mappings[&1], &loaded[1]));
        assert_eq!(mappings[&2], committed.mapping);
        assert_eq!(existing, Some(0));
        assert_eq!(new, Some(2));
        assert_eq!(missing, None);
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn unsupported_mappings_fail_to_load(#[future] pool: db::Pool) {
        // Arrange
        let pool = pool.await;
        let mut tx = pool.begin().await.unwrap();
        tx.insert_entities([DucklakeColumnMapping {
            mapping_id: 0,
            table_id: 0,
            r#type: Some("unknown".into()),
        }])
        .await
        .unwrap();
        tx.commit().await.unwrap();
        let cache = NameMappingCache::new(pool.clone());

        // Act
        let result = cache.get(vec![0], 1).await;

        // Assert
        assert!(result.is_err_and(|e| e.to_string().contains("unsupported")));
    }
}
